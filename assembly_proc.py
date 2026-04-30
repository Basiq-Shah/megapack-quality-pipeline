"""
Assembly Proc — Scheduled module assembly procedure.

This is the heart of the pipeline. It runs on a schedule (or
manually) and performs the following:

1. Pull leftover cells from the WIP buffer
2. Apply degradation to buffered cells based on time in buffer
3. Discard buffer cells that have degraded below quality threshold
4. Query new unconsumed cells from cells_incoming
5. Combine buffer survivors + new cells = available cell pool
6. Query available thermal assemblies
7. Match cells to thermals: cells_per_module cells + 1 thermal = 1 module
8. Compute module efficiency for each assembled module
9. Write assembled modules to modules_produced
10. Write leftover cells to WIP buffer
11. Log the production run

Module Capacity = min(cell capacities in the module)
    → In series, the weakest cell limits the module.

Module IR = sum(cell internal resistances)
    → In series, resistances add.

Thermal Factor = normalized thermal assembly quality
    → Based on conductivity, pressure, and flow rate.

Module Efficiency = (capacity / (N × nominal)) × (1 - IR / (N × max_IR)) × thermal_factor
"""

import time
import argparse
from datetime import datetime, timezone
from config import (
    CELL_THRESHOLDS, CELL_QUALITY_MIN, CELL_GRADE_WEIGHTS,
    MODULE_DEFAULTS, BUFFER_DEGRADATION, THERMAL_THRESHOLDS,
)
from db import (
    get_connection, get_available_cells, get_available_thermals,
    get_buffer_cells, add_to_buffer, remove_from_buffer,
    mark_cells_consumed, mark_thermals_consumed,
    insert_module, insert_production_run,
)

module_count = 0


def apply_buffer_degradation(buffer_cell: dict) -> dict:
    """
    Apply time-based degradation to a buffered cell.

    Internal resistance increases and OCV drops proportionally
    to the number of hours the cell has been in the buffer.
    Returns a dict with degraded values and a recalculated
    quality score.
    """
    buffered_at = buffer_cell["buffered_at"]
    now = datetime.now(timezone.utc)

    # Handle timezone-naive timestamps from PostgreSQL
    if buffered_at.tzinfo is None:
        from datetime import timezone as tz
        buffered_at = buffered_at.replace(tzinfo=tz.utc)

    hours_in_buffer = (now - buffered_at).total_seconds() / 3600.0
    deg = BUFFER_DEGRADATION

    # Apply degradation
    degraded_ir = buffer_cell["original_ir_mohm"] * (1 + deg["ir_increase_per_hour"] * hours_in_buffer)
    degraded_ocv = buffer_cell["original_ocv_v"] * (1 - deg["ocv_drop_per_hour"] * hours_in_buffer)

    # Recalculate quality score with degraded values
    t = CELL_THRESHOLDS
    w = CELL_GRADE_WEIGHTS

    cap_score = max(0.0, 1.0 - abs(buffer_cell["original_capacity_ah"] - t["capacity_ah_nominal"]) / t["capacity_ah_nominal"])
    ir_score = max(0.0, 1.0 - degraded_ir / t["internal_resistance_mohm_max"])
    ocv_score = max(0.0, 1.0 - abs(degraded_ocv - t["ocv_v_nominal"]) / t["ocv_v_nominal"])
    k_score = max(0.0, 1.0 - buffer_cell["original_k_value"] / t["k_value_max"])

    degraded_quality = round(
        w["capacity"] * cap_score
        + w["internal_resistance"] * ir_score
        + w["ocv"] * ocv_score
        + w["k_value"] * k_score,
        4,
    )

    return {
        "cell_id": buffer_cell["cell_id"],
        "capacity_ah": buffer_cell["original_capacity_ah"],
        "internal_resistance_mohm": round(degraded_ir, 4),
        "ocv_v": round(degraded_ocv, 4),
        "k_value": buffer_cell["original_k_value"],
        "quality_score": degraded_quality,
        "hours_in_buffer": round(hours_in_buffer, 2),
        "from_buffer": True,
    }


def compute_thermal_factor(thermal: dict) -> float:
    """
    Compute a normalized thermal quality factor [0, 1].

    Based on how close the assembly's properties are to their
    ideal values relative to the minimum thresholds.
    """
    t = THERMAL_THRESHOLDS

    # Each property: score = (actual - min) / (ideal - min), clamped to [0, 1]
    cond_range = 200.0 - t["thermal_conductivity_min"]
    cond_score = min(1.0, max(0.0,
        (thermal["thermal_conductivity"] - t["thermal_conductivity_min"]) / cond_range
    ))

    press_range = 150.0 - t["contact_pressure_kpa_min"]
    press_score = min(1.0, max(0.0,
        (thermal["contact_pressure_kpa"] - t["contact_pressure_kpa_min"]) / press_range
    ))

    flow_range = 5.0 - t["flow_rate_lpm_min"]
    flow_score = min(1.0, max(0.0,
        (thermal["flow_rate_lpm"] - t["flow_rate_lpm_min"]) / flow_range
    ))

    # Equal weighting across thermal properties
    return round((cond_score + press_score + flow_score) / 3.0, 4)


def compute_module_efficiency(cells: list[dict], thermal_factor: float) -> dict:
    """
    Compute module-level efficiency metrics.

    Module Capacity = min(cell capacities)
        → Weakest cell limits the series string.
    Module IR = sum(cell IRs)
        → Resistances add in series.
    Module Efficiency = capacity_ratio × ir_ratio × thermal_factor
    """
    n = len(cells)
    t = CELL_THRESHOLDS

    module_capacity = min(c["capacity_ah"] for c in cells)
    module_ir = sum(c["internal_resistance_mohm"] for c in cells)

    # Normalized ratios
    capacity_ratio = module_capacity / t["capacity_ah_nominal"]
    ir_ratio = max(0.0, 1.0 - module_ir / (n * t["internal_resistance_mohm_max"]))

    efficiency = round(capacity_ratio * ir_ratio * thermal_factor, 4)

    return {
        "module_capacity_ah": round(module_capacity, 4),
        "module_ir_mohm": round(module_ir, 4),
        "thermal_factor": thermal_factor,
        "module_efficiency": efficiency,
    }


def run_assembly(verbose: bool = True):
    """
    Execute one assembly run.

    This is the main procedure that would be triggered by
    Airflow or a cron job on a schedule.
    """
    global module_count

    cells_per_module = MODULE_DEFAULTS["cells_per_module"]
    max_buffer_hours = BUFFER_DEGRADATION["max_buffer_hours"]

    with get_connection() as conn:
        # ── Step 1: Pull buffer cells and apply degradation ──────
        raw_buffer = get_buffer_cells(conn)
        buffer_cells = []
        discarded_ids = []

        for bc in raw_buffer:
            degraded = apply_buffer_degradation(bc)

            if degraded["hours_in_buffer"] > max_buffer_hours:
                discarded_ids.append(bc["cell_id"])
                if verbose:
                    print(f"  DISCARD {bc['cell_id']} — exceeded max buffer time "
                          f"({degraded['hours_in_buffer']:.1f}h)")
            elif degraded["quality_score"] < CELL_QUALITY_MIN:
                discarded_ids.append(bc["cell_id"])
                if verbose:
                    print(f"  DISCARD {bc['cell_id']} — degraded below threshold "
                          f"(Q={degraded['quality_score']:.3f})")
            else:
                buffer_cells.append(degraded)

        # Remove discarded cells from buffer
        remove_from_buffer(conn, discarded_ids)

        # ── Step 2: Get new cells ────────────────────────────────
        new_cells = get_available_cells(conn, CELL_QUALITY_MIN)
        # Convert to common format
        for c in new_cells:
            c["from_buffer"] = False

        # ── Step 3: Combine pools ────────────────────────────────
        # Buffer cells first (use older inventory first — FIFO)
        all_cells = buffer_cells + new_cells
        cells_from_buffer_count = len(buffer_cells)

        # ── Step 4: Get available thermal assemblies ─────────────
        thermals = get_available_thermals(conn)

        # ── Step 5: Determine how many modules we can build ──────
        max_by_cells = len(all_cells) // cells_per_module
        max_by_thermals = len(thermals)
        modules_to_build = min(max_by_cells, max_by_thermals)

        bottleneck = "cells" if max_by_cells < max_by_thermals else "thermal_assemblies"
        if max_by_cells == max_by_thermals:
            bottleneck = "balanced"

        if verbose:
            print(f"\n{'='*60}")
            print(f"  ASSEMBLY RUN — {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
            print(f"{'='*60}")
            print(f"  Buffer cells (after degradation): {len(buffer_cells)}")
            print(f"  Buffer cells discarded:           {len(discarded_ids)}")
            print(f"  New cells available:               {len(new_cells)}")
            print(f"  Total cells available:             {len(all_cells)}")
            print(f"  Thermal assemblies available:      {len(thermals)}")
            print(f"  Cells per module:                  {cells_per_module}")
            print(f"  Modules to build:                  {modules_to_build}")
            print(f"  Bottleneck:                        {bottleneck}")
            print(f"{'='*60}\n")

        # ── Step 6: Assemble modules ─────────────────────────────
        assembled_modules = []
        consumed_cell_ids = []
        consumed_thermal_ids = []
        buffer_cell_ids_used = []
        efficiencies = []

        # First, log the run to get a run_id
        run_data = {
            "cells_available": len(all_cells),
            "cells_from_buffer": cells_from_buffer_count,
            "cells_discarded": len(discarded_ids),
            "thermal_available": len(thermals),
            "modules_assembled": modules_to_build,
            "cells_to_buffer": len(all_cells) - (modules_to_build * cells_per_module),
            "avg_module_efficiency": 0.0,  # Updated after assembly
            "bottleneck": bottleneck,
        }
        run_id = insert_production_run(conn, run_data)

        for i in range(modules_to_build):
            module_count += 1

            # Take the next N cells from the pool
            start = i * cells_per_module
            end = start + cells_per_module
            module_cells = all_cells[start:end]
            thermal = thermals[i]

            # Track which cells came from buffer vs new
            buffer_in_module = sum(1 for c in module_cells if c.get("from_buffer"))

            # Compute thermal factor
            thermal_factor = compute_thermal_factor(thermal)

            # Compute module efficiency
            metrics = compute_module_efficiency(module_cells, thermal_factor)

            module_id = f"MOD-{module_count:06d}"
            cell_ids = [c["cell_id"] for c in module_cells]

            module_record = {
                "module_id": module_id,
                "thermal_assembly_id": thermal["assembly_id"],
                "cell_ids": cell_ids,
                "num_cells": len(module_cells),
                "cells_from_buffer": buffer_in_module,
                "run_id": run_id,
                **metrics,
            }

            insert_module(conn, module_record)
            assembled_modules.append(module_record)
            efficiencies.append(metrics["module_efficiency"])

            # Track consumed resources
            consumed_cell_ids.extend(cell_ids)
            consumed_thermal_ids.append(thermal["assembly_id"])

            # Track buffer cells used (to remove from buffer)
            for c in module_cells:
                if c.get("from_buffer"):
                    buffer_cell_ids_used.append(c["cell_id"])

            if verbose:
                print(
                    f"  Assembled {module_id}: "
                    f"eff={metrics['module_efficiency']:.3f}  "
                    f"cap={metrics['module_capacity_ah']:.2f}Ah  "
                    f"IR={metrics['module_ir_mohm']:.3f}mΩ  "
                    f"therm={thermal_factor:.3f}  "
                    f"buffer_cells={buffer_in_module}"
                )

        # ── Step 7: Mark consumed resources ──────────────────────
        mark_cells_consumed(conn, consumed_cell_ids)
        mark_thermals_consumed(conn, consumed_thermal_ids)
        remove_from_buffer(conn, buffer_cell_ids_used)

        # ── Step 8: Send leftover cells to buffer ────────────────
        used_count = modules_to_build * cells_per_module
        leftover_cells = all_cells[used_count:]
        new_to_buffer = 0

        for cell in leftover_cells:
            if not cell.get("from_buffer"):
                # New cell going to buffer for the first time
                add_to_buffer(conn, cell)
                mark_cells_consumed(conn, [cell["cell_id"]])
                new_to_buffer += 1
            # Buffer cells that weren't used stay in the buffer (already there)

        # ── Step 9: Update run with actual efficiency ────────────
        avg_eff = sum(efficiencies) / len(efficiencies) if efficiencies else 0.0
        cur = conn.cursor()
        cur.execute(
            "UPDATE production_runs SET avg_module_efficiency = %s WHERE run_id = %s",
            (round(avg_eff, 4), run_id),
        )

        # ── Summary ──────────────────────────────────────────────
        if verbose:
            print(f"\n  Summary:")
            print(f"    Modules assembled:    {modules_to_build}")
            print(f"    Avg efficiency:       {avg_eff:.3f}")
            print(f"    Cells sent to buffer: {new_to_buffer}")
            print(f"    Cells discarded:      {len(discarded_ids)}")
            print(f"    Bottleneck:           {bottleneck}")
            print(f"    Run ID:               {run_id}\n")

    return {
        "run_id": run_id,
        "modules_assembled": modules_to_build,
        "avg_efficiency": avg_eff,
        "cells_discarded": len(discarded_ids),
        "cells_to_buffer": new_to_buffer,
        "bottleneck": bottleneck,
    }


def main():
    parser = argparse.ArgumentParser(description="Module assembly procedure")
    parser.add_argument("--loop", action="store_true",
                        help="Run continuously on an interval")
    parser.add_argument("--interval", type=float, default=60,
                        help="Seconds between runs (with --loop)")
    args = parser.parse_args()

    if args.loop:
        print(f"Running assembly proc every {args.interval}s. Ctrl+C to stop.\n")
        try:
            while True:
                run_assembly(verbose=True)
                time.sleep(args.interval)
        except KeyboardInterrupt:
            print("\nStopped.")
    else:
        run_assembly(verbose=True)


if __name__ == "__main__":
    main()
