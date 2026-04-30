"""
Thermal Assembly Producer — Batch source (PostgreSQL).

Simulates a thermal assembly production line that operates in
batches. Every batch_interval_sec, a batch of N thermal assemblies
is produced and written directly to PostgreSQL.

Each assembly is measured on three properties:
  - Thermal Conductivity (W/(m·K)) — heat transfer efficiency
  - Contact Pressure (kPa) — interface pressure between cell and cold plate
  - Flow Rate (L/min) — coolant circulation rate

Assemblies that fall below spec thresholds are marked as failed
and excluded from module assembly.
"""

import time
import random
import argparse
from datetime import datetime, timezone
from config import THERMAL_DEFAULTS, THERMAL_THRESHOLDS
from db import get_connection, insert_thermal_assembly

batch_count = 0
assembly_count = 0


def generate_thermal_batch(params: dict) -> list[dict]:
    """
    Generate a batch of thermal assemblies.

    Each assembly's properties are drawn from normal distributions.
    A configurable percentage are defective (below threshold).
    """
    global batch_count, assembly_count
    batch_count += 1
    batch_id = f"THRM-B{batch_count:04d}"

    assemblies = []
    for _ in range(params["batch_size"]):
        assembly_count += 1

        is_defective = random.random() < params["defect_rate"]
        drift = 1.8 if is_defective else 1.0

        thermal_conductivity = random.gauss(
            params["thermal_conductivity_mean"],
            params["thermal_conductivity_std"] * drift,
        )
        contact_pressure = random.gauss(
            params["contact_pressure_kpa_mean"],
            params["contact_pressure_kpa_std"] * drift,
        )
        flow_rate = random.gauss(
            params["flow_rate_lpm_mean"],
            params["flow_rate_lpm_std"] * drift,
        )

        # Check against thresholds
        t = THERMAL_THRESHOLDS
        passed = (
            thermal_conductivity >= t["thermal_conductivity_min"]
            and contact_pressure >= t["contact_pressure_kpa_min"]
            and flow_rate >= t["flow_rate_lpm_min"]
        )

        assemblies.append({
            "assembly_id": f"THRM-{assembly_count:06d}",
            "batch_id": batch_id,
            "produced_at": datetime.now(timezone.utc).isoformat(),
            "thermal_conductivity": round(thermal_conductivity, 2),
            "contact_pressure_kpa": round(contact_pressure, 2),
            "flow_rate_lpm": round(flow_rate, 3),
            "passed": passed,
        })

    return assemblies


def main():
    parser = argparse.ArgumentParser(description="Thermal assembly batch producer")
    parser.add_argument("--batches", type=int, default=0,
                        help="Number of batches to produce (0 = infinite)")
    parser.add_argument("--interval", type=float, default=None,
                        help="Override batch interval (seconds)")
    args = parser.parse_args()

    params = dict(THERMAL_DEFAULTS)
    if args.interval is not None:
        params["batch_interval_sec"] = args.interval

    print(f"Producing thermal assembly batches to PostgreSQL...")
    print(f"Batch size: {params['batch_size']}")
    print(f"Batch interval: {params['batch_interval_sec']}s")
    print(f"Defect rate: {params['defect_rate']:.0%}")
    if args.batches > 0:
        print(f"Will produce {args.batches} batches then stop.")
    print("Press Ctrl+C to stop.\n")

    produced_batches = 0
    try:
        while True:
            batch = generate_thermal_batch(params)
            passed_count = sum(1 for a in batch if a["passed"])
            failed_count = len(batch) - passed_count

            with get_connection() as conn:
                for assembly in batch:
                    insert_thermal_assembly(conn, assembly)

            print(
                f"[{datetime.now(timezone.utc).strftime('%H:%M:%S')}] "
                f"Batch {batch[0]['batch_id']}: "
                f"{len(batch)} produced, {passed_count} passed, "
                f"{failed_count} failed"
            )

            produced_batches += 1
            if args.batches > 0 and produced_batches >= args.batches:
                break

            time.sleep(params["batch_interval_sec"])

    except KeyboardInterrupt:
        print(f"\nShutting down. Produced {produced_batches} batches, "
              f"{assembly_count} total assemblies.")


if __name__ == "__main__":
    main()
