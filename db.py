"""
Database Helper Functions — Megapack Quality Pipeline.

Provides connection management and CRUD operations for all six
PostgreSQL tables. Used by the consumer, producers, and assembly proc.
"""

import psycopg2
import psycopg2.extras
from contextlib import contextmanager
from config import DB_CONFIG


@contextmanager
def get_connection():
    """
    Context manager for database connections.

    Usage:
        with get_connection() as conn:
            cur = conn.cursor()
            cur.execute(...)
    """
    conn = psycopg2.connect(**DB_CONFIG)
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


# ── Cell Operations ──────────────────────────────────────────────

def insert_cell(conn, cell: dict):
    """Insert a graded cell into cells_incoming."""
    cur = conn.cursor()
    cur.execute(
        """
        INSERT INTO cells_incoming (
            cell_id, batch_id, capacity_ah, internal_resistance_mohm,
            ocv_v, k_value, quality_score, passed, produced_at
        ) VALUES (
            %(cell_id)s, %(batch_id)s, %(capacity_ah)s,
            %(internal_resistance_mohm)s, %(ocv_v)s, %(k_value)s,
            %(quality_score)s, %(passed)s, %(produced_at)s
        )
        ON CONFLICT (cell_id) DO NOTHING
        """,
        cell,
    )


def insert_rejected_cell(conn, cell: dict, reason: str):
    """Insert a rejected cell into cells_rejected."""
    cur = conn.cursor()
    cur.execute(
        """
        INSERT INTO cells_rejected (
            cell_id, batch_id, capacity_ah, internal_resistance_mohm,
            ocv_v, k_value, quality_score, rejection_reason, produced_at
        ) VALUES (
            %(cell_id)s, %(batch_id)s, %(capacity_ah)s,
            %(internal_resistance_mohm)s, %(ocv_v)s, %(k_value)s,
            %(quality_score)s, %(reason)s, %(produced_at)s
        )
        ON CONFLICT (cell_id) DO NOTHING
        """,
        {**cell, "reason": reason},
    )


def get_available_cells(conn, min_quality: float, limit: int = 500) -> list[dict]:
    """Fetch unconsumed cells above the quality threshold."""
    cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
    cur.execute(
        """
        SELECT cell_id, batch_id, capacity_ah, internal_resistance_mohm,
               ocv_v, k_value, quality_score, produced_at
        FROM cells_incoming
        WHERE consumed = FALSE AND quality_score >= %s
        ORDER BY quality_score DESC
        LIMIT %s
        """,
        (min_quality, limit),
    )
    return cur.fetchall()


def get_buffer_cells(conn) -> list[dict]:
    """Fetch all cells currently in the WIP buffer."""
    cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
    cur.execute(
        """
        SELECT cell_id, buffered_at, original_capacity_ah, original_ir_mohm,
               original_ocv_v, original_k_value, original_quality_score
        FROM wip_buffer
        ORDER BY buffered_at ASC
        """
    )
    return cur.fetchall()


def add_to_buffer(conn, cell: dict):
    """Insert a single cell into the WIP buffer, storing original measurements."""
    cur = conn.cursor()
    cur.execute(
        """
        INSERT INTO wip_buffer (
            cell_id, original_capacity_ah, original_ir_mohm,
            original_ocv_v, original_k_value, original_quality_score
        ) VALUES (
            %(cell_id)s, %(capacity_ah)s, %(internal_resistance_mohm)s,
            %(ocv_v)s, %(k_value)s, %(quality_score)s
        )
        ON CONFLICT (cell_id) DO NOTHING
        """,
        cell,
    )


def remove_from_buffer(conn, cell_ids: list[str]):
    """Remove cells from the WIP buffer by ID."""
    if not cell_ids:
        return
    cur = conn.cursor()
    cur.execute(
        "DELETE FROM wip_buffer WHERE cell_id = ANY(%s)",
        (cell_ids,),
    )



def mark_cells_consumed(conn, cell_ids: list[str]):
    """Mark cells as consumed in cells_incoming."""
    if not cell_ids:
        return
    cur = conn.cursor()
    cur.execute(
        "UPDATE cells_incoming SET consumed = TRUE WHERE cell_id = ANY(%s)",
        (cell_ids,),
    )


# ── Thermal Assembly Operations ──────────────────────────────────

def insert_thermal_assembly(conn, assembly: dict):
    """Insert a thermal assembly batch into thermal_assemblies."""
    cur = conn.cursor()
    cur.execute(
        """
        INSERT INTO thermal_assemblies (
            assembly_id, batch_id, thermal_conductivity, contact_pressure_kpa,
            flow_rate_lpm, passed, produced_at
        ) VALUES (
            %(assembly_id)s, %(batch_id)s, %(thermal_conductivity)s,
            %(contact_pressure_kpa)s, %(flow_rate_lpm)s, %(passed)s, %(produced_at)s
        )
        ON CONFLICT (assembly_id) DO NOTHING
        """,
        assembly,
    )


def get_available_thermals(conn, limit: int = 100) -> list[dict]:
    """Fetch unconsumed thermal assemblies."""
    cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
    cur.execute(
        """
        SELECT assembly_id, thermal_conductivity, contact_pressure_kpa,
               flow_rate_lpm, produced_at
        FROM thermal_assemblies
        WHERE consumed = FALSE AND passed = TRUE
        ORDER BY produced_at ASC
        LIMIT %s
        """,
        (limit,),
    )
    return cur.fetchall()


def mark_thermals_consumed(conn, assembly_ids: list[str]):
    """Mark thermal assemblies as consumed."""
    if not assembly_ids:
        return
    cur = conn.cursor()
    cur.execute(
        "UPDATE thermal_assemblies SET consumed = TRUE WHERE assembly_id = ANY(%s)",
        (assembly_ids,),
    )


# ── Module / Production Run Operations ───────────────────────────

def insert_module(conn, module: dict):
    """Insert a completed module into modules_produced."""
    cur = conn.cursor()
    cur.execute(
        """
        INSERT INTO modules_produced (
            module_id, run_id, thermal_assembly_id, cell_ids,
            num_cells, module_capacity_ah, module_ir_mohm,
            thermal_factor, module_efficiency, cells_from_buffer
        ) VALUES (
            %(module_id)s, %(run_id)s, %(thermal_assembly_id)s, %(cell_ids)s,
            %(num_cells)s, %(module_capacity_ah)s, %(module_ir_mohm)s,
            %(thermal_factor)s, %(module_efficiency)s, %(cells_from_buffer)s
        )
        """,
        module,
    )


def insert_production_run(conn, run: dict) -> int:
    """Insert a production run record. Returns the run_id."""
    cur = conn.cursor()
    cur.execute(
        """
        INSERT INTO production_runs (
            cells_available, cells_from_buffer, cells_discarded,
            thermal_available, modules_assembled, cells_to_buffer,
            avg_module_efficiency, bottleneck
        ) VALUES (
            %(cells_available)s, %(cells_from_buffer)s, %(cells_discarded)s,
            %(thermal_available)s, %(modules_assembled)s, %(cells_to_buffer)s,
            %(avg_module_efficiency)s, %(bottleneck)s
        )
        RETURNING run_id
        """,
        run,
    )
    return cur.fetchone()[0]


def get_production_stats(conn) -> dict:
    """Get aggregate production statistics."""
    cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)

    stats = {}

    cur.execute("SELECT COUNT(*) AS cnt FROM cells_incoming")
    stats["total_cells_passed"] = cur.fetchone()["cnt"]

    cur.execute("SELECT COUNT(*) AS cnt FROM cells_rejected")
    stats["total_cells_rejected"] = cur.fetchone()["cnt"]

    cur.execute("SELECT COUNT(*) AS cnt FROM thermal_assemblies")
    stats["total_thermals"] = cur.fetchone()["cnt"]

    cur.execute("SELECT COUNT(*) AS cnt FROM modules_produced")
    stats["total_modules"] = cur.fetchone()["cnt"]

    cur.execute("SELECT COUNT(*) AS cnt FROM wip_buffer")
    stats["buffer_size"] = cur.fetchone()["cnt"]

    cur.execute(
        """
        SELECT COALESCE(AVG(efficiency_score), 0) AS avg_eff
        FROM modules_produced
        """
    )
    stats["avg_module_efficiency"] = cur.fetchone()["avg_eff"]

    return stats
