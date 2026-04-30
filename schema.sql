-- ============================================================
-- Megapack Quality Pipeline — Database Schema
-- ============================================================
-- Tables track the full lifecycle: cell production → grading →
-- buffering → module assembly → production run logging.
-- ============================================================

-- Individual cells arriving from the production line.
-- Written by cell_consumer.py after Kafka ingestion and grading.
CREATE TABLE IF NOT EXISTS cells_incoming (
    cell_id         TEXT PRIMARY KEY,
    batch_id        TEXT NOT NULL,
    produced_at     TIMESTAMPTZ NOT NULL,
    capacity_ah     DOUBLE PRECISION NOT NULL,
    internal_resistance_mohm DOUBLE PRECISION NOT NULL,
    ocv_v           DOUBLE PRECISION NOT NULL,
    k_value         DOUBLE PRECISION NOT NULL,
    quality_score   DOUBLE PRECISION NOT NULL,
    passed          BOOLEAN NOT NULL,
    consumed        BOOLEAN DEFAULT FALSE,  -- TRUE once used in a module or moved to buffer
    created_at      TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_cells_unconsumed
    ON cells_incoming (consumed, passed)
    WHERE consumed = FALSE AND passed = TRUE;

-- Thermal assemblies produced in batches.
-- Written by thermal_assembly_producer.py on a timed schedule.
CREATE TABLE IF NOT EXISTS thermal_assemblies (
    assembly_id     TEXT PRIMARY KEY,
    batch_id        TEXT NOT NULL,
    produced_at     TIMESTAMPTZ NOT NULL,
    thermal_conductivity DOUBLE PRECISION NOT NULL,
    contact_pressure_kpa DOUBLE PRECISION NOT NULL,
    flow_rate_lpm   DOUBLE PRECISION NOT NULL,
    passed          BOOLEAN NOT NULL,
    consumed        BOOLEAN DEFAULT FALSE,
    created_at      TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_thermal_unconsumed
    ON thermal_assemblies (consumed, passed)
    WHERE consumed = FALSE AND passed = TRUE;

-- Cells waiting for assembly. Cells move here when there are
-- not enough thermal assemblies to match. Degradation is
-- applied based on time spent in buffer.
CREATE TABLE IF NOT EXISTS wip_buffer (
    buffer_entry_id SERIAL PRIMARY KEY,
    cell_id         TEXT NOT NULL UNIQUE,
    buffered_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    original_capacity_ah     DOUBLE PRECISION NOT NULL,
    original_ir_mohm         DOUBLE PRECISION NOT NULL,
    original_ocv_v           DOUBLE PRECISION NOT NULL,
    original_k_value         DOUBLE PRECISION NOT NULL,
    original_quality_score   DOUBLE PRECISION NOT NULL
);

-- Assembled modules. Each module is N cells + 1 thermal assembly.
CREATE TABLE IF NOT EXISTS modules_produced (
    module_id       TEXT PRIMARY KEY,
    assembled_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    thermal_assembly_id TEXT NOT NULL,
    cell_ids        TEXT[] NOT NULL,           -- Array of cell IDs in this module
    num_cells       INTEGER NOT NULL,
    module_capacity_ah    DOUBLE PRECISION NOT NULL,  -- min(cell capacities)
    module_ir_mohm        DOUBLE PRECISION NOT NULL,  -- sum(cell IRs)
    thermal_factor        DOUBLE PRECISION NOT NULL,
    module_efficiency     DOUBLE PRECISION NOT NULL,
    cells_from_buffer     INTEGER DEFAULT 0,  -- How many cells came from WIP buffer
    run_id          INTEGER                   -- Which production run assembled this
);

-- Log of each assembly proc execution.
CREATE TABLE IF NOT EXISTS production_runs (
    run_id              SERIAL PRIMARY KEY,
    run_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    cells_available     INTEGER NOT NULL,      -- New cells + buffer cells
    cells_from_buffer   INTEGER NOT NULL,
    cells_discarded     INTEGER NOT NULL,      -- Buffer cells that degraded too far
    thermal_available   INTEGER NOT NULL,
    modules_assembled   INTEGER NOT NULL,
    cells_to_buffer     INTEGER NOT NULL,      -- Leftover cells sent to buffer
    avg_module_efficiency DOUBLE PRECISION,
    bottleneck          TEXT NOT NULL           -- 'cells' or 'thermal_assemblies'
);

-- Rejected cells (for analytics only — cells that failed grading)
CREATE TABLE IF NOT EXISTS cells_rejected (
    cell_id         TEXT PRIMARY KEY,
    batch_id        TEXT NOT NULL,
    produced_at     TIMESTAMPTZ NOT NULL,
    capacity_ah     DOUBLE PRECISION NOT NULL,
    internal_resistance_mohm DOUBLE PRECISION NOT NULL,
    ocv_v           DOUBLE PRECISION NOT NULL,
    k_value         DOUBLE PRECISION NOT NULL,
    quality_score   DOUBLE PRECISION NOT NULL,
    rejection_reason TEXT NOT NULL,
    created_at      TIMESTAMPTZ DEFAULT NOW()
);
