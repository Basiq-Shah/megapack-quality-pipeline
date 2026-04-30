"""
Central configuration for the Megapack Quality Pipeline.

All tunable parameters live here so the Streamlit GUI and CLI
can both inject overrides via keyword arguments. Each producer
and the assembly proc imports from this module.
"""

# ── Kafka ────────────────────────────────────────────────────────
KAFKA_BROKER = "localhost:9092"
CELL_TOPIC = "cell-events"
CONSUMER_GROUP = "cell-grader"

# ── PostgreSQL ───────────────────────────────────────────────────
DB_CONFIG = {
    "host": "localhost",
    "port": 5432,
    "dbname": "megapack",
    "user": "megapack",
    "password": "megapack",
}

# ── Cell Production (Kafka streaming source) ─────────────────────
# Nominal values for LFP prismatic cells (Megapack-class)
CELL_DEFAULTS = {
    "capacity_ah_mean": 280.0,        # Nominal capacity (Ah)
    "capacity_ah_std": 3.0,           # Std dev under normal conditions
    "internal_resistance_mohm_mean": 0.8,  # Nominal IR (mΩ)
    "internal_resistance_mohm_std": 0.05,
    "ocv_v_mean": 3.20,              # Open-circuit voltage (V)
    "ocv_v_std": 0.02,
    "k_value_mean": 0.5,             # Self-discharge K-value (mV/day)
    "k_value_std": 0.15,
    "defect_rate": 0.08,             # 8% of cells are out of spec
    "defect_drift_factor": 1.5,      # How far defective cells drift
    "production_interval_sec": 0.5,  # Time between cells (sim speed)
}

# ── Cell Quality Grading ─────────────────────────────────────────
# Weighted composite quality index
CELL_GRADE_WEIGHTS = {
    "capacity": 0.35,
    "internal_resistance": 0.30,
    "ocv": 0.20,
    "k_value": 0.15,
}

# Thresholds for normalization (worst acceptable values)
CELL_THRESHOLDS = {
    "capacity_ah_nominal": 280.0,
    "internal_resistance_mohm_max": 2.0,   # Reject above this
    "ocv_v_nominal": 3.20,
    "k_value_max": 2.0,                    # Reject above this
}

CELL_QUALITY_MIN = 0.70  # Below this score → rejected

# ── Thermal Assembly Production (batch source) ───────────────────
THERMAL_DEFAULTS = {
    "batch_size": 20,                     # Assemblies per batch
    "batch_interval_sec": 30,             # Time between batches (sim)
    "thermal_conductivity_mean": 200.0,   # W/(m�K)
    "thermal_conductivity_std": 8.0,
    "contact_pressure_kpa_mean": 150.0,   # kPa
    "contact_pressure_kpa_std": 10.0,
    "flow_rate_lpm_mean": 5.0,            # Coolant flow (L/min)
    "flow_rate_lpm_std": 0.3,
    "defect_rate": 0.05,                  # 5% out of spec
}

THERMAL_THRESHOLDS = {
    "thermal_conductivity_min": 170.0,
    "contact_pressure_kpa_min": 120.0,
    "flow_rate_lpm_min": 4.0,
}

# ── Module Assembly ──────────────────────────────────────────────
MODULE_DEFAULTS = {
    "cells_per_module": 8,  # Cells wired in series per module
}

# ── WIP Buffer Degradation ───────────────────────────────────────
# Cells sitting in the buffer degrade over time
BUFFER_DEGRADATION = {
    "ir_increase_per_hour": 0.002,    # IR multiplier per hour in buffer
    "ocv_drop_per_hour": 0.0001,      # OCV fractional drop per hour
    "max_buffer_hours": 72,           # Auto-discard after this long
}
