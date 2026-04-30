"""
Streamlit Dashboard — Megapack Quality Pipeline.

Provides two modes:
1. Control Panel: Configure simulation parameters and run producers
2. Analytics: Real-time dashboard showing production metrics

Run with: streamlit run app.py
"""

import streamlit as st
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import subprocess
import signal
import time
from datetime import datetime
from sqlalchemy import create_engine
from config import DB_CONFIG

st.set_page_config(
    page_title="Megapack Quality Pipeline",
    page_icon="🔋",
    layout="wide",
)

# ── Session state for process management ─────────────────────────
if "processes" not in st.session_state:
    st.session_state.processes = {}


def kill_process(name: str):
    """Kill a running subprocess by name."""
    proc = st.session_state.processes.get(name)
    if proc and proc.poll() is None:
        proc.send_signal(signal.SIGINT)
        proc.wait(timeout=5)
        del st.session_state.processes[name]


# ── Sidebar: Simulation Controls ─────────────────────────────────
st.sidebar.title("🔋 Pipeline Controls")

st.sidebar.header("Cell Production")
cell_interval = st.sidebar.slider(
    "Production interval (sec)", 0.1, 5.0, 0.5, 0.1,
    help="Time between cell events",
)
cell_defect_rate = st.sidebar.slider(
    "Defect rate", 0.01, 0.30, 0.08, 0.01,
    help="Fraction of cells that are out of spec",
)
cell_capacity_std = st.sidebar.slider(
    "Capacity std dev (Ah)", 0.5, 10.0, 3.0, 0.5,
    help="Variation in cell capacity",
)
cell_ir_std = st.sidebar.slider(
    "IR std dev (mΩ)", 0.01, 0.20, 0.05, 0.01,
    help="Variation in internal resistance",
)

st.sidebar.header("Thermal Assembly")
thermal_batch_size = st.sidebar.slider(
    "Batch size", 5, 50, 20, 5,
    help="Assemblies per batch",
)
thermal_interval = st.sidebar.slider(
    "Batch interval (sec)", 10, 120, 30, 5,
    help="Time between batches",
)
thermal_defect_rate = st.sidebar.slider(
    "Defect rate", 0.01, 0.20, 0.05, 0.01,
)

st.sidebar.header("Module Assembly")
cells_per_module = st.sidebar.slider(
    "Cells per module", 4, 16, 8, 1,
)
assembly_interval = st.sidebar.slider(
    "Assembly run interval (sec)", 15, 120, 60, 5,
    help="How often the assembly proc runs",
)

st.sidebar.header("Buffer Degradation")
ir_degrade_rate = st.sidebar.slider(
    "IR increase per hour", 0.001, 0.01, 0.002, 0.001,
    format="%.3f",
)
max_buffer_hours = st.sidebar.slider(
    "Max buffer time (hours)", 12, 168, 72, 12,
)

st.sidebar.markdown("---")

# ── Process control buttons ──────────────────────────────────────
col1, col2 = st.sidebar.columns(2)

with col1:
    if st.button("▶ Start All", use_container_width=True):
        # Start cell producer
        st.session_state.processes["cell_producer"] = subprocess.Popen(
            ["python3", "cell_producer.py", "--interval", str(cell_interval)],
            stdout=subprocess.DEVNULL,
        )
        # Start cell consumer
        st.session_state.processes["cell_consumer"] = subprocess.Popen(
            ["python3", "cell_consumer.py"],
            stdout=subprocess.DEVNULL,
        )
        # Start thermal producer
        st.session_state.processes["thermal_producer"] = subprocess.Popen(
            ["python3", "thermal_assembly_producer.py",
             "--interval", str(thermal_interval)],
            stdout=subprocess.DEVNULL,
        )
        # Start assembly proc
        st.session_state.processes["assembly_proc"] = subprocess.Popen(
            ["python3", "assembly_proc.py", "--loop",
             "--interval", str(assembly_interval)],
            stdout=subprocess.DEVNULL,
        )
        st.sidebar.success("All processes started!")

with col2:
    if st.button("⏹ Stop All", use_container_width=True):
        for name in list(st.session_state.processes.keys()):
            kill_process(name)
        st.sidebar.info("All processes stopped.")


# ── SQLAlchemy engine (built once from DB_CONFIG) ─────────────────
_db = DB_CONFIG
_engine = create_engine(
    f"postgresql+psycopg2://{_db['user']}:{_db['password']}"
    f"@{_db['host']}:{_db['port']}/{_db['dbname']}"
)


# ── Helper: query database ───────────────────────────────────────
@st.cache_data(ttl=5)
def load_data():
    """Load current state from all tables."""
    data = {}
    tables = ["cells_incoming", "cells_rejected", "thermal_assemblies",
              "wip_buffer", "modules_produced", "production_runs"]
    try:
        with _engine.connect() as conn:
            for table in tables:
                data[table] = pd.read_sql(f"SELECT * FROM {table}", conn)
    except Exception as e:
        st.error(f"Database connection failed: {e}")
        for table in tables:
            data[table] = pd.DataFrame()
    return data


# ── Main Dashboard ───────────────────────────────────────────────
st.title("🔋 Megapack Quality Pipeline Dashboard")

data = load_data()

# ── KPI Row ──────────────────────────────────────────────────────
k1, k2, k3, k4, k5, k6 = st.columns(6)

cells_passed = len(data["cells_incoming"])
cells_rejected = len(data["cells_rejected"])
total_cells = cells_passed + cells_rejected
reject_rate = cells_rejected / total_cells if total_cells > 0 else 0

k1.metric("Cells Produced", total_cells)
k2.metric("Cells Passed", cells_passed)
k3.metric("Reject Rate", f"{reject_rate:.1%}")
k4.metric("Thermals Produced", len(data["thermal_assemblies"]))
k5.metric("Modules Assembled", len(data["modules_produced"]))
k6.metric("WIP Buffer", len(data["wip_buffer"]))

st.markdown("---")

# ── Charts ───────────────────────────────────────────────────────
tab1, tab2, tab3, tab4 = st.tabs([
    "Cell Quality", "Module Efficiency", "Production Runs", "Buffer Status"
])

with tab1:
    col1, col2 = st.columns(2)
    with col1:
        if not data["cells_incoming"].empty:
            fig = px.histogram(
                data["cells_incoming"], x="quality_score", nbins=30,
                title="Cell Quality Score Distribution",
                labels={"quality_score": "Quality Score"},
                color_discrete_sequence=["#2ecc71"],
            )
            fig.add_vline(x=0.70, line_dash="dash", line_color="red",
                          annotation_text="Min threshold")
            st.plotly_chart(fig, use_container_width=True)

    with col2:
        if not data["cells_incoming"].empty and "created_at" in data["cells_incoming"].columns:
            df = data["cells_incoming"].copy()
            df["created_at"] = pd.to_datetime(df["created_at"])
            df = df.set_index("created_at").sort_index()
            # Rolling average quality score
            df["rolling_quality"] = df["quality_score"].rolling("30s").mean()
            fig = px.line(
                df.reset_index(), x="created_at", y="rolling_quality",
                title="Rolling Average Cell Quality (30s window)",
                labels={"rolling_quality": "Avg Quality Score", "created_at": "Time"},
            )
            st.plotly_chart(fig, use_container_width=True)

    # Rejection reasons
    if not data["cells_rejected"].empty:
        st.subheader("Top Rejection Reasons")
        reasons = data["cells_rejected"]["rejection_reason"].value_counts().head(10)
        st.bar_chart(reasons)

with tab2:
    if not data["modules_produced"].empty:
        col1, col2 = st.columns(2)
        with col1:
            fig = px.histogram(
                data["modules_produced"], x="module_efficiency", nbins=20,
                title="Module Efficiency Distribution",
                color_discrete_sequence=["#3498db"],
            )
            st.plotly_chart(fig, use_container_width=True)

        with col2:
            fig = px.scatter(
                data["modules_produced"],
                x="module_capacity_ah", y="module_ir_mohm",
                color="module_efficiency",
                title="Capacity vs IR (colored by efficiency)",
                labels={
                    "module_capacity_ah": "Module Capacity (Ah)",
                    "module_ir_mohm": "Module IR (mΩ)",
                },
                color_continuous_scale="RdYlGn",
            )
            st.plotly_chart(fig, use_container_width=True)

        # Buffer cell usage per module
        st.subheader("Buffer Cell Usage per Module")
        fig = px.histogram(
            data["modules_produced"], x="cells_from_buffer",
            title="How many cells per module came from the WIP buffer",
            color_discrete_sequence=["#e67e22"],
        )
        st.plotly_chart(fig, use_container_width=True)

with tab3:
    if not data["production_runs"].empty:
        runs = data["production_runs"].sort_values("run_id")
        col1, col2 = st.columns(2)
        with col1:
            fig = px.bar(
                runs, x="run_id", y="modules_assembled",
                title="Modules Assembled per Run",
                color="bottleneck",
                labels={"run_id": "Run #", "modules_assembled": "Modules"},
            )
            st.plotly_chart(fig, use_container_width=True)

        with col2:
            fig = px.line(
                runs, x="run_id", y="avg_module_efficiency",
                title="Average Module Efficiency per Run",
                labels={"run_id": "Run #", "avg_module_efficiency": "Avg Efficiency"},
                markers=True,
            )
            st.plotly_chart(fig, use_container_width=True)

        # Bottleneck frequency
        st.subheader("Bottleneck Analysis")
        bottleneck_counts = runs["bottleneck"].value_counts()
        fig = px.pie(
            values=bottleneck_counts.values,
            names=bottleneck_counts.index,
            title="What limited production more often?",
        )
        st.plotly_chart(fig, use_container_width=True)

with tab4:
    if not data["wip_buffer"].empty:
        buf = data["wip_buffer"].copy()
        buf["buffered_at"] = pd.to_datetime(buf["buffered_at"])
        buf["hours_in_buffer"] = (
            (pd.Timestamp.now(tz="UTC") - buf["buffered_at"]).dt.total_seconds() / 3600
        ).round(2)

        st.subheader(f"Current WIP Buffer: {len(buf)} cells")
        st.dataframe(
            buf[["cell_id", "hours_in_buffer", "original_quality_score",
                 "original_capacity_ah", "original_ir_mohm"]],
            use_container_width=True,
        )

        fig = px.histogram(
            buf, x="hours_in_buffer", nbins=20,
            title="Distribution of Time in Buffer",
            labels={"hours_in_buffer": "Hours in Buffer"},
            color_discrete_sequence=["#e74c3c"],
        )
        fig.add_vline(x=max_buffer_hours, line_dash="dash", line_color="red",
                      annotation_text="Auto-discard threshold")
        st.plotly_chart(fig, use_container_width=True)
    else:
        st.info("WIP buffer is empty.")

# ── Auto-refresh ─────────────────────────────────────────────────
st.markdown("---")
auto_refresh = st.checkbox("Auto-refresh every 5 seconds", value=False)
if auto_refresh:
    time.sleep(5)
    st.rerun()
