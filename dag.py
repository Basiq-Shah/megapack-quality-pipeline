"""
Airflow DAG — Megapack Module Assembly Pipeline.

Schedules the assembly proc to run every 30 minutes (configurable).
In production, this would replace the --loop flag on assembly_proc.py
with a managed, observable, retryable workflow.

DAG structure:
    check_cell_inventory → check_thermal_inventory → run_assembly → log_metrics

This file is a standalone DAG definition — it doesn't require the
rest of the project to be installed in Airflow's environment. In a
real deployment, the task callables would use BashOperator or
PythonOperator pointing to the project scripts.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator

default_args = {
    "owner": "megapack-data-eng",
    "depends_on_past": False,
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


def check_cell_inventory(**context):
    """Verify that enough graded cells exist to justify an assembly run."""
    from db import get_connection, get_available_cells
    from config import MODULE_DEFAULTS

    with get_connection() as conn:
        cells = get_available_cells(conn)

    available = len(cells)
    needed = MODULE_DEFAULTS["cells_per_module"]
    context["ti"].xcom_push(key="cells_available", value=available)

    if available < needed:
        print(f"Only {available} cells available, need {needed}. Skipping assembly.")
        return "skip_assembly"
    return "check_thermal_inventory"


def check_thermal_inventory(**context):
    """Verify thermal assemblies are available."""
    from db import get_connection, get_available_thermals

    with get_connection() as conn:
        thermals = get_available_thermals(conn)

    available = len(thermals)
    context["ti"].xcom_push(key="thermals_available", value=available)

    if available < 1:
        print(f"No thermal assemblies available. Skipping assembly.")
        return "skip_assembly"
    return "run_assembly"


def run_assembly_task(**context):
    """Execute the assembly proc."""
    from assembly_proc import run_assembly

    result = run_assembly(verbose=True)
    context["ti"].xcom_push(key="assembly_result", value=result)


def log_metrics(**context):
    """Log production metrics for monitoring dashboards."""
    result = context["ti"].xcom_pull(
        task_ids="run_assembly", key="assembly_result"
    )
    if result:
        print(f"Assembly Run #{result['run_id']}:")
        print(f"  Modules assembled: {result['modules_assembled']}")
        print(f"  Avg efficiency:    {result['avg_efficiency']:.3f}")
        print(f"  Cells discarded:   {result['cells_discarded']}")
        print(f"  Bottleneck:        {result['bottleneck']}")


with DAG(
    dag_id="megapack_module_assembly",
    default_args=default_args,
    description="Assembles battery modules from graded cells and thermal assemblies",
    schedule_interval=timedelta(minutes=30),
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["megapack", "manufacturing", "quality"],
) as dag:

    check_cells = BranchPythonOperator(
        task_id="check_cell_inventory",
        python_callable=check_cell_inventory,
    )

    check_thermals = BranchPythonOperator(
        task_id="check_thermal_inventory",
        python_callable=check_thermal_inventory,
    )

    assemble = PythonOperator(
        task_id="run_assembly",
        python_callable=run_assembly_task,
    )

    log = PythonOperator(
        task_id="log_metrics",
        python_callable=log_metrics,
        trigger_rule="none_failed_min_one_success",
    )

    skip = EmptyOperator(
        task_id="skip_assembly",
    )

    # DAG structure
    check_cells >> [check_thermals, skip]
    check_thermals >> [assemble, skip]
    assemble >> log
