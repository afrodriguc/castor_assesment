"""
dags/telemetry_ingestion_dag.py
─────────────────────────────────────────────────────────────
DAG principal del pipeline de telemetría para Castor DWH.

Flujo:
    detect → csv_to_bronze → dq_gate → bronze_to_silver → audit_close

Características:
  • Idempotente por logical_date (ds)
  • Soporta backfill sin duplicar
  • SLA de 6:00 AM para carga crítica de Power BI
  • Custom Hooks y Operators (plugins/)
  • Schema evolution vía registry YAML
  • DQ gate con umbral configurable
  • Auditoría end-to-end en meta.pipeline_runs
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator

from plugins.operators.bronze_to_silver_operator import BronzeToSilverOperator
from plugins.operators.csv_to_bronze_operator import CsvToBronzeOperator
from plugins.operators.data_quality_operator import DataQualityOperator

# ─────────────────────────────────────────────────────────────
# Configuración
# ─────────────────────────────────────────────────────────────
POSTGRES_CONN_ID = os.getenv("POSTGRES_CONN_ID", "castor_dwh_postgres")
DATA_SOURCE_PATH = os.getenv("DATA_SOURCE_PATH", "/opt/airflow/data/sample")
SCHEMA_REGISTRY_PATH = os.getenv("SCHEMA_REGISTRY_PATH", "/opt/airflow/config/schemas")
DQ_NULL_THRESHOLD_PCT = float(os.getenv("DQ_NULL_THRESHOLD_PCT", "5.0"))

SCHEMA_FILE = str(Path(SCHEMA_REGISTRY_PATH) / "telemetry.yml")
SOURCE_FILE_TEMPLATE = str(Path(DATA_SOURCE_PATH) / "telemetry_{{ ds }}.csv")

# ─────────────────────────────────────────────────────────────
# SLA y alertas
# ─────────────────────────────────────────────────────────────

def sla_miss_callback(dag, task_list, blocking_task_list, slas, blocking_tis):
    """
    Callback invocado por Airflow cuando se incumple un SLA.
    En producción enviaría a Slack / PagerDuty / Opsgenie.
    """
    import logging
    log = logging.getLogger(__name__)
    log.error(
        " SLA MISS · dag=%s · tasks=%s · slas=%s",
        dag.dag_id,
        [t.task_id for t in task_list],
        slas,
    )
    # TODO: integrar con canal de alertas real
    # slack_hook.send(channel="#data-alerts", text=f"SLA miss: {dag.dag_id}")

def failure_callback(context):
    """Callback a nivel de tarea cuando falla (no solo SLA)."""
    import logging
    log = logging.getLogger(__name__)
    log.error(
        " TASK FAIL · dag=%s · task=%s · ds=%s",
        context["dag"].dag_id,
        context["task_instance"].task_id,
        context["ds"],
    )

# ─────────────────────────────────────────────────────────────
# DAG definition
# ─────────────────────────────────────────────────────────────

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
    "on_failure_callback": failure_callback,
    # SLA de 4 horas por tarea. El SLA de fin de DAG (6:00 AM)
    # se define via el parámetro `sla` en la última tarea.
    "sla": timedelta(hours=4),
}

with DAG(
    dag_id="telemetry_ingestion",
    description="Ingesta incremental de telemetría · Bronze → Silver",
    default_args=default_args,
    start_date=datetime(2026, 4, 1),
    schedule="0 3 * * *", # diario a las 3:00 AM (deja margen hasta 6:00 AM)
    catchup=False,
    max_active_runs=1, # 1 run por ds → protege idempotencia
    tags=["castor", "telemetry", "bronze", "silver"],
    sla_miss_callback=sla_miss_callback,
    doc_md=__doc__,
) as dag:

    start = EmptyOperator(task_id="start")

    # ───────────────── 1. Ingesta CSV → Bronze ─────────────────
    csv_to_bronze = CsvToBronzeOperator(
        task_id="csv_to_bronze",
        source_path=SOURCE_FILE_TEMPLATE,
        target_table="bronze.telemetry_raw",
        schema_path=SCHEMA_FILE,
        postgres_conn_id=POSTGRES_CONN_ID,
        chunk_size=50_000,
    )

    # ───────────────── 2. Data Quality Gate ─────────────────
    dq_gate = DataQualityOperator(
        task_id="dq_gate",
        source_table="bronze.telemetry_raw",
        batch_id_xcom_task="csv_to_bronze",
        critical_columns=["device_id", "event_ts", "event_date"],
        null_threshold_pct=DQ_NULL_THRESHOLD_PCT,
        fk_check={"device_id": "silver.dim_device.device_id"},
        postgres_conn_id=POSTGRES_CONN_ID,
    )

    # ───────────────── 3. Bronze → Silver (UPSERT) ─────────────────
    bronze_to_silver = BronzeToSilverOperator(
        task_id="bronze_to_silver",
        batch_id_xcom_task="csv_to_bronze",
        postgres_conn_id=POSTGRES_CONN_ID,
        # SLA crítico: este task debe completarse antes de las 6:00 AM
        # (3 horas desde el schedule de las 3:00 AM).
        sla=timedelta(hours=3),
    )

    end = EmptyOperator(task_id="end")

    # ───────────────── Orquestación ─────────────────
    start >> csv_to_bronze >> dq_gate >> bronze_to_silver >> end
