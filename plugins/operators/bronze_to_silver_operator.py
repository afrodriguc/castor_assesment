"""
plugins/operators/bronze_to_silver_operator.py
─────────────────────────────────────────────────────────────
Promueve datos de Bronze a Silver aplicando tipado estricto y
UPSERT atómico por clave primaria.

El proceso es 100% idempotente: re-ejecutar para la misma
logical_date produce el mismo estado final.
"""

from __future__ import annotations

import logging
from typing import Any
from uuid import UUID

from airflow.exceptions import AirflowException
from airflow.models import BaseOperator
from airflow.utils.context import Context

from plugins.hooks.castor_postgres_hook import CastorPostgresHook

log = logging.getLogger(__name__)

class BronzeToSilverOperator(BaseOperator):
    """
    Promueve registros validados de bronze.telemetry_raw
    hacia silver.telemetry usando INSERT ... ON CONFLICT.
    """

    template_fields = ("logical_date",)
    ui_color = "#c0c0c0" # silver

    def __init__(
        self,
        *,
        batch_id_xcom_task: str,
        postgres_conn_id: str = "castor_dwh_postgres",
        logical_date: str = "{{ ds }}",
        **kwargs,
    ):
        super().__init__(**kwargs)
        self.batch_id_xcom_task = batch_id_xcom_task
        self.postgres_conn_id = postgres_conn_id
        self.logical_date = logical_date

    # ─────────────────────────────────────────────────────────
    def execute(self, context: Context) -> dict[str, Any]:
        hook = CastorPostgresHook(postgres_conn_id=self.postgres_conn_id)

        xcom_value = context["ti"].xcom_pull(task_ids=self.batch_id_xcom_task)
        if not xcom_value:
            raise AirflowException("No se recibió batch_id vía XCom")
        batch_id = UUID(xcom_value["batch_id"])

        # Registrar run de promoción
        run_batch_id = batch_id # reutilizamos para trazabilidad end-to-end
        hook.register_run_start(
            batch_id=run_batch_id,
            dag_id=context["dag"].dag_id,
            task_id=context["task"].task_id,
            logical_date=self.logical_date,
            source_layer="bronze",
            target_layer="silver",
        )

        try:
            # UPSERT con CAST explícito y watermark protection.
            # Nótese: SELECT con columnas explícitas (NO "SELECT *").
            merge_sql = """
            INSERT INTO silver.telemetry
                (device_id, event_ts, event_date, metric_name,
                 metric_value, payload, _batch_id, _updated_at)
            SELECT
                device_id::varchar(64),
                event_ts::timestamptz,
                event_date,
                metric_name::varchar(128),
                NULLIF(metric_value, '')::numeric(18,4),
                payload,
                _batch_id,
                now()
            FROM bronze.telemetry_raw
            WHERE _batch_id = %s
              AND device_id IS NOT NULL
              AND event_ts IS NOT NULL
              AND metric_name IS NOT NULL
            ON CONFLICT (device_id, event_ts, metric_name) DO UPDATE SET
                metric_value = EXCLUDED.metric_value,
                payload = EXCLUDED.payload,
                _batch_id = EXCLUDED._batch_id,
                _updated_at = now()
            WHERE silver.telemetry._updated_at < EXCLUDED._updated_at;
            """

            with hook.get_conn() as conn, conn.cursor() as cur:
                cur.execute(merge_sql, (str(batch_id),))
                affected = cur.rowcount
                conn.commit()

            log.info("Bronze→Silver UPSERT: %d filas afectadas", affected)

            hook.register_run_end(
                batch_id=run_batch_id,
                status="success",
                rows_inserted=affected,
            )
            hook.update_watermark("silver.telemetry", self.logical_date)

            return {"rows_affected": affected, "batch_id": str(batch_id)}

        except Exception as exc:
            hook.register_run_end(
                batch_id=run_batch_id,
                status="failed",
                error_message=str(exc),
            )
            raise
