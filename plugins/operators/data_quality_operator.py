"""
plugins/operators/data_quality_operator.py
─────────────────────────────────────────────────────────────
Gate de Data Quality que se ejecuta entre Bronze y Silver.

Reglas implementadas:
  1. % de nulos en claves críticas (PK, event_date) ≤ 5%
  2. Registros huérfanos contra dim_device → quarantine
  3. Si se supera cualquier umbral → falla el DAG explícitamente

Todos los rechazos se desvían a quarantine.telemetry_rejected
con el motivo exacto del rechazo (nunca se descartan).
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

class DataQualityOperator(BaseOperator):
    """
    Valida los datos cargados en Bronze antes de promoverlos a Silver.

    :param source_table: tabla bronze a validar
    :param batch_id_xcom_task: task_id del que extrae batch_id via XCom
    :param critical_columns: columnas cuyo null% se evalúa
    :param null_threshold_pct: % máximo de nulos tolerado
    :param fk_check: dict con {columna: tabla_referencia}
    """

    template_fields = ("logical_date",)
    ui_color = "#ff6b6b"

    def __init__(
        self,
        *,
        source_table: str,
        batch_id_xcom_task: str,
        critical_columns: list[str],
        null_threshold_pct: float = 5.0,
        fk_check: dict[str, str] | None = None,
        postgres_conn_id: str = "castor_dwh_postgres",
        logical_date: str = "{{ ds }}",
        **kwargs,
    ):
        super().__init__(**kwargs)
        self.source_table = source_table
        self.batch_id_xcom_task = batch_id_xcom_task
        self.critical_columns = critical_columns
        self.null_threshold_pct = null_threshold_pct
        self.fk_check = fk_check or {}
        self.postgres_conn_id = postgres_conn_id
        self.logical_date = logical_date

    # ─────────────────────────────────────────────────────────
    def execute(self, context: Context) -> dict[str, Any]:
        hook = CastorPostgresHook(postgres_conn_id=self.postgres_conn_id)

        # Recuperar batch_id de la tarea anterior via XCom
        xcom_value = context["ti"].xcom_pull(task_ids=self.batch_id_xcom_task)
        if not xcom_value or "batch_id" not in xcom_value:
            raise AirflowException(
                f"No se recibió batch_id vía XCom desde {self.batch_id_xcom_task}"
            )
        batch_id = UUID(xcom_value["batch_id"])

        log.info("DQ · validando batch_id=%s en %s", batch_id, self.source_table)

        # ═══════════════════════════════════════════════════════
        # Regla 1: % de nulos en columnas críticas
        # ═══════════════════════════════════════════════════════
        null_metrics = self._check_null_ratios(hook, batch_id)

        violations = [
            (col, pct) for col, pct in null_metrics.items()
            if pct > self.null_threshold_pct
        ]

        if violations:
            error = (
                f"DQ FAIL · umbral de nulos ({self.null_threshold_pct}%) superado en: "
                + ", ".join(f"{c}={p:.2f}%" for c, p in violations)
            )
            log.error(error)
            raise AirflowException(error)

        # ═══════════════════════════════════════════════════════
        # Regla 2: huérfanos contra dimensiones (FK check)
        # ═══════════════════════════════════════════════════════
        orphans_moved = 0
        for fk_col, ref_table in self.fk_check.items():
            orphans_moved += self._move_orphans_to_quarantine(
                hook=hook,
                batch_id=batch_id,
                fk_column=fk_col,
                reference_table=ref_table,
            )

        # ═══════════════════════════════════════════════════════
        # Métricas finales
        # ═══════════════════════════════════════════════════════
        metrics = {
            "null_ratios_pct": null_metrics,
            "threshold_pct": self.null_threshold_pct,
            "orphans_quarantined": orphans_moved,
            "status": "passed",
        }
        log.info("DQ · OK · métricas=%s", metrics)

        context["ti"].xcom_push(key="dq_metrics", value=metrics)
        return metrics

    # ─────────────────────────────────────────────────────────
    def _check_null_ratios(
        self, hook: CastorPostgresHook, batch_id: UUID
    ) -> dict[str, float]:
        """Devuelve el % de nulos por columna crítica para este batch."""
        cols_sql = ",\n ".join(
            f"ROUND(100.0 * COUNT(*) FILTER (WHERE {c} IS NULL OR {c} = '') "
            f"/ NULLIF(COUNT(*), 0), 4) AS {c}_null_pct"
            for c in self.critical_columns
        )

        query = f"""
            SELECT {cols_sql}
            FROM {self.source_table}
            WHERE _batch_id = %s
        """
        row = hook.get_first(query, parameters=(str(batch_id),))
        if not row:
            return {c: 0.0 for c in self.critical_columns}

        return {
            col: float(row[i] or 0.0)
            for i, col in enumerate(self.critical_columns)
        }

    # ─────────────────────────────────────────────────────────
    def _move_orphans_to_quarantine(
        self,
        hook: CastorPostgresHook,
        batch_id: UUID,
        fk_column: str,
        reference_table: str,
    ) -> int:
        """
        Mueve registros huérfanos a quarantine con motivo explícito.
        Devuelve la cantidad movida.
        """
        ref_schema_table, ref_col = reference_table.rsplit(".", 1)

        move_sql = f"""
        WITH orphans AS (
            DELETE FROM {self.source_table} b
            WHERE b._batch_id = %s
              AND b.{fk_column} IS NOT NULL
              AND NOT EXISTS (
                  SELECT 1 FROM {ref_schema_table} r
                  WHERE r.{ref_col} = b.{fk_column}
              )
            RETURNING b.*
        )
        INSERT INTO quarantine.telemetry_rejected
            (device_id, event_ts, event_date, metric_name, metric_value,
             payload, _rejection_reason, _batch_id, _source_file)
        SELECT
            device_id, event_ts, event_date, metric_name, metric_value,
            payload,
            'orphan_fk:{fk_column}',
            _batch_id,
            _source_file
        FROM orphans
        RETURNING 1;
        """

        with hook.get_conn() as conn, conn.cursor() as cur:
            cur.execute(move_sql, (str(batch_id),))
            moved = cur.rowcount
            conn.commit()

        if moved:
            log.warning(
                "DQ · %d huérfanos movidos a quarantine por FK %s → %s",
                moved, fk_column, reference_table,
            )
        return moved
