"""
plugins/hooks/castor_postgres_hook.py
─────────────────────────────────────────────────────────────
Hook personalizado que extiende PostgresHook con operaciones
específicas del pipeline de Castor:

  • bulk_copy_from_file → COPY FROM (eficiente, sin cargar a memoria)
  • upsert_from_staging → MERGE atómico idempotente
  • register_run_start / register_run_end → auditoría
  • update_watermark → late-arriving data

Se usa streaming y server-side cursors: en ningún momento se
materializa el dataset completo en memoria del worker de Airflow.
"""

from __future__ import annotations

import json
import logging
from contextlib import contextmanager
from datetime import datetime
from typing import Iterator, Optional
from uuid import UUID

from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg2 import sql
from psycopg2.extras import execute_values

log = logging.getLogger(__name__)

class CastorPostgresHook(PostgresHook):
    """Hook extendido para el DWH de Castor."""

    # ─────────────────────────────────────────────────────────
    # Bulk load eficiente (COPY FROM)
    # ─────────────────────────────────────────────────────────
    def bulk_copy_from_file(
        self,
        file_path: str,
        target_table: str,
        columns: list[str],
        delimiter: str = ",",
        has_header: bool = True,
    ) -> int:
        """
        Carga un archivo CSV a una tabla usando COPY FROM.

        Procesa el archivo en streaming del lado del servidor
        Postgres: nunca se lee completo a memoria del worker.

        Returns:
            Número de filas cargadas.
        """
        columns_sql = sql.SQL(", ").join(map(sql.Identifier, columns))
        copy_sql = sql.SQL(
            "COPY {table} ({cols}) FROM STDIN WITH (FORMAT CSV, DELIMITER %s, HEADER %s, NULL '')"
        ).format(
            table=sql.SQL(target_table), # ya viene cualificado "schema.tabla"
            cols=columns_sql,
        )

        with self.get_conn() as conn, conn.cursor() as cur, open(file_path, "r", encoding="utf-8") as fh:
            cur.copy_expert(
                sql=cur.mogrify(copy_sql, (delimiter, has_header)).decode("utf-8"),
                file=fh,
            )
            rows = cur.rowcount
            conn.commit()

        log.info("COPY cargó %d filas en %s desde %s", rows, target_table, file_path)
        return rows

    # ─────────────────────────────────────────────────────────
    # UPSERT atómico desde tabla de staging
    # ─────────────────────────────────────────────────────────
    def upsert_from_staging(
        self,
        staging_table: str,
        target_table: str,
        columns: list[str],
        primary_keys: list[str],
        watermark_column: str = "_updated_at",
    ) -> dict[str, int]:
        """
        Ejecuta INSERT ... ON CONFLICT DO UPDATE desde staging
        hacia tabla destino de forma atómica e idempotente.

        Usa watermark para no sobreescribir registros más nuevos
        con datos antiguos (protección contra reprocesos
        desordenados).

        Returns:
            dict con rows_inserted y rows_updated.
        """
        cols_csv = ", ".join(f'"{c}"' for c in columns)
        pk_csv = ", ".join(f'"{c}"' for c in primary_keys)
        update_set = ", ".join(
            f'"{c}" = EXCLUDED."{c}"'
            for c in columns
            if c not in primary_keys
        )

        merge_sql = f"""
        WITH upsert AS (
            INSERT INTO {target_table} ({cols_csv})
            SELECT {cols_csv} FROM {staging_table}
            ON CONFLICT ({pk_csv}) DO UPDATE
                SET {update_set}
                WHERE {target_table}.{watermark_column} < EXCLUDED.{watermark_column}
            RETURNING xmax
        )
        SELECT
            SUM(CASE WHEN xmax = 0 THEN 1 ELSE 0 END) AS inserted,
            SUM(CASE WHEN xmax <> 0 THEN 1 ELSE 0 END) AS updated
        FROM upsert;
        """

        with self.get_conn() as conn, conn.cursor() as cur:
            cur.execute(merge_sql)
            result = cur.fetchone() or (0, 0)
            conn.commit()

        inserted = int(result[0] or 0)
        updated = int(result[1] or 0)

        log.info(
            "UPSERT %s → %s : %d insertados, %d actualizados",
            staging_table, target_table, inserted, updated,
        )
        return {"rows_inserted": inserted, "rows_updated": updated}

    # ─────────────────────────────────────────────────────────
    # Auditoría: registrar inicio/fin de ejecución
    # ─────────────────────────────────────────────────────────
    def register_run_start(
        self,
        batch_id: UUID,
        dag_id: str,
        task_id: str,
        logical_date: str,
        source_layer: Optional[str] = None,
        target_layer: Optional[str] = None,
        source_file: Optional[str] = None,
    ) -> None:
        """Inserta fila inicial en meta.pipeline_runs con status='running'."""
        self.run(
            """
            INSERT INTO meta.pipeline_runs
                (batch_id, dag_id, task_id, logical_date,
                 source_layer, target_layer, source_file,
                 started_at, status)
            VALUES (%s, %s, %s, %s, %s, %s, %s, now(), 'running')
            ON CONFLICT (batch_id) DO UPDATE SET
                started_at = now(),
                status = 'running',
                error_message = NULL
            """,
            parameters=(
                str(batch_id), dag_id, task_id, logical_date,
                source_layer, target_layer, source_file,
            ),
        )

    def register_run_end(
        self,
        batch_id: UUID,
        status: str,
        rows_read: int = 0,
        rows_inserted: int = 0,
        rows_updated: int = 0,
        rows_rejected: int = 0,
        dq_metrics: Optional[dict] = None,
        error_message: Optional[str] = None,
    ) -> None:
        """Actualiza la fila de auditoría con el resultado final."""
        self.run(
            """
            UPDATE meta.pipeline_runs
               SET ended_at = now(),
                   duration_seconds = EXTRACT(EPOCH FROM (now() - started_at)),
                   rows_read = %s,
                   rows_inserted = %s,
                   rows_updated = %s,
                   rows_rejected = %s,
                   dq_metrics = %s::jsonb,
                   status = %s,
                   error_message = %s
             WHERE batch_id = %s
            """,
            parameters=(
                rows_read, rows_inserted, rows_updated, rows_rejected,
                json.dumps(dq_metrics) if dq_metrics else None,
                status, error_message, str(batch_id),
            ),
        )

    # ─────────────────────────────────────────────────────────
    # Watermark management
    # ─────────────────────────────────────────────────────────
    def update_watermark(self, table_name: str, event_date: str) -> None:
        """Actualiza el watermark solo si la nueva fecha es mayor."""
        self.run(
            """
            INSERT INTO meta.load_watermarks (table_name, last_event_date, last_loaded_at)
            VALUES (%s, %s::date, now())
            ON CONFLICT (table_name) DO UPDATE SET
                last_event_date = GREATEST(meta.load_watermarks.last_event_date, EXCLUDED.last_event_date),
                last_loaded_at = now()
            """,
            parameters=(table_name, event_date),
        )

    # ─────────────────────────────────────────────────────────
    # Utilidad: truncate idempotente de partición por ds
    # ─────────────────────────────────────────────────────────
    def delete_partition_slice(self, table: str, event_date: str) -> int:
        """
        Borra las filas de una fecha específica antes de recargar.
        Alternativa al swap atómico para tablas donde no vale la
        pena el overhead de DETACH/ATTACH.
        """
        with self.get_conn() as conn, conn.cursor() as cur:
            cur.execute(
                sql.SQL("DELETE FROM {} WHERE event_date = %s").format(sql.SQL(table)),
                (event_date,),
            )
            deleted = cur.rowcount
            conn.commit()
        log.info("Borradas %d filas en %s para event_date=%s", deleted, table, event_date)
        return deleted
