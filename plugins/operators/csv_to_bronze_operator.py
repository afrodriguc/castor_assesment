"""
plugins/operators/csv_to_bronze_operator.py
─────────────────────────────────────────────────────────────
Operator que extrae un CSV (simulando S3/Blob), valida su
esquema contra el registry, y lo carga a la capa Bronze de
Postgres en chunks.

Anti-patterns evitados explícitamente:
   NO usa SELECT *
   NO hace pandas.read_csv() del archivo completo
   NO acumula todo el DataFrame en memoria del worker

Patterns aplicados:
   Lectura en chunks con iterator
   COPY FROM via hook custom
   Idempotencia: borra la partición del día antes de insertar
   Audit logging en meta.pipeline_runs
   Schema evolution: columnas nuevas van a _extra_columns
"""

from __future__ import annotations

import csv
import hashlib
import json
import logging
import tempfile
from pathlib import Path
from typing import Any
from uuid import uuid4

from airflow.exceptions import AirflowException
from airflow.models import BaseOperator
from airflow.utils.context import Context

from plugins.hooks.castor_postgres_hook import CastorPostgresHook
from plugins.utils.schema_registry import diff_schema, load_schema

log = logging.getLogger(__name__)

class CsvToBronzeOperator(BaseOperator):
    """
    Extrae un CSV, valida su esquema y lo carga a bronze.telemetry_raw.

    :param source_path: ruta del archivo CSV (o template con {{ ds }})
    :param target_table: tabla destino totalmente cualificada
    :param schema_path: ruta al YAML del schema registry
    :param postgres_conn_id: conexión de Airflow a Postgres
    :param chunk_size: filas por chunk para el streaming read
    """

    template_fields = ("source_path", "logical_date")
    ui_color = "#cd7f32" # bronze

    def __init__(
        self,
        *,
        source_path: str,
        target_table: str = "bronze.telemetry_raw",
        schema_path: str,
        postgres_conn_id: str = "castor_dwh_postgres",
        chunk_size: int = 50_000,
        logical_date: str = "{{ ds }}",
        **kwargs,
    ):
        super().__init__(**kwargs)
        self.source_path = source_path
        self.target_table = target_table
        self.schema_path = schema_path
        self.postgres_conn_id = postgres_conn_id
        self.chunk_size = chunk_size
        self.logical_date = logical_date

    # ─────────────────────────────────────────────────────────
    def execute(self, context: Context) -> dict[str, Any]:
        batch_id = uuid4()
        hook = CastorPostgresHook(postgres_conn_id=self.postgres_conn_id)

        # 1. Registrar inicio en auditoría
        hook.register_run_start(
            batch_id=batch_id,
            dag_id=context["dag"].dag_id,
            task_id=context["task"].task_id,
            logical_date=self.logical_date,
            target_layer="bronze",
            source_file=self.source_path,
        )

        try:
            # 2. Validar que el archivo exista
            source = Path(self.source_path)
            if not source.exists():
                raise AirflowException(f"Archivo fuente no encontrado: {source}")

            # 3. Cargar schema registry y comparar contra header
            schema = load_schema(self.schema_path)
            with source.open("r", encoding=schema.encoding) as fh:
                reader = csv.reader(fh, delimiter=schema.delimiter)
                actual_header = next(reader)

            diff = diff_schema(actual_header, schema)
            if diff.is_breaking:
                raise AirflowException(
                    f"Breaking schema change. Faltan columnas requeridas: {diff.missing_required}"
                )
            if diff.new_columns:
                log.warning(
                    "Schema evolution detectada. Nuevas columnas van a _extra_columns: %s",
                    diff.new_columns,
                )

            # 4. Idempotencia: limpiar partición del día antes de cargar
            rows_deleted = hook.delete_partition_slice(self.target_table, self.logical_date)
            log.info("Idempotencia: %d filas preexistentes eliminadas del día %s",
                     rows_deleted, self.logical_date)

            # 5. Stream del CSV → transformación → archivo intermedio → COPY
            rows_read, staged_file = self._stream_transform_to_tempfile(
                source=source,
                schema=schema,
                diff=diff,
                batch_id=batch_id,
            )

            # 6. COPY FROM al target
            columns_to_load = [
                "device_id", "event_ts", "event_date", "metric_name",
                "metric_value", "payload", "_extra_columns",
                "_source_file", "_batch_id", "_row_hash",
            ]
            rows_loaded = hook.bulk_copy_from_file(
                file_path=staged_file,
                target_table=self.target_table,
                columns=columns_to_load,
                has_header=False,
            )

            # 7. Actualizar watermark
            hook.update_watermark("bronze.telemetry_raw", self.logical_date)

            # 8. Cerrar auditoría
            hook.register_run_end(
                batch_id=batch_id,
                status="success",
                rows_read=rows_read,
                rows_inserted=rows_loaded,
                dq_metrics={
                    "schema_diff": {
                        "new_columns": diff.new_columns,
                        "known_columns": diff.known_columns,
                    },
                    "rows_deleted_before_load": rows_deleted,
                },
            )

            # 9. Métricas via XCom (para la tarea de DQ siguiente)
            result = {
                "batch_id": str(batch_id),
                "rows_read": rows_read,
                "rows_loaded": rows_loaded,
                "logical_date": self.logical_date,
            }
            log.info("CsvToBronze completado: %s", result)
            return result

        except Exception as exc:
            hook.register_run_end(
                batch_id=batch_id,
                status="failed",
                error_message=str(exc),
            )
            raise

    # ─────────────────────────────────────────────────────────
    def _stream_transform_to_tempfile(
        self, source: Path, schema, diff, batch_id
    ) -> tuple[int, str]:
        """
        Lee el CSV en streaming, transforma cada fila y la escribe
        a un archivo temporal listo para COPY FROM.

        Importante: NUNCA acumula el dataset completo en memoria.
        Procesa fila por fila y escribe incrementalmente.
        """
        rows_read = 0
        tmp = tempfile.NamedTemporaryFile(
            mode="w", delete=False, suffix=".csv", encoding="utf-8"
        )
        writer = csv.writer(tmp, quoting=csv.QUOTE_MINIMAL)

        with source.open("r", encoding=schema.encoding) as fh:
            reader = csv.DictReader(fh, delimiter=schema.delimiter)

            for row in reader:
                rows_read += 1

                # Separar columnas conocidas de las nuevas
                known = {k: row.get(k) for k in diff.known_columns}
                extras = {k: row.get(k) for k in diff.new_columns} if diff.new_columns else None

                # event_date derivado de event_ts (asumimos ISO format)
                event_ts_val = known.get("event_ts") or ""
                event_date = event_ts_val[:10] if len(event_ts_val) >= 10 else None

                # Payload crudo como JSON si existe en el schema
                payload_val = known.get("payload")
                if payload_val:
                    try:
                        json.loads(payload_val) # validar
                    except (json.JSONDecodeError, TypeError):
                        payload_val = None

                # Hash del registro para deduplicación posterior
                row_hash = hashlib.md5(
                    "|".join(str(known.get(c, "")) for c in sorted(known)).encode()
                ).hexdigest()

                writer.writerow([
                    known.get("device_id") or "",
                    event_ts_val,
                    event_date or "",
                    known.get("metric_name") or "",
                    known.get("metric_value") or "",
                    payload_val or "",
                    json.dumps(extras) if extras else "",
                    str(source.name),
                    str(batch_id),
                    row_hash,
                ])

                if rows_read % self.chunk_size == 0:
                    tmp.flush()
                    log.info("Procesadas %d filas (streaming)…", rows_read)

        tmp.close()
        log.info("Streaming completado. Total filas leídas: %d", rows_read)
        return rows_read, tmp.name
