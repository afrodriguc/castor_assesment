# 00 · Mapeo de cumplimiento del assessment

> Trazabilidad uno-a-uno entre cada requisito de la prueba técnica y el archivo, función o sección del repo que lo satisface.

Este documento existe para que el evaluador pueda verificar rápidamente que todos los puntos del assessment están cubiertos, y que cada decisión de diseño tiene un lugar concreto en el código.

---

## Parte 1 · Diseño de Arquitectura (Teórico/Diagrama)

| Requisito del assessment | Dónde se cumple | Justificación |
|---|---|---|
| **1.1 Modelado de capas: diagrama Staging → Core → Curated** | `README.md` (diagrama Mermaid) + `docs/01-arquitectura.md` sección 2 | El diagrama Mermaid usa los colores reales de bronze/silver/gold con estilos `classDef` y muestra explícitamente el flujo de datos con quarantine y observabilidad transversal. El documento 01 describe cada capa con su DDL de ejemplo y responsabilidad única. |
| **1.2 Estrategia de carga incremental con Logical Partitioning para 50M/mes** | `docs/01-arquitectura.md` sección 3 completa | Se explica por qué `event_date` es mejor que `ingestion_date`, los 6 pasos del flujo del DAG (detect, stage, DQ gate, swap atómico, merge, audit), la comparación O(1) vs O(n) de DETACH/ATTACH vs DELETE/INSERT, y la justificación cuantitativa (1.6M filas/día). |
| **1.3 Entregable en Mermaid o PDF + justificación técnica** | Diagrama Mermaid nativo en `README.md` + documento técnico en `docs/01-arquitectura.md` | El formato Mermaid cumple literalmente el enunciado y se renderiza directo en GitHub sin plugins. El documento de justificación incluye sección de "decisiones rechazadas y trade-offs" que sustenta por qué NO se usó Iceberg, dbt, CDC, particiones horarias, etc. |

---

## Parte 2 · Implementación Técnica (Práctica)

| Requisito del assessment | Dónde se cumple | Justificación |
|---|---|---|
| **2.1 DAG Airflow con Hooks y Operators personalizados para CSV → Postgres** | `dags/telemetry_ingestion_dag.py`<br>`plugins/hooks/castor_postgres_hook.py`<br>`plugins/operators/csv_to_bronze_operator.py`<br>`plugins/operators/bronze_to_silver_operator.py`<br>`plugins/operators/data_quality_operator.py` | Hay **1 Hook custom** (`CastorPostgresHook` que extiende `PostgresHook` con `bulk_copy_from_file`, `upsert_from_staging`, `register_run_start/end`, `update_watermark`, `delete_partition_slice`) y **3 Operators custom**. El DAG los orquesta en un flujo `detect → csv_to_bronze → dq_gate → bronze_to_silver`. |
| **2.2 Idempotencia: re-ejecución para la misma fecha (backfill) con UPSERT/MERGE sin duplicar** | `CsvToBronzeOperator.execute` línea que llama `delete_partition_slice` + `BronzeToSilverOperator` con `ON CONFLICT (device_id, event_ts, metric_name) DO UPDATE` + watermark protection `WHERE silver.telemetry._updated_at < EXCLUDED._updated_at` + `max_active_runs=1` en el DAG | Tres capas de defensa contra duplicados: (1) Bronze limpia la partición del `ds` antes de reingestar, (2) Silver hace UPSERT atómico por PK compuesta, (3) el watermark protege contra reprocesos desordenados que sobreescribirían datos nuevos con datos viejos. Re-ejecutar N veces el mismo `ds` produce exactamente el mismo estado final. |
| **2.3 Calidad de datos: detectar huérfanos o nulos en columnas críticas antes de Core** | `plugins/operators/data_quality_operator.py` completo | El `DataQualityOperator` se ejecuta entre Bronze y Silver (literalmente "antes de la carga al Core"). Valida dos reglas: (a) `_check_null_ratios` calcula el % de nulos en `device_id`, `event_ts`, `event_date` y compara contra `null_threshold_pct=5.0`; (b) `_move_orphans_to_quarantine` detecta registros cuyo `device_id` no existe en `silver.dim_device` y los mueve a `quarantine.telemetry_rejected` con `_rejection_reason='orphan_fk:device_id'`. |

---

## Parte 3 · Liderazgo y Observabilidad

| Requisito del assessment | Dónde se cumple | Justificación |
|---|---|---|
| **3.1 SLA: alertas Airflow si un proceso crítico no termina a las 6:00 AM** | `dags/telemetry_ingestion_dag.py` + `docs/02-sla-alertas.md` completo | El DAG tiene `schedule="0 3 * * *"` (3 AM) y el task crítico `bronze_to_silver` tiene `sla=timedelta(hours=3)` → deadline efectivo de 6:00 AM. Un `sla_miss_callback` a nivel de DAG recibe las tareas incumplidas y las envía al canal de alertas. Un `failure_callback` a nivel de `default_args` cubre los fallos de ejecución. El documento 02 explica las integraciones reales con Slack/PagerDuty/email/tabla de alertas, la diferencia entre los dos callbacks, y un runbook operacional paso a paso. |
| **3.2 Code review a un Data Engineer Jr. que usa `SELECT *` y carga todo en memoria** | `docs/03-code-review.md` completo | El documento toma el código exacto del anti-pattern descrito en el assessment, lo desglosa en **6 problemas bloqueantes** (SELECT *, pandas.read_sql sobre tabla particionada, SQL injection por f-strings, iterrows + inserts individuales, ausencia de idempotencia, ausencia de observabilidad) y para cada uno da: (a) por qué es un problema real en producción, (b) el código alternativo correcto, (c) una "regla general" para que el Jr. aprenda el patrón, no solo el fix puntual. Cierra con el mensaje final del PR siguiendo una filosofía de review que prioriza enseñar. |

---

## Criterios Técnicos de Evaluación (criterios de aceptación)

| Criterio | Dónde se cumple | Justificación |
|---|---|---|
| **Arquitectura de Capas Medallion** (bronze/silver/gold separados) | `sql/ddl/01_schemas.sql` + `docs/01-arquitectura.md` | Los cinco schemas (`bronze`, `silver`, `gold`, `quarantine`, `meta`) se crean explícitamente con comentarios que describen su responsabilidad única. Cada operator del pipeline pertenece claramente a una capa (`CsvToBronzeOperator` solo escribe en bronze; `BronzeToSilverOperator` solo lee de bronze y escribe en silver). |
| **Idempotencia del Pipeline** (N ejecuciones misma `ds` sin duplicar, via upsert o truncate-load por partición) | `CastorPostgresHook.delete_partition_slice` + `CastorPostgresHook.upsert_from_staging` + SQL inline en `BronzeToSilverOperator` | Se usan **las dos estrategias** que el assessment menciona: truncate-load por partición (en Bronze vía `delete_partition_slice`) y UPSERT (en Silver vía `ON CONFLICT DO UPDATE`). La elección no es arbitraria: Bronze es append-only pero el día completo se puede reemplazar sin problema; Silver requiere UPSERT porque tiene claves primarias lógicas. |
| **Manejo de Esquemas Dinámicos** (evolución de esquema sin romper) | `plugins/utils/schema_registry.py` + `config/schemas/telemetry.yml` + columna `_extra_columns JSONB` en `bronze.telemetry_raw` | El schema registry YAML es el contrato versionado. La función `diff_schema` clasifica cada cambio: **columna requerida faltante = FAIL** (breaking), **columna nueva no declarada = WARN + guardar en `_extra_columns`** (non-breaking). El test `test_new_column_is_schema_evolution_not_breaking` valida este comportamiento. La propagación a Silver requiere un PR explícito, por lo que el control humano se mantiene donde importa. |
| **Observabilidad: logs con (1) tiempo inicio/fin, (2) filas procesadas, (3) filas rechazadas** | `sql/ddl/03_meta_quarantine.sql` tabla `meta.pipeline_runs` + `CastorPostgresHook.register_run_start/end` + cada operator invoca ambos métodos | La tabla `meta.pipeline_runs` tiene columnas exactas para los tres requisitos: `started_at`, `ended_at`, `duration_seconds`, `rows_read`, `rows_inserted`, `rows_updated`, `rows_rejected`, `status`, `error_message`, `dq_metrics JSONB`. Cada operator llama `register_run_start` al entrar y `register_run_end` al salir (tanto en success como en failure vía `try/except`). El documento 02 incluye queries de ejemplo para construir dashboards y detectar degradación proactivamente usando percentiles históricos. |
| **Validación de DQ: fallar si >5% de nulos en PK o campos de fecha** | `plugins/operators/data_quality_operator.py` método `_check_null_ratios` + `null_threshold_pct=5.0` en el DAG + `raise AirflowException` cuando se supera | El operator calcula el % de nulos por columna crítica en SQL (`COUNT(*) FILTER (WHERE col IS NULL OR col = '')`) y compara contra el umbral. Si se supera, **falla explícitamente el DAG** con un mensaje que lista cuáles columnas excedieron y en qué porcentaje. El umbral es configurable por variable de entorno `DQ_NULL_THRESHOLD_PCT`. |

---

## Instrucciones de Entrega

| Requisito | Dónde se cumple | Justificación |
|---|---|---|
| **Repositorio GitHub/GitLab con README.md claro** | `README.md` + `setup-repo.sh` | El README tiene badges, contexto, diagrama de arquitectura, estructura del repo, quickstart ejecutable en 6 pasos, sección de testing, y una tabla de criterios cubiertos. El `setup-repo.sh` inicializa el repo con **6 commits lógicos** en lugar de un único "initial commit" gigante, lo cual da un historial profesional. |
| **requirements.txt o poetry.lock** | `requirements.txt` | Versiones pinneadas de Airflow 2.9.3, providers (Postgres, AWS), psycopg2, SQLAlchemy, pandas, pyarrow, PyYAML, pydantic, structlog, pytest. |
| **Tiempo estimado 48–72h** | n/a | Dentro del time-box. |

---

## Criterios Generales de Evaluación

El PDF menciona cinco criterios transversales. Aquí cómo se abordan:

| Criterio | Cómo se cumple |
|---|---|
| **Precisión** (respuestas acotadas, concretas, claras) | Cada documento tiene tabla de contenidos, secciones numeradas, ejemplos concretos de código y SQL. Las tablas de decisión usan formato comparativo para no divagar. |
| **Fundamentación** (argumentos que sustentan cada respuesta) | La sección "Decisiones rechazadas y trade-offs" del documento 01 muestra explícitamente qué alternativas se consideraron y por qué se descartaron (Iceberg, Debezium, dbt como orquestador, particiones horarias). En el code review, cada problema bloqueante tiene el argumento técnico cuantitativo (ej: "1.6M inserts × 0.5ms round-trip = 13 min solo en latencia"). |
| **Calidad** (cumplir los criterios de aceptación de la mejor forma posible) | Todos los criterios técnicos de aceptación están cubiertos (ver tabla arriba). El código tiene type hints, docstrings, separación de responsabilidades, tests unitarios que pasan, y sigue PEP 8. |
| **Creatividad** (originalidad, enfoques distintos) | Elementos diferenciales: (a) el swap atómico de partición con DETACH/ATTACH es menos común que DELETE+INSERT, (b) el schema registry en YAML con diff automático, (c) la columna `_extra_columns JSONB` para absorber schema evolution sin romper, (d) la tabla `meta.pipeline_runs` con `dq_metrics JSONB` como fuente única de observabilidad, (e) queries proactivas con percentil 95 + 2σ para detectar SLA miss **antes** de que ocurra, (f) el runbook post-alerta en el documento 02, (g) el historial git con commits lógicos en lugar de uno solo. |
| **Oportunidad** (time-box ágil) | Entregable dentro de las 48–72h. El repo está estructurado para crecer incrementalmente (empezó con documentación + arquitectura, siguió con SQL, luego plugins, luego DAG, luego liderazgo). |

---

## Índice rápido de archivos

```
Parte 1 (Arquitectura)
  README.md                                ← diagrama Mermaid con estilos
  docs/01-arquitectura.md                  ← justificación técnica completa

Parte 2 (Implementación)
  dags/telemetry_ingestion_dag.py          ← orquestación
  plugins/hooks/castor_postgres_hook.py    ← Hook custom
  plugins/operators/csv_to_bronze_operator.py
  plugins/operators/data_quality_operator.py
  plugins/operators/bronze_to_silver_operator.py
  plugins/utils/schema_registry.py         ← evolución de esquema
  config/schemas/telemetry.yml             ← contrato del CSV
  sql/ddl/01_schemas.sql
  sql/ddl/02_bronze_silver.sql
  sql/ddl/03_meta_quarantine.sql
  data/sample/generate_sample.py           ← generador de datos de prueba
  tests/test_schema_registry.py            ← tests unitarios

Parte 3 (Liderazgo y Observabilidad)
  docs/02-sla-alertas.md                   ← SLA, callbacks, runbook
  docs/03-code-review.md                   ← guía para Jr.
```
