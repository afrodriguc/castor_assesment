# 01 · Arquitectura y Estrategia de Carga

> Justificación técnica del diseño del pipeline de telemetría hacia el DWH Postgres.

## Tabla de contenidos

1. [Principios de diseño](#1-principios-de-diseño)
2. [Arquitectura de capas (Medallion)](#2-arquitectura-de-capas-medallion)
3. [Estrategia de carga incremental — Logical Partitioning](#3-estrategia-de-carga-incremental--logical-partitioning)
4. [Manejo de late-arriving data](#4-manejo-de-late-arriving-data)
5. [Evolución de esquema](#5-evolución-de-esquema)
6. [Decisiones rechazadas y trade-offs](#6-decisiones-rechazadas-y-trade-offs)

---

## 1. Principios de diseño

El pipeline se construye sobre cinco principios no negociables que guían todas las decisiones posteriores:

1. **Idempotencia total.** Cualquier tarea debe poder re-ejecutarse N veces para la misma fecha lógica (`ds` de Airflow) produciendo exactamente el mismo estado final. Sin esto, el backfill es imposible y la confianza en el dato se erosiona.
2. **Inmutabilidad en Bronze.** La capa cruda nunca se actualiza ni se borra en caliente. Es la única forma de reconstruir cualquier estado histórico del DWH ante un bug en la lógica de transformación.
3. **Separación de responsabilidades por capa.** Bronze ingesta, Silver conforma, Gold sirve. Ninguna capa hace el trabajo de otra. Esto facilita debugging y reviews.
4. **Observabilidad desde el minuto cero.** Cada ejecución deja trazabilidad estructurada (no solo logs de texto) en una tabla de auditoría. Lo que no se mide no se puede optimizar ni alertar.
5. **Data Quality como gate, no como reporte.** Los DQ checks fallan el pipeline de forma explícita cuando violan umbrales críticos. No se tolera "silenciar y seguir".

---

## 2. Arquitectura de capas (Medallion)

### 2.1 Bronze (Staging) — esquema `bronze`

**Propósito:** capturar los datos crudos tal como llegan de la fuente, con metadatos mínimos de trazabilidad.

**Características:**
- **Raw 1:1 con la fuente.** Mismos nombres de columna, mismos tipos permisivos (`TEXT` / `JSONB` cuando hace falta). Sin casting agresivo.
- **Append-only.** Nunca se hace `UPDATE` en Bronze.
- **Particionado físico** por `event_date` (rango diario dentro de particiones mensuales).
- **Columnas de metadatos añadidas por el pipeline:**
  - `_ingested_at TIMESTAMPTZ` — cuándo lo ingestó el pipeline.
  - `_source_file TEXT` — archivo S3 de origen.
  - `_batch_id UUID` — ID único de la ejecución del DAG.
  - `_row_hash TEXT` — hash MD5/SHA1 del registro para deduplicación.

**Ejemplo de DDL resumido:**

```sql
CREATE SCHEMA IF NOT EXISTS bronze;

CREATE TABLE bronze.telemetry_raw (
    device_id TEXT,
    event_date DATE NOT NULL,
    event_ts TIMESTAMPTZ,
    payload JSONB,
    _ingested_at TIMESTAMPTZ DEFAULT now(),
    _source_file TEXT,
    _batch_id UUID,
    _row_hash TEXT
) PARTITION BY RANGE (event_date);

-- Partición mensual
CREATE TABLE bronze.telemetry_raw_2026_04
    PARTITION OF bronze.telemetry_raw
    FOR VALUES FROM ('2026-04-01') TO ('2026-05-01')
    PARTITION BY RANGE (event_date);

-- Sub-particiones diarias dentro del mes (automatizadas vía pg_partman o script)
```

### 2.2 Silver (Core) — esquema `silver`

**Propósito:** la **fuente única de verdad** del negocio. Datos tipados, limpios, deduplicados y conformados contra los maestros de Oracle.

**Características:**
- Tipos estrictos (`TIMESTAMPTZ`, `NUMERIC(18,4)`, `VARCHAR(n)`).
- **UPSERT por clave primaria natural** usando `INSERT ... ON CONFLICT (pk) DO UPDATE` con watermark `_updated_at` para proteger registros más nuevos.
- **FK lógicas** validadas contra `silver.dim_device`, `silver.dim_customer` (no siempre físicas para no penalizar cargas masivas).
- **DQ gate obligatorio** antes de insertar: si >5% de los registros tienen nulos en PK o `event_date`, el DAG falla.
- **SCD tipo 2** en tablas dimensionales (histórico de cambios en maestros).

### 2.3 Gold (Curated) — esquema `gold`

**Propósito:** agregados y modelo dimensional listo para Power BI. Optimizado para lectura.

**Características:**
- **Star schema** (hechos + dimensiones).
- **Vistas materializadas** con refresh incremental por partición.
- Nomenclatura orientada al negocio (no al sistema origen).
- Ninguna transformación pesada aquí — solo agregaciones y joins conformados. La lógica vive en Silver.

### 2.4 Quarantine — esquema `quarantine`

Los registros rechazados por DQ **no se descartan**: se desvían a `quarantine.telemetry_rejected` con la misma estructura + columna `_rejection_reason`. Esto permite:

- Análisis posterior de por qué fallan los datos (feedback al equipo que genera la telemetría).
- Reproceso manual si el problema era un bug del DQ y no del dato.
- Auditoría ante preguntas de negocio ("¿por qué falta X?").

---

## 3. Estrategia de carga incremental — Logical Partitioning

### 3.1 El problema

50M registros/mes ≈ **1.6M filas/día**. Las opciones ingenuas fallan:

- **Full load diario:** inviable por tiempo y costo de I/O.
- **`WHERE updated_at > last_run`:** frágil con datos tardíos, sensible a deriva de reloj en las fuentes, no es idempotente (si el job corre dos veces con distinto `now()`, los resultados difieren).
- **CDC (Debezium / logical replication):** sobre-ingeniería para telemetría batch que llega vía archivos en S3. Añade infraestructura (Kafka, conectores) sin beneficio proporcional.

### 3.2 La solución: partición lógica por `event_date`

**Unidad atómica de trabajo = un día de negocio.** El `ds` de Airflow se mapea 1:1 con `event_date`, que es la columna de partición física en Postgres.

**Flujo de una ejecución del DAG para `ds = 2026-04-12`:**

```
┌─────────────────────────────────────────────────────────┐
│ 1. DETECT │
│ Listar objetos en S3 bajo prefijo: │
│ s3://telemetry/event_date=2026-04-12/ │
└─────────────────────────────────────────────────────────┘
                         ↓
┌─────────────────────────────────────────────────────────┐
│ 2. STAGE │
│ COPY o bulk insert a tabla temporal aislada: │
│ stg.telemetry_20260412_<batch_id> │
│ (aislada por run → backfills paralelos sin conflicto)│
└─────────────────────────────────────────────────────────┘
                         ↓
┌─────────────────────────────────────────────────────────┐
│ 3. DQ GATE │
│ • % nulos en PK ≤ 5% │
│ • % nulos en event_date ≤ 5% │
│ • FK válidas contra silver.dim_device │
│ Rechazos → quarantine.telemetry_rejected │
│ Si falla umbral → DAG falla explícitamente │
└─────────────────────────────────────────────────────────┘
                         ↓
┌─────────────────────────────────────────────────────────┐
│ 4. SWAP ATÓMICO DE PARTICIÓN (Bronze) │
│ BEGIN; │
│ ALTER TABLE bronze.telemetry_raw │
│ DETACH PARTITION telemetry_raw_20260412; │
│ DROP TABLE telemetry_raw_20260412; │
│ ALTER TABLE bronze.telemetry_raw │
│ ATTACH PARTITION stg.telemetry_20260412_... │
│ FOR VALUES FROM ('2026-04-12') TO ('2026-04-13');│
│ COMMIT; │
│ → Operación O(1), transaccional, sin downtime │
└─────────────────────────────────────────────────────────┘
                         ↓
┌─────────────────────────────────────────────────────────┐
│ 5. MERGE A SILVER (UPSERT por PK) │
│ INSERT INTO silver.telemetry (...) │
│ SELECT ... FROM bronze.telemetry_raw │
│ WHERE event_date = '2026-04-12' │
│ ON CONFLICT (device_id, event_ts) DO UPDATE │
│ SET payload = EXCLUDED.payload, │
│ _updated_at = now() │
│ WHERE silver.telemetry._updated_at < EXCLUDED._ts; │
└─────────────────────────────────────────────────────────┘
                         ↓
┌─────────────────────────────────────────────────────────┐
│ 6. AUDIT │
│ INSERT INTO meta.pipeline_runs (...) │
│ • batch_id, ds, start/end, rows in/out/rejected │
└─────────────────────────────────────────────────────────┘
```

### 3.3 ¿Por qué `event_date` y no `ingestion_date`?

Porque el negocio razona en términos de **cuándo ocurrió** el evento, no cuándo llegó al pipeline. Si un dispositivo estuvo offline 3 días y luego sincroniza, esos eventos deben aparecer en la partición de su día real, no en la del día en que se ingestaron. Esto hace que:

- Los reportes de Power BI son consistentes aunque haya retrasos de ingesta.
- El backfill del `ds=2026-04-12` es realmente "dame todo lo que pasó el 12 de abril" sin importar cuándo llegó.

### 3.4 ¿Por qué swap de partición y no `DELETE + INSERT`?

| Operación | Costo para 1.6M filas/día | Bloat | Downtime |
|---|---|---|---|
| `DELETE WHERE event_date = X` + `INSERT` | O(n) lento, genera tuplas muertas | Alto (requiere VACUUM) | Lecturas ven estado inconsistente |
| `DETACH` + `ATTACH` partition | O(1) (solo mueve catálogo) | Cero | Transaccional, atómico |

El swap atómico es la clave técnica que hace esta estrategia escalable a 50M+/mes sin degradar el cluster.

---

## 4. Manejo de late-arriving data

Tabla de watermarks:

```sql
CREATE TABLE meta.load_watermarks (
    table_name TEXT PRIMARY KEY,
    last_event_date DATE NOT NULL,
    last_loaded_at TIMESTAMPTZ NOT NULL
);
```

**Regla:** si durante la ingesta se detectan eventos con `event_date < last_event_date - 2 días`, el DAG dispara automáticamente una tarea de reproceso de la partición afectada. Los 2 días de tolerancia son configurables por tabla.

Esto resuelve el caso real de dispositivos IoT que sincronizan tarde sin comprometer la idempotencia: cada partición vuelve a calcularse de forma determinista.

---

## 5. Evolución de esquema

**Problema:** el archivo CSV de origen puede ganar columnas nuevas sin previo aviso. Un pipeline frágil rompe; uno robusto las absorbe.

**Solución en tres niveles:**

1. **Bronze permisivo.** El payload crudo puede guardarse en una columna `JSONB` adicional (`_extra_columns`) que captura cualquier campo no mapeado explícitamente. Nunca se pierde información.
2. **Schema registry simple.** Un archivo YAML (`config/schemas/telemetry.yml`) versiona el contrato esperado. El Custom Operator compara el header del CSV contra el contrato:
   - Columna nueva detectada → se loguea WARNING, se añade a `_extra_columns`, pipeline continúa.
   - Columna esperada que falta → ERROR, pipeline falla.
   - Cambio de tipo incompatible → ERROR, pipeline falla.
3. **Propagación controlada a Silver.** Las columnas nuevas no se propagan automáticamente a Silver. Requieren un PR explícito que actualice el DDL y el mapeo — **el control humano se mantiene donde importa** (la capa que consume el negocio), no donde estorba (la ingesta).

---

## 6. Decisiones rechazadas y trade-offs

| Alternativa considerada | Por qué se descartó |
|---|---|
| **Iceberg / Delta Lake como capa intermedia** | Añade complejidad de infraestructura (catálogo, runtime Spark/Trino) que no se justifica hasta superar los 500M filas/mes o múltiples consumidores analíticos. Queda como evolución futura documentada. |
| **dbt como orquestador principal** | dbt es excelente para transformaciones Silver→Gold, pero no reemplaza a Airflow en ingesta. La recomendación es **dbt dentro de Airflow** para la capa Gold en una iteración posterior. |
| **Particiones horarias en lugar de diarias** | Añade sobrecarga de mantenimiento (730 particiones/mes) sin beneficio claro dado que el SLA de Power BI es diario (6:00 AM). |
| **CDC desde Oracle con Debezium** | Para datos maestros que cambian poco, un snapshot diario + SCD2 en Silver es más simple y cumple el SLA. Debezium sería justificado si necesitáramos sub-minuto de latencia. |
| **Claves primarias físicas en Bronze** | Bronze debe absorber duplicados sin fallar (es parte de su trabajo). Las PKs se aplican en Silver donde tienen sentido semántico. |

