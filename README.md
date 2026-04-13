# Castor DWH — Pipeline de Telemetría

> Prueba técnica Senior Data Engineer · Arquitectura incremental, idempotente y observable sobre Postgres.

[![Python](https://img.shields.io/badge/python-3.11+-blue.svg)]()
[![Airflow](https://img.shields.io/badge/airflow-2.9.3-017cee.svg)]()
[![Postgres](https://img.shields.io/badge/postgres-15+-336791.svg)]()

## Contexto

La compañía migra sus procesos de BI hacia un **Data Warehouse centralizado en Postgres**. El pipeline ingiere:

- **Logs de telemetría** de dispositivos desde almacenamiento en la nube (S3 / Blob Storage) — ~50M registros/mes.
- **Datos maestros** desde Oracle (dimensiones de negocio).

El objetivo es garantizar **integridad, idempotencia y performance** bajo un modelo Medallion (Bronze → Silver → Gold), orquestado con Airflow y consumido por Power BI con un SLA duro de las **6:00 AM**.

---

## Arquitectura de alto nivel

```mermaid
flowchart LR
    subgraph SRC["Fuentes"]
        direction TB
        S3[("S3 / Blob<br/>Telemetría<br/>CSV · JSON")]
        ORA[("Oracle<br/>Datos Maestros")]
    end

    subgraph ING["Ingesta · Airflow"]
        direction TB
        EXT["Custom Operators<br/>━━━━━━━━━<br/>S3Hook · OracleHook<br/>Schema Registry<br/>Logical Partitioning por ds"]
    end

    subgraph DWH["Postgres DWH"]
        direction TB
        BRZ["BRONZE · Staging<br/>━━━━━━━━━━━━<br/>Raw 1:1 con la fuente<br/>Particionado por event_date<br/>Append-only<br/>Metadata: _ingested_at, _batch_id, _source_file"]
        SLV["SILVER · Core<br/>━━━━━━━━━━━━<br/>Tipado y normalizado<br/>Deduplicado vía UPSERT por PK<br/>FK validadas contra maestros<br/>DQ checks aplicados<br/>SCD2 en dimensiones"]
        GLD["GOLD · Curated<br/>━━━━━━━━━━━━<br/>Modelo dimensional star schema<br/>Agregados de negocio<br/>Vistas materializadas<br/>Consumido por Power BI"]
        QUAR["Quarantine<br/>━━━━━━━━━━<br/>Registros rechazados<br/>+ motivo DQ"]
    end

    subgraph OBS["Observabilidad"]
        direction TB
        META["pipeline_runs<br/>audit table"]
        ALERT["Alertas SLA<br/>Slack · PagerDuty"]
    end

    PBI["Power BI"]

    S3 --> EXT
    ORA --> EXT
    EXT --> BRZ
    BRZ -->|"transform + DQ gate"| SLV
    BRZ -.->|rechazos| QUAR
    SLV -->|"agregaciones SQL / dbt"| GLD
    GLD --> PBI

    EXT -.-> META
    BRZ -.-> META
    SLV -.-> META
    GLD -.-> META
    META --> ALERT

    classDef bronze fill:#cd7f32,stroke:#8b4513,color:#fff,stroke-width:2px
    classDef silver fill:#c0c0c0,stroke:#696969,color:#000,stroke-width:2px
    classDef gold fill:#ffd700,stroke:#b8860b,color:#000,stroke-width:2px
    classDef quarantine fill:#8b0000,stroke:#4b0000,color:#fff,stroke-width:2px
    classDef source fill:#2e8b57,stroke:#1e5631,color:#fff,stroke-width:2px
    classDef obs fill:#4682b4,stroke:#2c5282,color:#fff,stroke-width:2px
    classDef consume fill:#ff8c00,stroke:#cc5500,color:#fff,stroke-width:2px

    class BRZ bronze
    class SLV silver
    class GLD gold
    class QUAR quarantine
    class S3,ORA source
    class META,ALERT obs
    class PBI consume
```

---

## Estructura del repositorio

```
castor-dwh/
├── README.md ← este archivo
├── requirements.txt ← dependencias pinneadas
├── .env.example ← variables de entorno documentadas
├── .gitignore
│
├── docs/ ← Documentación técnica
│ ├── 01-arquitectura.md ← diseño Medallion + Logical Partitioning
│ ├── 02-sla-alertas.md ← SLA 6:00 AM + observabilidad
│ └── 03-code-review.md ← guía de review para Jr.
│
├── dags/
│ └── telemetry_ingestion_dag.py ← DAG principal
│
├── plugins/ ← Plugins de Airflow
│ ├── hooks/
│ │ └── castor_postgres_hook.py ← Hook custom (COPY, UPSERT, audit)
│ ├── operators/
│ │ ├── csv_to_bronze_operator.py ← Extracción + schema evolution
│ │ ├── data_quality_operator.py ← Gate DQ 5% + quarantine
│ │ └── bronze_to_silver_operator.py ← UPSERT idempotente
│ └── utils/
│ └── schema_registry.py ← Comparación de schemas
│
├── config/
│ └── schemas/
│ └── telemetry.yml ← Contrato versionado del CSV
│
├── sql/
│ └── ddl/
│ ├── 01_schemas.sql ← Medallion schemas
│ ├── 02_bronze_silver.sql ← Tablas particionadas + seed data
│ └── 03_meta_quarantine.sql ← Auditoría y rechazos
│
├── data/
│ └── sample/
│ ├── generate_sample.py ← Generador de CSV de prueba
│ └── telemetry_2026-04-12.csv ← Muestra con nulos y huérfanos
│
└── tests/
    └── test_schema_registry.py ← Tests unitarios
```

---

## Documentación

| Documento | Contenido |
|---|---|
| [`docs/00-mapeo-requisitos.md`](docs/00-mapeo-requisitos.md) | **Punto de entrada para el evaluador.** Trazabilidad uno-a-uno entre cada requisito del assessment y el archivo/función/sección del repo que lo cumple. |
| [`docs/01-arquitectura.md`](docs/01-arquitectura.md) | Diseño de capas Medallion, estrategia de carga incremental con Logical Partitioning, decisiones técnicas, trade-offs |
| [`docs/02-sla-alertas.md`](docs/02-sla-alertas.md) | Configuración de SLA Airflow, callbacks, integración Slack/PagerDuty, runbook operacional |
| [`docs/03-code-review.md`](docs/03-code-review.md) | Guía de code review paso a paso para un Jr. que usa `SELECT *` y carga todo en memoria |

---

## Quickstart

### Requisitos

- Python 3.11+
- Postgres 15+ (local o Docker)
- Airflow 2.9+ (opcional para ejecución real del DAG)

### 1. Instalación

```bash
git clone https://github.com/<tu-usuario>/castor-dwh.git
cd castor-dwh

python -m venv .venv
source .venv/bin/activate # Windows: .venv\Scripts\activate

pip install -r requirements.txt
cp .env.example .env # editar con tus credenciales reales
```

### 2. Inicializar el DWH

```bash
psql -h localhost -U airflow -d castor_dwh -f sql/ddl/01_schemas.sql
psql -h localhost -U airflow -d castor_dwh -f sql/ddl/02_bronze_silver.sql
psql -h localhost -U airflow -d castor_dwh -f sql/ddl/03_meta_quarantine.sql
```

### 3. Generar datos de prueba

```bash
cd data/sample
python generate_sample.py 2026-04-12 5000
# → genera telemetry_2026-04-12.csv con 5000 filas (2% nulls, 1% huérfanos)
```

### 4. Registrar la conexión en Airflow

```bash
airflow connections add castor_dwh_postgres \
  --conn-type postgres \
  --conn-host localhost \
  --conn-login airflow \
  --conn-password change_me \
  --conn-schema castor_dwh \
  --conn-port 5432
```

### 5. Ejecutar el DAG

```bash
# Ejecución normal
airflow dags trigger telemetry_ingestion -e 2026-04-12

# Backfill (idempotente, se puede correr N veces)
airflow dags backfill telemetry_ingestion -s 2026-04-10 -e 2026-04-12
```

### 6. Verificar resultados

```sql
-- Auditoría end-to-end
SELECT batch_id, task_id, status, rows_read, rows_inserted, rows_rejected, duration_seconds
FROM meta.pipeline_runs
WHERE logical_date = '2026-04-12'
ORDER BY started_at;

-- Datos cargados en Silver
SELECT COUNT(*), MIN(event_ts), MAX(event_ts)
FROM silver.telemetry
WHERE event_date = '2026-04-12';

-- Registros rechazados por DQ
SELECT _rejection_reason, COUNT(*)
FROM quarantine.telemetry_rejected
WHERE _batch_id IN (SELECT batch_id FROM meta.pipeline_runs WHERE logical_date = '2026-04-12')
GROUP BY _rejection_reason;
```

---

## Testing

```bash
PYTHONPATH=. pytest tests/ -v
```

Tests actuales:
- Schema registry — carga y validación
- Detección de breaking changes (columna requerida faltante)
- Detección de schema evolution (columna nueva no declarada)

---

## Criterios de evaluación cubiertos

| Criterio | Dónde se cumple |
|---|---|
| **Arquitectura Medallion** | Schemas `bronze` / `silver` / `gold` / `quarantine` + `docs/01-arquitectura.md` |
| **Idempotencia del pipeline** | `CsvToBronzeOperator.delete_partition_slice` + `ON CONFLICT DO UPDATE` con watermark + `max_active_runs=1` |
| **Manejo de esquemas dinámicos** | `plugins/utils/schema_registry.py` + columna `_extra_columns JSONB` en Bronze |
| **Observabilidad** | Tabla `meta.pipeline_runs` + `register_run_start/end` en cada operator |
| **Validación de Data Quality** | `DataQualityOperator` con umbral 5% + quarantine con motivo |
| **SLA y alertas** | `sla=timedelta(hours=3)` en `bronze_to_silver` + `sla_miss_callback` + `docs/02-sla-alertas.md` |
| **Hooks y Operators personalizados** | `CastorPostgresHook`, `CsvToBronzeOperator`, `DataQualityOperator`, `BronzeToSilverOperator` |

---

