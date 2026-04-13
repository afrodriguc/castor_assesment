-- ============================================================
-- 02 · Bronze · Telemetry Raw (particionado por event_date)
-- ============================================================
-- Raw 1:1 con la fuente CSV. Tipos permisivos (TEXT) para
-- absorber cualquier dato sin fallar. JSONB para columnas no
-- mapeadas explícitamente (soporte de evolución de esquema).
-- ============================================================

CREATE TABLE IF NOT EXISTS bronze.telemetry_raw (
    device_id TEXT,
    event_ts TEXT, -- se tipa en silver
    event_date DATE NOT NULL, -- clave de partición
    metric_name TEXT,
    metric_value TEXT, -- se tipa en silver
    payload JSONB, -- datos anidados opcionales
    _extra_columns JSONB, -- columnas no declaradas (schema evolution)
    _ingested_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    _source_file TEXT NOT NULL,
    _batch_id UUID NOT NULL,
    _row_hash TEXT NOT NULL
) PARTITION BY RANGE (event_date);

CREATE INDEX IF NOT EXISTS idx_bronze_telemetry_batch
    ON bronze.telemetry_raw (_batch_id);

COMMENT ON TABLE bronze.telemetry_raw IS
    'Telemetría cruda. Particionada por event_date. Append-only.';

-- Particiones de ejemplo (en producción se crean automáticamente via pg_partman)
CREATE TABLE IF NOT EXISTS bronze.telemetry_raw_2026_04
    PARTITION OF bronze.telemetry_raw
    FOR VALUES FROM ('2026-04-01') TO ('2026-05-01');

CREATE TABLE IF NOT EXISTS bronze.telemetry_raw_2026_05
    PARTITION OF bronze.telemetry_raw
    FOR VALUES FROM ('2026-05-01') TO ('2026-06-01');

-- ============================================================
-- 03 · Silver · Telemetry (tipada, deduplicada vía UPSERT)
-- ============================================================

CREATE TABLE IF NOT EXISTS silver.telemetry (
    device_id VARCHAR(64) NOT NULL,
    event_ts TIMESTAMPTZ NOT NULL,
    event_date DATE NOT NULL,
    metric_name VARCHAR(128) NOT NULL,
    metric_value NUMERIC(18,4),
    payload JSONB,
    _batch_id UUID NOT NULL,
    _updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (device_id, event_ts, metric_name)
) PARTITION BY RANGE (event_date);

CREATE INDEX IF NOT EXISTS idx_silver_telemetry_event_date
    ON silver.telemetry (event_date);

CREATE TABLE IF NOT EXISTS silver.telemetry_2026_04
    PARTITION OF silver.telemetry
    FOR VALUES FROM ('2026-04-01') TO ('2026-05-01');

CREATE TABLE IF NOT EXISTS silver.telemetry_2026_05
    PARTITION OF silver.telemetry
    FOR VALUES FROM ('2026-05-01') TO ('2026-06-01');

-- Dimensión maestra (en producción viene de Oracle vía SCD2)
CREATE TABLE IF NOT EXISTS silver.dim_device (
    device_id VARCHAR(64) PRIMARY KEY,
    device_type VARCHAR(32),
    customer_id VARCHAR(64),
    is_active BOOLEAN DEFAULT TRUE,
    valid_from TIMESTAMPTZ NOT NULL DEFAULT now(),
    valid_to TIMESTAMPTZ
);

-- Datos de ejemplo para que el DQ de FK funcione en local
INSERT INTO silver.dim_device (device_id, device_type, customer_id) VALUES
    ('dev-001', 'sensor', 'cust-100'),
    ('dev-002', 'sensor', 'cust-100'),
    ('dev-003', 'gateway', 'cust-200'),
    ('dev-004', 'sensor', 'cust-200'),
    ('dev-005', 'gateway', 'cust-300')
ON CONFLICT (device_id) DO NOTHING;
