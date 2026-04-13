-- ============================================================
-- 04 · Quarantine · Registros rechazados por DQ
-- ============================================================
-- Los rechazos NO se descartan. Se desvían aquí con su motivo
-- para análisis posterior y posible reproceso manual.
-- ============================================================

CREATE TABLE IF NOT EXISTS quarantine.telemetry_rejected (
    id BIGSERIAL PRIMARY KEY,
    device_id TEXT,
    event_ts TEXT,
    event_date DATE,
    metric_name TEXT,
    metric_value TEXT,
    payload JSONB,
    _rejection_reason TEXT NOT NULL,
    _batch_id UUID NOT NULL,
    _source_file TEXT,
    _rejected_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_quarantine_telemetry_batch
    ON quarantine.telemetry_rejected (_batch_id);

CREATE INDEX IF NOT EXISTS idx_quarantine_telemetry_reason
    ON quarantine.telemetry_rejected (_rejection_reason);

-- ============================================================
-- 05 · Meta · Auditoría de ejecuciones del pipeline
-- ============================================================
-- Una fila por tarea de Airflow. Alimenta observabilidad,
-- alertas SLA y reportes de capacidad.
-- ============================================================

CREATE TABLE IF NOT EXISTS meta.pipeline_runs (
    batch_id UUID PRIMARY KEY,
    dag_id VARCHAR(128) NOT NULL,
    task_id VARCHAR(128) NOT NULL,
    logical_date DATE NOT NULL,
    source_layer VARCHAR(32), -- bronze | silver | gold
    target_layer VARCHAR(32),
    source_file TEXT,
    started_at TIMESTAMPTZ NOT NULL,
    ended_at TIMESTAMPTZ,
    duration_seconds NUMERIC(10,2),
    rows_read BIGINT DEFAULT 0,
    rows_inserted BIGINT DEFAULT 0,
    rows_updated BIGINT DEFAULT 0,
    rows_rejected BIGINT DEFAULT 0,
    status VARCHAR(16) NOT NULL, -- running | success | failed
    error_message TEXT,
    dq_metrics JSONB -- desglose de DQ
);

CREATE INDEX IF NOT EXISTS idx_pipeline_runs_logical_date
    ON meta.pipeline_runs (logical_date DESC);

CREATE INDEX IF NOT EXISTS idx_pipeline_runs_dag_task
    ON meta.pipeline_runs (dag_id, task_id, logical_date DESC);

-- ============================================================
-- 06 · Meta · Watermarks para detección de late-arriving data
-- ============================================================

CREATE TABLE IF NOT EXISTS meta.load_watermarks (
    table_name TEXT PRIMARY KEY,
    last_event_date DATE NOT NULL,
    last_loaded_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
