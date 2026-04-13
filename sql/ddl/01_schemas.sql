-- ============================================================
-- 01 · Schemas del modelo Medallion
-- ============================================================
-- Cada capa es un schema independiente para separación clara
-- de responsabilidades y permisos granulares.
-- ============================================================

CREATE SCHEMA IF NOT EXISTS bronze; -- raw, append-only
CREATE SCHEMA IF NOT EXISTS silver; -- conformed, upserted
CREATE SCHEMA IF NOT EXISTS gold; -- curated, aggregated
CREATE SCHEMA IF NOT EXISTS quarantine; -- rechazos DQ
CREATE SCHEMA IF NOT EXISTS meta; -- auditoría y watermarks

COMMENT ON SCHEMA bronze IS 'Raw 1:1 con fuente, particionado por event_date, append-only';
COMMENT ON SCHEMA silver IS 'Datos tipados, deduplicados, conformados contra maestros';
COMMENT ON SCHEMA gold IS 'Agregados de negocio y modelo dimensional para BI';
COMMENT ON SCHEMA quarantine IS 'Registros rechazados por DQ con motivo de rechazo';
COMMENT ON SCHEMA meta IS 'Tablas de auditoría, watermarks y metadata del pipeline';
