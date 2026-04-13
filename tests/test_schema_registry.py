"""
tests/test_schema_registry.py
─────────────────────────────────────────────────────────────
Tests unitarios del schema registry.
Valida detección de breaking changes y evolución de esquema.
"""

from pathlib import Path

import pytest

from plugins.utils.schema_registry import diff_schema, load_schema

@pytest.fixture
def telemetry_schema():
    schema_path = Path(__file__).parent.parent / "config" / "schemas" / "telemetry.yml"
    return load_schema(schema_path)

def test_schema_loads_correctly(telemetry_schema):
    assert telemetry_schema.name == "telemetry"
    assert telemetry_schema.version == 1
    assert "device_id" in telemetry_schema.declared_column_names
    assert telemetry_schema.null_threshold_pct == 5.0

def test_identical_header_is_not_breaking(telemetry_schema):
    header = ["device_id", "event_ts", "metric_name", "metric_value", "payload"]
    diff = diff_schema(header, telemetry_schema)
    assert not diff.is_breaking
    assert diff.new_columns == []
    assert set(diff.known_columns) == set(header)

def test_missing_required_column_is_breaking(telemetry_schema):
    header = ["device_id", "metric_name", "metric_value"] # falta event_ts
    diff = diff_schema(header, telemetry_schema)
    assert diff.is_breaking
    assert "event_ts" in diff.missing_required

def test_new_column_is_schema_evolution_not_breaking(telemetry_schema):
    header = [
        "device_id", "event_ts", "metric_name",
        "metric_value", "payload",
        "new_tenant_id", # columna nueva no declarada
    ]
    diff = diff_schema(header, telemetry_schema)
    assert not diff.is_breaking
    assert diff.new_columns == ["new_tenant_id"]
    assert "device_id" in diff.known_columns
