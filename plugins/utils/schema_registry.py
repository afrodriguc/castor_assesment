"""
plugins/utils/schema_registry.py
─────────────────────────────────────────────────────────────
Carga, valida y compara esquemas del registro YAML contra el
header real de un archivo CSV. Soporta evolución de esquema:
las columnas nuevas no declaradas se capturan en _extra_columns
sin romper el pipeline.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

import yaml

log = logging.getLogger(__name__)

@dataclass
class ColumnSpec:
    name: str
    type: str
    required: bool = True
    nullable: bool = True
    max_length: Optional[int] = None
    format: Optional[str] = None

@dataclass
class SchemaSpec:
    name: str
    version: int
    source_format: str
    delimiter: str
    encoding: str
    columns: list[ColumnSpec]
    critical_keys: list[str] = field(default_factory=list)
    null_threshold_pct: float = 5.0
    foreign_keys: list[dict] = field(default_factory=list)

    @property
    def declared_column_names(self) -> set[str]:
        return {c.name for c in self.columns}

    @property
    def required_column_names(self) -> set[str]:
        return {c.name for c in self.columns if c.required}

@dataclass
class SchemaDiff:
    """Resultado de comparar header real vs schema declarado."""
    missing_required: list[str] # fail
    new_columns: list[str] # warn + guardar en _extra_columns
    known_columns: list[str] # cargar normal

    @property
    def is_breaking(self) -> bool:
        return bool(self.missing_required)

def load_schema(schema_path: str | Path) -> SchemaSpec:
    """Carga un SchemaSpec desde un archivo YAML."""
    path = Path(schema_path)
    if not path.exists():
        raise FileNotFoundError(f"Schema no encontrado: {path}")

    with path.open("r", encoding="utf-8") as fh:
        raw = yaml.safe_load(fh)

    columns = [ColumnSpec(**c) for c in raw["columns"]]
    return SchemaSpec(
        name=raw["name"],
        version=raw["version"],
        source_format=raw["source_format"],
        delimiter=raw.get("delimiter", ","),
        encoding=raw.get("encoding", "utf-8"),
        columns=columns,
        critical_keys=raw.get("critical_keys", []),
        null_threshold_pct=float(raw.get("null_threshold_pct", 5.0)),
        foreign_keys=raw.get("foreign_keys", []),
    )

def diff_schema(actual_header: list[str], schema: SchemaSpec) -> SchemaDiff:
    """
    Compara el header real del archivo contra el schema declarado.

    - Columnas requeridas que faltan → breaking change
    - Columnas nuevas no declaradas → evolución (no rompe)
    - Columnas conocidas → cargar normal
    """
    actual = set(actual_header)
    declared = schema.declared_column_names

    missing_required = sorted(schema.required_column_names - actual)
    new_columns = sorted(actual - declared)
    known_columns = sorted(actual & declared)

    diff = SchemaDiff(
        missing_required=missing_required,
        new_columns=new_columns,
        known_columns=known_columns,
    )

    if missing_required:
        log.error("Breaking schema change · faltan columnas requeridas: %s", missing_required)
    if new_columns:
        log.warning("Schema evolution · columnas nuevas no declaradas: %s", new_columns)

    return diff
