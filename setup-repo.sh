#!/usr/bin/env bash
# ============================================================
# setup-repo.sh
# ============================================================
# Inicializa el repositorio git con un historial de commits
# lógico (no un único "initial commit" enorme). Luego queda
# listo para push al remoto de GitHub/GitLab.
#
# Uso:
# chmod +x setup-repo.sh
# ./setup-repo.sh
#
# Después:
# git remote add origin git@github.com:<usuario>/castor-dwh.git
# git push -u origin main
# ============================================================

set -euo pipefail

# Configurar Git local si no lo está globalmente (opcional)
# git config user.name "Tu Nombre"
# git config user.email "tu@email.com"

echo "Inicializando repositorio…"
git init -b main

echo "Commit 1/6 · scaffolding inicial"
git add .gitignore requirements.txt .env.example setup-repo.sh
git commit -m "chore: scaffolding inicial del repo

- requirements.txt con versiones pinneadas
- .gitignore para Python/Airflow
- .env.example documentando variables
- setup-repo.sh con historial de commits lógicos"

echo "Commit 2/6 · documentación de arquitectura"
git add README.md docs/01-arquitectura.md
git commit -m "docs: arquitectura Medallion y estrategia de carga

- Diagrama Mermaid con capas bronze/silver/gold
- Justificación de Logical Partitioning por event_date
- Manejo de late-arriving data con watermarks
- Tabla de decisiones rechazadas y trade-offs"

echo "Commit 3/6 · DDL del DWH"
git add sql/
git commit -m "feat(sql): DDL inicial del DWH

- Schemas bronze/silver/gold/quarantine/meta
- Bronze telemetry_raw particionado por event_date
- Silver telemetry con PK compuesta y particionado
- Tablas de auditoría (pipeline_runs) y watermarks
- dim_device con seed data para testing local"

echo "Commit 4/6 · plugins de Airflow"
git add plugins/ config/
git commit -m "feat(plugins): hooks y operators custom

- CastorPostgresHook: COPY FROM, UPSERT, audit logging
- CsvToBronzeOperator: streaming chunked + schema evolution
- DataQualityOperator: gate 5% + FK check + quarantine
- BronzeToSilverOperator: UPSERT idempotente con watermark
- schema_registry.py: diff de schemas vs YAML
- config/schemas/telemetry.yml: contrato versionado"

echo "Commit 5/6 · DAG y datos de prueba"
git add dags/ data/
git commit -m "feat(dags): DAG de ingesta de telemetría

- Flujo: csv_to_bronze → dq_gate → bronze_to_silver
- SLA 3h en bronze_to_silver (deadline Power BI 6:00 AM)
- sla_miss_callback + failure_callback
- max_active_runs=1 para proteger idempotencia
- Script generador de datos de prueba con nulls y huérfanos"

echo "Commit 6/6 · tests, SLA, code review y mapeo de cumplimiento"
git add tests/ docs/00-mapeo-requisitos.md docs/02-sla-alertas.md docs/03-code-review.md
git commit -m "feat(tests,docs): tests unitarios + liderazgo + mapeo

- Tests de schema registry (breaking vs evolution)
- Documento de mapeo de requisitos del assessment
- Documentación de SLA y alertas (Slack/PagerDuty)
- Guía de code review para Data Engineer Jr."

echo ""
echo "Repositorio inicializado con 6 commits:"
git log --oneline
echo ""
echo "Siguiente paso — crear el repo remoto y hacer push:"
echo ""
echo "  git remote add origin git@github.com:<tu-usuario>/castor-dwh.git"
echo "  git push -u origin main"
echo ""
