# 02 · SLA, Alertas y Observabilidad

> Cómo garantizamos que el proceso crítico de carga para Power BI termina antes de las 6:00 AM, y qué hacemos cuando no.

## Tabla de contenidos

1. [Contexto del SLA](#1-contexto-del-sla)
2. [Configuración del SLA en Airflow](#2-configuración-del-sla-en-airflow)
3. [Callbacks de alertas](#3-callbacks-de-alertas)
4. [Integración con canales de notificación](#4-integración-con-canales-de-notificación)
5. [Observabilidad estructurada](#5-observabilidad-estructurada)
6. [Runbook ante un SLA miss](#6-runbook-ante-un-sla-miss)

---

## 1. Contexto del SLA

**Regla de negocio:** el dashboard de Power BI debe estar listo a las **6:00 AM** todos los días. Power BI hace su refresh automático a esa hora, así que el pipeline de Bronze → Silver debe estar **completado antes**.

**Margen de seguridad:** el DAG corre a las 3:00 AM (`schedule="0 3 * * *"`). Eso nos da 3 horas de ventana antes del deadline. Si el DAG excede ese margen, se dispara una alerta.

**Criterio de "crítico":** solo el task `bronze_to_silver` está marcado con SLA duro porque es el que habilita el consumo de Power BI. Los demás tasks tienen SLA más laxo (4 horas por defecto en `default_args`).

---

## 2. Configuración del SLA en Airflow

Airflow expone dos mecanismos independientes que conviene combinar:

### 2.1 SLA por tarea (`sla` parameter)

Se configura en la tarea específica. Airflow compara `task.end_date - dag_run.execution_date` contra el `sla`. Si excede, dispara `sla_miss_callback`.

```python
bronze_to_silver = BronzeToSilverOperator(
    task_id="bronze_to_silver",
    # ...
    sla=timedelta(hours=3), # debe terminar 3h después del schedule (= 6:00 AM)
)
```

**Importante:** el SLA de Airflow se mide desde el `execution_date` del DAG run, **no** desde que la tarea arrancó. Esto es lo que queremos: medimos contra el deadline absoluto de negocio, no contra "cuánto tardó la tarea en sí".

### 2.2 `sla_miss_callback` a nivel de DAG

```python
def sla_miss_callback(dag, task_list, blocking_task_list, slas, blocking_tis):
    log.error(" SLA MISS · dag=%s · tasks=%s", dag.dag_id, [t.task_id for t in task_list])
    # Integración con canal de alertas (ver sección 4)

with DAG(
    # ...
    sla_miss_callback=sla_miss_callback,
) as dag:
    ...
```

El callback recibe:
- `task_list`: tareas que incumplieron el SLA
- `blocking_task_list`: tareas que están bloqueando a las de arriba
- `blocking_tis`: task instances bloqueantes

Esto permite construir un mensaje de alerta que diga exactamente **qué** está atascado y **por qué**.

### 2.3 `on_failure_callback` (distinto de SLA)

Un SLA miss **no** es lo mismo que un failure. Airflow distingue:

| Evento | Trigger | Callback |
|---|---|---|
| Tarea falló con excepción | `raise` en el operator | `on_failure_callback` |
| Tarea tardó más de lo permitido pero terminó OK | excede `sla` | `sla_miss_callback` |
| Tarea sigue corriendo después del deadline | excede `sla` | `sla_miss_callback` |

Tenemos ambos callbacks configurados en `default_args` y a nivel de DAG para cubrir los tres escenarios.

---

## 3. Callbacks de alertas

Los callbacks viven en `dags/telemetry_ingestion_dag.py`. El patrón es: **el callback NO hace lógica pesada**; solo construye el payload y lo manda al canal. Así evitamos que un problema en Slack bloquee el worker de Airflow.

```python
def failure_callback(context):
    ti = context["task_instance"]
    payload = {
        "severity": "high",
        "dag_id": context["dag"].dag_id,
        "task_id": ti.task_id,
        "logical_date": context["ds"],
        "try_number": ti.try_number,
        "log_url": ti.log_url,
        "exception": str(context.get("exception", "")),
    }
    send_alert(payload) # delegación a módulo separado
```

---

## 4. Integración con canales de notificación

En producción, los canales típicos son:

### 4.1 Slack (primera línea)

```python
from airflow.providers.slack.hooks.slack_webhook import SlackWebhookHook

def send_slack_alert(payload: dict) -> None:
    hook = SlackWebhookHook(slack_webhook_conn_id="slack_data_alerts")
    text = (
        f" *SLA MISS* en `{payload['dag_id']}`\n"
        f"• Task: `{payload['task_id']}`\n"
        f"• Fecha lógica: {payload['logical_date']}\n"
        f"• Deadline: 6:00 AM\n"
        f"• <{payload['log_url']}|Ver logs>"
    )
    hook.send(text=text)
```

### 4.2 PagerDuty (escalamiento si no se reconoce en 15 min)

Solo para el SLA crítico de las 6:00 AM. El primer toque va a Slack; si nadie reconoce en Slack en 15 minutos, un job separado de monitoreo escala a PagerDuty consultando `meta.pipeline_runs`.

### 4.3 Email (registro de auditoría)

Los failures también generan email vía `email_on_failure=True` en `default_args`. No es la primera línea, pero queda como trazabilidad histórica.

### 4.4 Tabla de alertas (para el dashboard interno)

```sql
CREATE TABLE IF NOT EXISTS meta.alerts (
    alert_id BIGSERIAL PRIMARY KEY,
    dag_id TEXT NOT NULL,
    task_id TEXT,
    severity TEXT NOT NULL, -- info | warning | critical
    alert_type TEXT NOT NULL, -- sla_miss | task_failure | dq_fail
    message TEXT,
    created_at TIMESTAMPTZ DEFAULT now(),
    acknowledged BOOLEAN DEFAULT FALSE,
    acknowledged_by TEXT,
    acknowledged_at TIMESTAMPTZ
);
```

Toda alerta que sale por Slack/PagerDuty también se persiste aquí. Esto permite construir un dashboard con MTBF, MTTR y % de cumplimiento de SLA sin depender del histórico limitado de Airflow.

---

## 5. Observabilidad estructurada

### 5.1 Los tres niveles de observabilidad

La prueba pide registrar **tiempo inicio/fin, filas procesadas, filas rechazadas**. Lo implementamos en tres niveles complementarios:

| Nivel | Dónde vive | Qué responde |
|---|---|---|
| **Logs estructurados** | stdout del worker → Cloud Logging / ELK | "¿qué pasó en esta ejecución específica?" |
| **Métricas de runs** | `meta.pipeline_runs` (Postgres) | "¿cómo se comportó el pipeline las últimas N ejecuciones?" |
| **Airflow UI / Grafana** | Scheduler de Airflow + StatsD | "¿cómo está la salud global del orquestador?" |

### 5.2 La tabla `meta.pipeline_runs` como corazón

Cada tarea crítica deja una fila con:

```sql
batch_id -- UUID único para trazabilidad end-to-end
dag_id, task_id -- qué proceso
logical_date -- para qué ds lógico
started_at, ended_at, duration_seconds
rows_read -- total procesadas
rows_inserted
rows_updated
rows_rejected -- rechazadas por DQ
status -- running | success | failed
error_message -- si falló, por qué
dq_metrics -- JSONB con desglose (%nulos, huérfanos, etc.)
```

**Query de ejemplo** para detectar degradación de performance semana a semana:

```sql
SELECT
    logical_date,
    task_id,
    duration_seconds,
    rows_read,
    ROUND(rows_read / NULLIF(duration_seconds, 0), 0) AS rows_per_sec,
    rows_rejected,
    ROUND(100.0 * rows_rejected / NULLIF(rows_read, 0), 2) AS rejection_pct
FROM meta.pipeline_runs
WHERE dag_id = 'telemetry_ingestion'
  AND status = 'success'
  AND logical_date >= CURRENT_DATE - INTERVAL '14 days'
ORDER BY logical_date DESC, task_id;
```

**Query para alerta proactiva** (antes del SLA miss): si el task de hoy lleva más tiempo del p95 histórico + 2 desviaciones, probablemente va a incumplir:

```sql
WITH hist AS (
    SELECT
        task_id,
        percentile_cont(0.95) WITHIN GROUP (ORDER BY duration_seconds) AS p95,
        stddev(duration_seconds) AS sd
    FROM meta.pipeline_runs
    WHERE dag_id = 'telemetry_ingestion' AND status = 'success'
      AND logical_date >= CURRENT_DATE - INTERVAL '30 days'
    GROUP BY task_id
)
SELECT r.*, h.p95, h.sd
FROM meta.pipeline_runs r
JOIN hist h USING (task_id)
WHERE r.status = 'running'
  AND r.logical_date = CURRENT_DATE
  AND EXTRACT(EPOCH FROM (now() - r.started_at)) > (h.p95 + 2 * h.sd);
```

### 5.3 Logs estructurados (no strings concatenados)

En lugar de `log.info(f"cargué {n} filas")` usamos `structlog` con campos tipados:

```python
log.info(
    "bronze_load_completed",
    batch_id=str(batch_id),
    rows_read=rows_read,
    rows_loaded=rows_loaded,
    duration_s=duration,
    source_file=source.name,
)
```

Esto facilita filtrar en Cloud Logging / Kibana / Loki con queries tipo `batch_id="abc-123"` sin regex frágil.

---

## 6. Runbook ante un SLA miss

Cuando suena la alerta, el on-call sigue estos pasos:

1. **Reconocer la alerta** en Slack (emoji ) para evitar doble intervención.
2. **Abrir el dashboard de `meta.pipeline_runs`** y buscar el `batch_id` que está en estado `running`.
3. **Verificar la tarea atascada** en la Airflow UI con el `log_url` que viene en la alerta.
4. **Triaje rápido** según el síntoma:
    - `csv_to_bronze` lento → ¿volumen anormal?, ¿S3 lento?
    - `dq_gate` falló → ¿datos corruptos en origen?, revisar `quarantine.telemetry_rejected`
    - `bronze_to_silver` lento → ¿falta VACUUM?, ¿hay lock en Postgres?
5. **Decisión:** dejar correr / matar y reintentar / escalar a data eng owner.
6. **Post-mortem** dentro de las 24h si el SLA se incumplió de verdad (no solo estuvo cerca). Documentar en `docs/post-mortems/YYYY-MM-DD.md`.

Esto lo documento no porque el ejercicio lo pida, sino porque una alerta sin runbook termina siendo ruido que la gente silencia después de la tercera vez.
