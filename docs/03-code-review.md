# 03 · Code Review · Guía técnica para Data Engineers Jr.

> Cómo realizo un code review a un Data Engineer Jr. que está usando `SELECT *` y cargando todos los datos en memoria de Airflow.

## Filosofía del review

Antes de entrar en el detalle técnico, mi enfoque de code review parte de cuatro principios:

1. **Revisar el código, no a la persona.** Los comentarios van sobre líneas concretas, no sobre "habilidades" del autor. Nunca uso "tú hiciste mal X" — uso "esta línea tiene el problema X por razón Y".
2. **Explicar el por qué, no solo el qué.** Un Jr. que solo recibe "cambia esto" no aprende. Un Jr. que recibe "cambia esto porque con 50M filas el worker va a OOM en producción y yo ya lo viví" aprende a razonar como senior.
3. **Ofrecer alternativas concretas, no solo señalar errores.** Cada comentario que señala un problema viene acompañado de un ejemplo de código correcto.
4. **Separar lo bloqueante de lo estilístico.** Uso prefijos: `[blocking]`, `[suggestion]`, `[nit]`, `[question]`. Así el Jr. sabe qué tiene que cambiar sí o sí vs qué es opinión.

---

## El PR en cuestión

Supongamos que el Jr. abrió un PR con un task así:

```python
# ANTI-PATTERN · NO HACER ESTO
import pandas as pd
from airflow.providers.postgres.hooks.postgres import PostgresHook

def load_telemetry_to_silver(**context):
    hook = PostgresHook(postgres_conn_id="castor_dwh_postgres")
    df = hook.get_pandas_df("SELECT * FROM bronze.telemetry_raw")

    df = df[df["device_id"].notnull()]
    df["event_ts"] = pd.to_datetime(df["event_ts"])

    for _, row in df.iterrows():
        hook.run(
            f"INSERT INTO silver.telemetry VALUES "
            f"('{row['device_id']}', '{row['event_ts']}', ...)"
        )
```

Este código tiene **seis problemas graves**. Paso por cada uno como lo pondría en el PR real.

---

## Comentarios del review

### `[blocking]` — Problema #1: `SELECT *` sobre tabla particionada de 50M filas

```python
df = hook.get_pandas_df("SELECT * FROM bronze.telemetry_raw")
```

**Por qué es bloqueante:**

- **Trae TODO el histórico** de la tabla, no solo el día que estás procesando. Con 50M filas/mes, en 6 meses estás tratando de materializar 300M filas en un `DataFrame`.
- **Rompe el partition pruning** que ganamos particionando Bronze por `event_date`. El planner de Postgres ya no puede descartar particiones porque no hay filtro.
- **`SELECT *` incluye columnas internas de metadata** (`_batch_id`, `_row_hash`, `_extra_columns`) que no necesitas y que además son JSONB pesados.
- **Se rompe silenciosamente ante evolución de esquema**: si mañana agregas una columna en Bronze, tu código de abajo asume un orden posicional que ya no corresponde.

**Alternativa correcta:**

```python
query = """
    SELECT device_id, event_ts, event_date, metric_name, metric_value, payload
    FROM bronze.telemetry_raw
    WHERE event_date = %(ds)s
      AND _batch_id = %(batch_id)s
"""
```

**Regla general que le daría al Jr.:** *"Enumerar las columnas que necesitas es un contrato con tu yo del futuro. `SELECT *` es delegarle a Postgres una decisión que debería ser tuya."*

---

### `[blocking]` — Problema #2: Cargar el resultado completo en memoria del worker

```python
df = hook.get_pandas_df("SELECT * FROM bronze.telemetry_raw")
```

**Por qué es bloqueante:**

- `get_pandas_df()` **materializa el resultado completo** en memoria del worker de Airflow.
- A 1.6M filas/día con ~10 columnas, pandas consume fácilmente **varios GB** (overhead del dtype `object`, índices, copias intermedias).
- Los workers de Airflow típicamente tienen **1–2 GB de RAM**. Con esto el worker va a OOM y el task falla con un error que no parece venir del código — parece "infra rota".
- El OOM **mata no solo este task, sino a todos los tasks corriendo en el mismo worker**, lo cual es peor que un fallo aislado.

**Alternativa correcta:** dejar que Postgres haga el trabajo pesado y usar el worker solo para orquestar:

```python
# Opción A (la mejor): hacer el merge del lado de Postgres
hook.run("""
    INSERT INTO silver.telemetry (device_id, event_ts, event_date, ...)
    SELECT device_id, event_ts::timestamptz, event_date, ...
    FROM bronze.telemetry_raw
    WHERE event_date = %(ds)s
      AND _batch_id = %(batch_id)s
    ON CONFLICT (device_id, event_ts, metric_name) DO UPDATE SET
        metric_value = EXCLUDED.metric_value,
        _updated_at = now()
""", parameters={"ds": ds, "batch_id": batch_id})

# Opción B (si realmente necesitas lógica Python): server-side cursor en streaming
with hook.get_conn() as conn:
    with conn.cursor(name="stream_cursor") as cur: # ← cursor con nombre = server-side
        cur.itersize = 10_000
        cur.execute(query, {"ds": ds, "batch_id": batch_id})
        for row in cur:
            process(row) # una fila a la vez, memoria constante
```

**Regla general para el Jr.:** *"Airflow orquesta, Postgres procesa. Si te encuentras trayendo datos al worker para luego re-empujarlos, probablemente la transformación debe vivir en SQL."*

Este punto lo menciona además el criterio de evaluación de la prueba: hay que evitar explícitamente cargar todo en memoria de Airflow.

---

### `[blocking]` — Problema #3: SQL injection vía f-strings

```python
hook.run(
    f"INSERT INTO silver.telemetry VALUES "
    f"('{row['device_id']}', '{row['event_ts']}', ...)"
)
```

**Por qué es bloqueante:**

- Un `device_id` con una comilla simple (legítimo o malicioso) rompe el SQL. En el mejor caso es un error de parsing; en el peor es una inyección.
- Los valores `NULL` se vuelven el string literal `"None"` en lugar de `NULL` de SQL → metes datos corruptos.
- Los timestamps se formatean con `str()` de pandas, que a veces produce formatos que Postgres no parsea.

**Alternativa correcta:** usar **parámetros**, siempre:

```python
hook.run(
    """
    INSERT INTO silver.telemetry (device_id, event_ts, metric_name, metric_value)
    VALUES (%s, %s, %s, %s)
    """,
    parameters=(row["device_id"], row["event_ts"], row["metric_name"], row["metric_value"]),
)
```

O mejor aún, usar `execute_values` de psycopg2 para batch inserts.

**Regla absoluta para el Jr.:** *"Nunca construyas SQL con f-strings o concatenación de strings. Siempre parámetros. Siempre. Esto no es opinión, es la diferencia entre un pipeline que funciona y una brecha de seguridad."*

---

### `[blocking]` — Problema #4: Insertar fila por fila con `.iterrows()`

```python
for _, row in df.iterrows():
    hook.run("INSERT ...")
```

**Por qué es bloqueante:**

- **1.6M `INSERT` individuales** = 1.6M round-trips TCP al servidor Postgres. Un round-trip son ~0.5ms en red interna, así que esto tarda **≥13 minutos solo en latencia de red**, ignorando el trabajo real.
- Cada `INSERT` solo es una transacción implícita. Postgres hace fsync del WAL por cada uno → IO destrozado.
- `df.iterrows()` en pandas **es el anti-pattern más conocido** de la librería. Hasta la documentación de pandas te dice que no lo uses.

**Alternativas correctas en orden de preferencia:**

1. **`INSERT INTO ... SELECT FROM ...`** del lado del servidor (ver Problema #2, Opción A). Es O(1) desde el punto de vista del worker.
2. **`COPY FROM`** vía `copy_expert` para carga bulk desde archivo.
3. **`psycopg2.extras.execute_values`** para chunks de 1000–10000 filas por llamada cuando realmente necesitas inserción iterada.

**Regla general para el Jr.:** *"Si ves un loop que hace una operación de DB dentro, párate y pregúntate: ¿puedo hacer esto en una sola sentencia del lado del servidor? 9 de cada 10 veces la respuesta es sí."*

---

### `[blocking]` — Problema #5: No es idempotente

El PR no tiene **ningún mecanismo de deduplicación**. Si Airflow reintenta el task (lo cual va a pasar, los retries son parte de la vida), vas a tener registros duplicados en Silver.

**Alternativa correcta:** la misma del UPSERT del Problema #2, usando `ON CONFLICT (pk) DO UPDATE`. Además:

- **Protección de watermark**: añadir `WHERE silver.telemetry._updated_at < EXCLUDED._updated_at` para no sobreescribir registros más nuevos con datos antiguos durante un backfill.
- **Filtro por `_batch_id`** en la lectura: cada run procesa solo lo que él ingestó.

**Regla general para el Jr.:** *"Todo task de Airflow debe pasar la prueba del 'run me dos veces seguidas'. Si el segundo run cambia el estado del DWH respecto al primero, el task no es idempotente y hay que arreglarlo antes de mergear."*

---

### `[suggestion]` — Problema #6: Sin logging, sin observabilidad, sin manejo de errores

El código no registra **nada**: ni cuántas filas procesó, ni cuánto tardó, ni si hubo errores. Si esto falla a las 3 AM, el on-call no tiene contexto para triagear.

**Alternativa correcta:** seguir el patrón del resto del pipeline (ver `CastorPostgresHook.register_run_start/end`):

```python
hook.register_run_start(batch_id=batch_id, dag_id=..., task_id=..., ...)
try:
    result = do_the_work()
    hook.register_run_end(
        batch_id=batch_id,
        status="success",
        rows_read=result.rows_read,
        rows_inserted=result.inserted,
    )
except Exception as exc:
    hook.register_run_end(batch_id=batch_id, status="failed", error_message=str(exc))
    raise # IMPORTANTE: re-lanzar para que Airflow marque el task como failed
```

Esto alimenta `meta.pipeline_runs` y hace que el task sea observable desde el dashboard sin esfuerzo adicional.

---

## Cierre del review

Después de dejar los 6 comentarios, el mensaje final del PR sería algo así:

> Gracias por el PR! Hay varios temas que vale la pena corregir antes del merge — los marqué como `[blocking]` los que no pueden quedar como están, y `[suggestion]` los que son mejoras.
>
> Los dos más críticos son el `SELECT *` y el cargar todo a memoria del worker. Con el volumen de Bronze (50M/mes) esto va a fallar en producción con un OOM silencioso — no en dev porque hay poco dato. Es el típico bug que pasa el PR review pero explota la primera vez que se llena el DWH.
>
> Te dejé el patrón correcto en los comentarios con código concreto. El resumen es: **deja que Postgres haga el trabajo pesado, Airflow solo orquesta.** Si quieres le damos una pasada juntos en una sesión de 30 min antes de que hagas los cambios, así no peleas contra esto solo.
>
> También te recomiendo revisar `plugins/operators/bronze_to_silver_operator.py` del repo principal — ahí está implementado el patrón correcto y puedes usarlo como referencia para este task.

**Por qué cierro así:**

- Reconozco el trabajo ("gracias por el PR").
- Explico el riesgo real con contexto de producción ("OOM silencioso que pasa el review pero explota cuando crece el dato").
- Ofrezco ayuda en vivo en lugar de dejarlo solo con 6 comentarios intimidantes.
- Le apunto al ejemplo correcto que ya existe en el repo, para que aprenda por comparación.

Un code review no termina cuando publicas los comentarios — termina cuando el Jr. entiende por qué y sale mejor ingeniero de la conversación.
