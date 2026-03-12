"""
Automated table and column comment generation for Unity Catalog (Databricks).
Uses AI_QUERY to suggest comments and applies COMMENT ON TABLE / ALTER COLUMN as appropriate.
v2: añade opción ADD_TABLE_COMMENTS para generar también comentarios a nivel de tabla.
"""
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType
import re
import time
from datetime import datetime

# =========================
# Config
# =========================
CATALOG = "main"
SCHEMA  = "dbdemos_lhm_miguel_jimenez2"
ONLY_TABLE_NAME = None               # e.g. "clientes" o None

ADD_TABLE_COMMENTS = True            # True = también genera comentario para la tabla si no tiene

AI_ENDPOINT = "databricks-claude-opus-4-1"
DRY_RUN = False                       # True = no ejecuta cambios; False = ejecuta ALTER/COMMENT

MAX_COLS_PER_TABLE = 500
AI_BATCH_SIZE = 25
AI_MAX_RETRIES = 2
AI_RETRY_BACKOFF_SEC = 2              # segundos entre reintentos (evitar throttling)

MAX_COMMENT_CHARS = 140               # hard cap del comment de columna
MAX_TABLE_COMMENT_CHARS = 200         # hard cap del comment de tabla (puede ser más largo)
KEY_COLS_CONTEXT_LIMIT = 12           # cuántas columnas mandar como contexto

# =========================
# Logging
# =========================
def log(msg, emoji="🧩"):
    print(f"{emoji} [{datetime.now().strftime('%H:%M:%S')}] {msg}")

# =========================
# Helpers
# =========================
def fqtn(catalog, schema, name):
    return f"`{catalog}`.`{schema}`.`{name}`"

def sql_escape_literal(s: str) -> str:
    return (s or "").replace("'", "''")

def normalize_comment(s: str, max_chars: int = MAX_COMMENT_CHARS) -> str:
    if not s:
        return ""
    s = s.strip()
    s = re.sub(r"\s+", " ", s)
    s = re.sub(r"[\"`]+", "", s)
    # primera oración
    s = re.split(r"(?<=[.!?])\s+", s)[0].strip()
    # hard cap
    if len(s) > max_chars:
        s = s[:max_chars].rstrip()
        s = re.sub(r"[,\.;:\-]\s*$", "", s)
    return s

def contains_column_name(comment: str, column_name: str) -> bool:
    if not comment or not column_name:
        return False
    return column_name.lower() in comment.lower()

def ddl_for_table_comment(full_name_sql: str, comment: str) -> str:
    cmt = sql_escape_literal(comment)
    return f"COMMENT ON TABLE {full_name_sql} IS '{cmt}'"

def ddl_for_column_comment(table_type: str, full_name_sql: str, col_name: str, comment: str) -> str:
    cmt = sql_escape_literal(comment)
    col = f"`{col_name}`"
    t = (table_type or "").upper()

    if t in ("MANAGED", "EXTERNAL", "MANAGED_SHALLOW_CLONE", "FOREIGN"):
        return f"ALTER TABLE {full_name_sql} ALTER COLUMN {col} COMMENT '{cmt}'"
    if t == "MATERIALIZED_VIEW":
        return f"ALTER MATERIALIZED VIEW {full_name_sql} ALTER COLUMN {col} COMMENT '{cmt}'"
    if t == "STREAMING_TABLE":
        return f"ALTER STREAMING TABLE {full_name_sql} ALTER COLUMN {col} COMMENT '{cmt}'"
    if t == "VIEW":
        return f"COMMENT ON COLUMN {full_name_sql}.{col} IS '{cmt}'"

    return f"COMMENT ON COLUMN {full_name_sql}.{col} IS '{cmt}'"

# =========================
# Prompts
# =========================
def build_table_prompt(catalog, schema, table_name, table_type, columns_preview):
    return f"""
Genera un comentario de metadatos para una tabla/vista en un DWH (técnico y breve).

Objeto: {catalog}.{schema}.{table_name} (tipo={table_type})
Columnas (resumen): {columns_preview}

Reglas:
- 1 sola oración describiendo para qué sirve la tabla y qué datos contiene.
- Máximo 25 palabras O 200 caracteres.
- Sin ejemplos, sin listas. No repitas el nombre de la tabla.
Salida: solo el comentario (sin comillas).
""".strip()

def build_prompt_v3_es(catalog, schema, table_name, table_type, column_name, data_type, key_cols_preview):
    return f"""
Genera un comentario de metadatos para una columna en un DWH (técnico y breve).

Objeto: {catalog}.{schema}.{table_name} (tipo={table_type})
Columna: {column_name} ({data_type})
Contexto (columnas clave): {key_cols_preview}

Reglas:
- 1 sola oración.
- Máximo 12 palabras O 120 caracteres.
- Sin ejemplos, sin listas, sin introducciones.
- No repitas el nombre exacto de la columna.
- Enfócate en significado + uso típico (joins, métricas, filtros).
Salida: solo el comentario (sin comillas).
""".strip()

# =========================
# Schema explícito para batch de AI (columnas)
# =========================
AI_BATCH_SCHEMA = StructType([
    StructField("column_name", StringType(), True),
    StructField("data_type", StringType(), True),
    StructField("prompt", StringType(), True),
])

# =========================
# 1) Leer system tables
# =========================
log(f"Scope: {CATALOG}.{SCHEMA}" + (f".{ONLY_TABLE_NAME}" if ONLY_TABLE_NAME else ""), "🎯")
if ADD_TABLE_COMMENTS:
    log("ADD_TABLE_COMMENTS=True: se generarán también comentarios de tabla cuando falten.", "📋")

tables_df = spark.sql(f"""
SELECT table_catalog, table_schema, table_name, table_type, comment AS table_comment
FROM system.information_schema.tables
WHERE table_catalog = '{CATALOG}'
  AND table_schema  = '{SCHEMA}'
  {f"AND table_name = '{ONLY_TABLE_NAME}'" if ONLY_TABLE_NAME else ""}
""")

# Todas las columnas (para contexto de comentario de tabla)
all_columns_df = spark.sql(f"""
SELECT table_catalog, table_schema, table_name, column_name, data_type, ordinal_position
FROM system.information_schema.columns
WHERE table_catalog = '{CATALOG}'
  AND table_schema  = '{SCHEMA}'
  {f"AND table_name = '{ONLY_TABLE_NAME}'" if ONLY_TABLE_NAME else ""}
ORDER BY table_name, ordinal_position
""")

cols_df = spark.sql(f"""
SELECT table_catalog, table_schema, table_name, column_name, data_type, ordinal_position, comment
FROM system.information_schema.columns
WHERE table_catalog = '{CATALOG}'
  AND table_schema  = '{SCHEMA}'
  {f"AND table_name = '{ONLY_TABLE_NAME}'" if ONLY_TABLE_NAME else ""}
  AND comment IS NULL
""")

work_df = (
    cols_df.alias("c")
    .join(tables_df.alias("t"), ["table_catalog", "table_schema", "table_name"], "inner")
    .select("table_catalog", "table_schema", "table_name", "table_type", "column_name", "data_type", "ordinal_position")
)

# Sin nada que hacer: ni tablas sin comentario ni columnas sin comentario
has_table_work = ADD_TABLE_COMMENTS and tables_df.filter(F.col("table_comment").isNull()).limit(1).count() > 0
has_column_work = work_df.limit(1).count() > 0
if not has_table_work and not has_column_work:
    log("No hay tablas ni columnas con comment NULL en este scope.", "✅")
    raise SystemExit()

# Lista de tablas a procesar (con table_comment para decidir si añadir comentario de tabla)
if ADD_TABLE_COMMENTS:
    target_table_rows = list(tables_df.select("table_catalog", "table_schema", "table_name", "table_type", "table_comment").orderBy("table_name").collect())
else:
    target_table_rows = [row.asDict() for row in work_df.select("table_catalog", "table_schema", "table_name", "table_type").distinct().orderBy("table_name").collect()]
    for r in target_table_rows:
        r["table_comment"] = None

# =========================
# 2) Procesar por tabla: comentario de tabla (opcional) + columnas
# =========================
grand_planned = 0
grand_applied = 0
grand_applied_tables = 0
grand_skipped = 0
grand_errors = 0

for row in target_table_rows:
    tc = row["table_catalog"]
    ts = row["table_schema"]
    tn = row["table_name"]
    tt = row["table_type"]
    table_comment = row["table_comment"]
    full_name = fqtn(tc, ts, tn)

    # ----- Comentario de tabla (si está activo y la tabla no tiene comentario) -----
    if ADD_TABLE_COMMENTS and (table_comment is None or (isinstance(table_comment, str) and not table_comment.strip())):
        table_cols = (
            all_columns_df.filter((F.col("table_catalog") == tc) & (F.col("table_schema") == ts) & (F.col("table_name") == tn))
            .orderBy("ordinal_position")
            .select("column_name", "data_type")
            .limit(30)
            .collect()
        )
        columns_preview = ", ".join([f"{r['column_name']}:{r['data_type']}" for r in table_cols]) or "(sin columnas)"
        prompt = build_table_prompt(tc, ts, tn, tt, columns_preview)

        remaining = AI_MAX_RETRIES + 1
        raw_table_comment = None
        last_err = None
        while remaining > 0 and raw_table_comment is None:
            try:
                single_df = spark.createDataFrame([{"prompt": prompt}])
                single_df.createOrReplaceTempView("tmp_table_prompt")
                result_df = spark.sql(f"""
                    SELECT ai_query('{AI_ENDPOINT}', prompt) AS suggested_comment
                    FROM tmp_table_prompt
                """)
                raw_table_comment = result_df.collect()[0]["suggested_comment"]
            except Exception as e:
                last_err = e
                remaining -= 1
                if remaining > 0:
                    log(f"{tn}: reintento comentario tabla (quedan {remaining}), esperando {AI_RETRY_BACKOFF_SEC}s...", "🔁")
                    time.sleep(AI_RETRY_BACKOFF_SEC)
                else:
                    grand_errors += 1
                    log(f"{tn}: falló comentario de tabla -> {str(last_err)[:120]}", "🧯")

        if raw_table_comment is not None:
            cmt_table = normalize_comment((raw_table_comment or "").strip(), MAX_TABLE_COMMENT_CHARS)
            if cmt_table:
                ddl_table = ddl_for_table_comment(full_name, cmt_table)
                if DRY_RUN:
                    grand_applied_tables += 1
                    log(f"{tn}: (simulación) se aplicaría comentario de tabla.", "📋")
                else:
                    try:
                        spark.sql(ddl_table)
                        grand_applied_tables += 1
                        log(f"{tn}: comentario de tabla aplicado.", "📋")
                    except Exception as e:
                        grand_errors += 1
                        log(f"{tn}: error aplicando comentario tabla -> {str(e)[:120]}", "🧯")

    # ----- Columnas sin comentario -----
    tcols_df = (
        work_df.filter((F.col("table_catalog") == tc) & (F.col("table_schema") == ts) & (F.col("table_name") == tn))
        .orderBy("ordinal_position")
        .limit(MAX_COLS_PER_TABLE)
    )
    tcols_rows = tcols_df.select("column_name", "data_type", "ordinal_position").collect()
    n_cols = len(tcols_rows)

    if n_cols == 0:
        if ADD_TABLE_COMMENTS and (table_comment is None or (isinstance(table_comment, str) and not table_comment.strip())):
            pass  # ya logueado arriba
        continue

    log(f"{tn}: columnas sin comment = {n_cols} ({tt})", "🔍")

    key_preview = ", ".join([f"{r['column_name']}:{r['data_type']}" for r in tcols_rows[:KEY_COLS_CONTEXT_LIMIT]]) or ""
    ai_candidates = [(r["column_name"], r["data_type"]) for r in tcols_rows]
    grand_planned += len(ai_candidates)
    applied = 0
    skipped = 0
    errors = 0

    for i in range(0, len(ai_candidates), AI_BATCH_SIZE):
        batch = ai_candidates[i : i + AI_BATCH_SIZE]
        batch_df = spark.createDataFrame(
            [
                {
                    "column_name": (c or ""),
                    "data_type": (dt or ""),
                    "prompt": (build_prompt_v3_es(tc, ts, tn, tt, c, dt, key_preview) or ""),
                }
                for (c, dt) in batch
            ],
            schema=AI_BATCH_SCHEMA,
        )
        batch_df.createOrReplaceTempView("tmp_ai_batch")

        remaining = AI_MAX_RETRIES + 1
        rows = None
        last_err = None
        while remaining > 0 and rows is None:
            try:
                suggested_df = spark.sql(f"""
                SELECT
                  column_name,
                  data_type,
                  ai_query('{AI_ENDPOINT}', prompt) AS suggested_comment
                FROM tmp_ai_batch
                """)
                rows = suggested_df.collect()
            except Exception as e:
                last_err = e
                remaining -= 1
                if remaining > 0:
                    log(f"{tn}: reintento AI batch (quedan {remaining}), esperando {AI_RETRY_BACKOFF_SEC}s...", "🔁")
                    time.sleep(AI_RETRY_BACKOFF_SEC)
                else:
                    errors += len(batch)
                    grand_errors += len(batch)
                    log(f"{tn}: batch falló -> {str(last_err)[:180]}", "🧯")

        if rows is None:
            continue

        for r in rows:
            col = r["column_name"]
            dt = r["data_type"]
            raw = (r["suggested_comment"] or "").strip()
            cmt = normalize_comment(raw)

            if (not cmt) or contains_column_name(cmt, col):
                skipped += 1
                grand_skipped += 1
                continue

            ddl = ddl_for_column_comment(tt, full_name, col, cmt)
            if DRY_RUN:
                applied += 1
            else:
                try:
                    spark.sql(ddl)
                    applied += 1
                except Exception as e:
                    errors += 1
                    grand_errors += 1

    grand_applied += applied
    if DRY_RUN:
        log(f"{tn}: (simulación) se aplicarían {applied} comentarios de columna (omitidas {skipped}, errores {errors})", "✅")
    else:
        log(f"{tn}: se actualizaron {applied} columnas (omitidas {skipped}, errores {errors})", "✅")

# =========================
# 3) Resumen final
# =========================
if DRY_RUN:
    log(f"Resumen (DRY_RUN): tablas con comentario simulado={grand_applied_tables}, columnas simularían={grand_applied}, omitidas={grand_skipped}, errores={grand_errors}", "📌")
    log("Pon DRY_RUN=False para aplicar cambios reales.", "👉")
else:
    log(f"Resumen: tablas con comentario={grand_applied_tables}, columnas aplicadas={grand_applied}, omitidas={grand_skipped}, errores={grand_errors}", "📌")
