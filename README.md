# Metadatos automáticos para Unity Catalog (Databricks)

Script para **automatizar la generación e inserción de comentarios de columnas** en tablas de Unity Catalog usando la función **`AI_QUERY`** de Databricks. Genera descripciones técnicas breves por columna y las aplica con `ALTER TABLE ... ALTER COLUMN ... COMMENT` o `COMMENT ON COLUMN` según el tipo de objeto.

## Contenido

- [Requisitos](#requisitos)
- [Permisos y runtime](#permisos-y-runtime)
- [Impacto en pipelines y jobs](#impacto-en-pipelines-y-jobs)
- [Uso](#uso)
- [Configuración](#configuración)
- [Comportamiento](#comportamiento)
- [Mejoras aplicadas](#mejoras-aplicadas)
- [Archivos](#archivos)

---

## Requisitos

- **Workspace de Databricks** con Unity Catalog habilitado.
- **Databricks Runtime 15.3 o superior** (recomendado 15.4+ para `ai_query` y `failOnError`).
- **Endpoint de Model Serving** configurado (p. ej. Foundation Model o modelo propio) y permiso **CAN QUERY** sobre el endpoint.
- **Spark session** (`spark`) disponible (ejecución en notebook o job de Databricks).

---

## Permisos y runtime

### Permisos en Unity Catalog

Para que el script pueda **escribir comentarios** en tablas/vistas del catálogo:

| Objeto | Permiso necesario |
|--------|--------------------|
| **Tablas** (managed, external, etc.) | Ser **owner** de la tabla o tener **`MODIFY`** sobre la tabla. |
| **Vistas** | Ser **owner** de la vista. |
| **Materialized views** | Ser **owner** o tener **`MODIFY`** según documentación de Databricks. |
| **Streaming tables** | Ser **owner** o tener **`MODIFY`**. |

Si no tienes el permiso adecuado, la ejecución del `ALTER` o `COMMENT ON` fallará con un error de permisos. El script **no comprueba permisos** de antemano; Databricks los valida al ejecutar cada DDL.

### Versión de runtime

- **`COMMENT ON COLUMN`** para vistas y tablas: soportado desde **Databricks Runtime 16.1**.
- **Comentarios en materialized views**: desde **Runtime 16.3** (según documentación).
- **`ai_query(..., failOnError = false)`**: requiere **Runtime 15.3+**.

Comprueba la versión de tu cluster o SQL warehouse antes de usar el script en entornos con restricciones de runtime.

---

## Impacto en pipelines y jobs

**Importante:** En Databricks, **guardar comentarios ejecuta un `ALTER` (o `COMMENT ON`) sobre el objeto**. Eso puede:

- **Afectar pipelines y jobs** que dependen de esas tablas (bloqueos o reintentos).
- **Interferir con escrituras concurrentes** en la misma tabla.

**Recomendaciones:**

1. Ejecutar el script en **ventanas de mantenimiento** o cuando el uso de las tablas sea bajo.
2. Usar **`ONLY_TABLE_NAME`** para limitar el alcance a tablas concretas y evitar tocar tablas críticas de pipelines.
3. Revisar qué tablas alimentan **Delta Live Tables**, jobs de ingesta o reportes antes de lanzar el script sobre un schema completo.
4. Siempre probar antes con **`DRY_RUN = True`** en un subset de tablas.

Documentación de referencia: [Add AI-generated comments to Unity Catalog objects](https://docs.databricks.com/aws/en/comments/ai-comments) (aviso sobre ALTER y pipelines).

---

## Uso

1. Abre un **notebook** en tu workspace de Databricks (Python).
2. Ajusta la **configuración** al inicio del script (`metadata_uc_ai.py`): `CATALOG`, `SCHEMA`, `AI_ENDPOINT`, `DRY_RUN`, etc.
3. Pega o importa el contenido del script y ejecuta la celda (o ejecuta el script como job).
4. Revisa los logs: columnas procesadas, omitidas y errores.

**Primera ejecución recomendada:** deja `DRY_RUN = True` y revisa el resumen; luego pon `DRY_RUN = False` para aplicar cambios reales.

---

## Configuración

| Variable | Descripción | Ejemplo |
|----------|-------------|---------|
| `CATALOG` | Catálogo de Unity Catalog. | `"main"` |
| `SCHEMA` | Schema (base de datos). | `"mi_schema"` |
| `ONLY_TABLE_NAME` | Si no es `None`, solo se procesa esa tabla. | `"clientes"` o `None` |
| `AI_ENDPOINT` | Nombre del endpoint de Model Serving. | `"databricks-claude-opus-4-1"` |
| `DRY_RUN` | `True`: no ejecuta DDL; solo simula y cuenta. | `True` / `False` |
| `MAX_COLS_PER_TABLE` | Máximo de columnas sin comentario por tabla. | `500` |
| `AI_BATCH_SIZE` | Columnas por llamada a `ai_query` (batch). | `25` |
| `AI_MAX_RETRIES` | Reintentos por batch si falla la llamada. | `2` |
| `AI_RETRY_BACKOFF_SEC` | Segundos de espera entre reintentos (evitar throttling). | `2` |
| `MAX_COMMENT_CHARS` | Longitud máxima del comentario final. | `140` |
| `KEY_COLS_CONTEXT_LIMIT` | Cuántas columnas se envían como contexto al modelo. | `12` |

**Script v2** (`metadata_uc_ai_v2.py`) añade:

| Variable | Descripción | Ejemplo |
|----------|-------------|---------|
| `ADD_TABLE_COMMENTS` | Si es `True`, también genera y aplica comentario a nivel de **tabla** cuando la tabla no tiene comentario. | `True` / `False` |
| `MAX_TABLE_COMMENT_CHARS` | Longitud máxima del comentario de tabla. | `200` |

---

## Comportamiento

1. **Descubrimiento:** Lee `system.information_schema.tables` y `columns` para el `CATALOG` y `SCHEMA` indicados y filtra columnas con `comment IS NULL`.
2. **Por tabla:** Agrupa por tabla, con límite `MAX_COLS_PER_TABLE`.
3. **Batch AI:** Para cada batch de `AI_BATCH_SIZE` columnas, construye un prompt por columna y llama a `ai_query(endpoint, prompt, failOnError = false)`.
4. **Calidad:** Normaliza la respuesta (una oración, sin comillas problemáticas, sin repetir el nombre de la columna) y aplica un límite de caracteres.
5. **DDL:** Según el tipo de objeto genera y ejecuta (si no es DRY_RUN):
   - Tablas → `ALTER TABLE ... ALTER COLUMN ... COMMENT '...'`
   - Materialized view → `ALTER MATERIALIZED VIEW ... ALTER COLUMN ... COMMENT '...'`
   - Streaming table → `ALTER STREAMING TABLE ... ALTER COLUMN ... COMMENT '...'`
   - View → `COMMENT ON COLUMN ... IS '...'`

Los comentarios se escapan correctamente para evitar SQL inválido (comillas simples).

**En la versión v2** (`metadata_uc_ai_v2.py`), si `ADD_TABLE_COMMENTS = True`:
- Para cada tabla sin comentario se genera primero un comentario de **tabla** (una frase describiendo la tabla y sus columnas) y se aplica con `COMMENT ON TABLE ... IS '...'`.
- Después se procesan las columnas sin comentario como en la versión base.

---

## Mejoras aplicadas

En la versión actual del script (`metadata_uc_ai.py`) se han aplicado, entre otras, las siguientes mejoras respecto a una versión base:

- **Sin `failOnError` en `ai_query` (limitación de Spark SQL)**  
  En Runtime 17.3 (y al ejecutar vía `spark.sql()`), el parser interpreta `failOnError = false` como una columna llamada `failOnError`, provocando `UNRESOLVED_COLUMN`. Por eso el script usa la firma de dos argumentos `ai_query(endpoint, prompt)`. Si una fila falla, falla el batch completo y se aplican **reintentos con backoff**; no se usa manejo por fila.

- **Backoff entre reintentos**  
  Si un batch falla, antes de reintentar se espera `AI_RETRY_BACKOFF_SEC` segundos para reducir throttling del endpoint.

- **Claridad de logs en DRY_RUN**  
  En modo simulación, los mensajes indican explícitamente “(simulación)” y “se aplicarían” / “simularían aplicarse” en lugar de “se actualizaron”, para no confundir con una ejecución real.

- **Documentación**  
  Este README incluye requisitos, permisos, runtime, impacto en pipelines/jobs y uso, alineado con la documentación oficial de Databricks.

---

## Archivos

| Archivo | Descripción |
|---------|-------------|
| `metadata_uc_ai.py` | Script principal: solo comentarios de **columnas** con AI. |
| `metadata_uc_ai_v2.py` | Versión extendida: comentarios de **tabla** (opcional con `ADD_TABLE_COMMENTS`) y de columnas. |
| `metadata.py` | Versión anterior/referencia del script (sin failOnError, backoff ni mensajes de simulación). |
| `README.md` | Este documento: requisitos, permisos, impacto en pipelines, uso y mejoras. |

---

## Referencias

- [COMMENT ON \| Databricks](https://docs.databricks.com/en/sql/language-manual/sql-ref-syntax-ddl-comment.html)
- [ALTER TABLE ... COLUMN clause \| Databricks](https://docs.databricks.com/en/sql/language-manual/sql-ref-syntax-ddl-alter-table-manage-column.html)
- [ai_query function \| Databricks](https://docs.databricks.com/aws/en/sql/language-manual/functions/ai_query)
- [Add AI-generated comments to Unity Catalog objects \| Databricks](https://docs.databricks.com/aws/en/comments/ai-comments)
