# Databricks notebook source
# MAGIC %md
# MAGIC # 1 · Bronce — Producto Comercial
# MAGIC
# MAGIC **Qué hace:** carga con `COPY INTO` los CSV nuevos de cada carpeta del volumen a su tabla de bronce, guardando el dato
# MAGIC tal como llega (todo como texto) más las columnas de control `_archivo` y `_fecha_ingesta`.
# MAGIC
# MAGIC - **Idempotencia:** `COPY INTO` recuerda los archivos que ya cargó; una segunda ejecución sin archivos nuevos no carga nada.
# MAGIC - **Schema evolution:** desde el día 6 los productos traen `marca`. `mergeSchema` en `FORMAT_OPTIONS` y `COPY_OPTIONS`
# MAGIC   agrega la columna sin fallar; las filas anteriores quedan con `marca` en `NULL`.
# MAGIC - **Punto extra:** publica con `dbutils.jobs.taskValues` cuántos archivos y filas cargó, para que el job decida con un
# MAGIC   If/else si ejecuta plata y oro.
# MAGIC
# MAGIC **Lee:** `/Volumes/<catalogo>/landing/<volumen>/{clientes,productos,ventas}/`.
# MAGIC
# MAGIC **Escribe:** `<catalogo>.bronce.clientes`, `<catalogo>.bronce.productos`, `<catalogo>.bronce.ventas`.

# COMMAND ----------

dbutils.widgets.text("catalogo", "comercial", "Catálogo")
dbutils.widgets.text("volumen", "archivos", "Volumen de llegada")

catalogo = dbutils.widgets.get("catalogo")
volumen = dbutils.widgets.get("volumen")
ruta_volumen = f"/Volumes/{catalogo}/landing/{volumen}"

# COMMAND ----------

# MAGIC %md
# MAGIC ## COPY INTO por carpeta

# COMMAND ----------

def archivos_en(tabla_completa):
    """Archivos distintos ya cargados en una tabla de bronce (0 si aún no tiene columnas)."""
    try:
        return spark.table(tabla_completa).select("_archivo").distinct().count()
    except Exception:
        return 0


resumen = []
filas_cargadas = 0
archivos_cargados = 0

for tabla in ["clientes", "productos", "ventas"]:
    archivos_antes = archivos_en(f"{catalogo}.bronce.{tabla}")

    resultado = spark.sql(f"""
        COPY INTO {catalogo}.bronce.{tabla}
        FROM (
          SELECT *,
                 _metadata.file_name AS _archivo,
                 current_timestamp() AS _fecha_ingesta
          FROM '{ruta_volumen}/{tabla}/'
        )
        FILEFORMAT = CSV
        FORMAT_OPTIONS ('header' = 'true', 'mergeSchema' = 'true')
        COPY_OPTIONS ('mergeSchema' = 'true')
    """).first().asDict()

    insertadas = int(resultado.get("num_inserted_rows") or 0)
    archivos = archivos_en(f"{catalogo}.bronce.{tabla}") - archivos_antes

    filas_cargadas += insertadas
    archivos_cargados += archivos
    resumen.append((tabla, archivos, insertadas))

display(spark.createDataFrame(resumen, "Tabla STRING, ArchivosCargados INT, FilasCargadas INT"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Publicar cuántos archivos llegaron (para el If/else del job)

# COMMAND ----------

dbutils.jobs.taskValues.set(key="archivos_cargados", value=archivos_cargados)
dbutils.jobs.taskValues.set(key="filas_cargadas", value=filas_cargadas)

print(f"Archivos cargados: {archivos_cargados} | Filas cargadas: {filas_cargadas}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Conteo actual de bronce

# COMMAND ----------

display(spark.sql(f"""
  SELECT 'bronce.clientes'  AS Tabla, COUNT(*) AS Filas FROM {catalogo}.bronce.clientes
  UNION ALL
  SELECT 'bronce.productos' AS Tabla, COUNT(*) AS Filas FROM {catalogo}.bronce.productos
  UNION ALL
  SELECT 'bronce.ventas'    AS Tabla, COUNT(*) AS Filas FROM {catalogo}.bronce.ventas
"""))
