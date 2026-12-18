# Databricks notebook source
# MAGIC %md
# MAGIC # 1 · Bronce — Producto Telemetría
# MAGIC
# MAGIC **Qué hace:** lee el volumen de llegada como un **stream de archivos CSV** con esquema explícito (`StructType`) y agrega
# MAGIC las lecturas nuevas a `bronce.lecturas`, con las columnas de control `_archivo` y `_fecha_ingesta`.
# MAGIC
# MAGIC - `trigger(availableNow=True)` + `awaitTermination()`: procesa los archivos nuevos y termina (es el trigger que admite
# MAGIC   serverless; `processingTime` falla con `INFINITE_STREAMING_TRIGGER_NOT_SUPPORTED`).
# MAGIC - El **checkpoint** recuerda qué archivos ya leyó: aunque el job corra muchas veces, cada archivo entra una sola vez.
# MAGIC
# MAGIC **Lee:** `/Volumes/<catalogo>/landing/<volumen>/`.
# MAGIC
# MAGIC **Escribe:** `<catalogo>.bronce.lecturas` y el checkpoint `bronce_lecturas`.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType

dbutils.widgets.text("catalogo", "telemetria", "Catálogo")
dbutils.widgets.text("volumen", "eventos", "Volumen de llegada")
dbutils.widgets.text("volumen_checkpoints", "checkpoints", "Volumen de checkpoints")

catalogo = dbutils.widgets.get("catalogo")
volumen = dbutils.widgets.get("volumen")
volumen_checkpoints = dbutils.widgets.get("volumen_checkpoints")

ruta_llegada = f"/Volumes/{catalogo}/landing/{volumen}/"
ruta_checkpoint = f"/Volumes/{catalogo}/bronce/{volumen_checkpoints}/bronce_lecturas"
tabla_bronce = f"{catalogo}.bronce.lecturas"

# COMMAND ----------

lecturas_schema = StructType([
    StructField("lectura_id", StringType(), nullable=True),
    StructField("dispositivo_id", StringType(), nullable=True),
    StructField("fecha_lectura", StringType(), nullable=True),
    StructField("temperatura", StringType(), nullable=True),
    StructField("humedad", StringType(), nullable=True),
])

# COMMAND ----------

consulta = (
    spark.readStream.format("csv")
    .option("header", "true")
    .schema(lecturas_schema)
    .load(ruta_llegada)
    .withColumn("_archivo", F.col("_metadata.file_name"))
    .withColumn("_fecha_ingesta", F.current_timestamp())
    .writeStream
    .option("checkpointLocation", ruta_checkpoint)
    .trigger(availableNow=True)
    .toTable(tabla_bronce)
)
consulta.awaitTermination()

# COMMAND ----------

display(spark.sql(f"""
  SELECT _archivo AS Archivo, COUNT(*) AS Filas, MAX(_fecha_ingesta) AS FechaIngesta
  FROM {tabla_bronce}
  GROUP BY _archivo
  ORDER BY _archivo
"""))
