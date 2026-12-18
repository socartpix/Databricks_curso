# Databricks notebook source
# MAGIC %md
# MAGIC # 2 · Plata — Producto Telemetría
# MAGIC
# MAGIC **Qué hace:** lee `bronce.lecturas` como stream (`spark.readStream.table`) con `availableNow` y su propio checkpoint, y en
# MAGIC `foreachBatch` aplica a cada micro-batch:
# MAGIC
# MAGIC | Regla | Qué hace |
# MAGIC |---|---|
# MAGIC | Limpieza | `DispositivoId` en minúscula y sin espacios; `FechaLectura` a `TIMESTAMP`; `Temperatura` y `Humedad` a `DOUBLE` |
# MAGIC | Descarte | Temperatura vacía o fuera de −40 a 80 °C |
# MAGIC | Duplicados | Una fila por `LecturaId` dentro del micro-batch; contra la tabla, `MERGE … WHEN NOT MATCHED THEN INSERT` |
# MAGIC | Columna calculada | `EstadoTermico` = `Alerta` si la temperatura pasa de 30 °C; si no, `Normal` |
# MAGIC
# MAGIC `plata.lecturas` ya existe con esquema explícito (ver `0.Nb_Configuracion`): el schema enforcement de Delta rechaza
# MAGIC cualquier escritura que no coincida.
# MAGIC
# MAGIC **Lee:** `<catalogo>.bronce.lecturas`.
# MAGIC
# MAGIC **Escribe:** `<catalogo>.plata.lecturas` y el checkpoint `plata_lecturas`.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql import Window

dbutils.widgets.text("catalogo", "telemetria", "Catálogo")
dbutils.widgets.text("volumen_checkpoints", "checkpoints", "Volumen de checkpoints")

catalogo = dbutils.widgets.get("catalogo")
volumen_checkpoints = dbutils.widgets.get("volumen_checkpoints")

tabla_bronce = f"{catalogo}.bronce.lecturas"
tabla_plata = f"{catalogo}.plata.lecturas"
ruta_checkpoint = f"/Volumes/{catalogo}/bronce/{volumen_checkpoints}/plata_lecturas"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Función por micro-batch

# COMMAND ----------

def procesar_lote(lote_df, lote_id):
    primera_llegada = Window.partitionBy("LecturaId").orderBy(F.col("_fecha_ingesta"), F.col("ArchivoOrigen"))

    limpio = (
        lote_df.select(
            F.upper(F.trim(F.col("lectura_id"))).alias("LecturaId"),
            F.lower(F.regexp_replace(F.col("dispositivo_id"), r"\s+", "")).alias("DispositivoId"),
            F.expr("try_to_timestamp(trim(fecha_lectura))").alias("FechaLectura"),
            F.expr("try_cast(trim(temperatura) AS DOUBLE)").alias("Temperatura"),
            F.expr("try_cast(trim(humedad) AS DOUBLE)").alias("Humedad"),
            F.col("_archivo").alias("ArchivoOrigen"),
            F.col("_fecha_ingesta"),
        )
        # Descarte: sin llave, temperatura vacía o fuera de rango
        .where(
            (F.col("LecturaId").isNotNull())
            & (F.col("LecturaId") != "")
            & (F.col("Temperatura").isNotNull())
            & (F.col("Temperatura").between(-40, 80))
        )
        .withColumn("EstadoTermico", F.when(F.col("Temperatura") > 30, F.lit("Alerta")).otherwise(F.lit("Normal")))
        # Duplicados dentro del micro-batch: una fila por LecturaId
        .withColumn("rn", F.row_number().over(primera_llegada))
        .where("rn = 1")
        .drop("rn", "_fecha_ingesta")
    )

    limpio.createOrReplaceTempView("lote_lecturas")

    # Duplicados contra la tabla (p. ej., una lectura reenviada en otro archivo)
    lote_df.sparkSession.sql(f"""
        MERGE INTO {tabla_plata} AS t
        USING lote_lecturas AS s
        ON t.LecturaId = s.LecturaId
        WHEN NOT MATCHED THEN
          INSERT (LecturaId, DispositivoId, FechaLectura, Temperatura, Humedad, EstadoTermico, ArchivoOrigen, FechaProceso)
          VALUES (s.LecturaId, s.DispositivoId, s.FechaLectura, s.Temperatura, s.Humedad, s.EstadoTermico,
                  s.ArchivoOrigen, current_timestamp())
    """)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Stream bronce → plata

# COMMAND ----------

consulta = (
    spark.readStream.table(tabla_bronce)
    .writeStream
    .foreachBatch(procesar_lote)
    .option("checkpointLocation", ruta_checkpoint)
    .trigger(availableNow=True)
    .start()
)
consulta.awaitTermination()

# COMMAND ----------

display(spark.sql(f"""
  SELECT DispositivoId,
         COUNT(*)                          AS Lecturas,
         COUNT_IF(EstadoTermico = 'Alerta') AS LecturasEnAlerta
  FROM {tabla_plata}
  GROUP BY DispositivoId
  ORDER BY DispositivoId
"""))
