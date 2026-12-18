# Databricks notebook source
# MAGIC %md
# MAGIC # 0 · Configuración — Producto Telemetría (real time)
# MAGIC
# MAGIC **Qué hace:** crea (si no existen) los objetos de Unity Catalog del producto Telemetría: el catálogo, los schemas
# MAGIC `landing`, `bronce`, `plata` y `oro`, el volumen de llegada de archivos, el volumen de checkpoints y la tabla
# MAGIC `plata.lecturas` con su esquema explícito (el schema enforcement de Delta rechazará escrituras que no coincidan).
# MAGIC `bronce.lecturas` la crea el stream de bronce en su primera ejecución.
# MAGIC
# MAGIC **Lee:** nada.
# MAGIC
# MAGIC **Escribe:** `<catalogo>.landing.<volumen>`, `<catalogo>.bronce.<volumen_checkpoints>`, `<catalogo>.plata.lecturas`.
# MAGIC
# MAGIC Se puede ejecutar cuantas veces se quiera: todo usa `IF NOT EXISTS`.

# COMMAND ----------

dbutils.widgets.text("catalogo", "telemetria", "Catálogo")
dbutils.widgets.text("volumen", "eventos", "Volumen de llegada")
dbutils.widgets.text("volumen_checkpoints", "checkpoints", "Volumen de checkpoints")

catalogo = dbutils.widgets.get("catalogo")
volumen = dbutils.widgets.get("volumen")
volumen_checkpoints = dbutils.widgets.get("volumen_checkpoints")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Catálogo, schemas y volúmenes

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalogo} COMMENT 'Producto de datos Telemetría (real time)'")

schemas = {
    "landing": "Zona de llegada de archivos de sensores",
    "bronce": "Lecturas tal como llegan, con columnas de control, y checkpoints de los streams",
    "plata": "Lecturas limpias, válidas y sin duplicados",
    "oro": "Métricas por dispositivo",
}
for schema, comentario in schemas.items():
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalogo}.{schema} COMMENT '{comentario}'")

spark.sql(
    f"CREATE VOLUME IF NOT EXISTS {catalogo}.landing.{volumen} "
    "COMMENT 'Llegada de archivos lecturas_NNN.csv; dispara Job_Telemetria'"
)
spark.sql(
    f"CREATE VOLUME IF NOT EXISTS {catalogo}.bronce.{volumen_checkpoints} "
    "COMMENT 'Checkpoints de Structured Streaming: hasta dónde leyó cada stream'"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Tabla de plata con esquema explícito

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalogo}.plata.lecturas (
  LecturaId      STRING    NOT NULL COMMENT 'Llave de negocio de la lectura',
  DispositivoId  STRING             COMMENT 'Sensor que tomó la lectura (minúscula, sin espacios)',
  FechaLectura   TIMESTAMP          COMMENT 'Fecha y hora de la lectura',
  Temperatura    DOUBLE             COMMENT 'Temperatura en °C (entre -40 y 80)',
  Humedad        DOUBLE             COMMENT 'Humedad relativa en %',
  EstadoTermico  STRING             COMMENT 'Alerta si la temperatura pasa de 30 °C; si no, Normal',
  ArchivoOrigen  STRING             COMMENT 'Archivo de donde llegó la lectura',
  FechaProceso   TIMESTAMP          COMMENT 'Momento en que plata insertó la lectura'
)
COMMENT 'Plata: lecturas de sensores limpias, válidas y sin duplicados'
""")

display(spark.sql(f"DESCRIBE TABLE {catalogo}.plata.lecturas"))
