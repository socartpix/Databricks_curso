# Databricks notebook source
# MAGIC %md
# MAGIC # 3 · Oro — Producto Telemetría
# MAGIC
# MAGIC **Qué hace:** recalcula completas, desde plata, las tres tablas de métricas con `CREATE OR REPLACE TABLE … AS SELECT`
# MAGIC usando funciones de ventana:
# MAGIC
# MAGIC | Tabla | Qué calcula | Técnica |
# MAGIC |---|---|---|
# MAGIC | `oro.ultima_lectura_dispositivo` | La lectura más reciente de cada sensor | `ROW_NUMBER() … QUALIFY … = 1` |
# MAGIC | `oro.tendencia_lecturas` | Por lectura: temperatura anterior, cambio y media móvil de las últimas 4 lecturas | `LAG`, `AVG(...) OVER (… ROWS BETWEEN 3 PRECEDING AND CURRENT ROW)` |
# MAGIC | `oro.resumen_10_minutos` | Por sensor y bloque de 10 minutos: lecturas, temperatura promedio, máxima y alertas | `GROUP BY DispositivoId, window(FechaLectura, '10 minutes')` |
# MAGIC
# MAGIC **Lee:** `<catalogo>.plata.lecturas`.
# MAGIC
# MAGIC **Escribe:** `<catalogo>.oro.ultima_lectura_dispositivo`, `<catalogo>.oro.tendencia_lecturas`, `<catalogo>.oro.resumen_10_minutos`.

# COMMAND ----------

dbutils.widgets.text("catalogo", "telemetria", "Catálogo")
catalogo = dbutils.widgets.get("catalogo")

plata = f"{catalogo}.plata"
oro = f"{catalogo}.oro"


def comentar_columnas(tabla, comentarios):
    """Agrega COMMENT a cada columna de una tabla creada con CTAS."""
    for columna, comentario in comentarios.items():
        spark.sql(f"ALTER TABLE {tabla} ALTER COLUMN {columna} COMMENT '{comentario}'")

# COMMAND ----------

# MAGIC %md
# MAGIC ## oro.ultima_lectura_dispositivo

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {oro}.ultima_lectura_dispositivo
COMMENT 'Oro: lectura más reciente de cada sensor'
AS
SELECT DispositivoId, LecturaId, FechaLectura, Temperatura, Humedad, EstadoTermico
FROM {plata}.lecturas
QUALIFY ROW_NUMBER() OVER (PARTITION BY DispositivoId ORDER BY FechaLectura DESC, LecturaId DESC) = 1
""")

comentar_columnas(f"{oro}.ultima_lectura_dispositivo", {
    "DispositivoId": "Sensor",
    "LecturaId": "Lectura más reciente del sensor",
    "FechaLectura": "Fecha y hora de la lectura más reciente",
    "Temperatura": "Temperatura de la lectura más reciente en °C",
    "Humedad": "Humedad de la lectura más reciente en %",
    "EstadoTermico": "Alerta o Normal en la lectura más reciente",
})

display(spark.table(f"{oro}.ultima_lectura_dispositivo").orderBy("DispositivoId"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## oro.tendencia_lecturas

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {oro}.tendencia_lecturas
COMMENT 'Oro: tendencia de temperatura por lectura y sensor'
AS
SELECT DispositivoId,
       LecturaId,
       FechaLectura,
       Temperatura,
       LAG(Temperatura) OVER w                                   AS TemperaturaAnterior,
       ROUND(Temperatura - LAG(Temperatura) OVER w, 2)           AS CambioTemperatura,
       ROUND(AVG(Temperatura) OVER (
         PARTITION BY DispositivoId ORDER BY FechaLectura, LecturaId
         ROWS BETWEEN 3 PRECEDING AND CURRENT ROW), 2)           AS MediaMovil4,
       EstadoTermico
FROM {plata}.lecturas
WINDOW w AS (PARTITION BY DispositivoId ORDER BY FechaLectura, LecturaId)
""")

comentar_columnas(f"{oro}.tendencia_lecturas", {
    "DispositivoId": "Sensor",
    "LecturaId": "Lectura",
    "FechaLectura": "Fecha y hora de la lectura",
    "Temperatura": "Temperatura de la lectura en °C",
    "TemperaturaAnterior": "Temperatura de la lectura anterior del mismo sensor (LAG)",
    "CambioTemperatura": "Temperatura menos la temperatura anterior",
    "MediaMovil4": "Promedio de las últimas 4 lecturas del sensor, incluida esta",
    "EstadoTermico": "Alerta o Normal",
})

display(spark.table(f"{oro}.tendencia_lecturas").orderBy("DispositivoId", "FechaLectura"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## oro.resumen_10_minutos

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {oro}.resumen_10_minutos
COMMENT 'Oro: resumen por sensor y bloque de 10 minutos'
AS
SELECT DispositivoId,
       window.start                        AS InicioBloque,
       window.end                          AS FinBloque,
       COUNT(*)                            AS Lecturas,
       ROUND(AVG(Temperatura), 2)          AS TemperaturaPromedio,
       MAX(Temperatura)                    AS TemperaturaMaxima,
       COUNT_IF(EstadoTermico = 'Alerta')  AS LecturasEnAlerta
FROM {plata}.lecturas
GROUP BY DispositivoId, window(FechaLectura, '10 minutes')
""")

comentar_columnas(f"{oro}.resumen_10_minutos", {
    "DispositivoId": "Sensor",
    "InicioBloque": "Inicio del bloque de 10 minutos",
    "FinBloque": "Fin del bloque de 10 minutos",
    "Lecturas": "Número de lecturas del sensor en el bloque",
    "TemperaturaPromedio": "Temperatura promedio del bloque en °C",
    "TemperaturaMaxima": "Temperatura máxima del bloque en °C",
    "LecturasEnAlerta": "Lecturas en Alerta (más de 30 °C) en el bloque",
})

display(spark.table(f"{oro}.resumen_10_minutos").orderBy("DispositivoId", "InicioBloque"))
