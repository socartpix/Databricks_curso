# Databricks notebook source
# MAGIC %md
# MAGIC # 2.1 · Plata — Clientes con historial SCD tipo 2
# MAGIC
# MAGIC **Qué hace:** toma de bronce los días de clientes que plata aún no procesó (marca de agua), y los procesa **en orden,
# MAGIC uno por uno**:
# MAGIC 1. **Limpieza:** `trim` (y espacios internos repetidos a uno) en todo; `initcap` en nombre, ciudad y segmento;
# MAGIC    email en minúscula y `NULL` si no tiene `@`.
# MAGIC 2. **Descarte:** filas sin `cliente_id`.
# MAGIC 3. **Duplicados:** dentro del mismo día, por `cliente_id` gana la fila con la `fecha_actualizacion` más reciente.
# MAGIC 4. **SCD2 con un solo `MERGE`** (patrón de la *fuente duplicada*): los clientes que cambian entran dos veces, una con
# MAGIC    la llave para cerrar la versión vigente y otra con la llave en `NULL` para insertar la nueva. Los cambios se detectan
# MAGIC    columna por columna con el operador null-safe `<=>`. Una fila sin cambios no crea versión.
# MAGIC
# MAGIC **Marca de agua:** la fecha del archivo más reciente que ya creó versiones en plata (`ArchivoOrigen`). Reprocesar un día
# MAGIC sin cambios no crea versiones, así que el notebook es idempotente.
# MAGIC
# MAGIC **Lee:** `<catalogo>.bronce.clientes`, `<catalogo>.plata.clientes`.
# MAGIC
# MAGIC **Escribe:** `<catalogo>.plata.clientes`.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql import Window

dbutils.widgets.text("catalogo", "comercial", "Catálogo")
catalogo = dbutils.widgets.get("catalogo")

tabla_bronce = f"{catalogo}.bronce.clientes"
tabla_plata = f"{catalogo}.plata.clientes"
atributos = ["Nombre", "Email", "Ciudad", "Segmento"]

# COMMAND ----------

# MAGIC %md
# MAGIC ## Funciones de limpieza

# COMMAND ----------

def texto(columna):
    """trim, espacios internos repetidos a uno y cadena vacía a NULL."""
    limpio = F.regexp_replace(F.trim(F.col(columna)), r"\s+", " ")
    return F.when(limpio == "", F.lit(None)).otherwise(limpio)


def fecha_archivo(columna):
    """Fecha AAAAMMDD contenida en el nombre del archivo."""
    return F.to_date(F.regexp_extract(F.col(columna), r"(\d{8})", 1), "yyyyMMdd")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Marca de agua: días pendientes

# COMMAND ----------

marca_agua = spark.table(tabla_plata).select(F.max(fecha_archivo("ArchivoOrigen"))).first()[0]

bronce = spark.table(tabla_bronce).withColumn("FechaArchivo", fecha_archivo("_archivo"))
pendientes = bronce if marca_agua is None else bronce.where(F.col("FechaArchivo") > F.lit(marca_agua))

dias = sorted(r["FechaArchivo"] for r in pendientes.select("FechaArchivo").distinct().collect())
print(f"Marca de agua: {marca_agua} | Días pendientes: {[str(d) for d in dias]}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## MERGE SCD2 (fuente duplicada)

# COMMAND ----------

iguales_fuente_vs_actual = " AND ".join(f"f.{a} <=> a.{a}" for a in atributos)
iguales_destino_vs_fuente = " AND ".join(f"t.{a} <=> s.{a}" for a in atributos)
columnas = ", ".join(atributos)
valores = ", ".join(f"s.{a}" for a in atributos)

sql_merge = f"""
MERGE INTO {tabla_plata} AS t
USING (
  -- 1) Todas las filas con su llave: cierran la versión vigente si cambió, o se insertan si el cliente es nuevo
  SELECT f.ClienteId AS LlaveMerge, f.*
  FROM fuente_clientes f
  UNION ALL
  -- 2) Solo las que cambiaron, con la llave en NULL: nunca hacen match, así que insertan la versión nueva
  SELECT NULL AS LlaveMerge, f.*
  FROM fuente_clientes f
  JOIN {tabla_plata} a
    ON a.ClienteId = f.ClienteId AND a.EsActual = true
  WHERE NOT ({iguales_fuente_vs_actual})
) AS s
ON t.ClienteId = s.LlaveMerge AND t.EsActual = true
WHEN MATCHED AND NOT ({iguales_destino_vs_fuente}) THEN
  UPDATE SET t.FechaFin = s.FechaInicio,
             t.EsActual = false,
             t.FechaProceso = current_timestamp()
WHEN NOT MATCHED THEN
  INSERT (ClienteId, {columnas}, FechaInicio, FechaFin, EsActual, ArchivoOrigen, FechaProceso)
  VALUES (s.ClienteId, {valores}, s.FechaInicio, NULL, true, s.ArchivoOrigen, current_timestamp())
"""

# COMMAND ----------

resumen = []
orden_reciente = Window.partitionBy("ClienteId").orderBy(
    F.col("FechaInicio").desc_nulls_last(), F.col("_fecha_ingesta").desc()
)

for dia in dias:
    del_dia = pendientes.where(F.col("FechaArchivo") == F.lit(dia))

    limpio = del_dia.select(
        F.upper(texto("cliente_id")).alias("ClienteId"),
        F.initcap(texto("nombre")).alias("Nombre"),
        F.lower(texto("email")).alias("EmailCrudo"),
        F.initcap(texto("ciudad")).alias("Ciudad"),
        F.initcap(texto("segmento")).alias("Segmento"),
        F.expr("try_to_timestamp(trim(fecha_actualizacion))").alias("FechaInicio"),
        F.col("_archivo").alias("ArchivoOrigen"),
        F.col("_fecha_ingesta"),
    ).withColumn(
        "Email", F.when(F.col("EmailCrudo").contains("@"), F.col("EmailCrudo"))
    ).drop("EmailCrudo")

    validos = limpio.where(F.col("ClienteId").isNotNull())
    descartadas = limpio.count() - validos.count()

    fuente = (
        validos.withColumn("rn", F.row_number().over(orden_reciente))
        .where("rn = 1")
        .select("ClienteId", *atributos, "FechaInicio", "ArchivoOrigen")
    )
    fuente.createOrReplaceTempView("fuente_clientes")

    r = spark.sql(sql_merge).first().asDict()
    resumen.append((str(dia), descartadas, int(r.get("num_updated_rows") or 0), int(r.get("num_inserted_rows") or 0)))

if resumen:
    display(spark.createDataFrame(resumen, "Dia STRING, Descartadas INT, VersionesCerradas INT, VersionesNuevas INT"))
else:
    print("No hay días nuevos en bronce: plata no cambia.")

# COMMAND ----------

display(spark.sql(f"""
  SELECT COUNT(*) AS Versiones, COUNT_IF(EsActual) AS Vigentes, COUNT(DISTINCT ClienteId) AS Clientes
  FROM {tabla_plata}
"""))
