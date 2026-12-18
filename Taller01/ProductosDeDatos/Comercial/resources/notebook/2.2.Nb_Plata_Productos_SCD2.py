# Databricks notebook source
# MAGIC %md
# MAGIC # 2.2 · Plata — Productos con historial SCD tipo 2
# MAGIC
# MAGIC **Qué hace:** toma de bronce los días de productos que plata aún no procesó (marca de agua) y los procesa **en orden,
# MAGIC uno por uno**:
# MAGIC 1. **Limpieza:** `trim` (y espacios internos repetidos a uno); `initcap` en nombre, categoría y marca; precio a `DECIMAL(12,2)`.
# MAGIC 2. **Descarte:** filas sin `producto_id` o con precio ≤ 0 (o no numérico).
# MAGIC 3. **Duplicados:** dentro del mismo día, por `producto_id` gana la fila con la `fecha_actualizacion` más reciente.
# MAGIC 4. **Schema evolution:** cuando bronce trae `marca` (día 6) y plata aún no la tiene, se agrega con
# MAGIC    `ALTER TABLE … ADD COLUMNS`. Pasar de `NULL` a tener marca es un cambio, así que crea versión.
# MAGIC 5. **SCD2 con un solo `MERGE`** (patrón de la *fuente duplicada*) y detección de cambios con `<=>`.
# MAGIC
# MAGIC **Lee:** `<catalogo>.bronce.productos`, `<catalogo>.plata.productos`.
# MAGIC
# MAGIC **Escribe:** `<catalogo>.plata.productos`.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql import Window

dbutils.widgets.text("catalogo", "comercial", "Catálogo")
catalogo = dbutils.widgets.get("catalogo")

tabla_bronce = f"{catalogo}.bronce.productos"
tabla_plata = f"{catalogo}.plata.productos"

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
# MAGIC ## Schema evolution: columna `Marca`

# COMMAND ----------

bronce_tiene_marca = "marca" in [c.lower() for c in spark.table(tabla_bronce).columns]
plata_tiene_marca = "Marca" in spark.table(tabla_plata).columns

if bronce_tiene_marca and not plata_tiene_marca:
    spark.sql(f"""
        ALTER TABLE {tabla_plata}
        ADD COLUMNS (Marca STRING COMMENT 'Marca del producto (initcap); llega desde el día 6' AFTER Precio)
    """)
    plata_tiene_marca = True
    print("Se agregó la columna Marca a plata.productos (schema evolution).")

atributos = ["Nombre", "Categoria", "Precio"] + (["Marca"] if plata_tiene_marca else [])
print(f"Atributos que versionan: {atributos}")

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
  SELECT f.ProductoId AS LlaveMerge, f.*
  FROM fuente_productos f
  UNION ALL
  SELECT NULL AS LlaveMerge, f.*
  FROM fuente_productos f
  JOIN {tabla_plata} a
    ON a.ProductoId = f.ProductoId AND a.EsActual = true
  WHERE NOT ({iguales_fuente_vs_actual})
) AS s
ON t.ProductoId = s.LlaveMerge AND t.EsActual = true
WHEN MATCHED AND NOT ({iguales_destino_vs_fuente}) THEN
  UPDATE SET t.FechaFin = s.FechaInicio,
             t.EsActual = false,
             t.FechaProceso = current_timestamp()
WHEN NOT MATCHED THEN
  INSERT (ProductoId, {columnas}, FechaInicio, FechaFin, EsActual, ArchivoOrigen, FechaProceso)
  VALUES (s.ProductoId, {valores}, s.FechaInicio, NULL, true, s.ArchivoOrigen, current_timestamp())
"""

# COMMAND ----------

resumen = []
orden_reciente = Window.partitionBy("ProductoId").orderBy(
    F.col("FechaInicio").desc_nulls_last(), F.col("_fecha_ingesta").desc()
)
marca_col = F.initcap(texto("marca")) if bronce_tiene_marca else F.lit(None).cast("string")

for dia in dias:
    del_dia = pendientes.where(F.col("FechaArchivo") == F.lit(dia))

    limpio = del_dia.select(
        F.upper(texto("producto_id")).alias("ProductoId"),
        F.initcap(texto("nombre")).alias("Nombre"),
        F.initcap(texto("categoria")).alias("Categoria"),
        F.expr("try_cast(trim(precio) AS DECIMAL(12,2))").alias("Precio"),
        marca_col.alias("Marca"),
        F.expr("try_to_timestamp(trim(fecha_actualizacion))").alias("FechaInicio"),
        F.col("_archivo").alias("ArchivoOrigen"),
        F.col("_fecha_ingesta"),
    )

    validos = limpio.where(F.col("ProductoId").isNotNull() & (F.col("Precio") > 0))
    descartadas = limpio.count() - validos.count()

    fuente = (
        validos.withColumn("rn", F.row_number().over(orden_reciente))
        .where("rn = 1")
        .select("ProductoId", *atributos, "FechaInicio", "ArchivoOrigen")
    )
    fuente.createOrReplaceTempView("fuente_productos")

    r = spark.sql(sql_merge).first().asDict()
    resumen.append((str(dia), descartadas, int(r.get("num_updated_rows") or 0), int(r.get("num_inserted_rows") or 0)))

if resumen:
    display(spark.createDataFrame(resumen, "Dia STRING, Descartadas INT, VersionesCerradas INT, VersionesNuevas INT"))
else:
    print("No hay días nuevos en bronce: plata no cambia.")

# COMMAND ----------

display(spark.sql(f"""
  SELECT COUNT(*) AS Versiones, COUNT_IF(EsActual) AS Vigentes, COUNT(DISTINCT ProductoId) AS Productos
  FROM {tabla_plata}
"""))
