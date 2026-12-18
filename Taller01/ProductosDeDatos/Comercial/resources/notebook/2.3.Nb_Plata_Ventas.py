# Databricks notebook source
# MAGIC %md
# MAGIC # 2.3 · Plata — Ventas
# MAGIC
# MAGIC **Qué hace:** toma de bronce las ventas de los días que plata aún no procesó (marca de agua) y:
# MAGIC 1. **Limpieza:** `trim`; `fecha_venta` a `TIMESTAMP`; `cantidad` a `INT`.
# MAGIC 2. **Descarte:** cantidad ≤ 0 (o no numérica), o cliente / producto que no exista en plata **en la fecha de la venta**.
# MAGIC 3. **Versión vigente:** une cada venta con la versión de cliente y producto vigente ese día:
# MAGIC    `FechaInicio <= FechaVenta AND (FechaFin IS NULL OR FechaVenta < FechaFin)`. Así la venta usa el precio de ese día.
# MAGIC 4. Calcula `Monto = Cantidad * PrecioUnitario`.
# MAGIC 5. **Sin duplicados:** una fila por `VentaId` en el lote y `MERGE … WHEN NOT MATCHED THEN INSERT` por `VentaId`,
# MAGIC    así un reenvío no duplica la venta.
# MAGIC
# MAGIC **Lee:** `<catalogo>.bronce.ventas`, `<catalogo>.plata.clientes`, `<catalogo>.plata.productos`, `<catalogo>.plata.ventas`.
# MAGIC
# MAGIC **Escribe:** `<catalogo>.plata.ventas`.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql import Window

dbutils.widgets.text("catalogo", "comercial", "Catálogo")
catalogo = dbutils.widgets.get("catalogo")

tabla_bronce = f"{catalogo}.bronce.ventas"
tabla_plata = f"{catalogo}.plata.ventas"
tabla_clientes = f"{catalogo}.plata.clientes"
tabla_productos = f"{catalogo}.plata.productos"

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
# MAGIC ## Marca de agua y limpieza

# COMMAND ----------

marca_agua = spark.table(tabla_plata).select(F.max(fecha_archivo("ArchivoOrigen"))).first()[0]

bronce = spark.table(tabla_bronce).withColumn("FechaArchivo", fecha_archivo("_archivo"))
pendientes = bronce if marca_agua is None else bronce.where(F.col("FechaArchivo") > F.lit(marca_agua))

limpias = pendientes.select(
    F.upper(texto("venta_id")).alias("VentaId"),
    F.expr("try_to_timestamp(trim(fecha_venta))").alias("FechaVenta"),
    F.upper(texto("cliente_id")).alias("ClienteId"),
    F.upper(texto("producto_id")).alias("ProductoId"),
    F.expr(
        "coalesce(try_cast(trim(cantidad) AS INT), try_cast(try_cast(trim(cantidad) AS DOUBLE) AS INT))"
    ).alias("Cantidad"),
    F.col("_archivo").alias("ArchivoOrigen"),
    F.col("FechaArchivo"),
)
limpias.createOrReplaceTempView("ventas_limpias")

total_pendientes = limpias.count()
print(f"Marca de agua: {marca_agua} | Filas de bronce pendientes: {total_pendientes}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Unión con la versión vigente, descarte y deduplicación por `VentaId`

# COMMAND ----------

fuente = spark.sql(f"""
  WITH validas AS (
    SELECT v.VentaId,
           v.FechaVenta,
           v.ClienteId,
           v.ProductoId,
           v.Cantidad,
           p.Precio AS PrecioUnitario,
           CAST(v.Cantidad * p.Precio AS DECIMAL(14,2)) AS Monto,
           v.ArchivoOrigen,
           v.FechaArchivo
    FROM ventas_limpias v
    JOIN {tabla_clientes} c
      ON c.ClienteId = v.ClienteId
     AND c.FechaInicio <= v.FechaVenta
     AND (c.FechaFin IS NULL OR v.FechaVenta < c.FechaFin)
    JOIN {tabla_productos} p
      ON p.ProductoId = v.ProductoId
     AND p.FechaInicio <= v.FechaVenta
     AND (p.FechaFin IS NULL OR v.FechaVenta < p.FechaFin)
    WHERE v.VentaId IS NOT NULL
      AND v.FechaVenta IS NOT NULL
      AND v.Cantidad > 0
  )
  SELECT VentaId, FechaVenta, ClienteId, ProductoId, Cantidad, PrecioUnitario, Monto, ArchivoOrigen
  FROM validas
  QUALIFY ROW_NUMBER() OVER (PARTITION BY VentaId ORDER BY FechaArchivo, ArchivoOrigen) = 1
""")
fuente.createOrReplaceTempView("fuente_ventas")

validas_unicas = fuente.count()
ids_pendientes = limpias.where("VentaId IS NOT NULL").select("VentaId").distinct().count()
print(f"Ventas válidas (únicas en el lote): {validas_unicas} | Descartadas en el lote: {ids_pendientes - validas_unicas}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## MERGE por `VentaId` (un reenvío no duplica)

# COMMAND ----------

r = spark.sql(f"""
  MERGE INTO {tabla_plata} AS t
  USING fuente_ventas AS s
  ON t.VentaId = s.VentaId
  WHEN NOT MATCHED THEN
    INSERT (VentaId, FechaVenta, ClienteId, ProductoId, Cantidad, PrecioUnitario, Monto, ArchivoOrigen, FechaProceso)
    VALUES (s.VentaId, s.FechaVenta, s.ClienteId, s.ProductoId, s.Cantidad, s.PrecioUnitario, s.Monto,
            s.ArchivoOrigen, current_timestamp())
""").first().asDict()

print(f"Ventas insertadas: {r.get('num_inserted_rows')}")

# COMMAND ----------

display(spark.sql(f"""
  SELECT COUNT(*) AS Ventas, SUM(Cantidad) AS Unidades, SUM(Monto) AS MontoTotal
  FROM {tabla_plata}
"""))
