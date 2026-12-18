# Databricks notebook source
# MAGIC %md
# MAGIC # 3 · Oro — Producto Comercial
# MAGIC
# MAGIC **Qué hace:** recalcula completas, desde plata, las cuatro tablas de métricas con `CREATE OR REPLACE TABLE … AS SELECT`
# MAGIC (por eso es idempotente) usando funciones de ventana:
# MAGIC
# MAGIC | Tabla | Qué calcula | Técnica |
# MAGIC |---|---|---|
# MAGIC | `oro.ventas_diarias` | Por fecha: ventas, unidades, monto, ticket promedio y monto acumulado | `SUM(...) OVER (ORDER BY Fecha)` |
# MAGIC | `oro.ventas_por_ciudad` | Monto por ciudad del cliente **en la fecha de la venta** y su participación | join con la versión vigente · `SUM(...) OVER ()` |
# MAGIC | `oro.ranking_productos` | Unidades y monto por producto y su puesto | `DENSE_RANK() OVER (ORDER BY Monto DESC)` |
# MAGIC | `oro.clientes_top` | Por cliente vigente: compras, monto y puesto dentro de su ciudad | `ROW_NUMBER() OVER (PARTITION BY Ciudad ...)` |
# MAGIC
# MAGIC **Lee:** `<catalogo>.plata.ventas`, `<catalogo>.plata.clientes`, `<catalogo>.plata.productos`.
# MAGIC
# MAGIC **Escribe:** `<catalogo>.oro.ventas_diarias`, `<catalogo>.oro.ventas_por_ciudad`, `<catalogo>.oro.ranking_productos`,
# MAGIC `<catalogo>.oro.clientes_top`.

# COMMAND ----------

dbutils.widgets.text("catalogo", "comercial", "Catálogo")
catalogo = dbutils.widgets.get("catalogo")

plata = f"{catalogo}.plata"
oro = f"{catalogo}.oro"


def comentar_columnas(tabla, comentarios):
    """Agrega COMMENT a cada columna de una tabla creada con CTAS."""
    for columna, comentario in comentarios.items():
        spark.sql(f"ALTER TABLE {tabla} ALTER COLUMN {columna} COMMENT '{comentario}'")

# COMMAND ----------

# MAGIC %md
# MAGIC ## oro.ventas_diarias

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {oro}.ventas_diarias
COMMENT 'Oro: métricas de ventas por día con monto acumulado'
AS
WITH por_dia AS (
  SELECT to_date(FechaVenta) AS Fecha,
         COUNT(*)            AS NumeroVentas,
         SUM(Cantidad)       AS Unidades,
         SUM(Monto)          AS MontoTotal
  FROM {plata}.ventas
  GROUP BY to_date(FechaVenta)
)
SELECT Fecha,
       NumeroVentas,
       Unidades,
       MontoTotal,
       CAST(MontoTotal / NumeroVentas AS DECIMAL(14,2)) AS TicketPromedio,
       SUM(MontoTotal) OVER (ORDER BY Fecha ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS MontoAcumulado
FROM por_dia
""")

comentar_columnas(f"{oro}.ventas_diarias", {
    "Fecha": "Día de la venta",
    "NumeroVentas": "Número de ventas del día",
    "Unidades": "Unidades vendidas en el día",
    "MontoTotal": "Monto total vendido en el día",
    "TicketPromedio": "Monto promedio por venta del día",
    "MontoAcumulado": "Monto acumulado desde el primer día hasta este día",
})

display(spark.table(f"{oro}.ventas_diarias").orderBy("Fecha"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## oro.ventas_por_ciudad (ciudad del cliente en la fecha de la venta)

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {oro}.ventas_por_ciudad
COMMENT 'Oro: monto por ciudad del cliente vigente en la fecha de cada venta y su participación'
AS
SELECT c.Ciudad,
       COUNT(*)        AS NumeroVentas,
       SUM(v.Cantidad) AS Unidades,
       SUM(v.Monto)    AS Monto,
       CAST(SUM(v.Monto) * 100 / SUM(SUM(v.Monto)) OVER () AS DECIMAL(5,2)) AS Participacion
FROM {plata}.ventas v
JOIN {plata}.clientes c
  ON c.ClienteId = v.ClienteId
 AND c.FechaInicio <= v.FechaVenta
 AND (c.FechaFin IS NULL OR v.FechaVenta < c.FechaFin)
GROUP BY c.Ciudad
""")

comentar_columnas(f"{oro}.ventas_por_ciudad", {
    "Ciudad": "Ciudad del cliente en la fecha de la venta",
    "NumeroVentas": "Número de ventas en la ciudad",
    "Unidades": "Unidades vendidas en la ciudad",
    "Monto": "Monto vendido en la ciudad",
    "Participacion": "Porcentaje del monto total que aporta la ciudad",
})

display(spark.table(f"{oro}.ventas_por_ciudad").orderBy("Monto", ascending=False))

# COMMAND ----------

# MAGIC %md
# MAGIC ## oro.ranking_productos

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {oro}.ranking_productos
COMMENT 'Oro: ranking de productos por monto vendido'
AS
WITH por_producto AS (
  SELECT ProductoId,
         COUNT(*)      AS NumeroVentas,
         SUM(Cantidad) AS Unidades,
         SUM(Monto)    AS Monto
  FROM {plata}.ventas
  GROUP BY ProductoId
)
SELECT DENSE_RANK() OVER (ORDER BY a.Monto DESC) AS Puesto,
       a.ProductoId,
       p.Nombre,
       p.Categoria,
       a.NumeroVentas,
       a.Unidades,
       a.Monto
FROM por_producto a
LEFT JOIN {plata}.productos p
  ON p.ProductoId = a.ProductoId AND p.EsActual = true
""")

comentar_columnas(f"{oro}.ranking_productos", {
    "Puesto": "Puesto del producto por monto vendido (DENSE_RANK)",
    "ProductoId": "Llave de negocio del producto",
    "Nombre": "Nombre vigente del producto",
    "Categoria": "Categoría vigente del producto",
    "NumeroVentas": "Número de ventas del producto",
    "Unidades": "Unidades vendidas del producto",
    "Monto": "Monto vendido del producto",
})

display(spark.table(f"{oro}.ranking_productos").orderBy("Puesto"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## oro.clientes_top

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {oro}.clientes_top
COMMENT 'Oro: clientes vigentes con sus compras, monto y puesto dentro de su ciudad'
AS
WITH por_cliente AS (
  SELECT ClienteId,
         COUNT(*)      AS Compras,
         SUM(Cantidad) AS Unidades,
         SUM(Monto)    AS Monto
  FROM {plata}.ventas
  GROUP BY ClienteId
)
SELECT c.ClienteId,
       c.Nombre,
       c.Ciudad,
       c.Segmento,
       a.Compras,
       a.Unidades,
       a.Monto,
       ROW_NUMBER() OVER (PARTITION BY c.Ciudad ORDER BY a.Monto DESC, c.ClienteId) AS PuestoEnCiudad
FROM {plata}.clientes c
JOIN por_cliente a
  ON a.ClienteId = c.ClienteId
WHERE c.EsActual = true
""")

comentar_columnas(f"{oro}.clientes_top", {
    "ClienteId": "Llave de negocio del cliente",
    "Nombre": "Nombre vigente del cliente",
    "Ciudad": "Ciudad vigente del cliente",
    "Segmento": "Segmento vigente del cliente",
    "Compras": "Número de compras del cliente",
    "Unidades": "Unidades compradas por el cliente",
    "Monto": "Monto total comprado por el cliente",
    "PuestoEnCiudad": "Puesto del cliente por monto dentro de su ciudad (ROW_NUMBER)",
})

display(spark.table(f"{oro}.clientes_top").orderBy("Ciudad", "PuestoEnCiudad"))
