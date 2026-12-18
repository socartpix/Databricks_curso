# Databricks notebook source
# MAGIC %md
# MAGIC # Utilidad · Consultas de validación (secciones 3.8 y 4.7)
# MAGIC
# MAGIC **Qué hace:** compara los resultados de los dos productos con lo que pide el taller. Cada celda es una captura para la
# MAGIC entrega. La columna `Esperado` trae el valor del enunciado y `Ok` dice si coincide.
# MAGIC
# MAGIC **Lee:** las tablas de bronce, plata y oro de `comercial` y `telemetria`. **Escribe:** nada.

# COMMAND ----------

dbutils.widgets.text("catalogo_comercial", "comercial", "Catálogo Comercial")
dbutils.widgets.text("catalogo_telemetria", "telemetria", "Catálogo Telemetría")
c = dbutils.widgets.get("catalogo_comercial")
t = dbutils.widgets.get("catalogo_telemetria")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Producto Comercial (3.8)

# COMMAND ----------

display(spark.sql(f"""
WITH r AS (
  SELECT 1 AS Orden, 'bronce.clientes · filas' AS Medida, CAST(COUNT(*) AS STRING) AS Obtenido, '100' AS Esperado FROM {c}.bronce.clientes
  UNION ALL SELECT 2, 'bronce.productos · filas', CAST(COUNT(*) AS STRING), '100' FROM {c}.bronce.productos
  UNION ALL SELECT 3, 'bronce.ventas · filas', CAST(COUNT(*) AS STRING), '100' FROM {c}.bronce.ventas
  UNION ALL SELECT 4, 'plata.clientes · versiones', CAST(COUNT(*) AS STRING), '64' FROM {c}.plata.clientes
  UNION ALL SELECT 5, 'plata.clientes · vigentes', CAST(COUNT_IF(EsActual) AS STRING), '37' FROM {c}.plata.clientes
  UNION ALL SELECT 6, 'plata.clientes · descartadas (sin cliente_id)',
                   CAST(COUNT_IF(nullif(trim(cliente_id), '') IS NULL) AS STRING), '9' FROM {c}.bronce.clientes
  UNION ALL SELECT 7, 'plata.productos · versiones', CAST(COUNT(*) AS STRING), '47' FROM {c}.plata.productos
  UNION ALL SELECT 8, 'plata.productos · vigentes', CAST(COUNT_IF(EsActual) AS STRING), '19' FROM {c}.plata.productos
  UNION ALL SELECT 9, 'plata.productos · descartadas (precio <= 0)',
                   CAST(COUNT_IF(coalesce(try_cast(trim(precio) AS DECIMAL(12,2)), 0) <= 0
                                 OR nullif(trim(producto_id), '') IS NULL) AS STRING), '9' FROM {c}.bronce.productos
  UNION ALL SELECT 10, 'plata.ventas · ventas', CAST(COUNT(*) AS STRING), '70' FROM {c}.plata.ventas
  UNION ALL SELECT 11, 'plata.ventas · descartadas',
                   CAST((SELECT COUNT(DISTINCT upper(trim(venta_id))) FROM {c}.bronce.ventas) - COUNT(*) AS STRING), '20'
            FROM {c}.plata.ventas
  UNION ALL SELECT 12, 'plata.ventas · monto total', CAST(CAST(SUM(Monto) AS BIGINT) AS STRING), '3530000' FROM {c}.plata.ventas
  UNION ALL SELECT 13, 'oro.ventas_diarias · filas', CAST(COUNT(*) AS STRING), '10' FROM {c}.oro.ventas_diarias
  UNION ALL SELECT 14, 'oro.ventas_diarias · días con 7 ventas', CAST(COUNT_IF(NumeroVentas = 7) AS STRING), '10'
            FROM {c}.oro.ventas_diarias
  UNION ALL SELECT 15, 'oro.ventas_por_ciudad · ciudad con más ventas',
                   max_by(Ciudad, Monto), 'Cartagena' FROM {c}.oro.ventas_por_ciudad
)
SELECT Medida, Obtenido, Esperado, Obtenido = Esperado AS Ok FROM r ORDER BY Orden
"""))

# COMMAND ----------

display(spark.sql(f"""
  SELECT Puesto, Nombre, Unidades, CAST(Monto AS BIGINT) AS Monto
  FROM {c}.oro.ranking_productos
  WHERE Puesto <= 3
  ORDER BY Puesto
"""))

# COMMAND ----------

display(spark.sql(f"""
  SELECT Fecha, NumeroVentas AS Ventas, Unidades, CAST(MontoTotal AS BIGINT) AS Monto,
         CAST(MontoAcumulado AS BIGINT) AS MontoAcumulado
  FROM {c}.oro.ventas_diarias
  ORDER BY Fecha
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Producto Telemetría (4.7)

# COMMAND ----------

display(spark.sql(f"""
WITH r AS (
  SELECT 1 AS Orden, 'bronce.lecturas · filas' AS Medida, CAST(COUNT(*) AS STRING) AS Obtenido, '200' AS Esperado
  FROM {t}.bronce.lecturas
  UNION ALL SELECT 2, 'plata.lecturas · lecturas únicas y válidas', CAST(COUNT(*) AS STRING), '160' FROM {t}.plata.lecturas
  UNION ALL SELECT 3, 'plata.lecturas · sensores con 40 lecturas', CAST(COUNT(*) AS STRING), '4'
            FROM (SELECT DispositivoId FROM {t}.plata.lecturas GROUP BY DispositivoId HAVING COUNT(*) = 40)
  UNION ALL SELECT 4, 'descartadas (temperatura vacía o fuera de rango)',
                   CAST(COUNT_IF(try_cast(trim(temperatura) AS DOUBLE) IS NULL
                                 OR NOT try_cast(trim(temperatura) AS DOUBLE) BETWEEN -40 AND 80) AS STRING), '20'
            FROM {t}.bronce.lecturas
  UNION ALL SELECT 5, 'lecturas en Alerta (> 30 °C)', CAST(COUNT_IF(EstadoTermico = 'Alerta') AS STRING), '65'
            FROM {t}.plata.lecturas
  UNION ALL SELECT 6, 'oro.ultima_lectura_dispositivo · filas', CAST(COUNT(*) AS STRING), '4'
            FROM {t}.oro.ultima_lectura_dispositivo
)
SELECT Medida, Obtenido, Esperado, Obtenido = Esperado AS Ok FROM r ORDER BY Orden
"""))

# COMMAND ----------

display(spark.sql(f"SELECT * FROM {t}.oro.ultima_lectura_dispositivo ORDER BY DispositivoId"))
