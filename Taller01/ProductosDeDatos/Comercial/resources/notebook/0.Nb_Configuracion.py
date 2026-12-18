# Databricks notebook source
# MAGIC %md
# MAGIC # 0 · Configuración — Producto Comercial (batch)
# MAGIC
# MAGIC **Qué hace:** crea (si no existen) los objetos de Unity Catalog del producto Comercial: el catálogo, los schemas
# MAGIC `landing`, `bronce`, `plata` y `oro`, el volumen de llegada con sus carpetas `clientes/`, `productos/` y `ventas/`,
# MAGIC las tablas de bronce vacías (las llena `COPY INTO`) y las tablas de plata con su esquema explícito.
# MAGIC
# MAGIC **Lee:** nada.
# MAGIC
# MAGIC **Escribe:** `<catalogo>.landing.<volumen>`, `<catalogo>.bronce.*`, `<catalogo>.plata.*`.
# MAGIC
# MAGIC Se puede ejecutar cuantas veces se quiera: todo usa `IF NOT EXISTS`.

# COMMAND ----------

dbutils.widgets.text("catalogo", "comercial", "Catálogo")
dbutils.widgets.text("volumen", "archivos", "Volumen de llegada")

catalogo = dbutils.widgets.get("catalogo")
volumen = dbutils.widgets.get("volumen")
ruta_volumen = f"/Volumes/{catalogo}/landing/{volumen}"

print(f"Catálogo: {catalogo} | Volumen: {ruta_volumen}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Catálogo, schemas y volumen

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalogo} COMMENT 'Producto de datos Comercial (batch)'")

schemas = {
    "landing": "Zona de llegada de archivos crudos",
    "bronce": "Datos tal como llegan, con columnas de control",
    "plata": "Datos limpios, sin duplicados y con historial SCD2",
    "oro": "Métricas de negocio listas para consumo",
}
for schema, comentario in schemas.items():
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalogo}.{schema} COMMENT '{comentario}'")

spark.sql(
    f"CREATE VOLUME IF NOT EXISTS {catalogo}.landing.{volumen} "
    "COMMENT 'Llegada de archivos CSV de clientes, productos y ventas'"
)

for carpeta in ["clientes", "productos", "ventas"]:
    dbutils.fs.mkdirs(f"{ruta_volumen}/{carpeta}/")

display(dbutils.fs.ls(ruta_volumen))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Tablas de bronce
# MAGIC Se crean vacías y sin esquema: `COPY INTO` con `mergeSchema` infiere las columnas (todas como texto) en la primera carga.

# COMMAND ----------

for tabla in ["clientes", "productos", "ventas"]:
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {catalogo}.bronce.{tabla} "
        f"COMMENT 'Bronce: {tabla} tal como llegan del volumen, con _archivo y _fecha_ingesta'"
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Tablas de plata (esquema explícito, PascalCase y COMMENT por columna)
# MAGIC `plata.productos` se crea sin `Marca`: esa columna se agrega por schema evolution cuando llega (día 6).

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalogo}.plata.clientes (
  ClienteId      STRING    NOT NULL COMMENT 'Llave de negocio del cliente',
  Nombre         STRING             COMMENT 'Nombre del cliente (trim + initcap)',
  Email          STRING             COMMENT 'Correo en minúscula; NULL si no tiene @',
  Ciudad         STRING             COMMENT 'Ciudad del cliente (initcap)',
  Segmento       STRING             COMMENT 'Segmento comercial (initcap)',
  FechaInicio    TIMESTAMP          COMMENT 'fecha_actualizacion de la fila que creó la versión',
  FechaFin       TIMESTAMP          COMMENT 'FechaInicio de la versión siguiente; NULL si es la vigente',
  EsActual       BOOLEAN            COMMENT 'true solo en la versión vigente',
  ArchivoOrigen  STRING             COMMENT 'Archivo de bronce que creó la versión (marca de agua)',
  FechaProceso   TIMESTAMP          COMMENT 'Momento en que plata escribió o cerró la versión'
)
COMMENT 'Plata: clientes con historial SCD tipo 2'
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalogo}.plata.productos (
  ProductoId     STRING        NOT NULL COMMENT 'Llave de negocio del producto',
  Nombre         STRING                 COMMENT 'Nombre del producto (trim + initcap)',
  Categoria      STRING                 COMMENT 'Categoría del producto (initcap)',
  Precio         DECIMAL(12,2)          COMMENT 'Precio unitario vigente en la versión',
  FechaInicio    TIMESTAMP              COMMENT 'fecha_actualizacion de la fila que creó la versión',
  FechaFin       TIMESTAMP              COMMENT 'FechaInicio de la versión siguiente; NULL si es la vigente',
  EsActual       BOOLEAN                COMMENT 'true solo en la versión vigente',
  ArchivoOrigen  STRING                 COMMENT 'Archivo de bronce que creó la versión (marca de agua)',
  FechaProceso   TIMESTAMP              COMMENT 'Momento en que plata escribió o cerró la versión'
)
COMMENT 'Plata: productos con historial SCD tipo 2'
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalogo}.plata.ventas (
  VentaId         STRING        NOT NULL COMMENT 'Llave de negocio de la venta',
  FechaVenta      TIMESTAMP              COMMENT 'Fecha y hora de la venta',
  ClienteId       STRING                 COMMENT 'Cliente que compró',
  ProductoId      STRING                 COMMENT 'Producto vendido',
  Cantidad        INT                    COMMENT 'Unidades vendidas (mayor que 0)',
  PrecioUnitario  DECIMAL(12,2)          COMMENT 'Precio del producto vigente en la fecha de la venta',
  Monto           DECIMAL(14,2)          COMMENT 'Cantidad * PrecioUnitario',
  ArchivoOrigen   STRING                 COMMENT 'Archivo de bronce de donde salió la venta (marca de agua)',
  FechaProceso    TIMESTAMP              COMMENT 'Momento en que plata insertó la venta'
)
COMMENT 'Plata: ventas limpias, sin duplicados, unidas a la versión vigente de cliente y producto'
""")

display(spark.sql(f"SHOW TABLES IN {catalogo}.plata"))
