# Databricks notebook source
# MAGIC %md
# MAGIC # 9 · Reiniciar — Producto Comercial
# MAGIC
# MAGIC **Qué hace:** deja el producto listo para volver a cargar desde cero, según el `alcance` elegido. Solo actúa si el widget
# MAGIC `confirmar` vale exactamente `SI`.
# MAGIC
# MAGIC | alcance | Qué borra |
# MAGIC |---|---|
# MAGIC | `oro` | Las tablas de oro |
# MAGIC | `plata_oro` | Oro + vacía las tablas de plata (conservan su esquema) |
# MAGIC | `todo` | Oro + plata + bronce (bronce se recrea vacía, así `COPY INTO` olvida los archivos ya cargados) |
# MAGIC | `todo_y_archivos` | Todo lo anterior + los CSV del volumen de llegada |
# MAGIC
# MAGIC **Lee:** nada. **Escribe/borra:** `<catalogo>.oro.*`, `<catalogo>.plata.*`, `<catalogo>.bronce.*` y el volumen de llegada.

# COMMAND ----------

dbutils.widgets.text("catalogo", "comercial", "Catálogo")
dbutils.widgets.text("volumen", "archivos", "Volumen de llegada")
dbutils.widgets.dropdown("alcance", "oro", ["oro", "plata_oro", "todo", "todo_y_archivos"], "Alcance")
dbutils.widgets.text("confirmar", "NO", "Escribe SI para confirmar")

catalogo = dbutils.widgets.get("catalogo")
volumen = dbutils.widgets.get("volumen")
alcance = dbutils.widgets.get("alcance")
confirmar = dbutils.widgets.get("confirmar").strip().upper()
ruta_volumen = f"/Volumes/{catalogo}/landing/{volumen}"

if confirmar != "SI":
    dbutils.notebook.exit(f"No se borró nada. Para reiniciar '{alcance}', escribe SI en el widget 'confirmar'.")

# COMMAND ----------

acciones = []

# Oro: siempre
for tabla in ["ventas_diarias", "ventas_por_ciudad", "ranking_productos", "clientes_top"]:
    spark.sql(f"DROP TABLE IF EXISTS {catalogo}.oro.{tabla}")
acciones.append("Oro borrado")

# Plata: se vacía (conserva esquema y COMMENT)
if alcance in ("plata_oro", "todo", "todo_y_archivos"):
    for tabla in ["ventas", "clientes", "productos"]:
        spark.sql(f"DELETE FROM {catalogo}.plata.{tabla}")
    acciones.append("Plata vaciada")

# Bronce: se borra y se recrea vacía para que COPY INTO vuelva a cargar los archivos
if alcance in ("todo", "todo_y_archivos"):
    for tabla in ["clientes", "productos", "ventas"]:
        spark.sql(f"DROP TABLE IF EXISTS {catalogo}.bronce.{tabla}")
        spark.sql(
            f"CREATE TABLE IF NOT EXISTS {catalogo}.bronce.{tabla} "
            f"COMMENT 'Bronce: {tabla} tal como llegan del volumen, con _archivo y _fecha_ingesta'"
        )
    acciones.append("Bronce recreada vacía")

# Archivos del volumen
if alcance == "todo_y_archivos":
    for carpeta in ["clientes", "productos", "ventas"]:
        dbutils.fs.rm(f"{ruta_volumen}/{carpeta}/", True)
        dbutils.fs.mkdirs(f"{ruta_volumen}/{carpeta}/")
    acciones.append("Archivos del volumen borrados")

print(" · ".join(acciones))
print("Vuelve a escribir NO en 'confirmar' para evitar reinicios accidentales.")
