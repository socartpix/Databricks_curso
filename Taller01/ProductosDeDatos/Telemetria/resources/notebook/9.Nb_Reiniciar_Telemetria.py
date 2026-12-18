# Databricks notebook source
# MAGIC %md
# MAGIC # 9 · Reiniciar — Producto Telemetría
# MAGIC
# MAGIC **Qué hace:** deja el producto listo para volver a procesar desde cero, según el `alcance` elegido. Solo actúa si el
# MAGIC widget `confirmar` vale exactamente `SI`.
# MAGIC
# MAGIC | alcance | Qué borra |
# MAGIC |---|---|
# MAGIC | `oro` | Las tablas de oro |
# MAGIC | `plata_oro` | Oro + vacía `plata.lecturas` + checkpoint de plata (plata se recalcula desde bronce) |
# MAGIC | `todo` | Oro + plata + `bronce.lecturas` + los dos checkpoints (bronce vuelve a leer los archivos del volumen) |
# MAGIC | `todo_y_archivos` | Todo lo anterior + los CSV del volumen de llegada |
# MAGIC
# MAGIC **Lee:** nada. **Escribe/borra:** `<catalogo>.oro.*`, `<catalogo>.plata.lecturas`, `<catalogo>.bronce.lecturas`,
# MAGIC los checkpoints y el volumen de llegada.

# COMMAND ----------

dbutils.widgets.text("catalogo", "telemetria", "Catálogo")
dbutils.widgets.text("volumen", "eventos", "Volumen de llegada")
dbutils.widgets.text("volumen_checkpoints", "checkpoints", "Volumen de checkpoints")
dbutils.widgets.dropdown("alcance", "oro", ["oro", "plata_oro", "todo", "todo_y_archivos"], "Alcance")
dbutils.widgets.text("confirmar", "NO", "Escribe SI para confirmar")

catalogo = dbutils.widgets.get("catalogo")
volumen = dbutils.widgets.get("volumen")
volumen_checkpoints = dbutils.widgets.get("volumen_checkpoints")
alcance = dbutils.widgets.get("alcance")
confirmar = dbutils.widgets.get("confirmar").strip().upper()

ruta_llegada = f"/Volumes/{catalogo}/landing/{volumen}"
ruta_checkpoints = f"/Volumes/{catalogo}/bronce/{volumen_checkpoints}"

if confirmar != "SI":
    dbutils.notebook.exit(f"No se borró nada. Para reiniciar '{alcance}', escribe SI en el widget 'confirmar'.")

# COMMAND ----------

def borrar_ruta(ruta):
    try:
        dbutils.fs.rm(ruta, True)
    except Exception:
        pass


acciones = []

for tabla in ["ultima_lectura_dispositivo", "tendencia_lecturas", "resumen_10_minutos"]:
    spark.sql(f"DROP TABLE IF EXISTS {catalogo}.oro.{tabla}")
acciones.append("Oro borrado")

if alcance in ("plata_oro", "todo", "todo_y_archivos"):
    spark.sql(f"DELETE FROM {catalogo}.plata.lecturas")
    borrar_ruta(f"{ruta_checkpoints}/plata_lecturas")
    acciones.append("Plata vaciada y checkpoint de plata borrado")

if alcance in ("todo", "todo_y_archivos"):
    spark.sql(f"DROP TABLE IF EXISTS {catalogo}.bronce.lecturas")
    borrar_ruta(f"{ruta_checkpoints}/bronce_lecturas")
    acciones.append("Bronce y checkpoint de bronce borrados")

if alcance == "todo_y_archivos":
    for archivo in dbutils.fs.ls(ruta_llegada):
        dbutils.fs.rm(archivo.path, True)
    acciones.append("Archivos del volumen borrados")

print(" · ".join(acciones))
print("Vuelve a escribir NO en 'confirmar' para evitar reinicios accidentales.")
