# Databricks notebook source
# MAGIC %md
# MAGIC # Utilidad · Simular la llegada de los archivos
# MAGIC
# MAGIC **Qué hace:** reemplaza la parte manual del taller (subir archivos día por día y pulsar *Run now*):
# MAGIC
# MAGIC - **Comercial:** para cada día (20261101 … 20261110) copia los 3 CSV del día a las carpetas del volumen de llegada y
# MAGIC   ejecuta `Job_Comercial`, esperando a que termine. Al final lo ejecuta una vez más **sin archivos nuevos** (prueba de
# MAGIC   idempotencia).
# MAGIC - **Telemetría:** copia `lecturas_001.csv` … `lecturas_010.csv` **uno por uno** al volumen de llegada y espera a que el
# MAGIC   **trigger de llegada de archivo** dispare `Job_Telemetria` y termine (una ejecución por archivo). Al final lo ejecuta
# MAGIC   con *Run now* sin archivos nuevos (idempotencia) y **pausa el trigger** para no gastar cuota.
# MAGIC
# MAGIC **Antes:** ejecuta `0.Nb_Configuracion` de cada producto y `Utilidades/Nb_Crear_Jobs`. Luego sube los 40 CSV del
# MAGIC Classroom (sueltos, en carpetas o en un `.zip`) al volumen `ruta_fuente`. Si el volumen no existe, este notebook lo
# MAGIC crea y se detiene para que subas los archivos.
# MAGIC
# MAGIC **Lee:** `ruta_fuente`. **Escribe:** los volúmenes de llegada de los dos productos y ejecuta los jobs.

# COMMAND ----------

dbutils.widgets.text("ruta_fuente", "/Volumes/comercial/landing/fuente", "Volumen con los 40 CSV")
dbutils.widgets.dropdown("producto", "ambos", ["ambos", "comercial", "telemetria"], "Producto")
dbutils.widgets.dropdown("prueba_idempotencia", "SI", ["SI", "NO"], "Ejecutar prueba de idempotencia")

ruta_fuente = dbutils.widgets.get("ruta_fuente").rstrip("/")
producto = dbutils.widgets.get("producto")
prueba_idempotencia = dbutils.widgets.get("prueba_idempotencia") == "SI"

# COMMAND ----------

import os
import re
import time
import zipfile
from datetime import timedelta

from databricks.sdk import WorkspaceClient
from databricks.sdk.service import jobs

w = WorkspaceClient()

# Crear el volumen fuente si no existe
partes = ruta_fuente.split("/")  # ['', 'Volumes', catalogo, schema, volumen, ...]
spark.sql(
    f"CREATE VOLUME IF NOT EXISTS {partes[2]}.{partes[3]}.{partes[4]} "
    "COMMENT 'Archivos originales del taller para simular su llegada'"
)

# Descomprimir los .zip que haya
for raiz, _, nombres in os.walk(ruta_fuente):
    for nombre in nombres:
        if nombre.lower().endswith(".zip"):
            destino = os.path.join(ruta_fuente, "_extraido", os.path.splitext(nombre)[0])
            if not os.path.exists(destino):
                with zipfile.ZipFile(os.path.join(raiz, nombre)) as z:
                    z.extractall(destino)
                print(f"Descomprimido {nombre}")

# Índice nombre de archivo → ruta
archivos = {}
for raiz, _, nombres in os.walk(ruta_fuente):
    if "__MACOSX" in raiz:
        continue
    for nombre in nombres:
        if nombre.lower().endswith(".csv") and not nombre.startswith("._"):
            archivos.setdefault(nombre, os.path.join(raiz, nombre))

patron_comercial = re.compile(r"^(clientes|productos|ventas)_(\d{8})\.csv$")
patron_telemetria = re.compile(r"^lecturas_\d+\.csv$")

dias = sorted({patron_comercial.match(n).group(2) for n in archivos if patron_comercial.match(n)})
lecturas = sorted(n for n in archivos if patron_telemetria.match(n))

print(f"Días comerciales encontrados: {len(dias)} | Archivos de telemetría: {len(lecturas)}")
if not dias and not lecturas:
    dbutils.notebook.exit(
        f"No hay CSV en {ruta_fuente}. Súbelos en Catalog → {partes[2]} → {partes[3]} → {partes[4]} → "
        "Upload to this volume, y vuelve a ejecutar."
    )

# COMMAND ----------

def id_job(nombre):
    encontrados = list(w.jobs.list(name=nombre))
    if not encontrados:
        raise ValueError(f"No existe {nombre}. Ejecuta primero Utilidades/Nb_Crear_Jobs.")
    return encontrados[0].job_id


def ejecutar_y_esperar(job_id, etiqueta):
    try:
        run = w.jobs.run_now(job_id=job_id).result(timeout=timedelta(minutes=60))
        estado = run.state.result_state.value if run.state.result_state else run.state.life_cycle_state.value
        print(f"{etiqueta}: {estado} · {run.run_page_url}")
        return run
    except Exception as e:
        raise RuntimeError(f"{etiqueta} falló: {e}") from e


def copiar(origen, destino):
    dbutils.fs.cp(origen, destino)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Producto Comercial: 10 días + prueba de idempotencia

# COMMAND ----------

if producto in ("ambos", "comercial") and dias:
    job_comercial = id_job("Job_Comercial")
    llegada = "/Volumes/comercial/landing/archivos"

    for dia in dias:
        nuevos = 0
        for tipo in ["clientes", "productos", "ventas"]:
            nombre = f"{tipo}_{dia}.csv"
            destino = f"{llegada}/{tipo}/{nombre}"
            if nombre in archivos and not os.path.exists(destino):
                copiar(archivos[nombre], destino)
                nuevos += 1
        if nuevos == 0:
            print(f"Día {dia}: ya estaba cargado, se omite")
            continue
        ejecutar_y_esperar(job_comercial, f"Job_Comercial · día {dia} ({nuevos} archivos)")

    if prueba_idempotencia:
        ejecutar_y_esperar(job_comercial, "Job_Comercial · prueba de idempotencia (sin archivos nuevos)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Producto Telemetría: un archivo a la vez con el trigger de llegada de archivo

# COMMAND ----------

def esperar_ejecucion_disparada(job_id, desde_ms, espera_inicio_s=480):
    """Espera a que el trigger dispare una ejecución iniciada después de desde_ms y a que termine."""
    limite = time.time() + espera_inicio_s
    run_id = None
    while run_id is None and time.time() < limite:
        runs = list(w.jobs.list_runs(job_id=job_id, start_time_from=desde_ms))
        if runs:
            run_id = runs[-1].run_id
        else:
            time.sleep(15)
    if run_id is None:
        return None
    while True:
        run = w.jobs.get_run(run_id)
        if run.state.life_cycle_state.value in ("TERMINATED", "SKIPPED", "INTERNAL_ERROR"):
            return run
        time.sleep(15)


if producto in ("ambos", "telemetria") and lecturas:
    job_telemetria = id_job("Job_Telemetria")
    llegada = "/Volumes/telemetria/landing/eventos"

    # Asegurar que el trigger esté activo
    ajustes = w.jobs.get(job_telemetria).settings
    if ajustes.trigger and ajustes.trigger.pause_status == jobs.PauseStatus.PAUSED:
        ajustes.trigger.pause_status = jobs.PauseStatus.UNPAUSED
        w.jobs.update(job_id=job_telemetria, new_settings=jobs.JobSettings(trigger=ajustes.trigger))
        print("Trigger de Job_Telemetria reactivado")

    for nombre in lecturas:
        destino = f"{llegada}/{nombre}"
        if os.path.exists(destino):
            print(f"{nombre}: ya estaba en el volumen, se omite")
            continue
        desde = int(time.time() * 1000)
        copiar(archivos[nombre], destino)
        run = esperar_ejecucion_disparada(job_telemetria, desde)
        if run is None:
            print(f"{nombre}: el trigger no arrancó en 8 minutos; se ejecuta con Run now")
            ejecutar_y_esperar(job_telemetria, f"Job_Telemetria · {nombre}")
        else:
            estado = run.state.result_state.value if run.state.result_state else run.state.life_cycle_state.value
            print(f"Job_Telemetria · {nombre} (trigger {run.trigger.value if run.trigger else '?'}): {estado} · {run.run_page_url}")
            if estado != "SUCCESS":
                raise RuntimeError(f"Job_Telemetria falló con {nombre}. Revisa {run.run_page_url}")

    if prueba_idempotencia:
        ejecutar_y_esperar(job_telemetria, "Job_Telemetria · prueba de idempotencia (sin archivos nuevos)")

    # Pausar el trigger para no gastar cuota
    ajustes = w.jobs.get(job_telemetria).settings
    if ajustes.trigger:
        ajustes.trigger.pause_status = jobs.PauseStatus.PAUSED
        w.jobs.update(job_id=job_telemetria, new_settings=jobs.JobSettings(trigger=ajustes.trigger))
        print("Trigger de Job_Telemetria pausado")

# COMMAND ----------

print("Listo. Ejecuta Utilidades/Nb_Validacion para revisar los resultados.")
