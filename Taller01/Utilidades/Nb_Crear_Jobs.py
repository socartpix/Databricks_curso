# Databricks notebook source
# MAGIC %md
# MAGIC # Utilidad · Crear los jobs del taller
# MAGIC
# MAGIC **Qué hace:** crea (o vuelve a crear) `Job_Comercial` y `Job_Telemetria` con la API de Jobs (`databricks-sdk`),
# MAGIC apuntando a los notebooks de esta misma carpeta Git y con cómputo **serverless**.
# MAGIC
# MAGIC | Job | Tareas | Parámetros | Trigger |
# MAGIC |---|---|---|---|
# MAGIC | `Job_Comercial` | 1 → (If/else: ¿llegaron archivos?) → 2.1 y 2.2 en paralelo → 2.3 → 3 | `catalogo`, `volumen` | Programado todos los días 06:00 (America/Bogota) |
# MAGIC | `Job_Telemetria` | 1 → 2 → 3 | `catalogo`, `volumen`, `volumen_checkpoints` | Llegada de archivo en `/Volumes/telemetria/landing/eventos/` |
# MAGIC
# MAGIC Si ya existe un job con el mismo nombre, se borra y se crea de nuevo.
# MAGIC
# MAGIC **Antes:** ejecuta `0.Nb_Configuracion` de cada producto (el trigger de archivo necesita que el volumen exista).
# MAGIC
# MAGIC **Lee:** la ruta de este notebook. **Escribe:** los dos jobs.

# COMMAND ----------

dbutils.widgets.text("email", "", "Correo para notificaciones (vacío = tu usuario)")
dbutils.widgets.dropdown("usar_if_else", "SI", ["SI", "NO"], "Tarea If/else en Job_Comercial")
dbutils.widgets.text("zona_horaria", "America/Bogota", "Zona horaria del trigger programado")
dbutils.widgets.text("ruta_repo", "", "Ruta de la carpeta Git (vacío = automática)")

# COMMAND ----------

from databricks.sdk import WorkspaceClient
from databricks.sdk.service import jobs

w = WorkspaceClient()

email = dbutils.widgets.get("email").strip() or w.current_user.me().user_name
usar_if_else = dbutils.widgets.get("usar_if_else") == "SI"
zona_horaria = dbutils.widgets.get("zona_horaria").strip()

# Ruta de la carpeta Git: la de este notebook sin "/Utilidades/Nb_Crear_Jobs".
# Si el widget ruta_repo tiene valor, se usa ese.
import os

ruta_repo = dbutils.widgets.get("ruta_repo").strip()
if not ruta_repo:
    try:
        ruta_notebook = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
        ruta_repo = ruta_notebook.rsplit("/Utilidades/", 1)[0]
    except Exception:
        ruta_repo = os.getcwd().rsplit("/Utilidades", 1)[0]  # en serverless el cwd es la carpeta del notebook
if ruta_repo.startswith("/Workspace/"):
    ruta_repo = ruta_repo[len("/Workspace"):]

nb_comercial = f"{ruta_repo}/ProductosDeDatos/Comercial/resources/notebook"
nb_telemetria = f"{ruta_repo}/ProductosDeDatos/Telemetria/resources/notebook"

print(f"Repositorio: {ruta_repo}")
print(f"Notificaciones a: {email}")

# Comprobación: los notebooks deben existir en esa ruta
for ruta in [f"{nb_comercial}/1.Nb_Bronce_Comercial", f"{nb_telemetria}/1.Nb_Bronce_Telemetria"]:
    try:
        w.workspace.get_status(ruta)
    except Exception as e:
        raise ValueError(
            f"No encuentro {ruta}. Escribe la ruta de tu carpeta Git en el widget 'ruta_repo' "
            "(por ejemplo /Users/tu_correo/Taller01)."
        ) from e

# COMMAND ----------

def tarea_notebook(clave, ruta, depende_de=None, descripcion=""):
    return jobs.Task(
        task_key=clave,
        description=descripcion,
        notebook_task=jobs.NotebookTask(notebook_path=ruta, source=jobs.Source.WORKSPACE),
        depends_on=depende_de or [],
        timeout_seconds=3600,
    )


def recrear_job(nombre, **config):
    for existente in w.jobs.list(name=nombre):
        w.jobs.delete(existente.job_id)
        print(f"Borrado {nombre} anterior (id {existente.job_id})")
    creado = w.jobs.create(name=nombre, **config)
    print(f"Creado {nombre}: {w.config.host.rstrip('/')}/jobs/{creado.job_id}")
    return creado.job_id

# COMMAND ----------

# MAGIC %md
# MAGIC ## Job_Comercial (batch, programado cada 24 horas)

# COMMAND ----------

tareas = [
    tarea_notebook("Bronce_Comercial", f"{nb_comercial}/1.Nb_Bronce_Comercial",
                   descripcion="COPY INTO de clientes, productos y ventas"),
]

if usar_if_else:
    tareas.append(jobs.Task(
        task_key="Hay_Archivos_Nuevos",
        description="If/else: sigue con plata y oro solo si bronce cargó archivos",
        condition_task=jobs.ConditionTask(
            op=jobs.ConditionTaskOp.GREATER_THAN,
            left="{{tasks.Bronce_Comercial.values.archivos_cargados}}",
            right="0",
        ),
        depends_on=[jobs.TaskDependency(task_key="Bronce_Comercial")],
    ))
    antes_de_plata = [jobs.TaskDependency(task_key="Hay_Archivos_Nuevos", outcome="true")]
else:
    antes_de_plata = [jobs.TaskDependency(task_key="Bronce_Comercial")]

tareas += [
    tarea_notebook("Plata_Clientes_SCD2", f"{nb_comercial}/2.1.Nb_Plata_Clientes_SCD2", antes_de_plata,
                   "Limpieza, duplicados y SCD2 de clientes"),
    tarea_notebook("Plata_Productos_SCD2", f"{nb_comercial}/2.2.Nb_Plata_Productos_SCD2", antes_de_plata,
                   "Limpieza, duplicados, schema evolution y SCD2 de productos"),
    tarea_notebook("Plata_Ventas", f"{nb_comercial}/2.3.Nb_Plata_Ventas",
                   [jobs.TaskDependency(task_key="Plata_Clientes_SCD2"),
                    jobs.TaskDependency(task_key="Plata_Productos_SCD2")],
                   "Ventas unidas a la versión vigente, sin duplicados"),
    tarea_notebook("Oro_Comercial", f"{nb_comercial}/3.Nb_Oro_Comercial",
                   [jobs.TaskDependency(task_key="Plata_Ventas")],
                   "Métricas de oro con funciones de ventana"),
]

job_comercial = recrear_job(
    "Job_Comercial",
    description="Taller 1 · Producto Comercial (batch): bronce → plata (SCD2) → oro. Programado cada 24 horas.",
    tasks=tareas,
    parameters=[
        jobs.JobParameterDefinition(name="catalogo", default="comercial"),
        jobs.JobParameterDefinition(name="volumen", default="archivos"),
    ],
    schedule=jobs.CronSchedule(
        quartz_cron_expression="0 0 6 * * ?",
        timezone_id=zona_horaria,
        pause_status=jobs.PauseStatus.UNPAUSED,
    ),
    email_notifications=jobs.JobEmailNotifications(on_failure=[email]),
    max_concurrent_runs=1,
    queue=jobs.QueueSettings(enabled=True),
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Job_Telemetria (real time, trigger de llegada de archivo)

# COMMAND ----------

job_telemetria = recrear_job(
    "Job_Telemetria",
    description="Taller 1 · Producto Telemetría (real time): se dispara cuando llega un archivo al volumen.",
    tasks=[
        tarea_notebook("Bronce_Telemetria", f"{nb_telemetria}/1.Nb_Bronce_Telemetria",
                       descripcion="readStream CSV con availableNow y checkpoint"),
        tarea_notebook("Plata_Telemetria", f"{nb_telemetria}/2.Nb_Plata_Telemetria",
                       [jobs.TaskDependency(task_key="Bronce_Telemetria")],
                       "foreachBatch + MERGE por LecturaId"),
        tarea_notebook("Oro_Telemetria", f"{nb_telemetria}/3.Nb_Oro_Telemetria",
                       [jobs.TaskDependency(task_key="Plata_Telemetria")],
                       "Métricas de oro con funciones de ventana"),
    ],
    parameters=[
        jobs.JobParameterDefinition(name="catalogo", default="telemetria"),
        jobs.JobParameterDefinition(name="volumen", default="eventos"),
        jobs.JobParameterDefinition(name="volumen_checkpoints", default="checkpoints"),
    ],
    trigger=jobs.TriggerSettings(
        file_arrival=jobs.FileArrivalTriggerConfiguration(
            url="/Volumes/telemetria/landing/eventos/",
            min_time_between_triggers_seconds=60,
            wait_after_last_change_seconds=30,
        ),
        pause_status=jobs.PauseStatus.UNPAUSED,
    ),
    email_notifications=jobs.JobEmailNotifications(on_failure=[email]),
    max_concurrent_runs=1,
    queue=jobs.QueueSettings(enabled=True),
)

# COMMAND ----------

print(f"Job_Comercial  id: {job_comercial}")
print(f"Job_Telemetria id: {job_telemetria}")

# Volumen donde se suben los CSV originales para Utilidades/Nb_Simular_Cargas
spark.sql(
    "CREATE VOLUME IF NOT EXISTS comercial.landing.fuente "
    "COMMENT 'Archivos originales del taller para simular su llegada'"
)
print("Sube los CSV (o los .zip del Classroom) a Catalog → comercial → landing → fuente")
