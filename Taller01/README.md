# Taller 1 · Productos de datos batch y real time con arquitectura medallón

Ingeniería de Datos e IA con Databricks · Databricks Free Edition (cómputo serverless).

| Producto | Tipo | Ejecución | Catálogo |
|---|---|---|---|
| **Comercial** | Batch | `Job_Comercial`, programado cada 24 horas (06:00, America/Bogota) | `comercial` |
| **Telemetría** | Real time | `Job_Telemetria`, trigger de llegada de archivo en `/Volumes/telemetria/landing/eventos/` | `telemetria` |

## Estructura

```
ProductosDeDatos/
├── Comercial/resources/notebook/
│   ├── 0.Nb_Configuracion            catálogo, schemas, volumen, carpetas y tablas de plata
│   ├── 1.Nb_Bronce_Comercial         COPY INTO idempotente + mergeSchema (columna marca) + taskValues
│   ├── 2.1.Nb_Plata_Clientes_SCD2    limpieza, duplicados y SCD2 con MERGE (fuente duplicada, <=>)
│   ├── 2.2.Nb_Plata_Productos_SCD2   igual + schema evolution de Marca
│   ├── 2.3.Nb_Plata_Ventas           join con la versión vigente + MERGE por VentaId
│   ├── 3.Nb_Oro_Comercial            4 tablas de oro con funciones de ventana
│   └── 9.Nb_Reiniciar_Comercial      reinicio por alcance con confirmar = SI
└── Telemetria/resources/notebook/
    ├── 0.Nb_Configuracion            catálogo, schemas, volúmenes y plata.lecturas
    ├── 1.Nb_Bronce_Telemetria        readStream CSV + StructType + availableNow + checkpoint
    ├── 2.Nb_Plata_Telemetria         readStream.table + foreachBatch + MERGE por LecturaId
    ├── 3.Nb_Oro_Telemetria           3 tablas de oro con funciones de ventana
    └── 9.Nb_Reiniciar_Telemetria     reinicio por alcance (incluye checkpoints) con confirmar = SI
Utilidades/
├── Nb_Crear_Jobs                     crea Job_Comercial y Job_Telemetria por API (databricks-sdk)
├── Nb_Simular_Cargas                 simula la llegada de los 10 días y los 10 archivos de lecturas
└── Nb_Validacion                     consultas de validación de 3.8 y 4.7
```

## Convenciones

- Plata y oro con columnas en PascalCase y `COMMENT` en cada columna.
- Bronce guarda el dato como llega (texto) más `_archivo` y `_fecha_ingesta`.
- Catálogo y volúmenes llegan por widgets (parámetros del job); no hay rutas `dbfs:/`.
- Cada notebook empieza con una celda Markdown que dice qué hace, qué lee y qué escribe.

## Idempotencia

- **Bronce Comercial:** `COPY INTO` no vuelve a cargar archivos ya cargados.
- **Plata Comercial:** marca de agua por fecha de archivo (`ArchivoOrigen`); los días pendientes se procesan en orden.
  Un día sin cambios no crea versiones y las ventas se insertan con `MERGE … WHEN NOT MATCHED` por `VentaId`.
- **Telemetría:** checkpoints en `telemetria.bronce.checkpoints` y `MERGE` por `LecturaId` en plata.
- **Oro:** `CREATE OR REPLACE TABLE … AS SELECT` desde plata.

## Puntos extra

- `1.Nb_Bronce_Comercial` publica `archivos_cargados` con `dbutils.jobs.taskValues.set`, y `Job_Comercial` tiene una tarea
  If/else (`Hay_Archivos_Nuevos`) que no ejecuta plata ni oro si no llegó nada.
- Notebooks `9.Nb_Reiniciar_*` con widgets `alcance` y `confirmar = SI`.

## Cómo ejecutarlo

1. Ejecutar `0.Nb_Configuracion` de los dos productos.
2. Ejecutar `Utilidades/Nb_Crear_Jobs`.
3. Subir los CSV (o los `.zip`) al volumen `comercial.landing.fuente`.
4. Ejecutar `Utilidades/Nb_Simular_Cargas`: carga los 10 días de Comercial (una ejecución por día), los 10 archivos de
   Telemetría (una ejecución por archivo, disparada por el trigger), corre las pruebas de idempotencia y pausa el trigger.
5. Ejecutar `Utilidades/Nb_Validacion`.

## Resultados esperados

| Tabla | Resultado |
|---|---|
| bronce.clientes · productos · ventas | 100 filas cada una |
| plata.clientes | 64 versiones · 37 vigentes · 9 descartadas |
| plata.productos | 47 versiones · 19 vigentes · 9 descartadas |
| plata.ventas | 70 ventas · 20 descartadas · monto 3 530 000 |
| oro.ranking_productos (top 3) | Leche Entera 6 U · Café Molido 500 G · Aceite De Oliva 1 L |
| oro.ventas_por_ciudad | Cartagena primera |
| telemetria bronce.lecturas | 200 filas |
| telemetria plata.lecturas | 160 (40 por sensor) · 65 en Alerta |
| oro.ultima_lectura_dispositivo | 4 filas |
