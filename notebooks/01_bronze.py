# ---
# jupyter:
#   jupytext:
#     formats: ipynb,py:percent
#   kernelspec:
#     display_name: Python 3
#     language: python
#     name: python3
# ---

# %% [markdown]
# # 01 · Bronze: viajes crudos, sin modificar
#
# **Hito 2 – Lakehouse con capas medallion.** La capa *bronze* es la copia fiel de la fuente:
# guarda los 12 CSV mensuales de Divvy **tal como llegan**, para poder reprocesar o auditar
# cualquier transformación posterior.
#
# Decisiones de diseño:
#
# | Decisión | Por qué |
# |---|---|
# | Todas las columnas como `string` | Un cast fallido en la ingesta perdería datos en silencio; los tipos se aplican en silver, donde los errores quedan registrados. |
# | Sin filtros ni deduplicación | Bronze no decide qué es "malo": eso lo hacen las reglas documentadas de silver. |
# | Columnas de linaje `_archivo_origen`, `_periodo`, `_ingesta_utc`, `_lote_id` | Cada fila se puede rastrear hasta el zip exacto del manifiesto (URL + SHA-256). |
# | Partición por `_periodo` (mes del archivo) | Recarga idempotente de un mes con `replaceWhere` sin tocar el resto. |
# | Contrato de esquema | Si Divvy cambia el encabezado del CSV, la ingesta falla en vez de cargar columnas corridas. |
#
# Además se simula la llegada incremental de la fuente (un archivo por día, como dejaría un
# ingestor diario) para producir el problema de **archivos pequeños** y resolverlo con `OPTIMIZE`.

# %%
import json
import uuid
import datetime as dt

import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql import types as T

from bikeshare import config
from bikeshare.spark import get_spark, detalle, info_entorno, ruta, con_comentarios

spark = get_spark("01_bronze")
pd.DataFrame([info_entorno()]).T.rename(columns={0: "versión"})

# %% [markdown]
# ## Contrato de esquema de la fuente
# El encabezado esperado se fija en código. Se verifica contra cada archivo antes de cargar.

# %%
COLUMNAS_FUENTE = [
    "ride_id", "rideable_type", "started_at", "ended_at",
    "start_station_name", "start_station_id", "end_station_name", "end_station_id",
    "start_lat", "start_lng", "end_lat", "end_lng", "member_casual",
]
ESQUEMA_RAW = T.StructType([T.StructField(c, T.StringType(), True) for c in COLUMNAS_FUENTE])

manifiesto = json.loads(config.MANIFEST.read_text())
for m in manifiesto:
    with open(config.LANDING_CSV / m["archivo_csv"], encoding="utf-8") as f:
        encabezado = [c.strip().strip('"') for c in f.readline().strip().split(",")]
    if encabezado != COLUMNAS_FUENTE:
        raise ValueError(f"Cambio de esquema en {m['archivo_csv']}: {encabezado}")
print(f"Contrato OK en {len(manifiesto)} archivos")
pd.DataFrame(manifiesto)[["periodo", "archivo_zip", "bytes_zip", "sha256_zip", "descargado_utc"]]

# %% [markdown]
# ## Ingesta
# Cada mes se escribe con `replaceWhere` sobre su partición: volver a correr el cuaderno no
# duplica filas. Para reproducir la llegada diaria de archivos, cada mes se reparte por día de
# inicio del viaje (≈30 archivos por mes).

# %%
lote_id = str(uuid.uuid4())
ingesta_utc = dt.datetime.now(dt.timezone.utc).replace(microsecond=0)

# Sin coalescencia adaptativa, para que cada día quede en su propio archivo (simulación).
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "false")

conteos = []
for m in manifiesto:
    archivo = str(config.LANDING_CSV / m["archivo_csv"])
    df = (
        spark.read.option("header", True)
        .option("quote", '"').option("escape", '"')
        .option("mode", "PERMISSIVE")
        .schema(ESQUEMA_RAW)
        .csv(archivo)
        .withColumn("_archivo_origen", F.lit(m["archivo_zip"]))
        .withColumn("_periodo", F.lit(m["periodo"]))
        .withColumn("_ingesta_utc", F.lit(ingesta_utc).cast("timestamp"))
        .withColumn("_lote_id", F.lit(lote_id))
    )
    filas_fuente = df.count()
    (
        con_comentarios(df, "bronze.viajes_raw")  # descripciones del catálogo → metadata de Delta
        .repartition(31, F.substring("started_at", 1, 10))
        .write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"_periodo = '{m['periodo']}'")
        .partitionBy("_periodo")
        .save(ruta("bronze", "viajes_raw"))
    )
    conteos.append({"periodo": m["periodo"], "filas_csv": filas_fuente})

spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
spark.sql(
    f"CREATE TABLE IF NOT EXISTS bronze.viajes_raw USING DELTA LOCATION '{ruta('bronze', 'viajes_raw')}'"
)

# %% [markdown]
# ## Conciliación fuente ↔ bronze
# Control de completitud: cada mes debe tener exactamente las filas de su CSV.

# %%
en_bronze = (
    spark.table("bronze.viajes_raw").groupBy("_periodo").count()
    .withColumnRenamed("_periodo", "periodo").withColumnRenamed("count", "filas_bronze")
    .toPandas()
)
conciliacion = pd.DataFrame(conteos).merge(en_bronze, on="periodo", how="outer")
conciliacion["diferencia"] = conciliacion["filas_bronze"] - conciliacion["filas_csv"]
assert (conciliacion["diferencia"] == 0).all(), "Bronze no coincide con la fuente"
print(f"Total en bronze: {conciliacion['filas_bronze'].sum():,} filas — sin diferencias")
conciliacion

# %% [markdown]
# ## Archivos pequeños y compactación (`OPTIMIZE`)
# La llegada diaria deja cientos de archivos de pocos MB. Cada archivo es una tarea y una
# lectura de metadatos, así que muchos archivos chicos degradan las consultas. `OPTIMIZE`
# reescribe cada partición en archivos grandes **sin cambiar los datos** (es una nueva
# versión de la tabla; las anteriores siguen disponibles para *time travel*).

# %%
antes = detalle(spark, "bronze.viajes_raw")
spark.sql("OPTIMIZE bronze.viajes_raw")
despues = detalle(spark, "bronze.viajes_raw")
filas_post = spark.table("bronze.viajes_raw").count()
assert filas_post == conciliacion["filas_bronze"].sum()
pd.DataFrame([antes, despues], index=["antes de OPTIMIZE", "después de OPTIMIZE"])

# %%
(
    spark.sql("DESCRIBE HISTORY bronze.viajes_raw")
    .select("version", "timestamp", "operation", "operationParameters", "operationMetrics")
    .orderBy("version")
    .toPandas()
    .assign(operationMetrics=lambda d: d["operationMetrics"].map(
        lambda m: {k: m[k] for k in ("numFiles", "numAddedFiles", "numRemovedFiles", "numOutputRows") if k in m}
    ))
)

# %% [markdown]
# **Lectura.** Cada carga mensual es una versión de la tabla y la compactación es la última.
# El número de archivos baja de ≈1 por día a 1 por partición mensual con el mismo número de
# filas. La versión previa a la compactación sigue consultable con `VERSION AS OF`, así que la
# operación es reversible.

# %%
v_previa = despues["version"] - 1
filas_v_previa = spark.sql(f"SELECT COUNT(*) AS n FROM bronze.viajes_raw VERSION AS OF {v_previa}").collect()[0]["n"]
print(f"Filas en la versión {v_previa} (antes de compactar): {filas_v_previa:,} = actuales: {filas_post:,}")
spark.table("bronze.viajes_raw").limit(5).toPandas()
