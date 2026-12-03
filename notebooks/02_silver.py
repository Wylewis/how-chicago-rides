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
# # 02 · Silver: viajes limpios, tipados y con calidad documentada
#
# **Hito 2 – Lakehouse.** Silver toma bronze, aplica tipos y **reglas de calidad documentadas**,
# y separa lo que no se puede usar (cuarentena) de lo que se conserva con una marca.
# El principio es **no perder información de negocio**: un viaje sin estación de destino
# es un viaje real (bici eléctrica estacionada fuera de un dock) y se queda en silver.
#
# | Regla | Qué valida | Dimensión | Acción | Umbral de alerta |
# |---|---|---|---|---|
# | DQ01 | `ride_id` único | Unicidad | Duplicado → cuarentena (se conserva la primera aparición) | 0,01 % |
# | DQ02 | Campos obligatorios presentes y fechas parseables | Completitud | Cuarentena | 0,01 % |
# | DQ03 | `member_casual` y `rideable_type` en el dominio | Validez | Cuarentena | 0,01 % |
# | DQ04 | Fin ≥ inicio | Consistencia | Cuarentena | 0,01 % |
# | DQ05 | Duración ≥ 60 s | Validez | Cuarentena (arranque falso o re-anclaje) | 3 % |
# | DQ06 | Duración ≤ 24 h | Validez | **Se conserva** con `es_duracion_atipica` (bici no devuelta: dato de pérdidas) | 0,2 % |
# | DQ07 | Coordenadas dentro del área de servicio | Exactitud | **Se conserva**; se anula solo la coordenada inválida | 0,01 % |
# | DQ08 | Estación de destino informada | Completitud | **Se conserva**; `tipo_destino` = `sin_estacion_con_gps` / `sin_datos`; la zona se infiere en gold | 30 % |
# | DQ09 | Inicio dentro de la ventana de análisis | Consistencia | **Se conserva** con `en_ventana = false`; gold lo excluye | 0,1 % |
#
# Los resultados de cada ejecución se guardan en `silver.dq_resultados` (historial), que
# alimenta el panel y el proceso de incidentes del documento de gobierno.

# %%
import uuid
import datetime as dt

import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql import Window as W

from bikeshare import config
from bikeshare.calendario import tabla_fechas
from bikeshare.geo import haversine_km_col
from bikeshare.spark import get_spark, escribir_delta, detalle, info_entorno

spark = get_spark("02_silver")
ejecucion_id = str(uuid.uuid4())
ejecucion_utc = dt.datetime.now(dt.timezone.utc).replace(microsecond=0)
pd.DataFrame([info_entorno()]).T.rename(columns={0: "versión"})

# %% [markdown]
# ## 1. Tipado
# Las fechas vienen como hora local de Chicago sin zona; se interpretan como hora de reloj.

# %%
raw = spark.table("bronze.viajes_raw")
total_bronze = raw.count()

b = config.BBOX
def en_area(lat, lng):
    return lat.between(b["lat_min"], b["lat_max"]) & lng.between(b["lng_min"], b["lng_max"])

t = (
    raw
    .withColumn("inicio_ts", F.to_timestamp("started_at"))
    .withColumn("fin_ts", F.to_timestamp("ended_at"))
    .withColumn("duracion_seg", F.col("fin_ts").cast("double") - F.col("inicio_ts").cast("double"))
    .withColumn("o_lat", F.col("start_lat").cast("double"))
    .withColumn("o_lng", F.col("start_lng").cast("double"))
    .withColumn("d_lat", F.col("end_lat").cast("double"))
    .withColumn("d_lng", F.col("end_lng").cast("double"))
    # Orden de aparición de cada ride_id (los viajes que cruzan fin de mes vienen en dos archivos)
    .withColumn("_aparicion", F.row_number().over(W.partitionBy("ride_id").orderBy("_periodo", "_ingesta_utc")))
)

# %% [markdown]
# ## 2. Reglas que mandan a cuarentena (DQ01–DQ05)
# Se evalúan en orden y cada fila rechazada guarda **qué regla falló**. Así la cuarentena es
# auditable y se puede reprocesar si una regla cambia.

# %%
obligatorios_ok = (
    F.col("ride_id").isNotNull() & F.col("inicio_ts").isNotNull() & F.col("fin_ts").isNotNull()
    & F.col("member_casual").isNotNull() & F.col("rideable_type").isNotNull()
    & F.col("o_lat").isNotNull() & F.col("o_lng").isNotNull()
)
t = t.withColumn(
    "regla_rechazo",
    F.when(~obligatorios_ok, "DQ02")
    .when(~F.col("member_casual").isin(config.TIPOS_USUARIO) | ~F.col("rideable_type").isin(config.TIPOS_BICI), "DQ03")
    .when(F.col("_aparicion") > 1, "DQ01")
    .when(F.col("duracion_seg") < 0, "DQ04")
    .when(F.col("duracion_seg") < config.DURACION_MIN_SEG, "DQ05"),
).cache()

motivos = {
    "DQ01": "ride_id duplicado (viaje repetido en dos archivos mensuales)",
    "DQ02": "campo obligatorio ausente o fecha no parseable",
    "DQ03": "tipo de usuario o de bicicleta fuera del dominio",
    "DQ04": "fecha de fin anterior a la de inicio",
    "DQ05": "duración menor a 60 s (arranque falso)",
}
motivo_col = F.create_map(*[x for k, v in motivos.items() for x in (F.lit(k), F.lit(v))])

cuarentena = (
    t.where(F.col("regla_rechazo").isNotNull())
    .select(
        *[c for c in raw.columns],
        F.col("regla_rechazo").alias("regla_id"),
        motivo_col[F.col("regla_rechazo")].alias("motivo"),
        F.lit(ejecucion_id).alias("_ejecucion_id"),
    )
)
escribir_delta(cuarentena, "silver", "viajes_cuarentena", particion=["_periodo"])
spark.table("silver.viajes_cuarentena").groupBy("regla_id", "motivo").count().orderBy("regla_id").toPandas()

# %% [markdown]
# ## 3. Reglas que conservan el viaje con una marca (DQ06–DQ09) y atributos derivados
#
# * **DQ06** – más de 24 h: casi siempre una bici que no se devolvió. Borrarla escondería
#   pérdidas y robos; se conserva marcada y se excluye solo de las métricas de duración.
# * **DQ07** – una coordenada fuera del área de servicio se anula (es un error de GPS), pero
#   el viaje, el usuario, la bici y la hora siguen siendo válidos.
# * **DQ08** – un viaje sin estación de destino es una bici eléctrica estacionada fuera de un
#   dock. Se distingue si tiene GPS (`sin_estacion_con_gps`, la zona se infiere en gold) o si no
#   tiene ningún dato de destino (`sin_datos`).
# * **DQ09** – el archivo de noviembre trae viajes que empezaron el 31 de octubre: son válidos
#   pero quedan fuera de la ventana de 12 meses.

# %%
fechas = spark.createDataFrame(tabla_fechas("2025-10-01", "2026-11-30")[["fecha", "tipo_dia"]])

validos = t.where(F.col("regla_rechazo").isNull())
o_ok = en_area(F.col("o_lat"), F.col("o_lng"))
d_ok = en_area(F.col("d_lat"), F.col("d_lng"))

silver = (
    validos
    .withColumn("origen_lat", F.when(o_ok, F.col("o_lat")))
    .withColumn("origen_lng", F.when(o_ok, F.col("o_lng")))
    .withColumn("destino_lat", F.when(d_ok, F.col("d_lat")))
    .withColumn("destino_lng", F.when(d_ok, F.col("d_lng")))
    .withColumn("tipo_origen", F.when(F.col("start_station_id").isNotNull(), "estacion").otherwise("sin_estacion_con_gps"))
    .withColumn(
        "tipo_destino",
        F.when(F.col("end_station_id").isNotNull(), "estacion")
        .when(F.col("destino_lat").isNotNull(), "sin_estacion_con_gps")
        .otherwise("sin_datos"),
    )
    .withColumn("es_duracion_atipica", F.col("duracion_seg") > config.DURACION_MAX_SEG)
    .withColumn("fecha", F.to_date("inicio_ts"))
    .withColumn("en_ventana", F.col("fecha").between(F.lit(config.VENTANA_INICIO), F.lit(config.VENTANA_FIN)))
    .withColumn("distancia_km", F.round(haversine_km_col(F.col("origen_lat"), F.col("origen_lng"), F.col("destino_lat"), F.col("destino_lng")), 3))
    .withColumn(
        "banderas_calidad",
        F.filter(
            F.array(
                F.when(F.col("es_duracion_atipica"), F.lit("DQ06_duracion_mayor_24h")),
                F.when(~o_ok, F.lit("DQ07_coord_origen_fuera_de_area")),
                F.when(F.col("d_lat").isNotNull() & ~d_ok, F.lit("DQ07_coord_destino_fuera_de_area")),
                F.when(F.col("end_station_id").isNull(), F.lit("DQ08_sin_estacion_destino")),
                F.when(~F.col("en_ventana"), F.lit("DQ09_fuera_de_ventana")),
            ),
            lambda x: x.isNotNull(),
        ),
    )
    .join(F.broadcast(fechas), "fecha", "left")
    .select(
        "ride_id",
        F.col("rideable_type").alias("tipo_bici"),
        F.col("member_casual").alias("tipo_usuario"),
        "inicio_ts", "fin_ts", "fecha",
        F.hour("inicio_ts").alias("hora"),
        F.date_format("inicio_ts", "yyyy-MM").alias("anio_mes"),
        "tipo_dia",
        F.round(F.col("duracion_seg") / 60, 2).alias("duracion_min"),
        F.col("start_station_id").alias("estacion_origen_id"),
        F.col("start_station_name").alias("estacion_origen_nombre"),
        F.col("end_station_id").alias("estacion_destino_id"),
        F.col("end_station_name").alias("estacion_destino_nombre"),
        "origen_lat", "origen_lng", "destino_lat", "destino_lng", "distancia_km",
        (F.col("start_station_id").isNotNull() & (F.col("start_station_id") == F.col("end_station_id"))).alias("es_ida_vuelta"),
        "tipo_origen", "tipo_destino", "es_duracion_atipica", "en_ventana", "banderas_calidad",
        "_periodo", "_archivo_origen", "_lote_id",
    )
)
escribir_delta(silver, "silver", "viajes", particion=["anio_mes"])
sv = spark.table("silver.viajes")
total_silver = sv.count()
total_cuarentena = spark.table("silver.viajes_cuarentena").count()
assert total_silver + total_cuarentena == total_bronze, "Se perdieron filas entre bronze y silver"
print(f"bronze {total_bronze:,} = silver {total_silver:,} + cuarentena {total_cuarentena:,}")

# %% [markdown]
# ## 4. Resultado de las reglas → `silver.dq_resultados`

# %%
reglas = [
    # id, descripción, dimensión, acción, umbral %, responsable (rol de steward)
    ("DQ01", "ride_id único", "Unicidad", "cuarentena", 0.01, "Steward de Viajes"),
    ("DQ02", "Campos obligatorios y fechas parseables", "Completitud", "cuarentena", 0.01, "Steward de Viajes"),
    ("DQ03", "Dominio de tipo de usuario y de bicicleta", "Validez", "cuarentena", 0.01, "Steward de Viajes"),
    ("DQ04", "Fin posterior o igual al inicio", "Consistencia", "cuarentena", 0.01, "Steward de Viajes"),
    ("DQ05", "Duración de al menos 60 s", "Validez", "cuarentena", 3.0, "Steward de Viajes"),
    ("DQ06", "Duración de hasta 24 h", "Validez", "marca es_duracion_atipica", 0.2, "Steward de Viajes"),
    ("DQ07", "Coordenadas dentro del área de servicio", "Exactitud", "anula coordenada y marca", 0.01, "Steward de Estaciones"),
    ("DQ08", "Estación de destino informada", "Completitud", "marca tipo_destino; zona inferida en gold", 30.0, "Steward de Estaciones"),
    ("DQ09", "Inicio dentro de la ventana de análisis", "Consistencia", "marca en_ventana; excluido de gold", 0.1, "Steward de Viajes"),
]
conteo_cuarentena = dict(spark.table("silver.viajes_cuarentena").groupBy("regla_id").count().collect())
conteo_marcas = (
    sv.select(F.explode("banderas_calidad").alias("b"))
    .withColumn("regla_id", F.substring("b", 1, 4))
    .groupBy("regla_id").agg(F.countDistinct("b").alias("variantes"), F.count("*").alias("n"))
)
conteo_marcas = {r["regla_id"]: r["n"] for r in conteo_marcas.collect()}
# DQ07 cuenta filas con alguna coordenada inválida (origen o destino)
conteo_marcas["DQ07"] = sv.where(F.exists("banderas_calidad", lambda x: x.startswith("DQ07"))).count()

filas = []
for rid, desc, dim, accion, umbral, resp in reglas:
    afectadas = conteo_cuarentena.get(rid, 0) + conteo_marcas.get(rid, 0)
    pct = 100 * afectadas / total_bronze
    filas.append({
        "ejecucion_id": ejecucion_id, "ejecucion_utc": ejecucion_utc, "regla_id": rid,
        "regla": desc, "dimension": dim, "accion": accion,
        "filas_evaluadas": total_bronze, "filas_afectadas": afectadas,
        "pct_afectadas": round(pct, 4), "umbral_pct": umbral,
        "estado": "OK" if pct <= umbral else "ALERTA", "responsable": resp,
    })
dq = pd.DataFrame(filas)
escribir_delta(spark.createDataFrame(dq), "silver", "dq_resultados", modo="append", reemplazar_esquema=False, n_archivos=1)
dq[["regla_id", "regla", "dimension", "accion", "filas_afectadas", "pct_afectadas", "umbral_pct", "estado"]]

# %% [markdown]
# **Lectura.** Las reglas de cuarentena afectan menos del 3 % de los viajes y casi todo es
# DQ05 (arranques falsos de menos de un minuto: Divvy dice filtrarlos, pero siguen apareciendo).
# La regla con más casos es DQ08: alrededor de uno de cada cinco viajes termina fuera de una
# estación. Si esos viajes se borraran, el análisis perdería la mayor parte del uso de bicis
# eléctricas, así que se conservan y en gold se les asigna una zona por sus coordenadas.

# %%
sv.groupBy("tipo_bici", "tipo_destino").count().groupBy("tipo_bici").pivot("tipo_destino").sum("count").toPandas()

# %% [markdown]
# ## 5. Maestro de estaciones → `silver.estaciones`
# Divvy no publica un maestro de estaciones en estos archivos; se reconstruye desde los viajes.
#
# * **Clave natural:** `estacion_id` (formato `CHIxxxxx`). Hay ids con más de un nombre
#   (renombres, prefijo `[Archived]`) y nombres con más de un id (estación reemplazada);
#   se toma el nombre más frecuente y se guardan los alternativos.
# * **Coordenadas:** la mediana de las coordenadas de salida y llegada, robusta frente a GPS
#   ruidoso.

# %%
extremos = (
    sv.select(F.col("estacion_origen_id").alias("estacion_id"), F.col("estacion_origen_nombre").alias("nombre"),
              F.col("origen_lat").alias("lat"), F.col("origen_lng").alias("lng"), F.lit("salida").alias("rol"), "fecha")
    .unionByName(
        sv.select(F.col("estacion_destino_id").alias("estacion_id"), F.col("estacion_destino_nombre").alias("nombre"),
                  F.col("destino_lat").alias("lat"), F.col("destino_lng").alias("lng"), F.lit("llegada").alias("rol"), "fecha")
    )
    .where(F.col("estacion_id").isNotNull())
)
nombres = (
    extremos.groupBy("estacion_id", "nombre").count()
    .withColumn("rk", F.row_number().over(W.partitionBy("estacion_id").orderBy(F.desc("count"), "nombre")))
)
nombre_principal = nombres.where("rk = 1").select("estacion_id", "nombre")
alternativos = nombres.where("rk > 1").groupBy("estacion_id").agg(F.sort_array(F.collect_list("nombre")).alias("nombres_alternativos"))

estaciones = (
    extremos.groupBy("estacion_id")
    .agg(
        F.percentile_approx("lat", 0.5, 1000).alias("lat"),
        F.percentile_approx("lng", 0.5, 1000).alias("lng"),
        F.sum((F.col("rol") == "salida").cast("int")).alias("n_salidas"),
        F.sum((F.col("rol") == "llegada").cast("int")).alias("n_llegadas"),
        F.min("fecha").alias("primera_actividad"),
        F.max("fecha").alias("ultima_actividad"),
    )
    .join(nombre_principal, "estacion_id")
    .join(alternativos, "estacion_id", "left")
    .withColumn("nombres_alternativos", F.coalesce("nombres_alternativos", F.array().cast("array<string>")))
    .withColumn("n_viajes", F.col("n_salidas") + F.col("n_llegadas"))
    .withColumn("es_public_rack", F.col("nombre").startswith("Public Rack"))
    # Activa: al menos ~1 movimiento por día en la ventana; las demás se conservan pero no
    # entran en la segmentación espacial (son racks esporádicos o estaciones dadas de baja).
    .withColumn("es_activa", F.col("n_viajes") >= 365)
    .select("estacion_id", "nombre", "nombres_alternativos", "lat", "lng", "n_salidas", "n_llegadas",
            "n_viajes", "primera_actividad", "ultima_actividad", "es_public_rack", "es_activa")
)
escribir_delta(estaciones, "silver", "estaciones", n_archivos=1)
est = spark.table("silver.estaciones").toPandas()
print(f"{len(est):,} estaciones · {est['es_activa'].sum():,} activas · "
      f"{(est['nombres_alternativos'].map(len) > 0).sum()} con más de un nombre")
est.sort_values("n_viajes", ascending=False).head(10)

# %% [markdown]
# ## 6. Compactación y *time travel* sobre silver
#
# Se compacta la tabla y luego se simula un incidente realista: un job de mantenimiento con
# un filtro mal escrito borra los viajes de un mes. Con el log de Delta se detecta qué
# versión introdujo el cambio, se consulta el estado anterior y se restaura.

# %%
spark.sql("OPTIMIZE silver.viajes")
version_buena = detalle(spark, "silver.viajes")["version"]
n_bueno = spark.table("silver.viajes").count()

# --- Incidente simulado: se quería borrar solo los viajes fuera de ventana ---
spark.sql("DELETE FROM silver.viajes WHERE anio_mes = '2026-07'")  # filtro equivocado
n_incidente = spark.table("silver.viajes").count()
print(f"Filas antes: {n_bueno:,} · después del job defectuoso: {n_incidente:,} · faltan {n_bueno - n_incidente:,}")

(spark.sql("DESCRIBE HISTORY silver.viajes")
 .select("version", "timestamp", "operation", "operationParameters", "operationMetrics")
 .orderBy(F.desc("version")).limit(4).toPandas())

# %%
# El estado anterior se puede consultar sin restaurar nada (auditoría)
julio_antes = spark.sql(
    f"SELECT COUNT(*) AS n FROM silver.viajes VERSION AS OF {version_buena} WHERE anio_mes = '2026-07'"
).collect()[0]["n"]
print(f"Viajes de julio en la versión {version_buena}: {julio_antes:,}")

# Restauración a la última versión buena
spark.sql(f"RESTORE TABLE silver.viajes TO VERSION AS OF {version_buena}")
n_restaurado = spark.table("silver.viajes").count()
assert n_restaurado == n_bueno
print(f"Restaurado: {n_restaurado:,} filas (= versión {version_buena})")
spark.sql("DESCRIBE HISTORY silver.viajes").select("version", "operation", "operationParameters").orderBy(F.desc("version")).limit(3).toPandas()

# %% [markdown]
# **Lectura.** `RESTORE` no borra la historia: agrega una versión nueva cuyo contenido es el de
# la versión buena, así que el incidente queda registrado (quién, cuándo, qué operación) y es
# auditable. Para que esto funcione la retención del log (`delta.logRetentionDuration`, 30 días
# por defecto) y de archivos (`VACUUM`, 7 días) tiene que cubrir el tiempo de detección del
# incidente; ese parámetro está documentado en el proceso de incidentes de `docs/gobierno`.

# %%
pd.DataFrame([detalle(spark, n) for n in ["silver.viajes", "silver.viajes_cuarentena", "silver.estaciones", "silver.dq_resultados"]])
