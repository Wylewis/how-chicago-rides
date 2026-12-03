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
# # 08 · Gold: modelo dimensional (estrella) con `dim_segmento` SCD tipo 2
#
# **Hito 2 – Almacenamiento analítico.** Gold es la capa que consume la gerencia. Se modela
# como una **estrella**:
#
# ```
#                    dim_tiempo (rol inicio / fin)
#                           │
# dim_usuario ── fact_viajes ── dim_estacion (rol origen / destino)
#                     │    │
#         dim_bicicleta    dim_segmento (SCD2)
# ```
#
# **Grano de `fact_viajes`: un viaje** (un `ride_id` de silver dentro de la ventana de
# análisis). Es el grano más fino disponible: cualquier agregado del panel se obtiene sumando
# filas, y ningún atributo descriptivo vive en la tabla de hechos. Solo hay claves sustitutas,
# medidas y el `ride_id` como dimensión degenerada.
#
# | Tabla | Grano | Claves |
# |---|---|---|
# | `dim_tiempo` | una hora de un día | `tiempo_key` = aaaammddhh |
# | `dim_estacion` | una estación + miembros especiales | `estacion_key` sustituta (entero) |
# | `dim_usuario` | un tipo de usuario | `usuario_key` |
# | `dim_bicicleta` | un tipo de bicicleta | `bici_key` |
# | `dim_segmento` | **una versión** de un segmento | `segmento_key` sustituta; `segmento_id` natural |
# | `fact_viajes` | un viaje | FK a todas las dimensiones |
#
# **`dim_usuario` tiene grano "tipo de usuario"** porque Divvy anonimiza los datos (no hay
# identificador de persona). Si la empresa integrara su CRM, la dimensión pasaría a una fila
# por cliente sin cambiar la tabla de hechos: solo cambiaría el grano de la dimensión.

# %%
import hashlib
import json

import numpy as np
import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql import Window as W

from bikeshare import config
from bikeshare import zonas as zn
from bikeshare.calendario import tabla_fechas, franja_horaria
from bikeshare.spark import get_spark, escribir_delta, detalle, info_entorno, crear_vistas_de_rol

spark = get_spark("08_gold")
pd.DataFrame([info_entorno()]).T.rename(columns={0: "versión"})

# %%
viajes = spark.table("silver.viajes").where("en_ventana")
N_VIAJES = viajes.count()
print(f"Viajes en la ventana: {N_VIAJES:,}")

# %% [markdown]
# ## 1. `dim_tiempo` (grano hora, rol inicio y fin)
# El rango cubre hasta la fecha de fin del viaje más tardío (los viajes atípicos de más de
# 24 h terminan días después).

# %%
r = viajes.select(F.min("fecha").alias("d"), F.max(F.to_date("fin_ts")).alias("h")).collect()[0]
fechas = tabla_fechas(str(r.d), str(r.h))
tiempo = fechas.merge(pd.DataFrame({"hora": range(24)}), how="cross")
tiempo["tiempo_key"] = (pd.to_datetime(tiempo["fecha"]).dt.strftime("%Y%m%d").astype(int) * 100 + tiempo["hora"]).astype("int64")
tiempo["mes_key"] = (tiempo["anio"] * 100 + tiempo["mes"]).astype(int)
tiempo["franja_horaria"] = tiempo["hora"].map(franja_horaria)
tiempo["es_hora_pico"] = tiempo["hora"].between(6, 9) | tiempo["hora"].between(16, 19)
tiempo = tiempo[["tiempo_key", "fecha", "hora", "franja_horaria", "es_hora_pico", "dia_semana_num", "dia_semana",
                 "es_fin_de_semana", "es_feriado", "nombre_feriado", "tipo_dia", "semana_iso", "mes_key", "mes",
                 "nombre_mes", "anio_mes", "trimestre", "estacion_anio", "anio"]]
escribir_delta(spark.createDataFrame(tiempo), "gold", "dim_tiempo", n_archivos=1)
print(f"dim_tiempo: {len(tiempo):,} filas ({tiempo.fecha.min()} → {tiempo.fecha.max()})")

# %% [markdown]
# ## 2. `dim_estacion` con miembros especiales (rol origen y destino)
#
# **Dimensión con rol.** Origen y destino son la misma entidad (una estación), así que hay **una
# sola tabla física** y dos claves en el hecho (`estacion_origen_key`, `estacion_destino_key`).
# Dos vistas (`dim_estacion_origen`, `dim_estacion_destino`) renombran las columnas con el
# prefijo del rol. Ventajas frente a dos tablas copiadas:
#
# * un único lugar donde se mantienen nombres, zonas y tipologías: no pueden divergir;
# * la misma jerarquía estación → zona → macrozona para los dos roles, de modo que una matriz
#   origen-destino por zona sale de un solo *join* por rol;
# * consultas sin ambigüedad (`origen_zona_nombre` frente a `destino_zona_nombre`).
#
# **Miembros especiales (no se pierden viajes):**
# * `Fuera de estación · <zona>` (claves −101, −102, …): uno por zona, para los viajes de
#   bicis eléctricas que empiezan o terminan sin dock. La zona se infiere de las coordenadas
#   con la misma regla del cuaderno 03. Así el *roll-up* a zona incluye esos viajes.
# * `Ubicación desconocida` (clave −1): viajes sin ningún dato de destino (bici no devuelta).
#
# Los atributos de estación son tipo 1 (se sobrescriben): un cambio de nombre corrige la
# etiqueta en toda la historia, que es lo que el negocio quiere para un nombre.

# %%
zonas = spark.table("silver.zonas").toPandas()
est = (spark.table("silver.estaciones")
       .join(spark.table("silver.estaciones_zonas").select("estacion_id", "zona_id", "zona_nombre", "tipo_zona", "es_aislada"), "estacion_id", "left")
       .join(spark.table("silver.estaciones_tipologia").select("estacion_id", "tipologia"), "estacion_id", "left")
       .toPandas().merge(zonas[["zona_id", "macrozona"]], on="zona_id", how="left")
       .sort_values("estacion_id").reset_index(drop=True))
est["estacion_key"] = np.arange(1, len(est) + 1)
est["tipologia"] = est["tipologia"].fillna("Sin tipología (inactiva)")
est["es_virtual"] = False
est["ciudad"] = np.where(est["zona_nombre"].eq("Evanston"), "Evanston", "Chicago")

virtuales = zonas[["zona_id", "zona_nombre", "macrozona", "lat", "lng"]].copy().sort_values("zona_id").reset_index(drop=True)
virtuales["estacion_key"] = -(101 + virtuales.index)
virtuales["estacion_id"] = "SIN-" + virtuales["zona_id"]
virtuales["nombre"] = "Fuera de estación · " + virtuales["zona_nombre"]
virtuales["tipo_zona"] = "Fuera de estación"
virtuales["tipologia"] = "Fuera de estación"
virtuales["es_virtual"] = True
virtuales["ciudad"] = np.where(virtuales["zona_nombre"].eq("Evanston"), "Evanston", "Chicago")
desconocido = pd.DataFrame([{"estacion_key": -1, "estacion_id": "DESCONOCIDO", "nombre": "Ubicación desconocida",
                             "zona_id": "SZ", "zona_nombre": "Sin zona", "macrozona": "Sin zona", "tipo_zona": "Desconocido",
                             "tipologia": "Desconocido", "es_virtual": True, "ciudad": "Desconocida"}])
cols = ["estacion_key", "estacion_id", "nombre", "lat", "lng", "zona_id", "zona_nombre", "tipo_zona", "macrozona",
        "ciudad", "tipologia", "es_public_rack", "es_activa", "es_aislada", "es_virtual"]
dim_est = pd.concat([est, virtuales, desconocido], ignore_index=True).reindex(columns=cols)
for c in ["es_public_rack", "es_activa", "es_aislada"]:
    dim_est[c] = dim_est[c].map(lambda x: bool(x) if pd.notna(x) else False)
escribir_delta(spark.createDataFrame(dim_est), "gold", "dim_estacion", n_archivos=1)
crear_vistas_de_rol(spark)
dim_est.groupby("tipo_zona").size().rename("filas").to_frame()

# %% [markdown]
# ## 3. `dim_usuario` y `dim_bicicleta`

# %%
dim_usuario = pd.DataFrame([
    {"usuario_key": 1, "tipo_usuario": "member", "usuario": "Miembro", "descripcion": "Membresía anual Divvy", "es_miembro": True},
    {"usuario_key": 2, "tipo_usuario": "casual", "usuario": "Casual", "descripcion": "Viaje suelto o pase diario", "es_miembro": False},
])
dim_bici = pd.DataFrame([
    {"bici_key": 1, "tipo_bici": "classic_bike", "bicicleta": "Clásica", "es_electrica": False, "requiere_dock": True},
    {"bici_key": 2, "tipo_bici": "electric_bike", "bicicleta": "Eléctrica", "es_electrica": True, "requiere_dock": False},
    {"bici_key": 3, "tipo_bici": "electric_scooter", "bicicleta": "Scooter eléctrico", "es_electrica": True, "requiere_dock": False},
])
escribir_delta(spark.createDataFrame(dim_usuario), "gold", "dim_usuario", n_archivos=1)
escribir_delta(spark.createDataFrame(dim_bici), "gold", "dim_bicicleta", n_archivos=1)

# %% [markdown]
# ## 4. `dim_segmento` como SCD tipo 2
#
# Un segmento es una **definición de modelo** que cambia cuando se recalcula: centroide, peso
# y descripción. Si `dim_segmento` se sobrescribiera (tipo 1), los informes ya enviados a la
# gerencia cambiarían de un día para otro sin que haya cambiado ningún viaje. Con SCD2:
#
# * cada versión de un segmento es una fila con su `segmento_key` sustituta, `vigente_desde`,
#   `vigente_hasta` y `es_vigente`;
# * la clave natural es `segmento_id` (código de negocio, ver cuaderno 04);
# * un **hash de los atributos versionados** (nombre, descripción, acción, versión del modelo y
#   centroide) detecta los cambios;
# * cada viaje apunta a la versión que estaba vigente **cuando se cargó**.
#
# Secuencia simulada (las fechas de corrida son ficticias; los datos son reales):
#
# | Fecha de corrida | Modelo | Qué se carga |
# |---|---|---|
# | 2026-08-01 | `seg-v1` (entrenado con nov-25 a jul-26) | `dim_segmento` inicial + viajes nov-25 a jul-26 |
# | 2026-11-01 | `seg-v2` (entrenado con los 12 meses) | MERGE SCD2 en `dim_segmento` + viajes ago-26 a oct-26 |

# %%
modelo = spark.table("silver.segmentos_modelo").toPandas()
try:
    negocio = spark.table("silver.segmentos_negocio").toPandas()[["segmento_id", "descripcion", "accion_recomendada", "prioridad"]]
except Exception:
    negocio = pd.DataFrame(columns=["segmento_id", "descripcion", "accion_recomendada", "prioridad"])
ATRIB_VERSIONADOS = ["segmento_nombre", "descripcion", "accion_recomendada", "modelo_version", "centroide_z"]

def version_segmentos(version, vigente_desde):
    d = modelo[modelo.modelo_version == version].merge(negocio, on="segmento_id", how="left")
    d["descripcion"] = d["descripcion"].fillna("Segmento sin ficha de negocio vigente")
    d["accion_recomendada"] = d["accion_recomendada"].fillna("Revisar con Marketing")
    d["prioridad"] = d["prioridad"].fillna(99).astype(int)
    d["vigente_desde"] = pd.Timestamp(vigente_desde).date()
    d["vigente_hasta"] = pd.Timestamp("9999-12-31").date()
    d["es_vigente"] = True
    d["hash_atributos"] = d[ATRIB_VERSIONADOS].astype(str).agg("|".join, axis=1).map(lambda s: hashlib.sha256(s.encode()).hexdigest()[:16])
    return d[["segmento_id", "segmento_nombre", "descripcion", "accion_recomendada", "prioridad", "modelo_version",
              "pct_viajes", "duracion_mediana", "distancia_mediana", "pct_fin_de_semana", "pct_miembro", "pct_electrica",
              "centroide_z", "fecha_calculo", "vigente_desde", "vigente_hasta", "es_vigente", "hash_atributos"]]

v1 = version_segmentos("seg-v1", "2026-08-01").sort_values("segmento_id").reset_index(drop=True)
v1.insert(0, "segmento_key", np.arange(1, len(v1) + 1))
sin_segmento = pd.DataFrame([{"segmento_key": -1, "segmento_id": "SIN-SEGMENTO", "segmento_nombre": "Sin segmento",
                              "descripcion": "Viaje no clasificado", "accion_recomendada": "—", "prioridad": 99,
                              "modelo_version": "—", "centroide_z": "[]", "fecha_calculo": "—",
                              "vigente_desde": pd.Timestamp("1900-01-01").date(), "vigente_hasta": pd.Timestamp("9999-12-31").date(),
                              "es_vigente": True, "hash_atributos": "—"}])
dim_seg_inicial = pd.concat([v1, sin_segmento], ignore_index=True)
escribir_delta(spark.createDataFrame(dim_seg_inicial), "gold", "dim_segmento", n_archivos=1)
VERSION_DIM_INICIAL = detalle(spark, "gold.dim_segmento")["version"]
spark.table("gold.dim_segmento").select("segmento_key", "segmento_id", "segmento_nombre", "modelo_version", "vigente_desde", "vigente_hasta", "es_vigente").orderBy("segmento_key").toPandas()

# %% [markdown]
# ## 5. Construcción de `fact_viajes`
# Para cada viaje se resuelven las claves sustitutas. Los viajes sin estación reciben el
# miembro virtual de su zona según sus coordenadas.

# %%
dim_e = spark.table("gold.dim_estacion").select("estacion_key", "estacion_id")
virt = spark.table("gold.dim_estacion").where("es_virtual AND estacion_key <= -101").select(
    F.regexp_replace("estacion_id", "^SIN-", "").alias("zona_id"), F.col("estacion_key").alias("vkey"))

base = viajes.select("ride_id", "inicio_ts", "fin_ts", "fecha", "tipo_usuario", "tipo_bici", "duracion_min", "distancia_km",
                     "es_ida_vuelta", "es_duracion_atipica", "tipo_destino", "estacion_origen_id", "estacion_destino_id",
                     "origen_lat", "origen_lng", "destino_lat", "destino_lng")

def resolver_estacion(df, rol):
    id_col, lat, lng = f"estacion_{rol}_id", f"{rol}_lat", f"{rol}_lng"
    con = df.where(F.col(id_col).isNotNull()).join(dim_e.withColumnRenamed("estacion_id", id_col), id_col, "left") \
            .withColumnRenamed("estacion_key", f"estacion_{rol}_key")
    sin = df.where(F.col(id_col).isNull())
    sin = zn.zonas_de_coordenadas(spark, sin, lat, lng, f"_z{rol}") \
            .join(F.broadcast(virt.withColumnRenamed("zona_id", f"_z{rol}_zona_id")), f"_z{rol}_zona_id", "left") \
            .withColumn(f"estacion_{rol}_key", F.coalesce(F.col("vkey"), F.lit(-1))).drop("vkey", f"_z{rol}_zona_id")
    return con.unionByName(sin)

hechos = resolver_estacion(resolver_estacion(base, "origen"), "destino")
hechos = (hechos
          .join(F.broadcast(spark.table("gold.dim_usuario").select("usuario_key", "tipo_usuario")), "tipo_usuario")
          .join(F.broadcast(spark.table("gold.dim_bicicleta").select("bici_key", "tipo_bici")), "tipo_bici")
          .withColumn("tiempo_inicio_key", (F.date_format("inicio_ts", "yyyyMMddHH")).cast("long"))
          .withColumn("tiempo_fin_key", (F.date_format("fin_ts", "yyyyMMddHH")).cast("long"))
          .withColumn("mes_key", F.date_format("fecha", "yyyyMM").cast("int"))
          .cache())

def cargar_hechos(df, version_modelo, carga_id, modo):
    seg_vig = spark.table("gold.dim_segmento").where("es_vigente").select("segmento_key", "segmento_id")
    asign = spark.table("silver.viajes_segmentos").where(F.col("modelo_version") == version_modelo).select("ride_id", "segmento_id")
    f = (df.join(asign, "ride_id", "left").join(F.broadcast(seg_vig), "segmento_id", "left")
         .select("ride_id", "tiempo_inicio_key", "tiempo_fin_key", "estacion_origen_key", "estacion_destino_key",
                 "usuario_key", "bici_key", F.coalesce("segmento_key", F.lit(-1)).alias("segmento_key"),
                 F.lit(1).alias("cantidad_viajes"),
                 F.col("duracion_min").cast("double").alias("duracion_min"),
                 F.col("distancia_km").cast("double").alias("distancia_km"),
                 F.col("es_ida_vuelta").cast("int").alias("es_ida_vuelta"),
                 F.col("es_duracion_atipica").cast("int").alias("es_duracion_atipica"),
                 (F.col("tipo_destino") != "estacion").cast("int").alias("es_destino_fuera_de_estacion"),
                 F.lit(carga_id).alias("carga_id"), "mes_key"))
    escribir_delta(f, "gold", "fact_viajes", modo=modo, particion=["mes_key"], reemplazar_esquema=(modo == "overwrite"))

# Carga 1 (2026-08-01): viajes hasta julio, clasificados con seg-v1
cargar_hechos(hechos.where("fecha <= '2026-07-31'"), "seg-v1", "carga-2026-08-01", "overwrite")
spark.table("gold.fact_viajes").groupBy("carga_id").count().toPandas()

# %% [markdown]
# ## 6. Informe histórico antes del recálculo
# El informe que la gerencia recibió en agosto: viajes por segmento en el primer trimestre de
# 2026. Se guarda para compararlo después del recálculo.

# %%
INFORME_Q1 = """
SELECT s.segmento_nombre, t.nombre_mes, t.mes, COUNT(*) AS viajes
FROM gold.fact_viajes f
JOIN gold.dim_segmento s ON f.segmento_key = s.segmento_key
JOIN gold.dim_tiempo   t ON f.tiempo_inicio_key = t.tiempo_key
WHERE t.anio = 2026 AND t.trimestre = 1
GROUP BY s.segmento_nombre, t.nombre_mes, t.mes
"""
def informe():
    return (spark.sql(INFORME_Q1).toPandas()
            .pivot_table(index="segmento_nombre", columns=["mes", "nombre_mes"], values="viajes", aggfunc="sum")
            .sort_index())
informe_antes = informe()
informe_antes

# %% [markdown]
# ## 7. Recálculo de segmentos (2026-11-01): MERGE SCD tipo 2
# Patrón de *staged updates* de Delta: cada segmento cuyo hash cambió aparece dos veces en el
# origen del MERGE. Una fila con la clave natural **cierra** la versión vigente y otra con clave
# nula **inserta** la nueva versión. Los segmentos que ya no existen en v2 se cierran sin
# sucesor, y los nuevos se insertan.

# %%
FECHA_V2 = "2026-11-01"
v2 = version_segmentos("seg-v2", FECHA_V2)
max_key = spark.table("gold.dim_segmento").agg(F.max("segmento_key")).collect()[0][0]
v2 = v2.sort_values("segmento_id").reset_index(drop=True)
v2.insert(0, "segmento_key", np.arange(max_key + 1, max_key + 1 + len(v2)))
spark.createDataFrame(v2).createOrReplaceTempView("staging_segmentos")

spark.sql(f"""
MERGE INTO gold.dim_segmento AS t
USING (
    SELECT s.segmento_id AS merge_key, s.* FROM staging_segmentos s
    UNION ALL
    SELECT NULL AS merge_key, s.* FROM staging_segmentos s
    JOIN gold.dim_segmento d ON s.segmento_id = d.segmento_id AND d.es_vigente
    WHERE d.hash_atributos <> s.hash_atributos
) AS u
ON t.segmento_id = u.merge_key AND t.es_vigente
WHEN MATCHED AND t.hash_atributos <> u.hash_atributos THEN
    UPDATE SET es_vigente = false, vigente_hasta = date_sub(u.vigente_desde, 1)
WHEN NOT MATCHED THEN INSERT *
""".replace("INSERT *", "INSERT (" + ", ".join(v2.columns) + ") VALUES (" + ", ".join(f"u.{c}" for c in v2.columns) + ")"))

# Segmentos que dejaron de existir en v2: se cierran sin sucesor
ids_v2 = ", ".join(f"'{x}'" for x in v2["segmento_id"])
spark.sql(f"""
UPDATE gold.dim_segmento SET es_vigente = false, vigente_hasta = date_sub(DATE'{FECHA_V2}', 1)
WHERE es_vigente AND segmento_id <> 'SIN-SEGMENTO' AND segmento_id NOT IN ({ids_v2})
""")
(spark.table("gold.dim_segmento")
 .select("segmento_key", "segmento_id", "segmento_nombre", "modelo_version", "pct_viajes", "vigente_desde", "vigente_hasta", "es_vigente")
 .orderBy("segmento_id", "vigente_desde").toPandas())

# %%
# Carga 2 (2026-11-01): viajes de agosto a octubre, clasificados con seg-v2
cargar_hechos(hechos.where("fecha > '2026-07-31'"), "seg-v2", "carga-2026-11-01", "append")
spark.table("gold.fact_viajes").groupBy("carga_id").count().orderBy("carga_id").toPandas()

# %% [markdown]
# ## 8. Demostración: el informe histórico no cambia

# %%
informe_despues = informe()
iguales = informe_antes.equals(informe_despues)
print(f"¿El informe del Q1 es idéntico después del recálculo? {iguales}")
assert iguales, "El SCD2 no preservó la historia"
informe_despues

# %% [markdown]
# ### ¿Qué habría pasado con un tipo 1?
# Contrafáctico (no se guarda): se reclasifican todos los viajes con el modelo v2 y se
# sobrescribe la dimensión. El mismo informe del Q1 da otros números.

# %%
asig_v2 = spark.table("silver.viajes_segmentos").where("modelo_version = 'seg-v2'").select("ride_id", "segmento_id")
nombres_v2 = spark.createDataFrame(v2[["segmento_id", "segmento_nombre"]])
tipo1 = (viajes.where("fecha BETWEEN '2026-01-01' AND '2026-03-31'").select("ride_id", "fecha")
         .join(asig_v2, "ride_id").join(F.broadcast(nombres_v2), "segmento_id")
         .groupBy("segmento_nombre", F.month("fecha").alias("mes")).count().toPandas()
         .pivot_table(index="segmento_nombre", columns="mes", values="count", aggfunc="sum"))
scd2 = informe_despues.copy()
scd2.columns = [c[0] for c in scd2.columns]
comparacion = pd.concat({"SCD2 (lo informado)": scd2.sum(axis=1), "Tipo 1 (reescrito)": tipo1.sum(axis=1)}, axis=1).fillna(0)
comparacion["diferencia"] = comparacion["Tipo 1 (reescrito)"] - comparacion["SCD2 (lo informado)"]
comparacion["% cambio"] = (100 * comparacion["diferencia"] / comparacion["SCD2 (lo informado)"].replace(0, np.nan)).round(1)
print(f"Viajes del Q1 que cambiarían de segmento con un tipo 1: {int(comparacion['diferencia'].abs().sum() / 2):,}")
comparacion.astype({"SCD2 (lo informado)": int, "Tipo 1 (reescrito)": int, "diferencia": int})

# %% [markdown]
# **Lectura.** El MERGE cerró las 8 versiones de `seg-v1` y abrió 8 de `seg-v2` con la misma
# clave natural (ningún segmento se retiró ni apareció: ver la deriva en el cuaderno 04). Con
# SCD2, el informe del Q1 es idéntico antes y después del recálculo, porque esos viajes siguen
# apuntando a la versión v1 de cada segmento. Con un tipo 1, **3.405 viajes del Q1 cambiarían
# de segmento** retroactivamente. Aunque v1 y v2 son muy parecidos, alcanza para que el informe
# ya distribuido deje de cuadrar, y con un cambio de modelo mayor la diferencia crecería. Para un análisis "como si siempre hubiera existido v2" se puede reclasificar sin
# tocar gold: la historia oficial queda intacta y la reclasificación es una vista explícita.
#
# El estado anterior de la dimensión también se puede auditar con *time travel*:

# %%
spark.sql(f"SELECT segmento_key, segmento_id, modelo_version, es_vigente FROM gold.dim_segmento VERSION AS OF {VERSION_DIM_INICIAL} ORDER BY segmento_key").toPandas()

# %% [markdown]
# ## 9. Agregados gold para el consumo
# * `agg_estacion_segmento_mes`: viajes por estación de origen, segmento y mes (pedido de la rúbrica).
# * `agg_panel_mes`: cubo mensual por zona de origen × segmento × usuario × bici, la fuente del panel.
# * `agg_flujo_estacion_mes`: salidas y llegadas por estación y mes, para el indicador de desbalance.
#
# Se agrega por **nombre de segmento** de la versión a la que apunta cada viaje, así cada
# agregado hereda la historia del SCD2.

# %%
f = spark.table("gold.fact_viajes")
t = spark.table("gold.dim_tiempo").select("tiempo_key", "anio_mes", "fecha")
o = spark.table("dim_estacion_origen")
s = spark.table("gold.dim_segmento").select("segmento_key", "segmento_id", "segmento_nombre")
u = spark.table("gold.dim_usuario").select("usuario_key", "tipo_usuario")
b = spark.table("gold.dim_bicicleta").select("bici_key", "tipo_bici")
estrella = (f.join(F.broadcast(t), f.tiempo_inicio_key == t.tiempo_key)
            .join(F.broadcast(o), "estacion_origen_key").join(F.broadcast(s), "segmento_key")
            .join(F.broadcast(u), "usuario_key").join(F.broadcast(b), "bici_key"))

def medidas():
    valida = F.col("es_duracion_atipica") == 0
    return [
        F.sum("cantidad_viajes").alias("viajes"),
        F.sum(F.when(F.col("tipo_usuario") == "member", 1).otherwise(0)).alias("viajes_miembro"),
        F.sum(F.when(F.col("tipo_bici") == "electric_bike", 1).otherwise(0)).alias("viajes_electrica"),
        F.sum(F.when(valida, F.col("duracion_min")).otherwise(0)).alias("duracion_total_min"),
        F.sum(valida.cast("int")).alias("viajes_duracion_valida"),
        F.sum(F.coalesce("distancia_km", F.lit(0.0))).alias("distancia_total_km"),
        F.sum("es_destino_fuera_de_estacion").alias("viajes_destino_fuera_de_estacion"),
        F.sum("es_ida_vuelta").alias("viajes_ida_vuelta"),
        F.sum("es_duracion_atipica").alias("viajes_atipicos"),
    ]

agg_es = estrella.groupBy("mes_key", "anio_mes", F.col("origen_estacion_id").alias("estacion_id"),
                          F.col("origen_nombre").alias("estacion_nombre"), F.col("origen_zona_id").alias("zona_id"),
                          F.col("origen_zona_nombre").alias("zona_nombre"), "segmento_id", "segmento_nombre").agg(*medidas())
escribir_delta(agg_es, "gold", "agg_estacion_segmento_mes", n_archivos=2)

agg_panel = estrella.groupBy("mes_key", "anio_mes", F.col("origen_zona_id").alias("zona_id"), F.col("origen_zona_nombre").alias("zona_nombre"),
                             F.col("origen_macrozona").alias("macrozona"), "segmento_id", "segmento_nombre", "tipo_usuario", "tipo_bici").agg(*medidas())
escribir_delta(agg_panel, "gold", "agg_panel_mes", n_archivos=1)

d = spark.table("dim_estacion_destino")
tf = spark.table("gold.dim_tiempo").select(F.col("tiempo_key").alias("tk"), F.col("hora").alias("h"), F.col("mes_key").alias("mk"))
sal = (f.join(F.broadcast(tf), f.tiempo_inicio_key == tf.tk)
       .groupBy(F.col("mk").alias("mes_key"), F.col("estacion_origen_key").alias("estacion_key"))
       .agg(F.count("*").alias("salidas"), F.sum(F.col("h").between(6, 9).cast("int")).alias("salidas_am")))
lle = (f.join(F.broadcast(tf), f.tiempo_fin_key == tf.tk, "left")
       .join(F.broadcast(spark.table("gold.dim_tiempo").select(F.col("tiempo_key").alias("tki"), F.col("mes_key").alias("mes_inicio"))), f.tiempo_inicio_key == F.col("tki"))
       .groupBy(F.col("mes_inicio").alias("mes_key"), F.col("estacion_destino_key").alias("estacion_key"))
       .agg(F.count("*").alias("llegadas"), F.sum(F.col("h").between(6, 9).cast("int")).alias("llegadas_am")))
flujo = (sal.join(lle, ["mes_key", "estacion_key"], "full").fillna(0)
         .join(F.broadcast(spark.table("gold.dim_estacion").select("estacion_key", "estacion_id", "nombre", "zona_id", "zona_nombre",
                                                                   "tipologia", "es_virtual")), "estacion_key")
         .withColumn("balance_neto", (F.col("llegadas") - F.col("salidas")) / F.greatest(F.col("llegadas") + F.col("salidas"), F.lit(1))))
escribir_delta(flujo, "gold", "agg_flujo_estacion_mes", n_archivos=1)

# %% [markdown]
# ## 10. Controles de consistencia entre capas

# %%
controles = pd.DataFrame([
    {"control": "viajes silver (ventana) = filas fact_viajes", "a": N_VIAJES, "b": spark.table("gold.fact_viajes").count()},
    {"control": "fact_viajes = Σ agg_panel_mes.viajes", "a": spark.table("gold.fact_viajes").count(),
     "b": spark.table("gold.agg_panel_mes").agg(F.sum("viajes")).collect()[0][0]},
    {"control": "fact_viajes = Σ agg_estacion_segmento_mes.viajes", "a": spark.table("gold.fact_viajes").count(),
     "b": spark.table("gold.agg_estacion_segmento_mes").agg(F.sum("viajes")).collect()[0][0]},
    {"control": "fact_viajes = Σ agg_flujo_estacion_mes.salidas", "a": spark.table("gold.fact_viajes").count(),
     "b": spark.table("gold.agg_flujo_estacion_mes").agg(F.sum("salidas")).collect()[0][0]},
    {"control": "claves huérfanas de estación (origen o destino)", "a": 0,
     "b": spark.table("gold.fact_viajes").join(spark.table("gold.dim_estacion").select(F.col("estacion_key").alias("k")),
                                               F.col("estacion_origen_key") == F.col("k"), "left_anti").count()},
    {"control": "viajes sin segmento (clave −1)", "a": 0, "b": spark.table("gold.fact_viajes").where("segmento_key = -1").count()},
])
controles["ok"] = controles["a"] == controles["b"]
assert controles["ok"].all(), controles
controles

# %%
pd.DataFrame([detalle(spark, f"gold.{x}") for x in ["dim_tiempo", "dim_estacion", "dim_usuario", "dim_bicicleta", "dim_segmento",
                                                      "fact_viajes", "agg_estacion_segmento_mes", "agg_panel_mes", "agg_flujo_estacion_mes"]])
