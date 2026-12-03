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
# # 09 · Consultas OLAP sobre la estrella
#
# **Hito 2 – Almacenamiento analítico.** Cada operación OLAP se escribe en Spark SQL sobre
# `gold.fact_viajes` y sus dimensiones, con una explicación de qué hace:
#
# | Operación | Qué hace en el cubo | Ejemplo |
# |---|---|---|
# | **Roll-up** | Sube por una jerarquía y agrega (menos detalle) | estación → zona → macrozona → ciudad |
# | **Drill-down** | Baja por una jerarquía (más detalle) | mes → día de la semana → hora |
# | **Slice** | Fija **un** valor de **una** dimensión y deja un subcubo | solo usuarios casuales |
# | **Dice** | Fija un **subconjunto** de valores en **varias** dimensiones | casual × fin de semana × verano × Centro/Norte |
# | **Pivot** | Rota ejes para comparar | matriz origen-destino por macrozona |
#
# Al final se encadenan para responder una **pregunta de negocio completa**.

# %%
import pandas as pd
import matplotlib.pyplot as plt
from bikeshare import config
from bikeshare.spark import get_spark, info_entorno

plt.rcParams.update({"figure.dpi": 110, "axes.spines.top": False, "axes.spines.right": False})
spark = get_spark("09_olap")
q = lambda sql: spark.sql(sql).toPandas()
pd.DataFrame([info_entorno()]).T.rename(columns={0: "versión"})

# %% [markdown]
# ## 1. Roll-up: estación → zona → macrozona → total
# `GROUP BY ROLLUP(a, b, c)` calcula en una sola pasada los subtotales de (a, b, c), (a, b),
# (a) y el total general. Las filas con `NULL` en un nivel son el subtotal de ese nivel. Se
# usa el **rol origen** de `dim_estacion`.

# %%
rollup = q("""
SELECT o.origen_macrozona AS macrozona, o.origen_zona_nombre AS zona, o.origen_nombre AS estacion,
       COUNT(*) AS viajes,
       ROUND(100 * AVG(CASE WHEN u.tipo_usuario = 'casual' THEN 1 ELSE 0 END), 1) AS pct_casual,
       GROUPING_ID(o.origen_macrozona, o.origen_zona_nombre, o.origen_nombre) AS nivel
FROM gold.fact_viajes f
JOIN dim_estacion_origen o ON f.estacion_origen_key = o.estacion_origen_key
JOIN gold.dim_usuario u    ON f.usuario_key = u.usuario_key
GROUP BY ROLLUP(o.origen_macrozona, o.origen_zona_nombre, o.origen_nombre)
""")
rollup["nivel"] = rollup["nivel"].map({0: "estación", 1: "zona", 3: "macrozona", 7: "total"})
print("Filas por nivel:", rollup["nivel"].value_counts().to_dict())
rollup[rollup.nivel.isin(["macrozona", "total"])].sort_values("viajes", ascending=False)

# %%
# Mismo cubo, nivel zona dentro de la macrozona Norte
rollup[(rollup.nivel == "zona") & (rollup.macrozona == "Norte")].sort_values("viajes", ascending=False)

# %% [markdown]
# **Qué muestra.** El total coincide con la suma de macrozonas y cada macrozona con la suma de
# sus zonas: el *roll-up* no pierde viajes, porque los viajes sin estación caen en el miembro
# virtual "Fuera de estación · zona", que pertenece a la jerarquía. El Centro concentra el
# volumen; la proporción de casuales varía bastante entre zonas.

# %% [markdown]
# ## 2. Drill-down: mes → día de la semana → hora
# Se parte del total mensual y se baja por la jerarquía de `dim_tiempo`.

# %%
mensual = q("""
SELECT t.anio_mes, COUNT(*) AS viajes,
       ROUND(100 * AVG(CASE WHEN u.tipo_usuario = 'casual' THEN 1 ELSE 0 END), 1) AS pct_casual
FROM gold.fact_viajes f
JOIN gold.dim_tiempo t  ON f.tiempo_inicio_key = t.tiempo_key
JOIN gold.dim_usuario u ON f.usuario_key = u.usuario_key
GROUP BY t.anio_mes ORDER BY t.anio_mes
""")
mensual

# %%
# Bajamos al mes de más viajes: día de la semana × franja horaria
mes_pico = mensual.loc[mensual.viajes.idxmax(), "anio_mes"]
drill = q(f"""
SELECT t.dia_semana_num, t.dia_semana, t.hora, COUNT(*) AS viajes
FROM gold.fact_viajes f
JOIN gold.dim_tiempo t ON f.tiempo_inicio_key = t.tiempo_key
WHERE t.anio_mes = '{mes_pico}'
GROUP BY t.dia_semana_num, t.dia_semana, t.hora
""")
mapa_calor = drill.pivot_table(index=["dia_semana_num", "dia_semana"], columns="hora", values="viajes").droplevel(0)
fig, ax = plt.subplots(figsize=(13, 3.6))
im = ax.imshow(mapa_calor, aspect="auto", cmap="viridis")
ax.set_yticks(range(7), mapa_calor.index)
ax.set_xticks(range(24), range(24))
ax.set_xlabel("hora de inicio")
ax.set_title(f"Drill-down de {mes_pico}: viajes por día de la semana y hora")
plt.colorbar(im, ax=ax, label="viajes")
fig.savefig(config.FIGURAS / "09_drilldown_dia_hora.png", bbox_inches="tight", dpi=130)
plt.show()

# %% [markdown]
# **Qué muestra.** En el mes pico, los días laborables tienen dos picos (8 h y 17 h, el
# patrón de *commute*), mientras que sábado y domingo tienen una sola campana de mediodía a
# tarde. El total mensual escondía dos negocios distintos.

# %% [markdown]
# ## 3. Slice: un valor de una dimensión
# Se fija `dim_usuario.tipo_usuario = 'casual'`: el resultado es el subcubo de viajes casuales,
# que se analiza por segmento.

# %%
slice_casual = q("""
SELECT s.modelo_version, s.segmento_nombre, COUNT(*) AS viajes_casuales,
       ROUND(AVG(CASE WHEN f.es_duracion_atipica = 0 THEN f.duracion_min END), 1) AS duracion_media_min,
       ROUND(100 * AVG(CAST(b.es_electrica AS INT)), 1) AS pct_electrica
FROM gold.fact_viajes f
JOIN gold.dim_usuario u   ON f.usuario_key = u.usuario_key
JOIN gold.dim_segmento s  ON f.segmento_key = s.segmento_key
JOIN gold.dim_bicicleta b ON f.bici_key = b.bici_key
WHERE u.tipo_usuario = 'casual'
GROUP BY s.modelo_version, s.segmento_nombre
ORDER BY s.modelo_version, viajes_casuales DESC
""")
slice_casual["% de su versión"] = (100 * slice_casual.viajes_casuales
                                   / slice_casual.groupby("modelo_version").viajes_casuales.transform("sum")).round(1)
slice_casual

# %% [markdown]
# **Nota sobre el SCD2.** El *slice* devuelve segmentos de dos versiones del modelo: los viajes de
# nov-25 a jul-26 se cargaron con `seg-v1` y los de ago-26 a oct-26 con `seg-v2`. Es lo esperado:
# la historia se informa con la definición vigente al cargarla. Por eso los porcentajes se
# calculan **dentro de cada versión** y no se suman segmentos de versiones distintas.

# %% [markdown]
# ## 4. Dice: subconjunto de valores en varias dimensiones
# Viajes **casuales** (usuario), en **fin de semana o feriado** y en **verano** (tiempo),
# que salen del **Centro o del Norte** (estación origen). El resultado se cruza por zona.

# %%
dice = q("""
SELECT o.origen_zona_nombre AS zona, COUNT(*) AS viajes,
       ROUND(AVG(CASE WHEN f.es_duracion_atipica = 0 THEN f.duracion_min END), 1) AS duracion_media_min,
       ROUND(100 * AVG(f.es_ida_vuelta), 1) AS pct_ida_vuelta
FROM gold.fact_viajes f
JOIN gold.dim_usuario u         ON f.usuario_key = u.usuario_key
JOIN gold.dim_tiempo t          ON f.tiempo_inicio_key = t.tiempo_key
JOIN dim_estacion_origen o      ON f.estacion_origen_key = o.estacion_origen_key
WHERE u.tipo_usuario = 'casual'
  AND t.tipo_dia = 'Fin de semana/feriado'
  AND t.estacion_anio = 'Verano'
  AND o.origen_macrozona IN ('Centro', 'Norte')
GROUP BY o.origen_zona_nombre
ORDER BY viajes DESC
""")
dice.head(10)

# %% [markdown]
# ## 5. Pivot con las dos caras de la dimensión con rol: matriz origen → destino
# El mismo `dim_estacion` aparece como origen y como destino. La matriz muestra cuánto del
# tráfico se queda en su macrozona.

# %%
od = q("""
SELECT o.origen_macrozona, d.destino_macrozona, COUNT(*) AS viajes
FROM gold.fact_viajes f
JOIN dim_estacion_origen  o ON f.estacion_origen_key  = o.estacion_origen_key
JOIN dim_estacion_destino d ON f.estacion_destino_key = d.estacion_destino_key
GROUP BY o.origen_macrozona, d.destino_macrozona
""").pivot_table(index="origen_macrozona", columns="destino_macrozona", values="viajes", fill_value=0)
(100 * od.div(od.sum(axis=1), axis=0)).round(1)

# %% [markdown]
# ## 6. Pregunta de negocio: ¿dónde y cuándo hacer la campaña de conversión de casuales a miembros?
#
# **Hipótesis:** el mejor candidato a membresía es un casual que **ya usa la bici como un
# *commuter***, porque la membresía le baja el costo de algo que ya hace. Un viaje es de
# *commute* si cumple tres condiciones: día laborable, **hora pico** (6–9 o 16–19 h, de
# `dim_tiempo`) y un segmento laborable de mañana o tarde (`LAB-…-MAÑANA` / `LAB-…-TARDE`,
# en cualquiera de las dos versiones del modelo). Se responde con una secuencia de operaciones OLAP:
#
# 1. **Slice** `usuario = casual` + **roll-up** a mes: ¿cuándo hay más casuales?
# 2. **Dice** casual × segmentos de commute × laborable: ¿cuántos casuales se comportan como commuters?
# 3. **Roll-up** de ese subcubo a zona: ¿dónde están?
# 4. **Drill-down** de las zonas top a estación × hora: ¿en qué estación y a qué hora hacer la acción?

# %%
# Paso 1: slice casual + roll-up a mes
paso1 = q("""
SELECT t.anio_mes, COUNT(*) AS viajes_casuales,
       ROUND(100 * COUNT(*) / SUM(COUNT(*)) OVER (), 1) AS pct_del_anio
FROM gold.fact_viajes f
JOIN gold.dim_usuario u ON f.usuario_key = u.usuario_key
JOIN gold.dim_tiempo t  ON f.tiempo_inicio_key = t.tiempo_key
WHERE u.tipo_usuario = 'casual'
GROUP BY ROLLUP(t.anio_mes)
ORDER BY t.anio_mes NULLS LAST
""")
paso1

# %%
# Paso 2: dice casual × segmentos de commute (código LAB-*-MAÑANA o LAB-*-TARDE) × laborable
COMMUTE = "((s.segmento_id LIKE 'LAB-%MAÑANA%' OR s.segmento_id LIKE 'LAB-%TARDE%') AND t.es_hora_pico)"
paso2 = q(f"""
SELECT u.usuario, {COMMUTE} AS es_commute, COUNT(*) AS viajes
FROM gold.fact_viajes f
JOIN gold.dim_usuario u  ON f.usuario_key = u.usuario_key
JOIN gold.dim_segmento s ON f.segmento_key = s.segmento_key
JOIN gold.dim_tiempo t   ON f.tiempo_inicio_key = t.tiempo_key
WHERE t.tipo_dia = 'Laborable'
GROUP BY u.usuario, {COMMUTE}
""").pivot_table(index="usuario", columns="es_commute", values="viajes")
paso2.columns = ["otros segmentos", "segmentos de commute"]
paso2["% commute"] = (100 * paso2["segmentos de commute"] / paso2.sum(axis=1)).round(1)
paso2

# %%
# Paso 3: roll-up del subcubo (casual × commute × laborable) a zona de origen
paso3 = q(f"""
SELECT o.origen_zona_nombre AS zona, o.origen_macrozona AS macrozona,
       COUNT(*) AS viajes_casual_commute,
       ROUND(100 * COUNT(*) / SUM(COUNT(*)) OVER (), 1) AS pct
FROM gold.fact_viajes f
JOIN gold.dim_usuario u    ON f.usuario_key = u.usuario_key
JOIN gold.dim_segmento s   ON f.segmento_key = s.segmento_key
JOIN gold.dim_tiempo t     ON f.tiempo_inicio_key = t.tiempo_key
JOIN dim_estacion_origen o ON f.estacion_origen_key = o.estacion_origen_key
WHERE u.tipo_usuario = 'casual' AND t.tipo_dia = 'Laborable' AND {COMMUTE}
GROUP BY o.origen_zona_nombre, o.origen_macrozona
ORDER BY viajes_casual_commute DESC
""")
paso3["% acumulado"] = paso3["pct"].cumsum()
paso3.head(8)

# %%
# Paso 4: drill-down de las 3 zonas top a estación × franja horaria
top_zonas = "', '".join(paso3.zona.head(3))
paso4 = q(f"""
SELECT o.origen_zona_nombre AS zona, o.origen_nombre AS estacion, t.franja_horaria, COUNT(*) AS viajes
FROM gold.fact_viajes f
JOIN gold.dim_usuario u    ON f.usuario_key = u.usuario_key
JOIN gold.dim_segmento s   ON f.segmento_key = s.segmento_key
JOIN gold.dim_tiempo t     ON f.tiempo_inicio_key = t.tiempo_key
JOIN dim_estacion_origen o ON f.estacion_origen_key = o.estacion_origen_key
WHERE u.tipo_usuario = 'casual' AND t.tipo_dia = 'Laborable' AND {COMMUTE}
  AND o.origen_zona_nombre IN ('{top_zonas}') AND NOT o.origen_es_virtual
GROUP BY o.origen_zona_nombre, o.origen_nombre, t.franja_horaria
""")
top_est = (paso4.pivot_table(index=["zona", "estacion"], columns="franja_horaria", values="viajes", fill_value=0)
           .assign(total=lambda d: d.sum(axis=1)).sort_values("total", ascending=False))
top_est.head(10)

# %% [markdown]
# ### Interpretación
#
# * **Cuándo (paso 1):** los casuales se concentran en los meses cálidos. De junio a agosto hay
#   entre 6,9 % y 8,0 % de los viajes casuales del año por mes; de diciembre a febrero, menos del
#   1 % por mes. Una campaña de conversión rinde más **en primavera (abril–mayo), antes del
#   pico**: el usuario tiene toda la temporada por delante para amortizar la membresía.
# * **Cuántos (paso 2):** el 40,7 % de los viajes casuales en días laborables tiene patrón de
#   *commute* (hora pico + segmento laborable), unos 520.000 viajes al año, frente al 53,8 % de
#   los miembros. Son personas que ya usan Divvy para ir y volver del trabajo pagando por viaje:
#   el público natural de la membresía.
# * **Dónde (paso 3):** el Loop concentra el 43 % de esos viajes, y con Lincoln Park, Lakeview y
#   West Loop se llega al 71 %. Cuatro zonas alcanzan para cubrir la mayor parte de la oportunidad.
# * **En qué estación (paso 4), con una advertencia:** arriba de la lista aparecen Navy Pier,
#   DuSable Lake Shore & Monroe, Michigan & Oak y Millennium Park, con su pico a las 16–19 h.
#   Son puntos **turísticos** (tipología "Recreativa / turística" del cuaderno 06): el
#   visitante que se va a las 17 h coincide en horario con un *commuter*, pero no va a comprar
#   una membresía anual. La campaña debe priorizar las estaciones de tipología **"Centro
#   laboral"** de la misma lista (Wells & Hubbard, Canal & Madison, Kingsbury & Kinzie, Clinton &
#   Washington) y reservar las turísticas para el pase de fin de semana. Esta corrección sale de
#   cruzar el OLAP con la tipología del AFM: ninguna de las dos técnicas sola la habría mostrado.
# * **Límite:** la segmentación es por viaje, no por persona (los datos son anónimos), así que
#   no se sabe cuántas personas distintas hay detrás. El tamaño de la oportunidad se estima con
#   supuestos explícitos en el cuaderno 07; con datos de CRM se mediría directamente.

# %%
paso3.to_csv(config.REPORTS / "09_casual_commute_por_zona.csv", index=False)
top_est.head(20).to_csv(config.REPORTS / "09_casual_commute_top_estaciones.csv")
