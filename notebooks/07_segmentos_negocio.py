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
# # 07 · De segmentos a decisiones: nombre, acción, impacto y prioridad
#
# **Hito 1 – Interpretación de negocio.** Se integran los resultados de los cuadernos 03–06:
#
# * **Segmentos de viaje** (Spark, modelo vigente `seg-v2`): *qué tipo de uso*.
# * **Zonas** (OPTICS): *dónde*.
# * **Tipologías de estación** (AFM) y **perfiles del mapa** (ACM): *contexto*.
#
# Cada segmento recibe un nombre, una ficha, **una acción concreta**, un indicador de
# seguimiento, una **estimación de impacto** con supuestos explícitos (escenarios bajo, base y
# alto) y sus **riesgos**. Al final, las acciones se **priorizan** por impacto y facilidad.
#
# > Los montos son órdenes de magnitud para priorizar, no un *business case* cerrado. Todos los
# > supuestos están en `bikeshare/config.py` (`SUPUESTOS`) y deben validarse con Finanzas y
# > Marketing.

# %%
import numpy as np
import pandas as pd
import matplotlib.pyplot as plt
from pyspark.sql import functions as F

from bikeshare import config
from bikeshare.spark import get_spark, escribir_delta, info_entorno

plt.rcParams.update({"figure.dpi": 110, "axes.spines.top": False, "axes.spines.right": False})
spark = get_spark("07_segmentos_negocio")
S = config.SUPUESTOS
display(pd.DataFrame([info_entorno()]).T.rename(columns={0: "versión"}))
pd.Series(S, name="supuesto").to_frame()

# %% [markdown]
# ## 1. Ficha de cada segmento (modelo vigente, 12 meses)

# %%
seg = spark.table("silver.segmentos_modelo").where("modelo_version = 'seg-v2'").toPandas()
v = (spark.table("silver.viajes").where("en_ventana")
     .join(spark.table("silver.viajes_segmentos").where("modelo_version = 'seg-v2'").select("ride_id", "segmento_id"), "ride_id"))
ez = spark.table("silver.estaciones_zonas").select("estacion_id", "zona_nombre")
et = spark.table("silver.estaciones_tipologia").select("estacion_id", "tipologia")

por_seg = (v.groupBy("segmento_id").agg(
    F.count("*").alias("viajes"),
    F.sum((F.col("tipo_usuario") == "casual").cast("int")).alias("viajes_casuales"),
    F.sum((F.col("hora").between(6, 9) | F.col("hora").between(16, 19)).cast("int")).alias("viajes_en_pico"),
    F.avg((F.col("tipo_destino") != "estacion").cast("double")).alias("pct_fuera_estacion"),
).toPandas())
zona_top = (v.join(ez, v.estacion_origen_id == ez.estacion_id).groupBy("segmento_id", "zona_nombre").count().toPandas()
            .sort_values("count", ascending=False).groupby("segmento_id")
            .apply(lambda g: " · ".join(f"{z} ({100*c/g['count'].sum():.0f} %)" for z, c in zip(g.zona_nombre.head(3), g["count"].head(3))),
                   include_groups=False).rename("zonas_principales"))
tipo_top = (v.join(et, v.estacion_origen_id == et.estacion_id).groupBy("segmento_id", "tipologia").count().toPandas()
            .sort_values("count", ascending=False).groupby("segmento_id").first()["tipologia"].rename("tipologia_estacion_principal"))

ficha = seg.drop(columns=["viajes"]).merge(por_seg, on="segmento_id").merge(zona_top, on="segmento_id", how="left").merge(tipo_top, on="segmento_id", how="left")
ficha["pct_casual"] = ficha["viajes_casuales"] / ficha["viajes"]
franjas = {"pct_manana": "pico mañana", "pct_mediodia": "mediodía", "pct_tarde": "pico tarde", "pct_noche": "noche"}
# franja de mayor intensidad por hora (las franjas duran 4, 6, 4 y 10 h)
ficha["franja_principal"] = (ficha[list(franjas)] / [4, 6, 4, 10]).idxmax(axis=1).map(franjas)

def describir(r):
    return (f"{100*r.pct_viajes:.0f} % de los viajes. Mediana de {r.duracion_mediana:.0f} min y {r.distancia_mediana:.1f} km; "
            f"{100*r.pct_fin_de_semana:.0f} % en fin de semana; franja principal: {r.franja_principal}. "
            f"{100*r.pct_miembro:.0f} % miembros y {100*r.pct_electrica:.0f} % en bici eléctrica. "
            f"Sale sobre todo de: {r.zonas_principales}.")
ficha["descripcion"] = ficha.apply(describir, axis=1)
ficha = ficha.sort_values("viajes", ascending=False).reset_index(drop=True)
ficha[["segmento_id", "segmento_nombre", "viajes", "pct_viajes", "pct_casual", "duracion_mediana", "distancia_mediana",
       "pct_fin_de_semana", "franja_principal", "pct_electrica", "zonas_principales", "tipologia_estacion_principal"]].round(3)

# %% [markdown]
# ## 2. Una acción por segmento
#
# La acción sale de lo que define al segmento (cuándo, cuánto y dónde, según su código) y de
# quién lo usa. Cada tipo de uso tiene **una acción propia**:
#
# | Tipo de uso (código) | Acción | Por qué | Indicador de seguimiento |
# |---|---|---|---|
# | Laborable, mañana, corto (`LAB-CORTO-MAÑANA`) | **Rebalanceo preventivo 6–9 h**: llenar de bicis las estaciones residenciales antes de las 6 y liberar docks en el centro laboral | Es el *commute* de miembros: una estación vacía o llena en pico es la causa típica de no renovar | Minutos con estación vacía/llena en pico |
# | Laborable, mañana, largo (`LAB-LARGO-MAÑANA`) | **E-bikes garantizadas a la mañana** en estaciones residenciales (prioridad de reposición de eléctricas) | Viajes de 3–4 km: sin eléctrica el viaje no se hace o se pasa al auto | % de salidas 6–9 h con e-bike disponible |
# | Laborable, tarde, corto, centro (`LAB-CORTO-TARDE-CENTRO`) | **Conversión a membresía en el Loop** con mensaje en la app y el kiosco al desbloquear entre 16 y 19 h | El casual que vuelve del trabajo todos los días ya es un *commuter* | % de casuales que se hacen miembros (60 días) |
# | Laborable, tarde, largo (`LAB-LARGO-TARDE…`) | **Membresía con minutos de e-bike incluidos** para regresos largos | Para un viaje de 17 min en eléctrica, el costo por minuto es la barrera | Altas del plan; viajes largos de miembros |
# | Corto en barrios (`…-CORTO-…-BARRIO`) | **Más e-bikes y puntos sin dock en barrios** para trayectos cortos de tarde y noche | Cobertura y equidad: el uso existe pero la red es rala | Viajes por estación en periferia y borde |
# | Paseo de tarde, toda la semana (`MIX-LARGO-TARDE…`) | **Pase de tarde de 1 h** y rutas recreativas por barrio | Uso recreativo después del trabajo, mitad casual | Pases de tarde vendidos |
# | Paseo de fin de semana (`FDS-LARGO-…`) | **Pase de fin de semana** + docks libres garantizados en el lakefront | El uso más casual y estacional del sistema | Viajes casuales de fin de semana; pases |
# | Ida y vuelta (`…-IDAVUELTA`) | **Tarifa plana "paseo"** (ida y vuelta en 1 h) en parques y lakefront | 63 % casual; vuelve al mismo dock | Paseos vendidos; % ida y vuelta casual |

# %%
def accion(r):
    c = r.segmento_id
    if "IDAVUELTA" in c:
        return "paseo_idavuelta"
    if c.startswith("FDS") and "LARGO" in c:
        return "pase_fds"
    if c.startswith("MIX") and "LARGO" in c:
        return "pase_tarde"
    if c.startswith("LAB") and "MAÑANA" in c:
        return "ebike_am" if "LARGO" in c else "rebalanceo_am"
    if c.startswith("LAB") and "TARDE" in c and "LARGO" in c:
        return "membresia_ebike"
    if "BARRIO" in c:
        return "barrios"
    if c.startswith("LAB") and "TARDE" in c:
        return "conversion"
    return "fuera_pico"

ACCIONES = {  # nombre, indicador de seguimiento, área responsable, facilidad (3 = fácil y barato)
    "rebalanceo_am": ("Rebalanceo preventivo 6–9 h: bicis en estaciones residenciales y docks libres en el centro", "Minutos con estación vacía/llena en pico", "Operaciones", 2),
    "ebike_am": ("E-bikes garantizadas a la mañana en estaciones residenciales", "% de salidas 6–9 h con e-bike disponible", "Operaciones", 2),
    "conversion": ("Conversión de casuales a membresía en el Loop (mensaje al desbloquear, 16–19 h)", "% de casuales que se hacen miembros (60 días)", "Marketing y Crecimiento", 3),
    "membresia_ebike": ("Membresía con minutos de e-bike incluidos para regresos largos", "Altas del plan; viajes largos de miembros", "Marketing y Crecimiento", 2),
    "barrios": ("Más e-bikes y puntos sin dock en barrios para trayectos cortos de tarde y noche", "Viajes por estación en periferia y borde", "Planificación de Red", 1),
    "pase_tarde": ("Pase de tarde de 1 h y rutas recreativas por barrio", "Pases de tarde vendidos", "Marketing y Crecimiento", 2),
    "pase_fds": ("Pase de fin de semana + docks libres garantizados en el lakefront", "Viajes casuales de fin de semana; pases vendidos", "Marketing y Crecimiento", 3),
    "paseo_idavuelta": ("Tarifa plana 'paseo' (ida y vuelta en 1 h) en parques y lakefront", "Paseos vendidos; % de ida y vuelta casual", "Marketing y Crecimiento", 2),
    "fuera_pico": ("Disponibilidad de e-bikes fuera de pico y seguridad nocturna", "Viajes fuera de pico; incidentes reportados", "Operaciones", 2),
}
ficha["tipo_accion"] = ficha.apply(accion, axis=1)
ficha["accion_recomendada"] = ficha["tipo_accion"].map(lambda a: ACCIONES[a][0])
ficha["kpi_seguimiento"] = ficha["tipo_accion"].map(lambda a: ACCIONES[a][1])
ficha["area_responsable"] = ficha["tipo_accion"].map(lambda a: ACCIONES[a][2])
ficha["facilidad"] = ficha["tipo_accion"].map(lambda a: ACCIONES[a][3])
ficha[["segmento_nombre", "pct_casual", "tipo_accion", "accion_recomendada", "kpi_seguimiento", "area_responsable"]]

# %% [markdown]
# ## 3. Impacto anual estimado (escenarios bajo / base / alto)
#
# | Acción | Fórmula (supuestos en *cursiva*) | Riesgo principal |
# |---|---|---|
# | Conversión / membresía con e-bike | viajes casuales del segmento / *viajes por casual* × *tasa de conversión* × (*precio de membresía* − ingresos por viaje que se dejan de cobrar) | Canibalización: el nuevo miembro deja de pagar por viaje |
# | Rebalanceo AM / e-bikes AM | viajes en pico × *% perdidos por estación vacía/llena* × *% recuperable* × ingreso por viaje − bicis movidas × *costo por bici* | Costo operativo mayor al previsto; el % de viajes perdidos no se observa en estos datos |
# | Pases (fin de semana, tarde, paseo) | viajes casuales × *incremento con pase* × *ingreso por viaje casual* × (1 − *canibalización*) | Pases vendidos a quien ya viajaba igual; clima |
# | Barrios | viajes del segmento × *crecimiento* × ingreso por viaje − *costo anual de ampliación* | Inversión con retorno lento; se justifica también por equidad |
#
# El escenario bajo multiplica por (1 − 50 %) los supuestos de beneficio y el alto por (1 + 50 %).
# Los costos se mantienen fijos, así el escenario bajo es el pesimista.

# %%
def ingreso_viaje(r):
    return r.pct_casual * S["ingreso_promedio_viaje_casual_usd"] + (1 - r.pct_casual) * S["ingreso_promedio_viaje_miembro_usd"]

def impacto(r, f=1.0):
    a = r.tipo_accion
    if a in ("conversion", "membresia_ebike"):
        casuales = r.viajes_casuales / S["viajes_por_casual_anual"]
        nuevos = casuales * S["tasa_conversion_campana"] * f
        return nuevos * (S["precio_membresia_anual_usd"] - S["viajes_por_casual_anual"] * S["ingreso_promedio_viaje_casual_usd"]
                         + S["viajes_por_casual_anual"] * S["ingreso_promedio_viaje_miembro_usd"])
    if a in ("rebalanceo_am", "ebike_am"):
        recuperados = r.viajes_en_pico * S["tasa_viajes_perdidos_pico"] * S["fraccion_recuperable_rebalanceo"] * f
        costo = recuperados / S["viajes_recuperados_por_bici_rebalanceada"] * S["costo_rebalanceo_por_bici_usd"]
        return recuperados * max(ingreso_viaje(r), S["ingreso_promedio_viaje_casual_usd"]) - costo
    if a in ("pase_fds", "pase_tarde", "paseo_idavuelta"):
        return (r.viajes_casuales * S["incremento_paseos_con_pase"] * f * S["ingreso_promedio_viaje_casual_usd"]
                * (1 - S["canibalizacion_pase"]))
    if a == "barrios":
        return r.viajes * S["crecimiento_viajes_barrios"] * f * ingreso_viaje(r) - S["costo_anual_ampliacion_barrios_usd"]
    return (r.viajes - r.viajes_en_pico) * S["crecimiento_viajes_barrios"] / 2 * f * ingreso_viaje(r)

k = config.SENSIBILIDAD_SUPUESTOS
ficha["impacto_bajo_usd"] = ficha.apply(lambda r: impacto(r, 1 - k), axis=1)
ficha["impacto_base_usd"] = ficha.apply(lambda r: impacto(r, 1.0), axis=1)
ficha["impacto_alto_usd"] = ficha.apply(lambda r: impacto(r, 1 + k), axis=1)
RIESGOS = {
    "conversion": "Canibalización de ingresos por viaje; la frecuencia real por casual es desconocida (datos anónimos)",
    "membresia_ebike": "Canibalización de minutos de e-bike; requiere crear un plan nuevo",
    "rebalanceo_am": "Costo operativo y tránsito en hora pico; el % de viajes perdidos no se observa en estos datos",
    "ebike_am": "Flota eléctrica limitada: reponer a la mañana puede desabastecer otra franja",
    "pase_fds": "Venta a usuarios que ya viajaban igual; dependencia del clima",
    "pase_tarde": "Venta a usuarios que ya viajaban igual; temporada corta",
    "paseo_idavuelta": "Volumen chico (2,6 % de los viajes); conviene probarlo como piloto",
    "barrios": "Inversión con retorno lento; justificar también por equidad y cobertura",
    "fuera_pico": "Beneficio difícil de atribuir; requiere coordinación con seguridad",
}
ficha["riesgo_principal"] = ficha["tipo_accion"].map(RIESGOS)

# %% [markdown]
# ## 4. Priorización
# Puntaje = impacto base (normalizado al mayor) × facilidad (1–3). Una acción barata y rápida
# con impacto medio puede ir antes que una inversión grande con impacto alto.

# %%
ficha["puntaje"] = (ficha["impacto_base_usd"].clip(lower=0) / ficha["impacto_base_usd"].clip(lower=0).max()) * ficha["facilidad"]
ficha = ficha.sort_values("puntaje", ascending=False).reset_index(drop=True)
ficha["prioridad"] = np.arange(1, len(ficha) + 1)
tabla = ficha[["prioridad", "segmento_nombre", "accion_recomendada", "impacto_bajo_usd", "impacto_base_usd", "impacto_alto_usd",
               "facilidad", "riesgo_principal", "area_responsable", "kpi_seguimiento"]].copy()
for c in ["impacto_bajo_usd", "impacto_base_usd", "impacto_alto_usd"]:
    tabla[c] = tabla[c].round(-2).astype(int)
tabla

# %%
fig, ax = plt.subplots(figsize=(10, 4))
y = np.arange(len(ficha))[::-1]
ax.barh(y, ficha["impacto_base_usd"] / 1e3, color="C0")
ax.errorbar(ficha["impacto_base_usd"] / 1e3, y,
            xerr=[(ficha["impacto_base_usd"] - ficha["impacto_bajo_usd"]) / 1e3, (ficha["impacto_alto_usd"] - ficha["impacto_base_usd"]) / 1e3],
            fmt="none", ecolor="k", capsize=3)
ax.set_yticks(y, [f"{p}. {n}" for p, n in zip(ficha.prioridad, ficha.segmento_nombre)])
ax.axvline(0, c="grey", lw=0.6)
ax.set_xlabel("impacto anual estimado (miles de USD) — barra = base, bigotes = bajo/alto")
ax.set_title("Acciones por segmento, en orden de prioridad")
fig.savefig(config.FIGURAS / "07_prioridad_acciones.png", bbox_inches="tight", dpi=130)
plt.show()

# %% [markdown]
# ## 5. Lectura para la gerencia
#
# 1. **Primero, la conversión en el centro (prioridades 1 y 2).** Los regresos de tarde desde
#    el Loop (cortos y largos) reúnen cerca de 1,5 M de viajes al año, más de un tercio de ellos
#    casuales. Son personas que ya usan Divvy para volver del trabajo. Dos acciones baratas
#    (mensaje al desbloquear y un plan con minutos de e-bike) suman del orden de 220.000 USD al
#    año en el escenario base. Se pueden lanzar como piloto con grupo de control (estaciones
#    parecidas sin la acción) para medir el efecto causal en vez de suponerlo.
# 2. **Pase de fin de semana (prioridad 3).** Es el segmento más casual (50 %) y el de
#    implementación más simple. El impacto es menor, pero es inmediato y estacional: conviene
#    lanzarlo en primavera.
# 3. **Barrios (prioridad 4).** Tiene el mayor impacto potencial y la mayor incertidumbre (de
#    27.000 a 200.000 USD) porque requiere inversión en flota y puntos. Se decide también por
#    cobertura y equidad, y el cuaderno 03 (periferia y estaciones aisladas) indica dónde.
# 4. **El rebalanceo de la mañana protege la base de miembros.** El *commute* matutino es el
#    segmento más grande (25 % de los viajes, 73 % miembros), pero su beneficio directo en
#    ingresos es chico porque el miembro ya pagó la membresía. Su valor está en la
#    **retención**: medirlo por renovación, no por viajes.
#
# Los segmentos y estas fichas viajan a gold (`dim_segmento`, versionada como SCD2), así que el
# panel muestra para cada segmento su nombre y su acción vigente.

# %%
salida = ficha[["segmento_id", "segmento_nombre", "descripcion", "accion_recomendada", "tipo_accion", "kpi_seguimiento",
                "area_responsable", "prioridad", "facilidad", "impacto_bajo_usd", "impacto_base_usd", "impacto_alto_usd",
                "riesgo_principal", "zonas_principales", "tipologia_estacion_principal", "pct_casual", "viajes"]].copy()
salida["prioridad"] = salida["prioridad"].astype(int)
escribir_delta(spark.createDataFrame(salida), "silver", "segmentos_negocio", n_archivos=1)
salida.to_csv(config.REPORTS / "07_segmentos_acciones.csv", index=False)
print("silver.segmentos_negocio escrita:", len(salida), "segmentos")
