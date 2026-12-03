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
# # 05 · Análisis de Correspondencias Múltiples (ACM) de los viajes
#
# **Hito 1 – Segmentación.** El clustering de Spark agrupa viajes; el ACM muestra **qué
# categorías van juntas** (por ejemplo, casual + fin de semana + paseo largo) y permite dibujar
# un mapa de perfiles. Se trabaja con 10 variables categóricas del viaje y una muestra aleatoria
# de 200.000 viajes. Los perfiles se **validan después con el dataset completo**.
#
# Pasos:
# 1. Construir las variables y **tratar las categorías raras** (y mostrar qué pasa si no se tratan).
# 2. **Retener ejes con criterio**: autovalor medio 1/Q, corrección de Benzécri y codo.
# 3. Leer **contribuciones y cosenos²** de cada eje y **nombrar los perfiles** del mapa factorial.
# 4. Proyectar como **suplementarios** los segmentos de Spark y el tipo de zona.
# 5. **Validar** los perfiles con los 6,1 M de viajes y separar **asociación de causalidad**.

# %%
import numpy as np
import pandas as pd
import matplotlib.pyplot as plt
import prince
from pyspark.sql import functions as F

from bikeshare import config
from bikeshare import zonas as zn
from bikeshare.spark import get_spark, info_entorno

rng = np.random.default_rng(config.SEED)
plt.rcParams.update({"figure.dpi": 110, "axes.spines.top": False, "axes.spines.right": False})
def guardar(fig, nombre):
    fig.savefig(config.FIGURAS / f"{nombre}.png", bbox_inches="tight", dpi=130)

spark = get_spark("05_acm")
pd.DataFrame([info_entorno()]).T.rename(columns={0: "versión"})

# %% [markdown]
# ## 1. Variables categóricas del viaje
#
# | Variable | Categorías |
# |---|---|
# | Usuario | Miembro, Casual |
# | Bici | Clásica, Eléctrica |
# | Franja | Madrugada (0-5), Pico mañana (6-9), Mediodía (10-15), Pico tarde (16-19), Noche (20-23) |
# | Día | Laborable, Fin de semana/feriado |
# | Temporada | Invierno, Primavera, Verano, Otoño |
# | Duración | < 5, 5–10, 10–20, 20–45, > 45 min |
# | Distancia | < 1, 1–2, 2–4, > 4 km, sin dato |
# | Ida y vuelta | Sí, No |
# | Destino | Estación, Sin estación (GPS), Sin datos |
# | Macrozona de origen | Centro, Norte, Oeste, Sur (de las zonas del cuaderno 03) |
#
# Los segmentos de Spark (modelo v2) y el tipo de zona (núcleo / borde / periferia) no entran al
# cálculo: se proyectan como variables **suplementarias** para ver dónde caen en el mapa.

# %%
def categorizar(df):
    """Columnas categóricas comunes a la muestra y a la validación con todos los datos."""
    dur = F.col("duracion_min")
    dist = F.col("distancia_km")
    return df.select(
        "ride_id",
        F.when(F.col("tipo_usuario") == "member", "Miembro").otherwise("Casual").alias("usuario"),
        F.when(F.col("tipo_bici") == "electric_bike", "Eléctrica").otherwise("Clásica").alias("bici"),
        F.when(F.col("hora") <= 5, "Madrugada (0-5)").when(F.col("hora") <= 9, "Pico mañana (6-9)")
         .when(F.col("hora") <= 15, "Mediodía (10-15)").when(F.col("hora") <= 19, "Pico tarde (16-19)")
         .otherwise("Noche (20-23)").alias("franja"),
        F.when(F.col("tipo_dia") == "Laborable", "Laborable").otherwise("Fin de semana").alias("dia"),
        F.when(F.month("fecha").isin(12, 1, 2), "Invierno").when(F.month("fecha").isin(3, 4, 5), "Primavera")
         .when(F.month("fecha").isin(6, 7, 8), "Verano").otherwise("Otoño").alias("temporada"),
        F.when(dur < 5, "< 5 min").when(dur < 10, "5-10 min").when(dur < 20, "10-20 min")
         .when(dur < 45, "20-45 min").otherwise("> 45 min").alias("duracion"),
        F.when(dist.isNull(), "Distancia sin dato").when(dist < 1, "< 1 km").when(dist < 2, "1-2 km")
         .when(dist < 4, "2-4 km").otherwise("> 4 km").alias("distancia"),
        F.when(F.col("es_ida_vuelta"), "Ida y vuelta").otherwise("Solo ida").alias("ida_vuelta"),
        F.when(F.col("tipo_destino") == "estacion", "Destino estación")
         .when(F.col("tipo_destino") == "sin_estacion_con_gps", "Destino sin estación")
         .otherwise("Destino sin datos").alias("destino"),
        "estacion_origen_id", "origen_lat", "origen_lng", "tipo_origen",
    )

viajes = spark.table("silver.viajes").where("en_ventana")
cat = categorizar(viajes)

# Macrozona y tipo de zona de origen: por estación si la hay; por coordenadas si no
ez = spark.table("silver.estaciones_zonas").select("estacion_id", "zona_id", "tipo_zona")
zonas = spark.table("silver.zonas").select("zona_id", "macrozona")
con_est = cat.where("estacion_origen_id IS NOT NULL").join(ez, F.col("estacion_origen_id") == ez.estacion_id, "left").drop("estacion_id")
sin_est = zn.zonas_de_coordenadas(spark, cat.where("estacion_origen_id IS NULL"), "origen_lat", "origen_lng", "o") \
    .withColumnRenamed("o_zona_id", "zona_id").withColumn("tipo_zona", F.lit("Fuera de estación"))
cat = con_est.unionByName(sin_est).join(F.broadcast(zonas), "zona_id", "left") \
    .withColumn("macrozona", F.concat(F.lit("Origen "), F.coalesce("macrozona", F.lit("Sin zona")))) \
    .withColumn("tipo_zona", F.regexp_replace("tipo_zona", r" \(inactiva\)", ""))

segs = spark.table("silver.viajes_segmentos").where("modelo_version = 'seg-v2'").select("ride_id", "segmento_id")
cat = cat.join(segs, "ride_id", "left").cache()
N_TOTAL = cat.count()

ACTIVAS = ["usuario", "bici", "franja", "dia", "temporada", "duracion", "distancia", "ida_vuelta", "destino", "macrozona"]
SUPLEMENTARIAS = ["segmento_id", "tipo_zona"]
# Muestra determinista: por hash del ride_id (no depende del orden de las particiones)
umbral = int(10_000 * 210_000 / N_TOTAL)
muestra = (cat.where(F.pmod(F.xxhash64("ride_id"), F.lit(10_000)) < umbral)
           .select("ride_id", *ACTIVAS, *SUPLEMENTARIAS).toPandas()
           .sort_values("ride_id").head(200_000).reset_index(drop=True))
print(f"Muestra: {len(muestra):,} de {N_TOTAL:,} viajes")
frecuencias = pd.concat({v: muestra[v].value_counts(normalize=True).mul(100).round(2) for v in ACTIVAS})
frecuencias.rename("% de viajes").to_frame().T

# %% [markdown]
# ## 2. Categorías raras: el problema
# En el ACM, una categoría con poca masa queda lejos del origen y su contribución a la inercia
# es ≈ (1 − f)/Q: casi el máximo posible. Unas pocas filas pueden "secuestrar" un eje entero.
# Para verlo se corre el ACM con las categorías tal cual.

# %%
UMBRAL_RARA = 2.0  # % de viajes
raras = frecuencias[frecuencias < UMBRAL_RARA]
print("Categorías por debajo del 2 %:")
display(raras.rename("% de viajes").to_frame())

acm_crudo = prince.MCA(n_components=6, random_state=config.SEED).fit(muestra[ACTIVAS])
contrib_crudo = acm_crudo.column_contributions_.mul(100)
top_crudo = pd.DataFrame({f"eje {i+1}": contrib_crudo[i].sort_values(ascending=False).head(4).round(1).index.str.replace("__", ": ")
                          + " (" + contrib_crudo[i].sort_values(ascending=False).head(4).round(1).astype(str).values + " %)"
                          for i in range(4)})
top_crudo

# %% [markdown]
# **Lectura.** Sin tratamiento, **el eje 1 entero** lo forman "Destino sin datos" y "Distancia
# sin dato" (45 % de contribución cada una, 90 % entre las dos). Son el 0,08 % de los viajes, en
# su mayoría bicis no devueltas, y coinciden en las dos variables. El eje más importante del
# análisis describiría un problema de captura de datos, no un perfil de uso.
#
# **Tratamiento** (umbral 2 % de los viajes):
# * Categorías **ordinales** raras → se fusionan con la vecina: "Madrugada" con "Noche" si
#   queda por debajo del umbral y "> 45 min" con "20–45 min".
# * "Destino sin datos" → se fusiona con "Destino sin estación": en ambos casos la bici no
#   termina en un dock.
# * "Distancia sin dato" → **ventilación**: se reasigna al azar (con semilla) entre las demás
#   categorías de distancia, en proporción a sus frecuencias. Esto preserva las demás
#   respuestas del viaje sin crear un eje artificial.
# * "Ida y vuelta" (2,7 %), "Madrugada" (4,4 %) y "> 45 min" superan el umbral y se conservan:
#   son poco frecuentes pero son información de uso (recreativo y nocturno). Las reglas de
#   fusión quedan escritas para que se apliquen solas si otro período las deja por debajo del 2 %.

# %%
def tratar_raras(df, frec):
    d = df.copy()
    if frec.get(("franja", "Madrugada (0-5)"), 100) < UMBRAL_RARA:
        d["franja"] = d["franja"].replace({"Madrugada (0-5)": "Noche/madrugada (20-5)", "Noche (20-23)": "Noche/madrugada (20-5)"})
    if frec.get(("duracion", "> 45 min"), 100) < UMBRAL_RARA:
        d["duracion"] = d["duracion"].replace({"> 45 min": "> 20 min", "20-45 min": "> 20 min"})
    d["destino"] = d["destino"].replace({"Destino sin datos": "Destino sin estación"})
    faltan = d["distancia"] == "Distancia sin dato"
    if faltan.any():
        probs = d.loc[~faltan, "distancia"].value_counts(normalize=True)
        d.loc[faltan, "distancia"] = rng.choice(probs.index.to_numpy(), size=int(faltan.sum()), p=probs.to_numpy())
    return d

tratada = tratar_raras(muestra, frecuencias)
pd.concat({v: tratada[v].value_counts(normalize=True).mul(100).round(1) for v in ACTIVAS}).rename("% tras tratamiento").to_frame().T

# %% [markdown]
# ## 3. ¿Cuántos ejes retener?
#
# * **Autovalor medio:** en un ACM con Q variables, un eje "promedio" tiene inercia 1/Q
#   (análogo al criterio de Kaiser). Solo los ejes con λ > 1/Q aportan estructura.
# * **Corrección de Benzécri:** el ACM subestima mucho el porcentaje de inercia explicada
#   (la tabla disyuntiva infla la inercia total). La corrección
#   λ′ = (Q/(Q−1))² · (λ − 1/Q)² para λ > 1/Q da porcentajes realistas.
# * **Codo** del gráfico de sedimentación.

# %%
Q = len(ACTIVAS)
J = sum(tratada[v].nunique() for v in ACTIVAS)
acm = prince.MCA(n_components=J - Q, random_state=config.SEED).fit(tratada[ACTIVAS])
lam = np.asarray(acm.eigenvalues_)
benz = np.where(lam > 1 / Q, (Q / (Q - 1)) ** 2 * (lam - 1 / Q) ** 2, 0)
ejes = pd.DataFrame({
    "eje": np.arange(1, len(lam) + 1), "autovalor": lam,
    "% inercia (bruta)": 100 * lam / lam.sum(),
    "% Benzécri": 100 * benz / benz.sum(),
})
ejes["% Benzécri acumulado"] = ejes["% Benzécri"].cumsum()
ejes["supera 1/Q"] = ejes["autovalor"] > 1 / Q

fig, ax = plt.subplots(figsize=(9, 3.5))
ax.bar(ejes.eje[:15], ejes.autovalor[:15], color=np.where(ejes["supera 1/Q"][:15], "C0", "lightgrey"))
ax.axhline(1 / Q, ls="--", c="k", lw=0.8)
ax.text(10, 1 / Q + 0.005, f"1/Q = {1/Q:.2f}", fontsize=9)
ax.set_xlabel("eje")
ax.set_ylabel("autovalor")
ax.set_title("Sedimentación del ACM (azul = supera el autovalor medio)")
guardar(fig, "05_sedimentacion")
plt.show()
N_EJES = int(min(ejes["supera 1/Q"].sum(), (ejes["% Benzécri acumulado"] < 85).sum() + 1))
print(f"Ejes sobre 1/Q: {int(ejes['supera 1/Q'].sum())} · se retienen {N_EJES} "
      f"({ejes['% Benzécri acumulado'].iloc[N_EJES-1]:.0f} % de la inercia corregida)")
ejes.head(10).round(3)

# %% [markdown]
# **Resultado.** Con 32 categorías, la inercia bruta se reparte en muchos ejes de autovalor
# parecido: los 10 primeros superan 1/Q y el criterio del autovalor medio, solo, no
# discrimina. La corrección de Benzécri sí: los **3 primeros ejes reúnen el 86 % de la inercia
# corregida** (43 + 31 + 11,5 %) y desde el cuarto cada eje aporta menos del 8 %. Se retienen 3.

# %% [markdown]
# ## 4. Contribuciones y cosenos²: qué significa cada eje
# Para cada eje se listan las categorías que más **contribuyen** (construyen el eje) con el
# **lado** en que caen (coordenada + o −). El coseno² indica qué tan bien representada está la
# categoría en ese eje.

# %%
coord = acm.column_coordinates(tratada[ACTIVAS])
contrib = acm.column_contributions_.mul(100)
cos2 = acm.column_cosine_similarities(tratada[ACTIVAS])
umbral_contrib = 100 / J  # contribución media

def leer_eje(e):
    t = pd.DataFrame({"contribución %": contrib[e], "coordenada": coord[e], "cos²": cos2[e]})
    t = t[t["contribución %"] > umbral_contrib].sort_values("contribución %", ascending=False)
    t.index = t.index.str.replace("__", ": ")
    t["lado"] = np.where(t["coordenada"] > 0, "+", "−")
    return t.round(3)

for e in range(N_EJES):
    print(f"\n=== Eje {e+1} ({ejes['% Benzécri'].iloc[e]:.1f} % Benzécri) — categorías sobre la contribución media ({umbral_contrib:.1f} %)")
    display(leer_eje(e))

# %% [markdown]
# **Lectura de los ejes.**
# * **Eje 1 (43 %) · largo del viaje.** Del lado positivo, menos de 1 km, menos de 5 minutos e
#   ida y vuelta; del negativo, más de 2 km y 10 a 45 minutos. Distancia y duración aportan casi
#   el 80 % del eje: la primera diferencia entre viajes es cuánto se recorre.
# * **Eje 2 (31 %) · paseo frente a trayecto útil.** Del lado positivo, ida y vuelta, 20 a 45
#   min o más de 45, más de 4 km, fin de semana, casual y bici clásica; del negativo, 5 a 10 min
#   y 1 a 2 km. Separa usar la bici por placer de usarla para llegar a algún lado.
# * **Eje 3 (11,5 %) · casual flexible sin dock frente a miembro con dock.** Del lado positivo,
#   destino sin estación, casual, fin de semana, madrugada y eléctrica; del negativo, clásica,
#   miembro, pico de la mañana, destino en estación y laborable. Es el eje comercial: miembro
#   frente a casual, y está ligado al tipo de bici y al horario.

# %% [markdown]
# ## 5. Mapa factorial y perfiles
# Se dibujan las categorías activas (tamaño ∝ contribución a los ejes 1–2) y, como
# suplementarias, los segmentos de Spark y el tipo de zona de origen. La coordenada de una
# categoría suplementaria es el baricentro de los viajes que la tienen, reescalado por
# 1/√λ (relación de transición del ACM).

# %%
filas = acm.row_coordinates(tratada[ACTIVAS])

def suplementaria(var):
    g = filas.groupby(tratada[var].fillna("sin dato").to_numpy()).mean()
    return g / np.sqrt(lam[: g.shape[1]])

sup_seg = suplementaria("segmento_id")
sup_zona = suplementaria("tipo_zona")

def mapa_factorial(ax, e1, e2):
    var_de = pd.Series([c.split("__")[0] for c in coord.index], index=coord.index)
    colores = {v: plt.get_cmap("tab10")(i) for i, v in enumerate(ACTIVAS)}
    tam = 20 + 15 * (contrib[e1] + contrib[e2])
    for c in coord.index:
        ax.scatter(coord.loc[c, e1], coord.loc[c, e2], s=tam[c], color=colores[var_de[c]], alpha=0.8)
        ax.annotate(c.split("__")[1], (coord.loc[c, e1], coord.loc[c, e2]), fontsize=7, xytext=(3, 3), textcoords="offset points")
    for nombre, t, m, col in [("segmento", sup_seg, "D", "k"), ("zona", sup_zona, "s", "dimgrey")]:
        ax.scatter(t[e1], t[e2], marker=m, s=45, c=col, zorder=3)
        for i, r in t.iterrows():
            ax.annotate(str(i), (r[e1], r[e2]), fontsize=7, style="italic", color=col, xytext=(3, -9), textcoords="offset points")
    ax.axhline(0, c="grey", lw=0.5)
    ax.axvline(0, c="grey", lw=0.5)
    ax.set_xlabel(f"Eje {e1+1} ({ejes['% Benzécri'].iloc[e1]:.0f} % Benzécri)")
    ax.set_ylabel(f"Eje {e2+1} ({ejes['% Benzécri'].iloc[e2]:.0f} % Benzécri)")
    handles = [plt.Line2D([], [], marker="o", ls="", color=colores[v], label=v) for v in ACTIVAS]
    handles += [plt.Line2D([], [], marker="D", ls="", color="k", label="segmento Spark (sup.)"),
                plt.Line2D([], [], marker="s", ls="", color="dimgrey", label="tipo de zona (sup.)")]
    ax.legend(handles=handles, fontsize=7, loc="best", ncol=2)

fig, ax = plt.subplots(figsize=(13, 10))
mapa_factorial(ax, 0, 1)
ax.set_title("Mapa factorial del ACM: ejes 1 y 2")
guardar(fig, "05_mapa_factorial_1_2")
plt.show()

# %%
if N_EJES >= 3:
    fig, ax = plt.subplots(figsize=(13, 10))
    mapa_factorial(ax, 0, 2)
    ax.set_title("Mapa factorial del ACM: ejes 1 y 3")
    guardar(fig, "05_mapa_factorial_1_3")
    plt.show()

# %% [markdown]
# ### Perfiles del mapa
# Se identifican por cuadrante con las categorías de mayor contribución y coseno²:
#
# | Cuadrante (ejes 1-2) | Perfil | Qué lo define |
# |---|---|---|
# | I (+,+) | **Vuelta corta recreativa** | menos de 1 km, menos de 5 min, ida y vuelta: dar una vuelta y volver al mismo dock |
# | II (−,+) | **Paseo largo** | más de 4 km, 20–45 min; cerca de fin de semana, casual y verano |
# | III (−,−) | **Trayecto medio utilitario** | 2–4 km, 10–20 min, eléctrica y destino sin estación |
# | IV (+,−) | **Última milla** | 1–2 km, 5–10 min; cerca de miembro, laborable y pico de la mañana |
#
# El **eje 3** corta a los cuatro perfiles: dentro de cada uno hay una versión de miembro con
# dock (−) y otra casual con eléctrica sin dock (+). Los rombos (segmentos de Spark,
# suplementarios) caen sobre estos perfiles, así que dos técnicas distintas, una sobre
# variables continuas en 6 M de viajes y otra sobre categorías en una muestra, describen los
# mismos tipos de uso.

# %%
cuadrante = pd.DataFrame({"eje1": coord[0], "eje2": coord[1], "contrib12": contrib[0] + contrib[1]})
cuadrante["cuadrante"] = np.select(
    [(cuadrante.eje1 >= 0) & (cuadrante.eje2 >= 0), (cuadrante.eje1 < 0) & (cuadrante.eje2 >= 0),
     (cuadrante.eje1 < 0) & (cuadrante.eje2 < 0)], ["I (+,+)", "II (−,+)", "III (−,−)"], "IV (+,−)")
(cuadrante[cuadrante.contrib12 > 2 * umbral_contrib]
 .assign(categoria=lambda d: d.index.str.replace("__", ": "))
 .sort_values(["cuadrante", "contrib12"], ascending=[True, False])
 .groupby("cuadrante")["categoria"].apply(lambda s: " · ".join(s)).to_frame("categorías que definen el cuadrante"))

# %% [markdown]
# ## 6. Validación con los datos originales (6,1 M viajes, sin muestreo)
# Que dos categorías aparezcan cerca en el mapa debe verse como una **asociación real** en
# los datos completos. Se mide con el *lift*: P(A y B) / (P(A)·P(B)). Un *lift* > 1 indica que
# A y B ocurren juntas más de lo esperado si fueran independientes.

# %%
pares = [
    ("usuario", "Casual", "dia", "Fin de semana"),
    ("usuario", "Casual", "duracion", "20-45 min"),
    ("usuario", "Miembro", "franja", "Pico mañana (6-9)"),
    ("bici", "Eléctrica", "distancia", "> 4 km"),
    ("bici", "Clásica", "destino", "Destino estación"),
    ("ida_vuelta", "Ida y vuelta", "usuario", "Casual"),
    ("temporada", "Verano", "usuario", "Casual"),
    ("macrozona", "Origen Centro", "usuario", "Casual"),
    ("macrozona", "Origen Sur", "bici", "Eléctrica"),
]
tot = cat.count()
validacion = []
for v1, c1, v2, c2 in pares:
    r = cat.select(
        F.avg((F.col(v1) == c1).cast("double")).alias("pa"),
        F.avg((F.col(v2) == c2).cast("double")).alias("pb"),
        F.avg(((F.col(v1) == c1) & (F.col(v2) == c2)).cast("double")).alias("pab"),
    ).collect()[0]
    validacion.append({"A": f"{v1} = {c1}", "B": f"{v2} = {c2}", "P(B)": r.pb, "P(B | A)": r.pab / r.pa,
                       "lift": r.pab / (r.pa * r.pb)})
validacion = pd.DataFrame(validacion)
validacion[["P(B)", "P(B | A)"]] = (validacion[["P(B)", "P(B | A)"]] * 100).round(1)
validacion.round(2)

# %% [markdown]
# **Lectura de la validación.** Las asociaciones que sugiere el mapa se confirman en los
# 6,1 M de viajes, con intensidades distintas:
# * **Fuertes:** ida y vuelta → casual (*lift* 1,81: el 64 % de las vueltas al mismo dock son de
#   casuales, frente al 35 % del total) y clásica → destino en estación (99,7 %: la clásica
#   necesita dock).
# * **Moderadas:** casual → fin de semana (1,30), casual → 20–45 min (1,25), miembro → pico de
#   la mañana (1,19), verano → casual (1,14).
# * **Débiles o nulas:** eléctrica → más de 4 km (1,06) y, sobre todo, **origen en el Centro →
#   casual (0,98)**. El centro no es más casual que el promedio: los turistas del lakefront se
#   compensan con los *commuters* del Loop. El mapa por sí solo no lo mostraba; la validación sí.

# %% [markdown]
# ## 7. Asociación no es causalidad
# El ACM describe co-ocurrencias. Ejemplo: "casual" está cerca de "viaje largo". ¿Ser casual
# *causa* viajes más largos? Si se estratifica por tipo de día y temporada, la diferencia de
# duración entre casuales y miembros cambia mucho de tamaño. Eso indica que parte de la
# asociación viene de **cuándo** viaja cada grupo (factores de confusión), no del tipo de usuario.

# %%
estratos = (viajes.withColumn("temporada", F.when(F.month("fecha").isin(12, 1, 2), "Invierno")
                               .when(F.month("fecha").isin(6, 7, 8), "Verano").otherwise("Entretiempo"))
            .groupBy("tipo_dia", "temporada", "tipo_usuario")
            .agg(F.percentile_approx("duracion_min", 0.5).alias("mediana_min"), F.count("*").alias("viajes"))
            .toPandas())
tabla = estratos.pivot_table(index=["tipo_dia", "temporada"], columns="tipo_usuario", values="mediana_min")
tabla["casual / miembro"] = (tabla["casual"] / tabla["member"]).round(2)
global_ratio = (viajes.groupBy("tipo_usuario").agg(F.percentile_approx("duracion_min", 0.5).alias("m"))
                .toPandas().set_index("tipo_usuario")["m"])
print(f"Sin estratificar: casual/miembro = {global_ratio['casual'] / global_ratio['member']:.2f}")
tabla.round(2)

# %% [markdown]
# **Qué muestra la estratificación.** Sin estratificar, un casual viaja 1,28 veces lo que un
# miembro (mediana). Dentro de cada estrato el cociente va de **0,99 (laborable de invierno)** a
# 1,37 (fin de semana de entretiempo). En invierno y en día laborable, los casuales viajan igual
# que los miembros: quien usa Divvy en enero para ir a trabajar se comporta como *commuter*
# aunque pague por viaje. Esa población es la más propensa a la membresía, y el promedio general
# la escondía.
#
# **Cómo leerlo para decidir.**
# * Las asociaciones validadas sirven para **focalizar** (dónde y cuándo encontrar casuales con
#   viajes recreativos), no para afirmar que una acción las cambie.
# * Aun donde hay asociación, la dirección causal no está dada. Que la ida y vuelta se asocie a
#   casuales no implica que ofrecer docks de vuelta genere casuales: es el casual que pasea el que
#   vuelve al punto de partida (autoselección). Y que la eléctrica apenas se asocie a viajes
#   largos (*lift* 1,06) puede deberse a la tarifa por minuto, que encarece los viajes largos en
#   eléctrica y compensa la ventaja de pedalear menos. Para saber si una
#   intervención *causa* un cambio hace falta un experimento (por ejemplo, una prueba A/B de
#   precio o de disponibilidad por zona) o un diseño cuasi-experimental.
# * Los factores de confusión típicos en este dominio son la **temporada y el clima**, la
#   **geografía** (lakefront, campus) y la **oferta** (dónde hay docks o bicis eléctricas
#   disponibles).

# %%
# Coordenadas para reutilizar (por ejemplo, en el informe)
coord.assign(variable=[c.split("__")[0] for c in coord.index]).to_csv(config.REPORTS / "05_acm_coordenadas_categorias.csv")
ejes.to_csv(config.REPORTS / "05_acm_ejes.csv", index=False)
validacion.to_csv(config.REPORTS / "05_acm_validacion.csv", index=False)
