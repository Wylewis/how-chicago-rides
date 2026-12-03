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
# # 06 · Análisis Factorial Múltiple (AFM) de las estaciones
#
# **Hito 1 – Segmentación.** El ACM del cuaderno 05 describe viajes. Aquí la unidad es la
# **estación** (957 activas) y la pregunta es: *¿qué tipos de estación hay, mirando a la vez
# cuándo se usa, quién la usa y dónde está?* Cada mirada es un **grupo de variables**:
#
# | Grupo | Variables (todas cuantitativas, por estación) | Pregunta |
# |---|---|---|
# | **G1 · Temporal** | % de salidas en pico mañana, mediodía, pico tarde y noche; % en fin de semana; estacionalidad (log del cociente verano/invierno de salidas diarias) | ¿Cuándo? |
# | **G2 · Usuarios** | % miembros, % eléctricas, duración mediana (log), distancia mediana, % ida y vuelta | ¿Quién y cómo? |
# | **G3 · Espacio y flujos** | Viajes por día (log), balance neto llegadas-salidas, balance en pico mañana, km al Loop (log), estaciones activas a ≤ 1 km, % de viajes que terminan en la misma zona | ¿Dónde y cuánto? |
#
# **Por qué ponderar los grupos.** En un ACP con las 17 variables juntas, el grupo con más
# variables o con variables más correlacionadas entre sí domina los primeros ejes. Por
# ejemplo, los % por franja de G1 suman casi 1 y están fuertemente correlacionados. El AFM
# divide cada grupo por la raíz de su primer autovalor (λ₁), de modo que **la dirección
# principal de cada grupo pesa 1**: ningún grupo impone su estructura por tamaño.

# %%
import numpy as np
import pandas as pd
import matplotlib.pyplot as plt
import prince
from pyspark.sql import functions as F
from scipy.cluster.hierarchy import linkage, fcluster, dendrogram
from sklearn.neighbors import NearestNeighbors

from bikeshare import config
from bikeshare.geo import proyectar_km
from bikeshare.spark import get_spark, escribir_delta, info_entorno

np.random.seed(config.SEED)
plt.rcParams.update({"figure.dpi": 110, "axes.spines.top": False, "axes.spines.right": False})
def guardar(fig, nombre):
    fig.savefig(config.FIGURAS / f"{nombre}.png", bbox_inches="tight", dpi=130)

spark = get_spark("06_afm")
pd.DataFrame([info_entorno()]).T.rename(columns={0: "versión"})

# %% [markdown]
# ## 1. Variables por estación

# %%
v = spark.table("silver.viajes").where("en_ventana")
ez = spark.table("silver.estaciones_zonas").select("estacion_id", "zona_id")
h = F.col("hora")
mes = F.month("fecha")

salidas = (
    v.where("estacion_origen_id IS NOT NULL")
    .join(ez.withColumnRenamed("estacion_id", "estacion_destino_id").withColumnRenamed("zona_id", "zona_destino"), "estacion_destino_id", "left")
    .join(ez.withColumnRenamed("estacion_id", "estacion_origen_id").withColumnRenamed("zona_id", "zona_origen"), "estacion_origen_id", "left")
    .groupBy(F.col("estacion_origen_id").alias("estacion_id"))
    .agg(
        F.count("*").alias("salidas"),
        F.avg(h.between(6, 9).cast("double")).alias("pct_manana"),
        F.avg(h.between(10, 15).cast("double")).alias("pct_mediodia"),
        F.avg(h.between(16, 19).cast("double")).alias("pct_tarde"),
        F.avg(((h >= 20) | (h <= 5)).cast("double")).alias("pct_noche"),
        F.avg((F.col("tipo_dia") != "Laborable").cast("double")).alias("pct_fin_de_semana"),
        (F.sum(mes.isin(6, 7, 8).cast("double")) / 92).alias("salidas_dia_verano"),
        (F.sum(mes.isin(12, 1, 2).cast("double")) / 90).alias("salidas_dia_invierno"),
        F.avg((F.col("tipo_usuario") == "member").cast("double")).alias("pct_miembro"),
        F.avg((F.col("tipo_bici") == "electric_bike").cast("double")).alias("pct_electrica"),
        F.percentile_approx("duracion_min", 0.5).alias("duracion_mediana"),
        F.percentile_approx("distancia_km", 0.5).alias("distancia_mediana"),
        F.avg(F.col("es_ida_vuelta").cast("double")).alias("pct_ida_vuelta"),
        F.sum(h.between(6, 9).cast("double")).alias("salidas_am"),
        (F.sum((F.col("zona_destino") == F.col("zona_origen")).cast("double"))
         / F.sum(F.col("zona_destino").isNotNull().cast("double"))).alias("pct_misma_zona"),
    )
)
llegadas = (
    v.where("estacion_destino_id IS NOT NULL")
    .groupBy(F.col("estacion_destino_id").alias("estacion_id"))
    .agg(F.count("*").alias("llegadas"), F.sum(F.hour("fin_ts").between(6, 9).cast("double")).alias("llegadas_am"))
)
est = (spark.table("silver.estaciones").where("es_activa").select("estacion_id", "nombre", "lat", "lng", "n_viajes")
       .join(salidas, "estacion_id", "left").join(llegadas, "estacion_id", "left")
       .join(spark.table("silver.estaciones_zonas").select("estacion_id", "zona_id", "zona_nombre", "tipo_zona"), "estacion_id", "left")
       .toPandas().fillna({"salidas": 0, "llegadas": 0, "salidas_am": 0, "llegadas_am": 0})
       .sort_values("estacion_id").reset_index(drop=True))

P = proyectar_km(est["lat"], est["lng"])
vecinos = NearestNeighbors(radius=1.0).fit(P).radius_neighbors(P, return_distance=False)
est["estacionalidad"] = np.log((est.salidas_dia_verano + 1) / (est.salidas_dia_invierno + 1))
est["log_duracion_mediana"] = np.log(est.duracion_mediana)
est["log_viajes_dia"] = np.log(est.n_viajes / 365)
est["balance_neto"] = (est.llegadas - est.salidas) / (est.llegadas + est.salidas)
est["balance_am"] = (est.llegadas_am - est.salidas_am) / (est.llegadas_am + est.salidas_am + 1)
est["log_km_loop"] = np.log1p(np.hypot(P[:, 0], P[:, 1]))
est["estaciones_1km"] = [len(x) - 1 for x in vecinos]

GRUPOS = {
    "G1 Temporal": ["pct_manana", "pct_mediodia", "pct_tarde", "pct_noche", "pct_fin_de_semana", "estacionalidad"],
    "G2 Usuarios": ["pct_miembro", "pct_electrica", "log_duracion_mediana", "distancia_mediana", "pct_ida_vuelta"],
    "G3 Espacio y flujos": ["log_viajes_dia", "balance_neto", "balance_am", "log_km_loop", "estaciones_1km", "pct_misma_zona"],
}
VARS = [c for g in GRUPOS.values() for c in g]
grupo_de = {c: g for g, cs in GRUPOS.items() for c in cs}
X = est[VARS].astype(float)
X = X.fillna(X.median())
print(f"{len(X)} estaciones × {len(VARS)} variables en {len(GRUPOS)} grupos")
X.describe().T.round(3)

# %% [markdown]
# ## 2. Peso de cada grupo
# Primer autovalor del ACP **separado** de cada grupo (sobre variables estandarizadas). El
# peso AFM de cada variable es 1/λ₁ de su grupo.

# %%
Zs = (X - X.mean()) / X.std(ddof=0)
lam1 = {}
for g, cols in GRUPOS.items():
    ev = np.sort(np.linalg.eigvalsh(np.corrcoef(Zs[cols].T)))[::-1]
    lam1[g] = ev
pesos = pd.DataFrame({
    "variables": {g: len(c) for g, c in GRUPOS.items()},
    "λ1 del grupo": {g: lam1[g][0] for g in GRUPOS},
    "λ1 / λ2": {g: lam1[g][0] / lam1[g][1] for g in GRUPOS},
    "peso AFM (1/λ1)": {g: 1 / lam1[g][0] for g in GRUPOS},
    "inercia del grupo sin ponderar": {g: float(len(c)) for g, c in GRUPOS.items()},
    "inercia del grupo en el AFM": {g: len(c) / lam1[g][0] for g, c in GRUPOS.items()},
})
pesos.round(3)

# %% [markdown]
# **Lectura.** Sin ponderar, cada grupo aporta inercia igual a su número de variables.
# Además, un grupo con λ₁ alto (variables muy correlacionadas) concentra esa inercia en una
# sola dirección y arrastra el primer eje global. Con los pesos AFM, la **inercia máxima de cada
# grupo en una dirección es 1** para los tres. La última columna muestra cuánta inercia total
# conserva cada grupo después del ajuste.

# %% [markdown]
# ## 3. AFM: ejes globales y aporte de cada grupo

# %%
afm = prince.MFA(n_components=6, random_state=config.SEED).fit(X, groups=GRUPOS)
ejes = pd.DataFrame({"autovalor": afm.eigenvalues_, "% inercia": afm.percentage_of_variance_})
ejes["% acumulado"] = ejes["% inercia"].cumsum()
ejes.index = [f"F{i+1}" for i in range(len(ejes))]

fig, ax = plt.subplots(figsize=(8, 3))
ax.bar(ejes.index, ejes["autovalor"])
ax.set_title("Autovalores del AFM (el máximo posible es 3 = n.º de grupos)")
guardar(fig, "06_afm_autovalores")
plt.show()
N_EJES = 3
ejes.round(3)

# %% [markdown]
# Se retienen **3 ejes** (49 % de la inercia). F2 y F3 tienen autovalores casi iguales
# (1,22 y 1,18) y quedan claramente por encima de F4 (0,91), donde la caída se aplana. Separar F2
# de F3 sería arbitrario, así que entran los dos. F1 = 1,81 sobre un máximo posible de 3 (el
# número de grupos): es una dirección **compartida** por los tres grupos, aunque no idéntica en
# todos.

# %%
contrib_grupos = afm.group_contributions_.iloc[:, :N_EJES].mul(100)
contrib_grupos.columns = [f"F{i+1}" for i in range(N_EJES)]
contrib_grupos.round(1)

# %% [markdown]
# **Lectura de los ejes** (aportes de grupo arriba y correlaciones abajo):
# * **F1 · centro denso de *commute* ↔ periferia recreativa.** Los tres grupos aportan
#   parecido (30 / 33 / 37 %): es la dimensión común. A un lado, muchas estaciones a 1 km,
#   muchos viajes por día, miembros y tarde laborable. Al otro, lejos del Loop, fin de semana,
#   ida y vuelta y viajes largos.
# * **F2 · estacionalidad y tarde/noche ↔ mañana.** Lo arma sobre todo el grupo temporal (61 %):
#   estaciones de verano y de tarde-noche frente a estaciones de uso matinal y estable todo el año.
# * **F3 · destino de la mañana y mediodía ↔ origen de la mañana.** También temporal (57 %), con
#   el balance de la mañana del grupo espacial: separa estaciones que *reciben* viajes a la
#   mañana (oficinas, campus) de las que los *emiten* (residenciales).

# %%
coords = afm.row_coordinates(X)
corr = pd.DataFrame({f"F{k+1}": [np.corrcoef(X[c], coords[k])[0, 1] for c in VARS] for k in range(N_EJES)}, index=VARS)
corr.insert(0, "grupo", [grupo_de[c] for c in VARS])
corr.round(2)

# %%
fig, axes = plt.subplots(1, 2, figsize=(14, 6.5))
colores = {g: f"C{i}" for i, g in enumerate(GRUPOS)}
for ax, (a, b) in zip(axes, [(0, 1), (0, 2)]):
    ax.add_patch(plt.Circle((0, 0), 1, fill=False, color="grey", lw=0.6))
    for c in VARS:
        x, y = corr.loc[c, f"F{a+1}"], corr.loc[c, f"F{b+1}"]
        ax.arrow(0, 0, x, y, color=colores[grupo_de[c]], head_width=0.02, length_includes_head=True, alpha=0.8)
        ax.text(x * 1.06, y * 1.06, c, fontsize=7, color=colores[grupo_de[c]])
    ax.set_xlim(-1.15, 1.15)
    ax.set_ylim(-1.15, 1.15)
    ax.set_aspect("equal")
    ax.axhline(0, c="grey", lw=0.4)
    ax.axvline(0, c="grey", lw=0.4)
    ax.set_xlabel(f"F{a+1} ({ejes['% inercia'].iloc[a]:.0f} %)")
    ax.set_ylabel(f"F{b+1} ({ejes['% inercia'].iloc[b]:.0f} %)")
    ax.legend(handles=[plt.Line2D([], [], color=c, label=g) for g, c in colores.items()], fontsize=8, loc="lower left")
fig.suptitle("Círculos de correlación del AFM (color = grupo)")
guardar(fig, "06_afm_circulos")
plt.show()

# %% [markdown]
# ## 4. Relación entre grupos: coeficientes Lg y RV
#
# * **Lg(j, k)** mide cuánta estructura comparten los grupos j y k (Lg(j, j) es la
#   "dimensionalidad" del grupo: 1 si es unidimensional).
# * **RV(j, k)** ∈ [0, 1] es su versión normalizada, como una correlación entre las
#   **configuraciones de estaciones** que induce cada grupo. RV alto significa que dos grupos
#   ordenan las estaciones de forma parecida.
#
# Con los bloques ponderados W_j = Z_j Z_jᵀ / λ₁ⱼ: Lg(j, k) = tr(W_j W_k) / n² y
# RV(j, k) = Lg(j, k) / √(Lg(j, j)·Lg(k, k)).

# %%
n = len(Zs)
bloques = {g: Zs[c].to_numpy() / np.sqrt(lam1[g][0]) for g, c in GRUPOS.items()}
nombres = list(GRUPOS)
Lg = pd.DataFrame(index=nombres, columns=nombres, dtype=float)
for a in nombres:
    for b in nombres:
        Lg.loc[a, b] = np.linalg.norm(bloques[a].T @ bloques[b], "fro") ** 2 / n ** 2
RV = Lg / np.sqrt(np.outer(np.diag(Lg), np.diag(Lg)))
display(Lg.round(3).rename_axis("Lg"))
RV.round(3).rename_axis("RV")

# %% [markdown]
# **Lectura de Lg y RV.**
# * **Los tres RV son bajos (0,16–0,27).** Cada grupo ordena las estaciones de forma bastante
#   distinta, y cada mirada aporta información que las otras no tienen. Ese es el argumento de
#   fondo para un AFM: unir los grupos en un solo análisis sin equilibrarlos haría que uno
#   absorbiera a los demás.
# * **El par más relacionado es temporal–espacio (RV 0,27).** En parte, el horario de una
#   estación se explica por dónde está: las del centro denso concentran la tarde de los días
#   laborables (*commute*) y las alejadas, el fin de semana y el mediodía.
# * **Usuarios es el grupo menos redundante (RV 0,16 con temporal y 0,19 con espacio).** La
#   mezcla miembro/casual y clásica/eléctrica **no** se deduce de la ubicación ni del horario.
#   Hay estaciones céntricas muy casuales (Navy Pier) y periféricas muy de miembros. Por eso
#   las acciones comerciales necesitan su propio dato y no pueden derivarse del mapa.
# * **Diagonal de Lg (dimensionalidad):** G1 tiene 2,67 (multidimensional: mañana, tarde,
#   noche y estacionalidad varían de forma bastante independiente), mientras que G2 (1,76) y
#   G3 (1,64) están más dominados por una dirección principal.

# %% [markdown]
# ## 5. Puntos parciales: cómo "ve" cada grupo a una estación
# El punto global de una estación es el baricentro de sus tres puntos parciales (uno por
# grupo). Si están lejos entre sí, los grupos **discrepan** sobre esa estación. Se muestran
# las 6 estaciones con más viajes.

# %%
parciales = afm.partial_row_coordinates(X)
top = est.nlargest(6, "n_viajes").index
fig, ax = plt.subplots(figsize=(10, 7))
ax.scatter(coords[0], coords[1], s=4, c="lightgrey")
for i in top:
    gx, gy = coords.loc[i, 0], coords.loc[i, 1]
    ax.scatter(gx, gy, c="k", s=30, zorder=3)
    ax.annotate(est.loc[i, "nombre"], (gx, gy), fontsize=8, xytext=(4, 4), textcoords="offset points")
    for g in GRUPOS:
        px, py = parciales.loc[i, (g, 0)], parciales.loc[i, (g, 1)]
        ax.plot([gx, px], [gy, py], c=colores[g], lw=1)
        ax.scatter(px, py, c=colores[g], s=14)
ax.legend(handles=[plt.Line2D([], [], color=c, marker="o", label=g) for g, c in colores.items()], fontsize=8)
ax.set_xlabel("F1")
ax.set_ylabel("F2")
ax.set_title("Puntos parciales de las 6 estaciones con más viajes")
guardar(fig, "06_afm_parciales")
plt.show()

discrepancia = pd.Series({
    i: np.mean([np.hypot(parciales.loc[i, (g, 0)] - coords.loc[i, 0], parciales.loc[i, (g, 1)] - coords.loc[i, 1]) for g in GRUPOS])
    for i in est.index})
est["discrepancia_grupos"] = discrepancia
est.nlargest(8, "discrepancia_grupos")[["nombre", "zona_nombre", "n_viajes", "discrepancia_grupos", "pct_miembro", "pct_fin_de_semana", "log_km_loop"]].round(2)

# %% [markdown]
# ## 6. AFM frente a un ACP sin ponderar y frente al ACM
# Se corre un ACP con las 17 variables juntas y se compara cuánto aporta cada grupo a los
# primeros ejes.

# %%
acp = prince.PCA(n_components=3, random_state=config.SEED).fit(X)
aporte_acp = acp.column_contributions_.iloc[:, :3].groupby(pd.Series(grupo_de)).sum().mul(100)
aporte_acp.columns = ["F1", "F2", "F3"]
comparacion = pd.concat({"ACP sin ponderar": aporte_acp, "AFM": contrib_grupos}, axis=1).round(1)
comparacion

# %% [markdown]
# **Qué aporta el AFM**
#
# 1. **Equilibrio entre grupos.** En el ACP sin ponderar, el aporte de cada grupo a F1 depende
#    de cuántas variables tiene y de cuán correlacionadas están. En el AFM, los aportes reflejan
#    estructura y no tamaño.
# 2. **Relación entre temas (RV).** El AFM dice qué miradas son redundantes y cuáles aportan
#    información propia. El ACP no lo dice, y el ACM tampoco: este trabaja con una sola tabla de
#    categorías.
# 3. **Puntos parciales.** Permiten ver estaciones en las que los grupos discrepan. Por ejemplo,
#    una estación céntrica (G3) con uso de fin de semana y casual (G1, G2) es un punto turístico,
#    no una estación laboral, aunque esté en el Loop.
# 4. **Variables cuantitativas sin discretizar.** El ACM obliga a cortar en categorías
#    (perdiendo información y agregando decisiones arbitrarias de corte). El AFM usa los
#    porcentajes y balances tal cual, y además admitiría mezclar grupos categóricos y
#    numéricos.
# 5. **Unidad de análisis.** El ACM del cuaderno 05 describe *viajes*; este AFM describe
#    *estaciones*, que es donde la operación toma decisiones (rebalanceo, docks, ubicación).

# %% [markdown]
# ## 7. Tipología de estaciones (clasificación sobre los ejes del AFM)
# Clasificación jerárquica de Ward sobre las coordenadas F1–F3. El número de tipos se elige
# con el salto de inercia del dendrograma.

# %%
F3 = coords.iloc[:, :N_EJES].to_numpy()
Lk = linkage(F3, method="ward")
saltos = pd.Series(Lk[::-1, 2][:9], index=range(2, 11)).diff(-1)
fig, axes = plt.subplots(1, 2, figsize=(14, 4))
dendrogram(Lk, truncate_mode="lastp", p=20, ax=axes[0], no_labels=True)
axes[0].set_title("Dendrograma (Ward) sobre F1–F3")
axes[1].plot(range(2, 11), Lk[::-1, 2][:9], marker="o")
axes[1].set_xlabel("número de tipos")
axes[1].set_ylabel("altura de fusión")
axes[1].set_title("Altura de la última fusión que se deshace")
guardar(fig, "06_afm_dendrograma")
plt.show()
alturas = pd.DataFrame({"tipos": range(2, 11), "altura": Lk[::-1, 2][:9]})
alturas["caída al agregar un tipo"] = -alturas["altura"].diff()
alturas.round(2)

# %%
N_TIPOS = 5
est["tipo"] = fcluster(Lk, N_TIPOS, criterion="maxclust")
z = Zs.groupby(est["tipo"]).mean()
perfil_tipos = z.T
perfil_tipos.insert(0, "grupo", [grupo_de[c] for c in VARS])
perfil_tipos.round(2)

# %% [markdown]
# ### Nombre de cada tipo
# Se nombra según sus rasgos más marcados (z-scores medios de la tabla anterior). Las reglas
# se evalúan en orden y la primera que se cumple da el nombre; así se reproducen solas en
# cada corrida.

# %%
def nombrar_tipo(r):
    if r["log_km_loop"] > 0.8 and r["log_viajes_dia"] < -0.5:
        return "Periférica de baja intensidad"
    if r["pct_fin_de_semana"] > 0.6 and r["pct_miembro"] < -0.4:
        return "Recreativa / turística"
    if r["balance_am"] > 0.5 and r["log_km_loop"] < -0.5:
        return "Centro laboral (atrae viajes a la mañana)"
    if r["balance_am"] < -0.3 or (r["pct_manana"] > 0.4 and r["log_km_loop"] > 0):
        return "Residencial (emite viajes a la mañana)"
    if r["log_viajes_dia"] > 0.5:
        return "Urbana de alta rotación"
    return "Urbana mixta"

nombres_tipo = z.apply(nombrar_tipo, axis=1)
dup = nombres_tipo.duplicated(keep=False)
nombres_tipo[dup] = nombres_tipo[dup] + " " + nombres_tipo[dup].groupby(nombres_tipo[dup]).cumcount().add(1).astype(str)
est["tipologia"] = est["tipo"].map(nombres_tipo)

validacion = est.groupby("tipologia").agg(
    estaciones=("estacion_id", "size"),
    pct_viajes=("n_viajes", lambda s: 100 * s.sum() / est.n_viajes.sum()),
    viajes_dia_mediana=("n_viajes", lambda s: (s / 365).median()),
    pct_miembro=("pct_miembro", "mean"), pct_fin_de_semana=("pct_fin_de_semana", "mean"),
    pct_manana=("pct_manana", "mean"), balance_am=("balance_am", "mean"),
    km_loop=("log_km_loop", lambda s: np.expm1(s).median()),
    ejemplo=("nombre", lambda s: " · ".join(s.iloc[:2])),
)
validacion.round(2)

# %% [markdown]
# **Lectura y validación con los datos originales** (tabla de arriba, en unidades reales):
# * **Centro laboral:** pocas estaciones con muchos viajes por día, el balance de la mañana más
#   positivo (reciben gente a la mañana) y la mayor proporción de miembros. Es donde se juega el
#   rebalanceo de hora pico.
# * **Recreativa / turística:** pocas estaciones pero mucho volumen, la menor proporción de
#   miembros y casi la mitad de los viajes en fin de semana (lakefront, museos, Navy Pier). Es el
#   blanco del pase de fin de semana.
# * **Residencial:** la mayor proporción de salidas a la mañana y balance de la mañana negativo
#   (se vacían a la mañana y se llenan a la tarde).
# * **Periférica de baja intensidad:** muchas estaciones, una mediana cercana a 2 viajes por día
#   y a más de 10 km del Loop. Coincide con la periferia del cuaderno 03: dos métodos distintos
#   (densidad espacial y AFM de comportamiento) señalan las mismas estaciones.
# * **Urbana mixta:** el resto del tejido urbano, sin un rasgo dominante.

# %%
fig, axes = plt.subplots(1, 2, figsize=(15, 7))
for t, g in est.groupby("tipologia"):
    axes[0].scatter(coords.loc[g.index, 0], coords.loc[g.index, 1], s=8, label=t)
    Pg = P[g.index]
    axes[1].scatter(Pg[:, 0], Pg[:, 1], s=8, label=t)
axes[0].set_xlabel("F1")
axes[0].set_ylabel("F2")
axes[0].set_title("Tipologías en el plano F1-F2 del AFM")
axes[1].set_aspect("equal")
axes[1].set_title("Tipologías en el mapa (km desde el Loop)")
axes[1].legend(fontsize=8, loc="lower left")
guardar(fig, "06_afm_tipologias")
plt.show()

# %%
salida = est[["estacion_id", "tipologia", "discrepancia_grupos"]].copy()
for k in range(N_EJES):
    salida[f"afm_f{k+1}"] = coords[k].to_numpy()
escribir_delta(spark.createDataFrame(salida), "silver", "estaciones_tipologia", n_archivos=1)
pd.concat({"RV": RV, "Lg": Lg}).to_csv(config.REPORTS / "06_afm_rv_lg.csv")
contrib_grupos.to_csv(config.REPORTS / "06_afm_contribucion_grupos.csv")
validacion.to_csv(config.REPORTS / "06_afm_tipologias.csv")
print("silver.estaciones_tipologia:", spark.table("silver.estaciones_tipologia").count(), "estaciones")
