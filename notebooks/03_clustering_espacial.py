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
# # 03 · Zonas de la ciudad: DBSCAN y OPTICS frente a K-Means
#
# **Hito 1 – Segmentación.** Pregunta: *¿qué zonas de la ciudad tienen comportamientos
# distintos?* Primero hay que definir las zonas. Se agrupan las **957 estaciones activas**
# (≥ 365 movimientos en el año) según su ubicación.
#
# Qué se hace en este cuaderno:
#
# 1. Elegir `minPts` y `eps` con el **gráfico de k-distancia**, no con valores por defecto.
# 2. Mostrar que un único `eps` de DBSCAN no sirve: la red tiene densidades muy distintas.
# 3. Usar el **gráfico de alcanzabilidad de OPTICS** para separar núcleos de distinta densidad.
# 4. Comparar con **K-Means** y explicar por qué falla con zonas irregulares.
# 5. Medir la **sensibilidad** a los parámetros.
# 6. Leer el **ruido como información** (estaciones de borde, periferia y aisladas).
#
# Las coordenadas se proyectan a km alrededor del Loop (equirectangular, error < 0,1 % en el
# área de servicio), así `eps` se expresa en km y K-Means usa la misma métrica.

# %%
import numpy as np
import pandas as pd
import matplotlib.pyplot as plt
from pyspark.sql import functions as F
from sklearn.cluster import DBSCAN, OPTICS, KMeans
from sklearn.metrics import adjusted_rand_score, silhouette_score
from sklearn.neighbors import NearestNeighbors

from bikeshare import config
from bikeshare.barrios import barrio_mas_cercano
from bikeshare.geo import proyectar_km
from bikeshare.spark import get_spark, escribir_delta, info_entorno
from bikeshare import zonas as zn

np.random.seed(config.SEED)
config.FIGURAS.mkdir(parents=True, exist_ok=True)
plt.rcParams.update({"figure.dpi": 110, "axes.spines.top": False, "axes.spines.right": False})

def guardar(fig, nombre):
    fig.savefig(config.FIGURAS / f"{nombre}.png", bbox_inches="tight", dpi=130)

spark = get_spark("03_clustering_espacial")
pd.DataFrame([info_entorno()]).T.rename(columns={0: "versión"})

# %%
todas = spark.table("silver.estaciones").toPandas()
comportamiento = (
    spark.table("silver.viajes")
    .where("en_ventana AND estacion_origen_id IS NOT NULL")
    .groupBy(F.col("estacion_origen_id").alias("estacion_id"))
    .agg(
        F.avg((F.col("tipo_usuario") == "casual").cast("double")).alias("pct_casual"),
        F.avg((F.col("tipo_bici") == "electric_bike").cast("double")).alias("pct_electrica"),
        F.avg((F.col("tipo_dia") != "Laborable").cast("double")).alias("pct_fin_de_semana"),
        F.percentile_approx("duracion_min", 0.5).alias("duracion_mediana_min"),
    )
    .toPandas()
)
todas = todas.merge(comportamiento, on="estacion_id", how="left")
todas["viajes_dia"] = todas["n_viajes"] / 365

est = todas[todas["es_activa"]].sort_values("estacion_id").reset_index(drop=True)
X = proyectar_km(est["lat"], est["lng"])
est["x_km"], est["y_km"] = X[:, 0], X[:, 1]
est["dist_loop_km"] = np.hypot(X[:, 0], X[:, 1])
print(f"{len(est)} estaciones activas · extensión {np.ptp(X[:,0]):.0f} km (E-O) × {np.ptp(X[:,1]):.0f} km (N-S)")

def mapa(ax, etiquetas, titulo, ruido_color="#d0d0d0", s=9):
    etiquetas = np.asarray(etiquetas)
    r = etiquetas < 0
    ax.scatter(X[r, 0], X[r, 1], c=ruido_color, s=s * 0.6, lw=0)
    ax.scatter(X[~r, 0], X[~r, 1], c=etiquetas[~r] % 20, cmap="tab20", s=s, lw=0)
    ax.set_title(titulo, fontsize=10)
    ax.set_aspect("equal")
    ax.set_xlabel("km al este del Loop")
    ax.set_ylabel("km al norte del Loop")

# %% [markdown]
# ## 1. Elegir `minPts` y `eps` con el gráfico de k-distancia
#
# Para cada estación se mide la distancia a su `minPts`-ésimo vecino (contándose a sí misma,
# igual que `min_samples` en scikit-learn) y se ordenan de menor a mayor. El **codo** de la
# curva separa los puntos que viven en zonas densas de los que están aislados; ese valor es
# el `eps` candidato. El codo se detecta como el punto más alejado de la cuerda que une los
# extremos de la curva (método *kneedle*).
#
# **`minPts`.** La regla habitual es `minPts ≥ 2·dimensión = 4`. Se usa **6**: un núcleo debe
# tener al menos 5 estaciones vecinas, lo que en Chicago equivale a unas pocas manzanas con
# varias estaciones, no una esquina suelta. La sección 5 muestra que 5–8 dan resultados parecidos.

# %%
def k_distancia(X, k):
    return np.sort(NearestNeighbors(n_neighbors=k).fit(X).kneighbors(X)[0][:, -1])

def codo(curva):
    t = np.linspace(0, 1, len(curva))
    cuerda = curva[0] + (curva[-1] - curva[0]) * t
    return int(np.argmax(cuerda - curva))

MIN_PTS = 6
fig, ax = plt.subplots(figsize=(9, 4.5))
codos = []
for k in [4, 6, 8, 10, 15]:
    d = k_distancia(X, k)
    i = codo(d)
    ax.plot(d, lw=2 if k == MIN_PTS else 1, label=f"minPts = {k}")
    ax.scatter([i], [d[i]], s=30, zorder=3)
    codos.append({"minPts": k, "eps_codo_km": round(d[i], 3), "mediana_km": round(np.median(d), 3),
                  "pct_estaciones_bajo_codo": round(100 * (i + 1) / len(d), 1)})
codos = pd.DataFrame(codos)
EPS_RED = float(codos.loc[codos.minPts == MIN_PTS, "eps_codo_km"].iloc[0])
ax.axhline(EPS_RED, ls="--", c="k", lw=0.8)
ax.text(10, EPS_RED + 0.05, f"codo minPts=6 → eps = {EPS_RED:.2f} km", fontsize=9)
ax.set_ylim(0, 3.5)
ax.set_xlabel("estaciones ordenadas")
ax.set_ylabel("distancia al k-ésimo vecino (km)")
ax.set_title("Gráfico de k-distancia")
ax.legend()
guardar(fig, "03_k_distancia")
plt.show()
codos

# %% [markdown]
# **Lectura.** Con `minPts = 6` el codo está en ≈1,2 km. La curva no tiene un escalón: sube de
# forma continua desde ≈0,25 km (centro) hasta más de 2 km (extremos sur y oeste). Esa forma ya
# anticipa el problema: **la red no tiene una sola densidad**, sino un gradiente del centro a
# la periferia.

# %% [markdown]
# ## 2. DBSCAN con un único `eps`

# %%
pruebas = {}
for eps in [EPS_RED, 0.6, 0.45]:
    lab = DBSCAN(eps=eps, min_samples=MIN_PTS).fit_predict(X)
    pruebas[eps] = lab

fig, axes = plt.subplots(1, 3, figsize=(15, 7))
resumen = []
for ax, (eps, lab) in zip(axes, pruebas.items()):
    tam = pd.Series(lab[lab >= 0]).value_counts()
    resumen.append({"eps_km": round(eps, 2), "clusters": len(tam), "pct_ruido": round(100 * (lab < 0).mean(), 1),
                    "pct_en_cluster_mayor": round(100 * tam.iloc[0] / len(lab), 1)})
    mapa(ax, lab, f"DBSCAN eps={eps:.2f} km, minPts={MIN_PTS}\n{len(tam)} clusters · {100*(lab<0).mean():.0f}% ruido")
guardar(fig, "03_dbscan_un_eps")
plt.show()
pd.DataFrame(resumen)

# %% [markdown]
# **Lectura.**
# * Con el `eps` del codo (≈1,2 km) DBSCAN encuentra la **red conectada**: un componente
#   gigante que va de Rogers Park a Bronzeville, más satélites como Hyde Park y Evanston. El
#   ruido (≈4 %) son las estaciones **aisladas**. Sirve para medir cobertura, pero no da zonas.
# * Si se baja `eps` para separar barrios (0,45 km) aparecen 15 núcleos reconocibles, pero el
#   ruido llega al 55 %: la periferia, menos densa, desaparece. Con 0,6 km el ruido baja al 34 %
#   pero el centro y el norte ya se fusionan en un bloque con el 57 % de las estaciones.
#
# Ningún `eps` sirve a la vez para el centro denso y para la periferia rala. Ese es
# exactamente el caso para el que existe OPTICS.

# %% [markdown]
# ## 3. OPTICS: el gráfico de alcanzabilidad muestra las densidades
#
# OPTICS ordena las estaciones de modo que las cercanas queden contiguas y registra para cada
# una su **distancia de alcanzabilidad**. Al graficarla en ese orden, cada **valle** es una
# zona densa: cuanto más profundo, más densa. Un DBSCAN con un `eps` cualquiera equivale a
# cortar el gráfico con una línea horizontal a esa altura, y por eso falla aquí: los valles
# están a profundidades distintas.
#
# La extracción **ξ (xi)** detecta los valles por la pendiente relativa de sus bordes (un
# descenso de al menos ξ·100 %), sin fijar una altura. Devuelve una **jerarquía** de valles
# anidados. De ella se toman, de mayor a menor, los valles más grandes que no se solapen y que
# tengan entre `MIN_ZONA` y `MAX_ZONA` estaciones:
#
# * `MIN_ZONA = 12`: menos estaciones no forman una zona operable.
# * `MAX_ZONA = 120`: por encima, el valle junta barrios distintos (por ejemplo, Loop con Lincoln
#   Park). Es el tamaño que un equipo de rebalanceo puede atender como una unidad.
# * `ξ = 0,01`: la sección 5 muestra que 0,005–0,01 dan la misma estructura y que con ξ ≥ 0,02
#   se pierden zonas.

# %%
XI, MIN_ZONA, MAX_ZONA = 0.01, 12, 120
optics = OPTICS(min_samples=MIN_PTS, max_eps=np.inf, cluster_method="xi", xi=XI,
                min_cluster_size=MIN_ZONA).fit(X)

def cortar_jerarquia(modelo, s_min=MIN_ZONA, s_max=MAX_ZONA):
    etiquetas = -np.ones(len(modelo.ordering_), dtype=int)
    for a, b in sorted(modelo.cluster_hierarchy_, key=lambda ab: -(ab[1] - ab[0])):
        tam = b - a + 1
        if tam < s_min or tam > s_max:
            continue
        idx = modelo.ordering_[a:b + 1]
        if (etiquetas[idx] >= 0).any():
            continue
        etiquetas[idx] = etiquetas.max() + 1
    return etiquetas

nucleo_raw = cortar_jerarquia(optics)
# Renumera los núcleos por volumen de viajes (Z01 = el de más viajes)
orden = (est.assign(c=nucleo_raw)[nucleo_raw >= 0].groupby("c")["n_viajes"].sum()
         .sort_values(ascending=False).index)
remap = {c: i + 1 for i, c in enumerate(orden)}
est["nucleo"] = [remap.get(c, -1) for c in nucleo_raw]
n_nucleos = est["nucleo"].max()
print(f"{n_nucleos} núcleos · {100*(est.nucleo>0).mean():.0f}% de las estaciones y "
      f"{100*est.loc[est.nucleo>0,'n_viajes'].sum()/est.n_viajes.sum():.0f}% de los viajes")

# %% [markdown]
# ### Nombre de cada núcleo
# Se nombra por el barrio de referencia más cercano a su centroide ponderado por viajes
# (`bikeshare/barrios.py`). Es una etiqueta orientativa para la gerencia, no un límite oficial.

# %%
filas = []
for z in range(1, n_nucleos + 1):
    g = est[est.nucleo == z]
    w = g["n_viajes"]
    lat_c, lng_c = np.average(g["lat"], weights=w), np.average(g["lng"], weights=w)
    barrio, dist = barrio_mas_cercano(lat_c, lng_c)
    filas.append({"zona_id": f"Z{z:02d}", "nucleo": z, "barrio_referencia": barrio,
                  "dist_barrio_km": round(dist, 2), "lat": lat_c, "lng": lng_c,
                  "estaciones_nucleo": len(g), "viajes_nucleo": int(w.sum())})
zonas_nucleo = pd.DataFrame(filas)
dup = zonas_nucleo["barrio_referencia"].duplicated(keep=False)
zonas_nucleo.loc[dup, "barrio_referencia"] += zonas_nucleo.loc[dup].groupby("barrio_referencia").cumcount().map(lambda i: f" ({i+1})")
zonas_nucleo["zona_nombre"] = zonas_nucleo["barrio_referencia"]
zonas_nucleo[["zona_id", "zona_nombre", "dist_barrio_km", "estaciones_nucleo", "viajes_nucleo"]]

# %%
r = optics.reachability_[optics.ordering_].copy()
r[np.isinf(r)] = np.nan
col = est["nucleo"].to_numpy()[optics.ordering_]
fig, ax = plt.subplots(figsize=(15, 5))
colores = np.where(col > 0, col % 20, -1)
cmap = plt.get_cmap("tab20")
ax.bar(np.arange(len(r)), np.nan_to_num(r, nan=3.0), width=1.0,
       color=[cmap(c) if c >= 0 else "#cfcfcf" for c in colores])
ax.axhline(EPS_RED, c="k", ls="--", lw=1)
ax.text(5, EPS_RED + 0.04, f"corte DBSCAN eps={EPS_RED:.2f} km (red conectada)", fontsize=8)
ax.axhline(0.45, c="firebrick", ls=":", lw=1)
ax.text(5, 0.49, "corte DBSCAN eps=0,45 km (solo núcleos muy densos)", fontsize=8, color="firebrick")
for z, nombre in zip(zonas_nucleo["nucleo"], zonas_nucleo["zona_nombre"]):
    pos = np.where(col == z)[0]
    ax.text(pos.mean(), np.nanmax(r[pos]) + 0.08, f"Z{z:02d}\n{nombre}", ha="center", fontsize=7)
ax.set_ylim(0, 2.6)
ax.set_xlim(0, len(r))
ax.set_xlabel("estaciones en el orden de OPTICS")
ax.set_ylabel("distancia de alcanzabilidad (km)")
ax.set_title("Gráfico de alcanzabilidad de OPTICS (minPts = 6): cada valle coloreado es un núcleo; gris = fuera de núcleo")
guardar(fig, "03_alcanzabilidad_optics")
plt.show()

# %% [markdown]
# **Lectura del gráfico.**
# * Los valles del centro (Loop, River North, West Loop) tocan fondo en ≈0,2–0,3 km: las
#   estaciones están a una o dos cuadras. Los valles de Hyde Park, Evanston o Logan Square son
#   menos profundos (≈0,4–0,6 km) pero igual de nítidos: **son zonas, con otra densidad**.
# * La línea de 0,45 km (un DBSCAN "fino") corta solo los valles más profundos y deja fuera
#   núcleos reales; la de 1,2 km los une a todos en un solo bloque. La extracción ξ encuentra
#   los valles a la profundidad que tenga cada uno.
# * Las estaciones grises en los tramos altos del gráfico son las que separan valles (bordes)
#   y las de la periferia: el ruido de OPTICS. Se analizan en la sección 6.

# %% [markdown]
# ## 4. Zonas finales: núcleo, borde y periferia
#
# Para que el modelo de datos pueda filtrar por zona, **toda** estación necesita una. Se
# conserva lo que dice el ruido, en vez de forzar una asignación:
#
# | Tipo | Regla | Lectura |
# |---|---|---|
# | Núcleo | Estación dentro de un valle de OPTICS | Zona densa |
# | Borde | Fuera de un valle, pero a ≤ `EPS_RED` (≈1,2 km) de una estación núcleo | Área de influencia de esa zona |
# | Periferia | A más de `EPS_RED` de cualquier núcleo | Sector Norte / Oeste / Sur según el rumbo desde el Loop |
# | Aislada (marca) | Ruido de DBSCAN con `eps = EPS_RED` | Sin 5 vecinos a 1,2 km: problema de cobertura |
#
# El umbral de borde reutiliza el `eps` del codo: es la distancia a la que una estación deja de
# estar conectada por densidad con el resto de la red.

# %%
nucleos_df = est[est.nucleo > 0][["lat", "lng", "nucleo"]].assign(zona_id=lambda d: d["nucleo"].map(lambda z: f"Z{z:02d}"))
asig = zn.asignar(est["lat"].to_numpy(), est["lng"].to_numpy(), nucleos_df, EPS_RED)
est["zona_id"] = asig["zona_id"].to_numpy()
est["tipo_zona"] = np.where(est.nucleo > 0, "Núcleo", asig["tipo_zona"])
est["dist_nucleo_km"] = np.where(est.nucleo > 0, 0.0, asig["dist_nucleo_km"])
est.loc[est.nucleo > 0, "zona_id"] = est.loc[est.nucleo > 0, "nucleo"].map(lambda z: f"Z{z:02d}")
est["es_aislada"] = pruebas[EPS_RED] < 0
est["alcanzabilidad_km"] = np.where(np.isinf(optics.reachability_), np.nan, optics.reachability_)

catalogo_zonas = pd.concat([
    zonas_nucleo[["zona_id", "zona_nombre", "barrio_referencia"]].assign(tipo="Núcleo denso (OPTICS)"),
    pd.DataFrame({"zona_id": list(zn.SECTORES), "zona_nombre": list(zn.SECTORES.values()),
                  "barrio_referencia": None, "tipo": "Periferia (sector)"}),
], ignore_index=True)
est = est.merge(catalogo_zonas[["zona_id", "zona_nombre"]], on="zona_id", how="left")

fig, axes = plt.subplots(1, 2, figsize=(15, 8))
codes = est["zona_id"].astype("category").cat.codes.to_numpy()
mapa(axes[0], np.where(est.nucleo > 0, est.nucleo, -1), "Núcleos de OPTICS (gris = ruido de OPTICS)")
for _, z in zonas_nucleo.iterrows():
    p = proyectar_km(z.lat, z.lng)[0]
    axes[0].text(p[0] + 0.3, p[1], f"{z.zona_id} {z.zona_nombre}", fontsize=7)
mapa(axes[1], codes, "Zonas finales (núcleo + borde + periferia); ✕ = aislada")
ai = est.es_aislada.to_numpy()
axes[1].scatter(X[ai, 0], X[ai, 1], marker="x", c="k", s=18, lw=0.8)
guardar(fig, "03_zonas_finales")
plt.show()

# %% [markdown]
# ## 5. K-Means frente a OPTICS
# Se corre K-Means con el mismo número de grupos que núcleos (`k = n_nucleos`) y se comparan
# con criterios que importan para definir zonas:
#
# * **Mezcla de densidades**: dentro de cada grupo, cociente entre el percentil 90 y el 10 de
#   la distancia al 5.º vecino. Un valor alto indica que el grupo junta centro denso con periferia.
# * **Núcleos partidos**: núcleos de OPTICS cuyas estaciones quedan repartidas en dos o más
#   grupos de K-Means (al menos 20 % en el segundo grupo).
# * **Radio del grupo** (p95 de la distancia al centroide): cuánto se estira para absorber
#   estaciones lejanas.
# * **Silueta**, que se reporta pero se discute: premia grupos convexos y compactos, es decir,
#   el sesgo de K-Means.

# %%
km = KMeans(n_clusters=n_nucleos, n_init=20, random_state=config.SEED).fit(X)
est["kmeans"] = km.labels_
d_local = NearestNeighbors(n_neighbors=MIN_PTS).fit(X).kneighbors(X)[0][:, -1]

def metricas(etiquetas, nombre):
    etiquetas = np.asarray(etiquetas)
    m = etiquetas >= 0
    grupos = [g for g in np.unique(etiquetas[m])]
    mezcla = [np.percentile(d_local[etiquetas == g], 90) / np.percentile(d_local[etiquetas == g], 10) for g in grupos]
    radios = []
    for g in grupos:
        P = X[etiquetas == g]
        radios.append(np.percentile(np.linalg.norm(P - P.mean(0), axis=1), 95))
    return {
        "método": nombre, "grupos": len(grupos), "% estaciones asignadas": round(100 * m.mean(), 1),
        "mezcla de densidades (mediana p90/p10)": round(float(np.median(mezcla)), 2),
        "radio p95 máx. (km)": round(float(np.max(radios)), 2),
        "silueta (asignadas)": round(float(silhouette_score(X[m], etiquetas[m])), 3),
    }

partidos = 0
for z in range(1, n_nucleos + 1):
    reparto = est.loc[est.nucleo == z, "kmeans"].value_counts(normalize=True)
    partidos += int(len(reparto) > 1 and reparto.iloc[1] >= 0.2)

comparacion = pd.DataFrame([
    metricas(est["nucleo"].where(est.nucleo > 0, -1), "OPTICS (núcleos)"),
    metricas(km.labels_, f"K-Means (k={n_nucleos})"),
])
comparacion["núcleos de OPTICS partidos"] = ["—", f"{partidos} de {n_nucleos}"]
comparacion["ARI vs zonas finales"] = ["—", round(adjusted_rand_score(est["zona_id"], km.labels_), 3)]
comparacion

# %%
fig, axes = plt.subplots(1, 2, figsize=(15, 8))
mapa(axes[0], np.where(est.nucleo > 0, est.nucleo, -1), "OPTICS: núcleos de distinta densidad + ruido")
mapa(axes[1], km.labels_, f"K-Means k={n_nucleos}: celdas convexas, sin ruido")
c = km.cluster_centers_
axes[1].scatter(c[:, 0], c[:, 1], marker="*", c="k", s=90)
guardar(fig, "03_optics_vs_kmeans")
plt.show()

# %% [markdown]
# **Por qué K-Means falla con estas zonas.**
# 1. **Supone grupos convexos y de tamaño parecido.** Divide el plano en celdas de Voronoi
#    alrededor de sus centroides. Las zonas reales son irregulares (la franja del lakefront es
#    larga y angosta, los núcleos del oeste siguen los ejes comerciales), y K-Means las corta o
#    las une según la distancia al centroide, no según la continuidad de la red.
# 2. **No tiene noción de ruido.** Cada estación aislada del sur o del oeste se asigna a algún
#    grupo, que se estira para alcanzarla: el radio p95 máximo de K-Means (≈7,8 km) es más del
#    doble del de OPTICS (≈3,3 km).
# 3. **Mezcla densidades.** Para minimizar la inercia, K-Means gasta centroides en el centro
#    denso (muchos puntos) y deja grupos enormes en la periferia. Parte 4 de los 14 núcleos que
#    OPTICS identifica como uno solo, y el cociente de mezcla de densidades dentro de cada grupo
#    sube de ≈1,5 a ≈2,6.
# 4. La **silueta** mide compacidad convexa, que es el supuesto de K-Means; aun así es mayor en
#    los núcleos de OPTICS (≈0,48 frente a ≈0,41). La comparación es parcial, porque OPTICS solo
#    se evalúa sobre el 55 % de estaciones que asigna, así que la decisión se apoya en criterios
#    de dominio: contigüidad, densidad homogénea y ruido explícito.

# %% [markdown]
# ## 6. Sensibilidad a los parámetros

# %%
grid = []
for mp in [4, 5, 6, 8, 10, 12]:
    for eps in np.round(np.arange(0.3, 1.65, 0.1), 2):
        lab = DBSCAN(eps=eps, min_samples=mp).fit_predict(X)
        tam = pd.Series(lab[lab >= 0]).value_counts()
        grid.append({"minPts": mp, "eps": eps, "clusters": int((tam >= 5).sum()),
                     "pct_ruido": 100 * (lab < 0).mean(),
                     "pct_cluster_mayor": 100 * (tam.iloc[0] if len(tam) else 0) / len(lab)})
grid = pd.DataFrame(grid)
fig, axes = plt.subplots(1, 3, figsize=(17, 4))
for ax, (colname, titulo, cm) in zip(axes, [("clusters", "N.º de clusters (≥5 estaciones)", "viridis"),
                                            ("pct_ruido", "% de ruido", "magma_r"),
                                            ("pct_cluster_mayor", "% de estaciones en el cluster mayor", "cividis")]):
    piv = grid.pivot(index="minPts", columns="eps", values=colname)
    im = ax.imshow(piv, aspect="auto", cmap=cm, origin="lower")
    ax.set_xticks(range(len(piv.columns)), [f"{c:.1f}" for c in piv.columns], rotation=90, fontsize=7)
    ax.set_yticks(range(len(piv.index)), piv.index)
    ax.set_xlabel("eps (km)")
    ax.set_ylabel("minPts")
    ax.set_title(titulo, fontsize=10)
    for (i, j), v in np.ndenumerate(piv.to_numpy()):
        ax.text(j, i, f"{v:.0f}", ha="center", va="center", fontsize=6, color="w" if colname != "pct_cluster_mayor" else "k")
    plt.colorbar(im, ax=ax, fraction=0.03)
fig.suptitle("Sensibilidad de DBSCAN", y=1.02)
guardar(fig, "03_sensibilidad_dbscan")
plt.show()

# %% [markdown]
# **DBSCAN es muy sensible a `eps`.** Con `minPts = 6`, entre 0,45 y 0,6 km el sistema pasa de
# 15 núcleos con más de la mitad de ruido a un bloque que reúne más de la mitad de las
# estaciones. No hay una meseta estable: un cambio de 150 m reorganiza las zonas. `minPts`
# desplaza esa transición, pero no la elimina.

# %%
referencia = est["nucleo"].to_numpy()
sens = []
for mp in [5, 6, 8]:
    for xi in [0.005, 0.01, 0.02, 0.03, 0.05]:
        m = OPTICS(min_samples=mp, max_eps=np.inf, cluster_method="xi", xi=xi, min_cluster_size=MIN_ZONA).fit(X)
        for s_max in [80, 120, 200]:
            lab = cortar_jerarquia(m, MIN_ZONA, s_max)
            sens.append({
                "minPts": mp, "xi": xi, "MAX_ZONA": s_max, "núcleos": int(lab.max() + 1),
                "% estaciones en núcleo": round(100 * (lab >= 0).mean(), 1),
                "% viajes en núcleo": round(100 * est.loc[lab >= 0, "n_viajes"].sum() / est.n_viajes.sum(), 1),
                "ARI vs elegido": round(adjusted_rand_score(referencia, lab), 3),
            })
sens = pd.DataFrame(sens)
sens.pivot_table(index=["minPts", "xi"], columns="MAX_ZONA", values=["núcleos", "ARI vs elegido"])

# %% [markdown]
# **Lectura de la sensibilidad de OPTICS.**
# * Con `minPts = 6`, ξ = 0,005 y ξ = 0,01 dan prácticamente la misma partición (ARI 0,94–1,0).
#   La elección de ξ dentro de ese rango no es crítica.
# * Con `minPts` = 5 u 8 el número de núcleos se mantiene (13–16) y los grandes barrios siguen
#   apareciendo, pero se mueven las fronteras de los núcleos chicos (ARI ≈0,5–0,6). El ARI incluye
#   la clase "ruido", que reúne casi la mitad de las estaciones, así que cualquier cambio en ella
#   lo penaliza mucho.
# * Con ξ ≥ 0,02 solo sobreviven los valles de bordes muy empinados y se pierden núcleos
#   periféricos (quedan 10–11).
# * `MAX_ZONA` decide si el centro se separa en Loop y West Loop (80–120) o se junta en un solo
#   núcleo (200). Es un criterio de negocio (tamaño operable), no estadístico, y queda explícito.
#
# Comparado con DBSCAN, la estructura de OPTICS no depende de un umbral de distancia y cambia de
# forma gradual con los parámetros. Igual conviene recalcular las zonas una vez por temporada
# y versionarlas (ver `dim_estacion` en gold).

# %% [markdown]
# ## 7. El ruido como información

# %%
def resumen_grupo(g):
    return pd.Series({
        "estaciones": len(g),
        "% estaciones": 100 * len(g) / len(est),
        "% viajes": 100 * g["n_viajes"].sum() / est["n_viajes"].sum(),
        "viajes/día (mediana)": g["viajes_dia"].median(),
        "% casual": 100 * np.average(g["pct_casual"].fillna(0), weights=g["n_salidas"].clip(lower=1)),
        "% eléctrica": 100 * np.average(g["pct_electrica"].fillna(0), weights=g["n_salidas"].clip(lower=1)),
        "% Public Rack": 100 * g["es_public_rack"].mean(),
        "km al Loop (mediana)": g["dist_loop_km"].median(),
    })

ruido = pd.concat({
    "Núcleo": resumen_grupo(est[est.tipo_zona == "Núcleo"]),
    "Borde (ruido OPTICS cerca de un núcleo)": resumen_grupo(est[est.tipo_zona == "Borde"]),
    "Periferia (ruido OPTICS lejos de núcleos)": resumen_grupo(est[est.tipo_zona == "Periferia"]),
    "  de ellas: aisladas (ruido DBSCAN 1,2 km)": resumen_grupo(est[est.es_aislada]),
}, axis=1).T.round(1)
ruido

# %% [markdown]
# **Lectura del ruido.**
# * **Borde (25 % de las estaciones, 29 % de los viajes).** No son estaciones "malas": están
#   entre dos núcleos (por ejemplo, entre el Loop y Lincoln Park) y tienen casi tanta actividad
#   como un núcleo (mediana de 17 frente a 23 viajes por día). OPTICS las deja fuera porque están
#   en la pendiente entre valles. Se asignan a la zona más cercana con la marca `Borde`.
# * **Periferia (20 % de las estaciones, 8 % de los viajes).** Tienen una mediana de 3 viajes
#   por día y más uso casual (43 % frente a 32 % en los núcleos). Es la red de cobertura del sur
#   y del oeste: allí el negocio no se juega en volumen sino en acceso, y el usuario típico es
#   ocasional, no un *commuter* con membresía.
# * **Aisladas (41 estaciones, 0,3 % de los viajes).** No tienen 5 vecinas a 1,2 km, mueven una
#   mediana de 1,5 viajes por día y la mitad de su uso es casual. Para la gerencia son
#   candidatas a: (a) reubicarse junto a otras estaciones, (b) reemplazarse por puntos para
#   bicis eléctricas sin dock, o (c) sostenerse por objetivos de equidad. En cualquier caso,
#   **no deben medirse con la misma meta de productividad por estación que el centro**.
#
# K-Means habría escondido las tres lecturas: habría asignado cada estación a algún grupo sin
# marcar que no pertenece a ninguna zona densa.

# %% [markdown]
# ## 8. Zonas para el resto del pipeline → `silver.zonas` y `silver.estaciones_zonas`
# Las estaciones inactivas (< 365 movimientos) no participaron del clustering; reciben zona
# con la misma regla de distancia a los núcleos.

# %%
inactivas = todas[~todas["es_activa"]].copy()
asig_in = zn.asignar(inactivas["lat"].to_numpy(), inactivas["lng"].to_numpy(), nucleos_df, EPS_RED)
inactivas["zona_id"] = asig_in["zona_id"].to_numpy()
inactivas["tipo_zona"] = asig_in["tipo_zona"].to_numpy()
inactivas["dist_nucleo_km"] = asig_in["dist_nucleo_km"].to_numpy()
inactivas["es_aislada"] = False
inactivas["alcanzabilidad_km"] = np.nan
P = proyectar_km(inactivas["lat"], inactivas["lng"])
inactivas["x_km"], inactivas["y_km"] = P[:, 0], P[:, 1]
inactivas = inactivas.merge(catalogo_zonas[["zona_id", "zona_nombre"]], on="zona_id", how="left")

cols = ["estacion_id", "zona_id", "zona_nombre", "tipo_zona", "es_activa", "es_aislada",
        "dist_nucleo_km", "alcanzabilidad_km", "x_km", "y_km"]
estaciones_zonas = pd.concat([est[cols], inactivas[cols]], ignore_index=True)
estaciones_zonas["metodo"] = f"OPTICS-xi (minPts={MIN_PTS}, xi={XI}, zona {MIN_ZONA}-{MAX_ZONA}); borde/aislada eps={EPS_RED:.3f} km"
estaciones_zonas["tipo_zona"] = estaciones_zonas["tipo_zona"].where(estaciones_zonas["es_activa"], estaciones_zonas["tipo_zona"] + " (inactiva)")

# Centroides y macrozona de cada zona (para el ACM y el panel)
cent = (estaciones_zonas.merge(todas[["estacion_id", "lat", "lng", "n_viajes"]], on="estacion_id")
        .groupby("zona_id").apply(lambda g: pd.Series({
            "lat": np.average(g.lat, weights=g.n_viajes + 1), "lng": np.average(g.lng, weights=g.n_viajes + 1),
            "estaciones": len(g), "estaciones_activas": int(g.es_activa.sum()), "viajes": int(g.n_viajes.sum())}),
            include_groups=False)
        .reset_index())
Pc = proyectar_km(cent["lat"], cent["lng"])
cent["macrozona"] = zn.macrozona(Pc[:, 0], Pc[:, 1])
cent.loc[cent.zona_id.str.startswith("P"), "macrozona"] = cent["zona_id"].map({"PN": "Norte", "PO": "Oeste", "PS": "Sur"})
zonas_tabla = catalogo_zonas.merge(cent, on="zona_id", how="left")
zonas_tabla["pct_viajes"] = (100 * zonas_tabla["viajes"] / zonas_tabla["viajes"].sum()).round(2)

escribir_delta(spark.createDataFrame(estaciones_zonas), "silver", "estaciones_zonas", n_archivos=1)
escribir_delta(spark.createDataFrame(zonas_tabla), "silver", "zonas", n_archivos=1)

# Parámetros que gold necesita para asignar zona a los viajes sin estación
pd.Series({"EPS_RED_KM": EPS_RED, "MIN_PTS": MIN_PTS, "XI": XI, "MIN_ZONA": MIN_ZONA, "MAX_ZONA": MAX_ZONA}).to_json(
    config.REPORTS / "parametros_zonas.json")
zonas_tabla[["zona_id", "zona_nombre", "tipo", "macrozona", "estaciones", "estaciones_activas", "viajes", "pct_viajes"]]
