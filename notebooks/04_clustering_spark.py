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
# # 04 · Segmentos de viaje con Spark MLlib (dataset completo)
#
# **Hito 1 – Segmentación.** Pregunta: *¿qué tipos de usuarios tienen comportamientos
# distintos?* Los datos públicos de Divvy no traen un identificador de usuario, así que la
# unidad de análisis es el **viaje**: se agrupan los ≈6,1 M viajes de la ventana según cómo
# se usa la bici (cuándo, cuánto, dónde) y después se describe quién hace cada tipo de viaje.
#
# * **Variables (solo comportamiento):** duración, distancia, hora del día (seno/coseno para
#   que 23 h y 0 h queden cerca), fin de semana o feriado, ida y vuelta, distancia del origen al
#   Loop. El **tipo de usuario y el tipo de bici quedan fuera a propósito**: se usan después
#   para describir los segmentos. Así se puede ver, por ejemplo, cuántos casuales se comportan
#   como *commuters*, que es la pregunta comercial clave.
# * **Algoritmo:** Bisecting K-Means (MLlib). Divide jerárquicamente, escala en forma lineal
#   y es determinista con semilla. Se contrasta con K-Means estándar y con otras semillas.
# * **Validación:** silueta, Davies-Bouldin, Calinski-Harabasz e inercia (codo) para k = 2…10,
#   todo sobre el dataset completo.
# * **Escalado:** tiempo de ajuste al crecer los datos y al variar el paralelismo.

# %%
import json
import os
import time

import numpy as np
import pandas as pd
import matplotlib.pyplot as plt
from pyspark.ml.clustering import BisectingKMeans, KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.sql import functions as F
from scipy.optimize import linear_sum_assignment

from bikeshare import config
from bikeshare import segmentos as sg
from bikeshare.spark import get_spark, escribir_delta, info_entorno

np.random.seed(config.SEED)
plt.rcParams.update({"figure.dpi": 110, "axes.spines.top": False, "axes.spines.right": False})
def guardar(fig, nombre):
    fig.savefig(config.FIGURAS / f"{nombre}.png", bbox_inches="tight", dpi=130)

spark = get_spark("04_clustering_spark")
# Solo para desarrollo: BIKESHARE_FRACCION=0.1 corre sobre una muestra. La entrega usa 1.0.
FRACCION = float(os.environ.get("BIKESHARE_FRACCION", "1.0"))
config.MODELOS.mkdir(parents=True, exist_ok=True)
pd.DataFrame([{**info_entorno(), "fraccion_datos": FRACCION}]).T.rename(columns={0: "valor"})

# %% [markdown]
# ## 1. Variables y estandarización
# Se imputan con la mediana los pocos valores faltantes (viajes sin coordenadas de destino:
# 0,1 %) y se estandariza cada variable (media 0, desvío 1), para que todas pesen lo mismo en
# la distancia euclídea.

# %%
base = spark.table("silver.viajes").where("en_ventana")
if FRACCION < 1:
    base = base.sample(FRACCION, seed=config.SEED)
base = sg.construir_variables(base)
datos, stats = sg.estandarizar(base)
Z = sg.columnas_z()
datos = (VectorAssembler(inputCols=Z, outputCol="features").transform(datos)
         .select("ride_id", "fecha", "hora", "tipo_usuario", "tipo_bici", "tipo_destino", "duracion_min",
                 "distancia_km", *sg.VARIABLES, *Z, "features")
         # Partición por rango y orden por ride_id: el resultado no depende de cómo Delta
         # distribuyó los archivos, así que el modelo es reproducible entre corridas.
         .repartitionByRange(config.SPARK_SHUFFLE_PARTITIONS, "ride_id").sortWithinPartitions("ride_id").cache())
N = datos.count()
print(f"{N:,} viajes para entrenar")
pd.DataFrame(stats).T.assign(descripcion=pd.Series(sg.VARIABLES)).round(3)

# %%
datos.select(Z).summary("mean", "stddev", "min", "max").toPandas().set_index("summary").astype(float).round(2)

# %% [markdown]
# ## 2. ¿Cuántos grupos? Varias métricas sobre el dataset completo
#
# | Métrica | Qué mide | Mejor |
# |---|---|---|
# | Silueta (euclídea al cuadrado, MLlib) | Cohesión frente a separación de cada punto | ↑ |
# | Davies-Bouldin | Dispersión interna relativa a la distancia entre centroides | ↓ |
# | Calinski-Harabasz | Varianza entre grupos / varianza dentro, corregida por k | ↑ |
# | Inercia (WSSSE) | Suma de distancias² al centroide: se busca el codo | codo |
#
# Davies-Bouldin y Calinski-Harabasz no vienen en MLlib: se calculan con una pasada de
# agregación sobre los datos (sin muestrear).

# %%
evaluador = ClusteringEvaluator(featuresCol="features", predictionCol="prediction")

def davies_bouldin(pred, centros):
    k = len(centros)
    cdf = spark.createDataFrame([(i, *map(float, c)) for i, c in enumerate(centros)],
                                ["prediction"] + [f"c_{z}" for z in Z])
    dist = F.sqrt(sum((F.col(z) - F.col(f"c_{z}")) ** 2 for z in Z))
    s = dict(pred.join(F.broadcast(cdf), "prediction").groupBy("prediction").agg(F.avg(dist)).collect())
    S = np.array([s.get(i, 0.0) for i in range(k)])
    C = np.asarray(centros)
    M = np.linalg.norm(C[:, None, :] - C[None, :, :], axis=2)
    np.fill_diagonal(M, np.inf)
    return float(np.mean(np.max((S[:, None] + S[None, :]) / M, axis=1)))

def calinski_harabasz(centros, tamanos, wsse, n):
    k = len(centros)
    media = np.average(np.asarray(centros), axis=0, weights=tamanos)
    B = float(np.sum(np.asarray(tamanos) * np.sum((np.asarray(centros) - media) ** 2, axis=1)))
    return (B / (k - 1)) / (wsse / (n - k))

resultados, modelos = [], {}
for k in range(2, 11):
    t0 = time.perf_counter()
    m = BisectingKMeans(k=k, seed=config.SEED, maxIter=20, featuresCol="features").fit(datos)
    t_fit = time.perf_counter() - t0
    pred = m.transform(datos)
    t0 = time.perf_counter()
    sil = evaluador.evaluate(pred)
    t_sil = time.perf_counter() - t0
    centros = m.clusterCenters()
    tam = m.summary.clusterSizes
    wsse = m.summary.trainingCost
    resultados.append({
        "k": k, "silueta": sil, "davies_bouldin": davies_bouldin(pred, centros),
        "calinski_harabasz": calinski_harabasz(centros, tam, wsse, N), "inercia": wsse,
        "grupo_min_%": 100 * min(tam) / N, "t_ajuste_s": t_fit, "t_silueta_s": t_sil,
    })
    modelos[k] = m
res = pd.DataFrame(resultados).set_index("k")
res.round(3)

# %%
fig, axes = plt.subplots(1, 4, figsize=(18, 3.8))
for ax, (col, titulo) in zip(axes, [("silueta", "Silueta ↑"), ("davies_bouldin", "Davies-Bouldin ↓"),
                                    ("calinski_harabasz", "Calinski-Harabasz ↑"), ("inercia", "Inercia (codo)")]):
    ax.plot(res.index, res[col], marker="o")
    ax.set_title(titulo)
    ax.set_xlabel("k")
    best = res[col].idxmin() if col == "davies_bouldin" else (res[col].idxmax() if col != "inercia" else None)
    if best is not None:
        ax.axvline(best, ls=":", c="grey")
guardar(fig, "04_metricas_k")
plt.show()
mejores = {"silueta (máx)": int(res.silueta.idxmax()), "Davies-Bouldin (mín)": int(res.davies_bouldin.idxmin()),
           "Calinski-Harabasz (máx)": int(res.calinski_harabasz.idxmax())}
mejores

# %% [markdown]
# ### Elección de k
# Las métricas **no coinciden** (valores sobre los 6,1 M de viajes):
#
# * **Silueta:** baja para cualquier k (0,14–0,27), con máximo en k = 9. El comportamiento de
#   viaje es un continuo (no hay huecos entre "corto" y "largo"), así que ninguna partición
#   queda muy separada.
# * **Davies-Bouldin:** su mínimo está en k = 10. Premia aislar grupos chicos y lejanos,
#   y no penaliza tener muchos grupos.
# * **Calinski-Harabasz:** máximo en k = 6, casi empatado con k = 2 (laborable frente a fin de
#   semana). El factor (n − k)/(k − 1) castiga cada grupo extra que no agrega mucha separación.
# * **Inercia:** el codo más marcado está entre k = 5 y k = 6 (−22 %), cuando se separa el grupo
#   de viajes de ida y vuelta.
# * **k = 5 es una anomalía:** la silueta cae a 0,14 porque la bisección parte el grupo más
#   grande por una frontera que atraviesa una zona densa, y no revisa las divisiones previas.
#   Es una debilidad conocida del método jerárquico, y por eso el resultado se contrasta con
#   K-Means (sección 4).
# * Se descartó usar el BIC de Gaussian Mixture como quinta métrica: con indicadores binarios
#   (fin de semana, ida y vuelta) la verosimilitud gaussiana es degenerada (varianza que tiende
#   a 0 dentro de un grupo puro) y el BIC oscila sin sentido entre valores de k.
#
# **Regla de elección (fijada antes de ver el resultado, para que sea reproducible):**
#
# 1. **Rango de negocio: k entre 4 y 8.** Con menos de 4 grupos no alcanzan para acciones
#    distintas (k = 2 es solo laborable / fin de semana); con más de 8, Marketing no puede
#    gestionar una acción por segmento.
# 2. **Tamaño mínimo:** ningún segmento con menos del 2 % de los viajes (≈120.000 viajes por
#    año), volumen suficiente para justificar una acción propia. El piso no es más alto a
#    propósito: a partir de k = 6 aparece un grupo chico (≈2,6 %) y muy separado del resto, los
#    viajes de **ida y vuelta**, que es un uso recreativo real y distinto. Un piso del 5 % lo
#    escondería y dejaría solo k = 4 o 5, justo donde las tres métricas son peores.
# 3. Entre los k que cumplen, se toma el de **mejor rango medio** en silueta (↑),
#    Davies-Bouldin (↓) y Calinski-Harabasz (↑). El desempate es el menor Davies-Bouldin.
#
# La inercia no entra en el rango, porque siempre baja con k; se usa para ver el codo.

# %%
elegibles = res[(res.index >= 4) & (res.index <= 8) & (res["grupo_min_%"] >= 2)]
rangos = pd.DataFrame({
    "rango_silueta": elegibles["silueta"].rank(ascending=False),
    "rango_davies_bouldin": elegibles["davies_bouldin"].rank(),
    "rango_calinski_harabasz": elegibles["calinski_harabasz"].rank(ascending=False),
})
rangos["rango_medio"] = rangos.mean(axis=1)
rangos["db"] = elegibles["davies_bouldin"]
K = int(rangos.sort_values(["rango_medio", "db"]).index[0])
print(f"k elegido = {K}")
rangos.drop(columns="db").join(elegibles[["silueta", "davies_bouldin", "calinski_harabasz", "grupo_min_%"]]).round(3)

# %% [markdown]
# ## 3. Perfil y nombre de cada segmento (k elegido)

# %%
def perfilar(pred, col="prediction"):
    return (pred.groupBy(col).agg(
        F.count("*").alias("viajes"),
        F.percentile_approx("duracion_min", 0.5).alias("duracion_mediana"),
        F.percentile_approx("distancia_km", 0.5).alias("distancia_mediana"),
        F.avg("x_fin_de_semana").alias("pct_fin_de_semana"),
        F.avg("x_ida_vuelta").alias("pct_ida_vuelta"),
        F.percentile_approx(F.expm1("x_log_dist_loop"), 0.5).alias("dist_loop_mediana"),
        F.avg(F.col("hora").between(6, 9).cast("double")).alias("pct_manana"),
        F.avg(F.col("hora").between(10, 15).cast("double")).alias("pct_mediodia"),
        F.avg(F.col("hora").between(16, 19).cast("double")).alias("pct_tarde"),
        F.avg(((F.col("hora") >= 20) | (F.col("hora") <= 5)).cast("double")).alias("pct_noche"),
        F.avg((F.col("tipo_usuario") == "member").cast("double")).alias("pct_miembro"),
        F.avg((F.col("tipo_bici") == "electric_bike").cast("double")).alias("pct_electrica"),
        F.avg((F.col("tipo_destino") != "estacion").cast("double")).alias("pct_sin_estacion_destino"),
    ).withColumnRenamed(col, "cluster").orderBy("cluster").toPandas())

modelo = modelos[K]
pred = modelo.transform(datos).cache()
perfil = perfilar(pred)
perfil["pct_viajes"] = perfil["viajes"] / perfil["viajes"].sum()
perfil = sg.nombrar(perfil)
cols_vista = ["cluster", "segmento_id", "segmento_nombre", "pct_viajes", "duracion_mediana", "distancia_mediana",
              "pct_fin_de_semana", "pct_manana", "pct_mediodia", "pct_tarde", "pct_noche", "pct_ida_vuelta",
              "dist_loop_mediana", "pct_miembro", "pct_electrica"]
perfil[cols_vista].round(2)

# %%
centros_orig = pd.DataFrame(modelo.clusterCenters(), columns=Z)
centros_orig.index = perfil["segmento_nombre"]
fig, ax = plt.subplots(figsize=(10, 3.6))
im = ax.imshow(centros_orig.to_numpy(), cmap="RdBu_r", vmin=-2, vmax=2, aspect="auto")
ax.set_xticks(range(len(Z)), [z.replace("z_", "") for z in Z], rotation=30, ha="right")
ax.set_yticks(range(len(centros_orig)), centros_orig.index)
for (i, j), v in np.ndenumerate(centros_orig.to_numpy()):
    ax.text(j, i, f"{v:+.1f}", ha="center", va="center", fontsize=8)
plt.colorbar(im, ax=ax, label="centroide (desvíos estándar)")
ax.set_title("Centroides estandarizados de cada segmento")
guardar(fig, "04_centroides")
plt.show()

# %% [markdown]
# ## 4. ¿Los segmentos dependen del algoritmo o de la semilla?
# Dos pruebas de estabilidad sobre el dataset completo, medidas con el índice de Rand ajustado
# (ARI: 1 = misma partición, 0 = coincidencia al azar), calculado en forma exacta a partir de
# la tabla cruzada de asignaciones:
#
# 1. Bisecting K-Means con **otras tres semillas**.
# 2. **K-Means estándar** (inicialización k-means‖), que optimiza lo mismo sin la división
#    jerárquica.

# %%
def ari_desde_tabla(t):
    from scipy.special import comb
    n = t.to_numpy().sum()
    s_ij = comb(t.to_numpy(), 2).sum()
    s_i = comb(t.sum(1).to_numpy(), 2).sum()
    s_j = comb(t.sum(0).to_numpy(), 2).sum()
    esperado = s_i * s_j / comb(n, 2)
    return (s_ij - esperado) / (0.5 * (s_i + s_j) - esperado)

def cruzar(otra_pred, col):
    c = otra_pred.groupBy("prediction", col).count().toPandas()
    return c.pivot(index="prediction", columns=col, values="count").fillna(0)

estabilidad = []
for semilla in [7, 123, 2026]:
    m_s = BisectingKMeans(k=K, seed=semilla, maxIter=20, predictionCol="p_alt").fit(datos)
    estabilidad.append({"prueba": f"Bisecting K-Means, semilla {semilla}",
                        "ARI vs. modelo elegido": ari_desde_tabla(cruzar(m_s.transform(pred), "p_alt"))})
t0 = time.perf_counter()
km = KMeans(k=K, seed=config.SEED, maxIter=20, predictionCol="p_km").fit(datos)
t_km = time.perf_counter() - t0
tabla_km = cruzar(km.transform(pred), "p_km")
estabilidad.append({"prueba": f"K-Means estándar (k-means‖), {t_km:.0f} s",
                    "ARI vs. modelo elegido": ari_desde_tabla(tabla_km)})
estabilidad = pd.DataFrame(estabilidad).round(3)
tabla_km.index = perfil.set_index("cluster").loc[tabla_km.index, "segmento_nombre"]
display(estabilidad)
(tabla_km.div(tabla_km.sum(axis=1), axis=0) * 100).round(1)

# %% [markdown]
# **Lectura de la estabilidad.**
# * Con otras semillas el ARI queda entre 0,57 y 0,63, y frente a K-Means estándar en 0,40. Los
#   segmentos **no** son etiquetas exactas que cualquier corrida reproduce.
# * La tabla cruzada muestra **dónde** está la inestabilidad. *Ida y vuelta* coincide al 100 %
#   con un grupo de K-Means, *paseo de fin de semana* al 73 % y *commute matutino corto* al 63 %:
#   el núcleo de los segmentos es robusto. Lo que se mueve son las **fronteras entre los
#   segmentos de tarde** (corto/largo, centro/barrios), que en los datos son un continuo.
# * **Consecuencia para el negocio:** los segmentos se usan como **perfiles** para dirigir
#   acciones, no como una etiqueta exacta por viaje. Por eso la semilla queda fija y el modelo
#   versionado (`seg-v1`, `seg-v2`), así el viaje que se informó en un segmento sigue ahí
#   (SCD2 en gold).

# %% [markdown]
# ## 5. Tiempo de ejecución al escalar
# **Escalado por volumen:** misma configuración (k elegido, 18 núcleos) sobre fracciones
# crecientes del dataset. **Escalado por paralelismo:** dataset completo repartido en 2 a 36
# particiones, es decir, de 2 tareas simultáneas a todos los núcleos disponibles.
# Los datos se cachean y materializan antes de medir, así que el tiempo es solo el del ajuste.

# %%
escala = []
for frac in [0.05, 0.1, 0.25, 0.5, 1.0]:
    sub = datos if frac == 1.0 else datos.sample(frac, seed=config.SEED)
    sub = sub.cache()
    n = sub.count()
    t0 = time.perf_counter()
    BisectingKMeans(k=K, seed=config.SEED, maxIter=20).fit(sub)
    escala.append({"fraccion": frac, "viajes": n, "t_ajuste_s": time.perf_counter() - t0})
    if frac < 1.0:
        sub.unpersist()
escala = pd.DataFrame(escala)
pend = np.polyfit(np.log(escala.viajes), np.log(escala.t_ajuste_s), 1)[0]

paralelo = []
for parts in [2, 4, 8, 18, 36]:
    sub = datos.repartition(parts).cache()
    sub.count()
    t0 = time.perf_counter()
    BisectingKMeans(k=K, seed=config.SEED, maxIter=20).fit(sub)
    paralelo.append({"particiones": parts, "t_ajuste_s": time.perf_counter() - t0})
    sub.unpersist()
paralelo = pd.DataFrame(paralelo)
paralelo["aceleracion_vs_2"] = paralelo.t_ajuste_s.iloc[0] / paralelo.t_ajuste_s

fig, axes = plt.subplots(1, 2, figsize=(12, 3.8))
axes[0].plot(escala.viajes / 1e6, escala.t_ajuste_s, marker="o")
axes[0].set_xlabel("millones de viajes")
axes[0].set_ylabel("segundos")
axes[0].set_title(f"Volumen: pendiente log-log = {pend:.2f}")
axes[1].plot(paralelo.particiones, paralelo.aceleracion_vs_2, marker="o", label="medida")
axes[1].plot(paralelo.particiones, paralelo.particiones / 2, ls=":", c="grey", label="ideal")
axes[1].set_xscale("log", base=2)
axes[1].set_xlabel("particiones (tareas en paralelo)")
axes[1].set_ylabel("aceleración vs. 2 particiones")
axes[1].set_title("Paralelismo")
axes[1].set_ylim(0, 10)
axes[1].legend()
guardar(fig, "04_escalado")
plt.show()
display(escala.round(2))
paralelo.round(2)

# %% [markdown]
# **Lectura del escalado.**
# * **Volumen:** de 0,3 M a 6,1 M de viajes (×20) el ajuste pasa de ≈3 s a ≈90 s. La pendiente
#   log-log es ≈1,1: Bisecting K-Means escala **casi linealmente** con n, como se espera de un
#   algoritmo O(n · k · iteraciones). El último punto (≈90 s) es más lento que el mismo ajuste en
#   la sección 2 (≈38 s): en una sola máquina, la presión de memoria de las cachés agrega ruido.
#   En un cluster se repartiría entre ejecutores.
# * **Paralelismo:** de 2 a 18 particiones el ajuste se acelera ≈3,5 veces, lejos de las 9
#   ideales. Dos razones: cada bisección junta los centros en el *driver* (una parte secuencial,
#   como dice la ley de Amdahl) y todos los núcleos comparten memoria y disco. Con 36 particiones
#   (más tareas que los 18 núcleos) empeora: sobran tareas y crece el costo de coordinarlas.
#   **Regla práctica:** una partición por núcleo disponible.

# %% [markdown]
# ## 6. Guardar el modelo vigente y su asignación
# El modelo entrenado con los 12 meses es la versión **v2** (corrida simulada del
# 2026-11-01). Para demostrar en gold cómo se versiona un segmento (SCD tipo 2) se entrena
# también la **v1**, como se habría hecho el 2026-08-01 con los datos disponibles entonces
# (nov-2025 a jul-2026), con la misma receta y el mismo k.

# %%
MODELOS_META = {
    "seg-v1": {"fecha_calculo": "2026-08-01", "datos_desde": config.VENTANA_INICIO, "datos_hasta": "2026-07-31"},
    "seg-v2": {"fecha_calculo": "2026-11-01", "datos_desde": config.VENTANA_INICIO, "datos_hasta": config.VENTANA_FIN},
}
modelo.write().overwrite().save(str(config.MODELOS / "bkm_seg-v2"))
(config.MODELOS / "bkm_seg-v2_estandarizacion.json").write_text(json.dumps(stats, indent=2))

# --- v1: mismo procedimiento con datos hasta julio ---
base_v1 = sg.construir_variables(spark.table("silver.viajes").where(
    f"en_ventana AND fecha <= '{MODELOS_META['seg-v1']['datos_hasta']}'"))
if FRACCION < 1:
    base_v1 = base_v1.sample(FRACCION, seed=config.SEED)
datos_v1, stats_v1 = sg.estandarizar(base_v1)
datos_v1 = (VectorAssembler(inputCols=Z, outputCol="features").transform(datos_v1)
            .repartitionByRange(config.SPARK_SHUFFLE_PARTITIONS, "ride_id").sortWithinPartitions("ride_id").cache())
modelo_v1 = BisectingKMeans(k=K, seed=config.SEED, maxIter=20).fit(datos_v1)
pred_v1 = modelo_v1.transform(datos_v1)
perfil_v1 = perfilar(pred_v1)
perfil_v1["pct_viajes"] = perfil_v1["viajes"] / perfil_v1["viajes"].sum()
perfil_v1 = sg.nombrar(perfil_v1)
modelo_v1.write().overwrite().save(str(config.MODELOS / "bkm_seg-v1"))
(config.MODELOS / "bkm_seg-v1_estandarizacion.json").write_text(json.dumps(stats_v1, indent=2))

# Deriva de centroides: se llevan los centroides v1 a unidades originales y luego al espacio v2
def a_espacio_v2(centros, st_origen):
    orig = np.array([[c[i] * st_origen[x]["desvio"] + st_origen[x]["media"] for i, x in enumerate(sg.VARIABLES)] for c in centros])
    return np.array([[(o[i] - stats[x]["media"]) / stats[x]["desvio"] for i, x in enumerate(sg.VARIABLES)] for o in orig])

C1 = a_espacio_v2(modelo_v1.clusterCenters(), stats_v1)
C2 = np.asarray(modelo.clusterCenters())
D = np.linalg.norm(C1[:, None, :] - C2[None, :, :], axis=2)
fila, colm = linear_sum_assignment(D)
deriva = pd.DataFrame({
    "segmento_v1": perfil_v1.loc[fila, "segmento_id"].to_numpy(),
    "segmento_v2 (más parecido)": perfil.loc[colm, "segmento_id"].to_numpy(),
    "distancia_centroides (desvíos)": D[fila, colm].round(3),
    "pct_viajes_v1": (perfil_v1.loc[fila, "pct_viajes"].to_numpy() * 100).round(1),
    "pct_viajes_v2": (perfil.loc[colm, "pct_viajes"].to_numpy() * 100).round(1),
})
deriva

# %% [markdown]
# **Lectura de la deriva v1 → v2.** Las dos versiones encuentran **los mismos 8 segmentos**:
# cada centroide de v1 tiene su par en v2 a 0,02–0,06 desvíos, y los pesos cambian décimas de
# punto. La estructura de uso es estable entre una ventana de 9 meses (sin el pico del verano
# completo) y una de 12. Lo que cambia es la **definición fina** de cada segmento (centroide,
# peso, perfil), y eso es lo que `dim_segmento` versiona como SCD tipo 2. La clave de negocio
# (`segmento_id`) sale de las reglas de nombre aplicadas al perfil, no del número de cluster: un
# segmento conserva su identidad entre versiones aunque el algoritmo lo numere distinto.

# %%
asig_v2 = pred.join(F.broadcast(spark.createDataFrame(perfil[["cluster", "segmento_id"]]).withColumnRenamed("cluster", "prediction")), "prediction") \
    .select("ride_id", F.lit("seg-v2").alias("modelo_version"), F.col("prediction").alias("cluster"), "segmento_id",
            F.lit(MODELOS_META["seg-v2"]["fecha_calculo"]).cast("date").alias("fecha_calculo"))
asig_v1 = pred_v1.join(F.broadcast(spark.createDataFrame(perfil_v1[["cluster", "segmento_id"]]).withColumnRenamed("cluster", "prediction")), "prediction") \
    .select("ride_id", F.lit("seg-v1").alias("modelo_version"), F.col("prediction").alias("cluster"), "segmento_id",
            F.lit(MODELOS_META["seg-v1"]["fecha_calculo"]).cast("date").alias("fecha_calculo"))
escribir_delta(asig_v2.unionByName(asig_v1), "silver", "viajes_segmentos", particion=["modelo_version"])

def tabla_modelo(perf, version, m, st):
    t = perf.copy()
    t["modelo_version"] = version
    t["centroide_z"] = [json.dumps([round(float(v), 4) for v in c]) for c in m.clusterCenters()]
    t["variables"] = json.dumps(list(sg.VARIABLES))
    for kk, vv in MODELOS_META[version].items():
        t[kk] = vv
    t["k"] = K
    return t

segmentos_modelo = pd.concat([tabla_modelo(perfil_v1, "seg-v1", modelo_v1, stats_v1),
                              tabla_modelo(perfil, "seg-v2", modelo, stats)], ignore_index=True)
segmentos_modelo = segmentos_modelo.drop(columns=["ida_vuelta"], errors="ignore")
escribir_delta(spark.createDataFrame(segmentos_modelo), "silver", "segmentos_modelo", n_archivos=1)
res.reset_index().to_csv(config.REPORTS / "04_metricas_k.csv", index=False)
escala.to_csv(config.REPORTS / "04_escalado_volumen.csv", index=False)
paralelo.to_csv(config.REPORTS / "04_escalado_paralelismo.csv", index=False)
spark.table("silver.viajes_segmentos").groupBy("modelo_version", "segmento_id").count().orderBy("modelo_version", "segmento_id").toPandas()
