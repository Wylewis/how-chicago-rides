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
# # 10 · Panel para la gerencia
#
# **Hito 2 – Panel.** El panel es un HTML autocontenido (`panel/panel_gerencia.html`) que se
# genera desde gold. Se abre en cualquier navegador, sin servidor ni licencias, y se puede
# publicar o adjuntar.
#
# * **6 indicadores** (`gold.kpi_definiciones`). Cada uno muestra a la vista su **definición, su
#   tabla fuente y su fecha de actualización** (la del último *commit* de esa tabla en Delta).
# * **Filtros** por **tiempo** (rango de meses), **zona** (zona o macrozona), **segmento** y
#   tipo de usuario. Afectan a todo el panel, y cada indicador se compara con el período
#   anterior de igual duración.
# * **Diseño orientado a la decisión.** Arriba, los números y un recuadro "Para decidir" con
#   las tres lecturas accionables del filtro activo. Abajo, el detalle y la lista de
#   estaciones a rebalancear, con qué hacer en cada una.
# * Las cifras **coinciden con el modelo**: al final se concilian contra `gold.fact_viajes`.

# %%
import datetime as dt
import json

import numpy as np
import pandas as pd
from pyspark.sql import functions as F

from bikeshare import config
from bikeshare.spark import get_spark, escribir_delta, info_entorno

spark = get_spark("10_panel")
pd.DataFrame([info_entorno()]).T.rename(columns={0: "versión"})

# %% [markdown]
# ## 1. Definición de los indicadores → `gold.kpi_definiciones`

# %%
def actualizado(tabla):
    # PySpark devuelve el timestamp en hora local sin zona: se convierte explícitamente a UTC
    ts = spark.sql(f"DESCRIBE HISTORY {tabla} LIMIT 1").collect()[0]["timestamp"]
    return ts.astimezone(dt.timezone.utc).strftime("%Y-%m-%d %H:%M UTC")

kpis = pd.DataFrame([
    {"id": "K1", "nombre": "Viajes", "definicion": "Cantidad de viajes que empiezan en el período y cumplen las reglas de calidad de silver.",
     "formula": "SUM(viajes)", "fuente": "gold.agg_panel_mes ← gold.fact_viajes", "dominio": "Viajes"},
    {"id": "K2", "nombre": "% viajes de miembros", "definicion": "Viajes de usuarios con membresía anual sobre el total de viajes.",
     "formula": "SUM(viajes_miembro) / SUM(viajes)", "fuente": "gold.agg_panel_mes ← gold.fact_viajes", "dominio": "Viajes"},
    {"id": "K3", "nombre": "Duración promedio", "definicion": "Minutos promedio por viaje, sin contar los viajes de más de 24 h (regla DQ06).",
     "formula": "SUM(duracion_total_min) / SUM(viajes_duracion_valida)", "fuente": "gold.agg_panel_mes ← gold.fact_viajes", "dominio": "Viajes"},
    {"id": "K4", "nombre": "% viajes en bici eléctrica", "definicion": "Viajes en bicicleta eléctrica sobre el total.",
     "formula": "SUM(viajes_electrica) / SUM(viajes)", "fuente": "gold.agg_panel_mes ← gold.fact_viajes", "dominio": "Viajes"},
    {"id": "K5", "nombre": "% viajes que terminan fuera de estación", "definicion": "Viajes cuyo destino no es un dock (bici eléctrica estacionada libre o sin datos de destino).",
     "formula": "SUM(viajes_destino_fuera_de_estacion) / SUM(viajes)", "fuente": "gold.agg_panel_mes ← gold.fact_viajes", "dominio": "Estaciones"},
    {"id": "K6", "nombre": "Estaciones con desbalance en la mañana", "definicion": "Estaciones con ≥ 5 movimientos/día entre 6 y 9 h y |llegadas − salidas| ≥ 40 % de esos movimientos: se vacían o se llenan cada mañana. Solo filtra por tiempo y zona.",
     "formula": "COUNT(estacion) WHERE mov_6a9/día ≥ 5 AND |llegadas_am − salidas_am| / (llegadas_am + salidas_am) ≥ 0,40", "fuente": "gold.agg_flujo_estacion_mes ← gold.fact_viajes", "dominio": "Estaciones"},
])
dominios = {"Viajes": ("Gerencia de Operaciones", "Analista de datos de Operaciones"),
            "Estaciones": ("Gerencia de Planificación de Red", "Analista GIS de Red")}
kpis["data_owner"] = kpis["dominio"].map(lambda d: dominios[d][0])
kpis["data_steward"] = kpis["dominio"].map(lambda d: dominios[d][1])
kpis["frecuencia"] = "Mensual (con cada carga de Divvy)"
kpis["actualizado"] = [actualizado("gold.agg_flujo_estacion_mes" if k == "K6" else "gold.agg_panel_mes") for k in kpis["id"]]
escribir_delta(spark.createDataFrame(kpis), "gold", "kpi_definiciones", n_archivos=1)
kpis[["id", "nombre", "formula", "fuente", "data_owner", "actualizado"]]

# %% [markdown]
# ## 2. Datos del panel
# El panel recibe un cubo mensual compacto (mes × zona × segmento × usuario, con medidas
# aditivas) y los flujos por estación y mes. Todo lo demás (porcentajes, promedios, deltas)
# se recalcula en el navegador al cambiar un filtro, siempre con sumas de medidas aditivas.
# Así ningún filtro produce un promedio de promedios.

# %%
cubo = (spark.table("gold.agg_panel_mes")
        .groupBy("mes_key", "anio_mes", "zona_id", "zona_nombre", "macrozona", "segmento_id", "tipo_usuario")
        .agg(*[F.sum(c).alias(c) for c in ["viajes", "viajes_miembro", "viajes_electrica", "duracion_total_min",
                                          "viajes_duracion_valida", "viajes_destino_fuera_de_estacion"]])
        .toPandas())
meses = (spark.table("gold.dim_tiempo").where(f"fecha BETWEEN '{config.VENTANA_INICIO}' AND '{config.VENTANA_FIN}'")
         .groupBy("mes_key", "anio_mes", "nombre_mes", "anio").agg((F.count("*") / 24).cast("int").alias("dias"))
         .orderBy("mes_key").toPandas())
meses["etiqueta"] = meses["nombre_mes"] + " " + meses["anio"].astype(str).str[2:]
mes_idx = {m: i for i, m in enumerate(meses["mes_key"])}

zonas = (cubo[["zona_id", "zona_nombre", "macrozona"]].drop_duplicates()
         .assign(orden=lambda d: d["zona_id"].map(lambda z: (0 if z.startswith("Z") else 1 if z.startswith("P") else 2, z)))
         .sort_values("orden").reset_index(drop=True))
zona_idx = {z: i for i, z in enumerate(zonas["zona_id"])}

# Nombre y acción: la última versión de cada segmento. Los retirados en el recálculo se marcan.
dim_seg = spark.table("gold.dim_segmento").where("segmento_key > 0").toPandas().sort_values("vigente_desde")
ultima = dim_seg.groupby("segmento_id").tail(1).set_index("segmento_id")
seg_ids = sorted(set(cubo["segmento_id"]), key=lambda x: (not bool(ultima.loc[x, "es_vigente"]) if x in ultima.index else True, x))
segmentos = []
for sid in seg_ids:
    r = ultima.loc[sid] if sid in ultima.index else None
    vigente = bool(r["es_vigente"]) if r is not None else False
    segmentos.append({
        "id": sid,
        "nombre": (r["segmento_nombre"] if r is not None else sid) + ("" if vigente else f" · retirado ({r['modelo_version'] if r is not None else '—'})"),
        "accion": r["accion_recomendada"] if vigente else "— (segmento retirado en el recálculo de 2026-11-01)",
        "prioridad": int(r["prioridad"]) if vigente else 99,
    })
seg_idx = {s: i for i, s in enumerate(seg_ids)}
usuarios = ["member", "casual"]

cols = ["mes", "zona", "seg", "usr", "viajes", "viajes_miembro", "viajes_electrica", "duracion_total_min",
        "viajes_duracion_valida", "viajes_destino_fuera_de_estacion"]
filas_cubo = [[mes_idx[r.mes_key], zona_idx[r.zona_id], seg_idx[r.segmento_id], usuarios.index(r.tipo_usuario),
               int(r.viajes), int(r.viajes_miembro), int(r.viajes_electrica), round(float(r.duracion_total_min), 1),
               int(r.viajes_duracion_valida), int(r.viajes_destino_fuera_de_estacion)]
              for r in cubo.itertuples() if r.mes_key in mes_idx]

flujo = spark.table("gold.agg_flujo_estacion_mes").where("NOT es_virtual").toPandas()
flujo = flujo[flujo["mes_key"].isin(mes_idx)]
tipologia = spark.table("gold.dim_estacion").select("estacion_id", "tipologia").toPandas().set_index("estacion_id")["tipologia"]
est_ids = sorted(flujo["estacion_id"].unique())
est_idx = {e: i for i, e in enumerate(est_ids)}
est_meta = flujo.drop_duplicates("estacion_id").set_index("estacion_id")
estaciones = [{"nombre": est_meta.loc[e, "nombre"], "zona": zona_idx.get(est_meta.loc[e, "zona_id"], 0),
               "tipologia": tipologia.get(e, "—")} for e in est_ids]
filas_flujo = [[mes_idx[r.mes_key], est_idx[r.estacion_id], int(r.salidas), int(r.llegadas), int(r.salidas_am), int(r.llegadas_am)]
               for r in flujo.itertuples()]
print(f"Cubo: {len(filas_cubo):,} filas · flujos: {len(filas_flujo):,} filas · {len(estaciones)} estaciones")

# %% [markdown]
# ### Umbral de rebalanceo
# En el año, llegadas y salidas de cada estación casi se compensan: ninguna estación activa
# tiene un balance anual mayor al 15 %. El problema operativo es **direccional y diario**: a la
# mañana las residenciales se vacían y las del centro laboral se llenan (cuaderno 06, balance de
# la mañana). Por eso K6 mide el pico de 6 a 9 h:
#
# * **≥ 5 movimientos por día en 6–9 h:** deja fuera estaciones donde un par de bicis no cambian nada.
# * **|desbalance| ≥ 40 %:** con 10 movimientos por mañana, significa al menos 4 bicis netas que
#   entran o salen cada día; en una semana eso supera la capacidad de una estación típica.
# * **≥ 60 % es crítico:** la estación queda vacía o llena todos los días antes de las 9.

# %%
UMBRAL = {"min_mov_dia": 5, "balance_critico": 0.40, "balance_muy_critico": 0.60}
anual = flujo.groupby("estacion_id")[["salidas", "llegadas", "salidas_am", "llegadas_am"]].sum()
dias = meses["dias"].sum()
anual["balance_anual"] = (anual.llegadas - anual.salidas) / (anual.llegadas + anual.salidas)
anual["mov_am_dia"] = (anual.salidas_am + anual.llegadas_am) / dias
anual["balance_am"] = (anual.llegadas_am - anual.salidas_am) / (anual.llegadas_am + anual.salidas_am).clip(lower=1)
sel = anual[anual.mov_am_dia >= UMBRAL["min_mov_dia"]]
pd.DataFrame({
    "estaciones con ≥ 5 mov/día en 6–9 h": [len(sel)],
    "con |balance anual| ≥ 15 %": [int((sel.balance_anual.abs() >= 0.15).sum())],
    "con |balance 6–9 h| ≥ 40 % (K6)": [int((sel.balance_am.abs() >= UMBRAL["balance_critico"]).sum())],
    "con |balance 6–9 h| ≥ 60 % (crítico)": [int((sel.balance_am.abs() >= UMBRAL["balance_muy_critico"]).sum())],
})

# %% [markdown]
# ## 3. Conciliación panel ↔ modelo
# Los indicadores del panel sin filtros se recalculan en Python con las mismas fórmulas y se
# comparan con una consulta directa a `gold.fact_viajes`.

# %%
c = np.array([f[4:] for f in filas_cubo], dtype=float)
panel = {"viajes": c[:, 0].sum(), "pct_miembros": c[:, 1].sum() / c[:, 0].sum(),
         "duracion_promedio": c[:, 3].sum() / c[:, 4].sum(), "pct_electrica": c[:, 2].sum() / c[:, 0].sum(),
         "pct_fuera_estacion": c[:, 5].sum() / c[:, 0].sum()}
modelo = spark.sql("""
SELECT COUNT(*) AS viajes,
       AVG(CASE WHEN u.tipo_usuario = 'member' THEN 1 ELSE 0 END) AS pct_miembros,
       AVG(CASE WHEN f.es_duracion_atipica = 0 THEN f.duracion_min END) AS duracion_promedio,
       AVG(CASE WHEN b.tipo_bici = 'electric_bike' THEN 1 ELSE 0 END) AS pct_electrica,
       AVG(f.es_destino_fuera_de_estacion) AS pct_fuera_estacion
FROM gold.fact_viajes f JOIN gold.dim_usuario u USING (usuario_key) JOIN gold.dim_bicicleta b USING (bici_key)
""").toPandas().iloc[0].to_dict()
conc = pd.DataFrame({"panel": panel, "fact_viajes (SQL)": modelo})
conc["diferencia"] = conc["panel"] - conc["fact_viajes (SQL)"]
assert (conc["diferencia"].abs() < 1e-6).all(), conc
conc

# %% [markdown]
# ## 4. Generar el HTML

# %%
dq = spark.table("silver.dq_resultados")
ultima = dq.agg(F.max("ejecucion_utc")).collect()[0][0]
dq_ult = dq.where(F.col("ejecucion_utc") == ultima).toPandas()
n_ok = int((dq_ult.estado == "OK").sum())
pct_cuarentena = 100 * dq_ult.loc[dq_ult.regla_id.isin(["DQ01", "DQ02", "DQ03", "DQ04", "DQ05"]), "filas_afectadas"].sum() / dq_ult.filas_evaluadas.iloc[0]
calidad = {"ok": bool(n_ok == len(dq_ult)),
           "texto": f"{n_ok} de {len(dq_ult)} reglas de silver en estado OK en la última ejecución "
                    f"({ultima.astimezone(dt.timezone.utc):%Y-%m-%d %H:%M} UTC). "
                    + f"{pct_cuarentena:.1f}".replace(".", ",") + " % de los viajes crudos fue a cuarentena."}

datos = {
    "fuente": "Divvy (Lyft) – datos públicos de viajes · lakehouse local (Delta Lake)",
    "periodo": f"{meses.etiqueta.iloc[0]} a {meses.etiqueta.iloc[-1]} ({config.VENTANA_INICIO} → {config.VENTANA_FIN})",
    "actualizado": actualizado("gold.agg_panel_mes"),
    "meses": meses[["mes_key", "etiqueta", "dias"]].to_dict("records"),
    "zonas": [{"id": r.zona_id, "nombre": r.zona_nombre, "macrozona": r.macrozona} for r in zonas.itertuples()],
    "segmentos": segmentos, "usuarios": usuarios, "estaciones": estaciones,
    "cubo": {"columnas": cols, "filas": filas_cubo},
    "flujo": {"columnas": ["mes", "est", "salidas", "llegadas", "salidas_am", "llegadas_am"], "filas": filas_flujo},
    "kpis": kpis[["id", "nombre", "definicion", "formula", "fuente", "actualizado"]].to_dict("records"),
    "umbral_rebalanceo": UMBRAL, "calidad": calidad,
    "pie": ("Generado por notebooks/10_panel.ipynb desde la capa gold. Zonas: OPTICS sobre estaciones activas (cuaderno 03). "
            "Segmentos: Bisecting K-Means sobre 6,1 M de viajes (cuaderno 04), versión vigente de gold.dim_segmento. "
            "Los viajes sin estación se asignan a la zona de sus coordenadas. Definiciones completas en gold.kpi_definiciones "
            f"y docs/gobierno. Generado el {dt.datetime.now(dt.timezone.utc):%Y-%m-%d %H:%M} UTC."),
}
plantilla = (config.PANEL_DIR / "plantilla_panel.html").read_text(encoding="utf-8")
carga = json.dumps(datos, ensure_ascii=False, separators=(",", ":"), default=str).replace("</", "<\\/")
salida = config.PANEL_DIR / "panel_gerencia.html"
salida.write_text(plantilla.replace("/*__DATOS__*/", carga), encoding="utf-8")
print(f"Panel escrito en {salida.relative_to(config.ROOT)} ({salida.stat().st_size/1e6:.2f} MB)")
