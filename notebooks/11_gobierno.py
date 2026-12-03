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
# # 11 · Gobierno de datos: catálogo, linaje y calidad (artefactos generados)
#
# **Hito 3 – Gobierno.** Los artefactos de gobierno se **generan desde el lakehouse**, no se
# escriben a mano: así no envejecen. Este cuaderno produce:
#
# 1. `docs/gobierno/catalogo.md`: catálogo parcial. Cruza `catalogo.yaml` (descripciones,
#    dueños, clasificación) con los esquemas, tamaños y fechas reales de Delta, y señala las
#    columnas sin documentar.
# 2. `docs/gobierno/linaje_K2.md`: linaje del indicador **K2 · % viajes de miembros** desde el
#    zip de Divvy hasta el panel, con los conteos reales en cada paso.
# 3. Resumen de las **reglas de calidad** con su responsable y su historial.
#
# Los procesos (roles, incidentes, cambios) están en `docs/gobierno/README.md`.

# %%
import json
import datetime as dt

import pandas as pd
import yaml
from pyspark.sql import functions as F

from bikeshare import config
from bikeshare.spark import get_spark, registrar_tablas, info_entorno

spark = get_spark("11_gobierno")
cat = yaml.safe_load(config.CATALOGO_YAML.read_text())
tablas = registrar_tablas(spark)
pd.DataFrame([info_entorno()]).T.rename(columns={0: "versión"})

# %% [markdown]
# ## 1. Catálogo: lo documentado frente a lo que existe

# %%
filas, columnas_sin_doc = [], []
for t in tablas:
    meta = cat["tablas"].get(t, {})
    dom = meta.get("dominio")
    det = spark.sql(f"DESCRIBE DETAIL {t}").collect()[0]
    hist = spark.sql(f"DESCRIBE HISTORY {t} LIMIT 1").collect()[0]
    esquema = spark.table(t).schema
    doc_cols = meta.get("columnas") or {}
    con_comentario = [f.name for f in esquema.fields if f.metadata.get("comment")]
    sin_doc = [f.name for f in esquema.fields if f.name not in doc_cols]
    columnas_sin_doc.append((t, sin_doc))
    filas.append({
        "tabla": t, "capa": t.split(".")[0], "dominio": dom or "— (sin catalogar)",
        "data_owner": cat["dominios"].get(dom, {}).get("data_owner", "—"),
        "data_steward": cat["dominios"].get(dom, {}).get("data_steward", "—"),
        "descripcion": meta.get("descripcion", "—"), "grano": meta.get("grano", "—"),
        "clasificacion": meta.get("clasificacion", "—"),
        "filas": spark.table(t).count(), "archivos": det["numFiles"], "mb": round(det["sizeInBytes"] / 1e6, 1),
        "columnas": len(esquema.fields), "columnas_documentadas": len(esquema.fields) - len(sin_doc),
        "comentarios_en_delta": len(con_comentario),
        "version_delta": hist["version"], "ultima_operacion": hist["operation"],
        "actualizado_utc": hist["timestamp"].astimezone(dt.timezone.utc).strftime("%Y-%m-%d %H:%M"),
    })
catalogo = pd.DataFrame(filas)
catalogo["% columnas documentadas"] = (100 * catalogo.columnas_documentadas / catalogo.columnas).round(0)
catalogo[["tabla", "dominio", "data_owner", "filas", "archivos", "columnas", "% columnas documentadas", "comentarios_en_delta", "actualizado_utc"]]

# %%
def md_tabla(df):
    cols = list(df.columns)
    out = ["| " + " | ".join(cols) + " |", "|" + "|".join("---" for _ in cols) + "|"]
    for r in df.itertuples(index=False):
        out.append("| " + " | ".join(str(v).replace("|", "/") for v in r) + " |")
    return "\n".join(out)

lineas = [
    "# Catálogo de datos (generado)",
    "",
    f"Generado por `notebooks/11_gobierno.ipynb` el {dt.datetime.now(dt.timezone.utc):%Y-%m-%d %H:%M} UTC a partir de "
    "`docs/gobierno/catalogo.yaml` y de los metadatos de Delta. No editar a mano: editar el YAML y volver a ejecutar.",
    "",
    "## Dominios y responsables",
    "",
    md_tabla(pd.DataFrame([{"dominio": k, "descripción": v["descripcion"], "data owner": v["data_owner"], "data steward": v["data_steward"]}
                           for k, v in cat["dominios"].items()])),
    "",
    f"Custodio técnico de todas las tablas: {cat['custodio_tecnico']}.",
    "",
    "## Tablas",
    "",
    md_tabla(catalogo[["tabla", "dominio", "data_owner", "grano", "clasificacion", "filas", "archivos", "mb",
                       "% columnas documentadas", "version_delta", "actualizado_utc"]]),
    "",
    "## Detalle por tabla",
]
for t in tablas:
    meta = cat["tablas"].get(t, {})
    esquema = spark.table(t).schema
    lineas += ["", f"### `{t}`", "", meta.get("descripcion", "_Sin descripción en el catálogo._"), ""]
    for k in ["grano", "clave", "particion", "actualizacion", "clasificacion", "retencion"]:
        if meta.get(k):
            lineas.append(f"- **{k.capitalize()}:** {meta[k]}")
    if meta.get("reglas_calidad"):
        lineas.append(f"- **Reglas de calidad:** {', '.join(meta['reglas_calidad'])}")
    cols = pd.DataFrame([{"columna": f.name, "tipo": f.dataType.simpleString(),
                          "descripción": (meta.get("columnas") or {}).get(f.name, "⚠ sin documentar")} for f in esquema.fields])
    lineas += ["", md_tabla(cols)]
(config.DOCS / "gobierno" / "catalogo.md").write_text("\n".join(lineas) + "\n", encoding="utf-8")
cobertura = 100 * catalogo.columnas_documentadas.sum() / catalogo.columnas.sum()
print(f"catalogo.md escrito · {len(tablas)} tablas · cobertura de columnas documentadas: {cobertura:.0f} %")
print("Tablas con más columnas sin documentar:", sorted(columnas_sin_doc, key=lambda x: -len(x[1]))[:3])

# %% [markdown]
# El catálogo es **parcial a propósito**: las tablas que consume la gerencia (`fact_viajes`,
# `dim_segmento`, `dim_estacion`, `agg_panel_mes`) y las de entrada (`bronze.viajes_raw`,
# `silver.viajes`) están documentadas columna por columna. Las auxiliares de modelado tienen
# solo la ficha de tabla. La cobertura es un indicador de gobierno en sí mismo: el *steward*
# de cada dominio la sube con el tiempo.

# %% [markdown]
# ## 2. Linaje del indicador K2 · % viajes de miembros
# Se sigue el indicador hacia atrás, capa por capa, y se mide cuántas filas (y cuántos
# miembros) hay en cada paso. Así cada caída de filas queda explicada por una regla.

# %%
manifiesto = json.loads(config.MANIFEST.read_text())
lin = []
b = spark.table("bronze.viajes_raw")
lin.append(("Landing: 12 zips de Divvy (manifest.json, SHA-256)", "—", "—", "Descarga verificada por tamaño y hash"))
nb, mb = b.count(), b.where("member_casual = 'member'").count()
lin.append(("bronze.viajes_raw", nb, mb, "Sin cambios; `member_casual` como texto"))
s = spark.table("silver.viajes")
ns, ms = s.count(), s.where("tipo_usuario = 'member'").count()
lin.append(("silver.viajes", ns, ms, "Reglas DQ01-DQ05: duplicados, fechas inválidas y < 60 s van a cuarentena; `member_casual` → `tipo_usuario`"))
nw, mw = s.where("en_ventana").count(), s.where("en_ventana AND tipo_usuario = 'member'").count()
lin.append(("silver.viajes (en_ventana)", nw, mw, "Regla DQ09: solo viajes que empiezan en la ventana de 12 meses"))
f = spark.table("gold.fact_viajes")
nf = f.count()
mf = f.join(spark.table("gold.dim_usuario"), "usuario_key").where("tipo_usuario = 'member'").count()
lin.append(("gold.fact_viajes + gold.dim_usuario", nf, mf, "`tipo_usuario` → `usuario_key` (clave sustituta)"))
a = spark.table("gold.agg_panel_mes").agg(F.sum("viajes"), F.sum("viajes_miembro")).collect()[0]
lin.append(("gold.agg_panel_mes", int(a[0]), int(a[1]), "SUM por mes × zona × segmento × usuario × bici"))
k2 = a[1] / a[0]
lin.append(("Panel · K2", "—", "—", f"K2 = Σ viajes_miembro / Σ viajes = {100*k2:.2f} %"))
linaje = pd.DataFrame(lin, columns=["paso", "filas", "viajes de miembros", "transformación"])
linaje

# %%
q = spark.table("silver.viajes_cuarentena").groupBy("regla_id").agg(
    F.count("*").alias("filas"), F.sum((F.col("member_casual") == "member").cast("int")).alias("miembros")).toPandas()
fuera = s.where("NOT en_ventana").groupBy().agg(F.count("*").alias("filas"), F.sum((F.col("tipo_usuario") == "member").cast("int")).alias("miembros")).toPandas()
explicacion = pd.concat([q, fuera.assign(regla_id="DQ09 (fuera de ventana)")], ignore_index=True)
assert explicacion.filas.sum() == nb - nw, "Las caídas de filas no cierran"
assert explicacion.miembros.sum() == mb - mw, "Las caídas de miembros no cierran"
print(f"bronze → gold: {nb - nf:,} filas menos, todas explicadas por reglas:")
explicacion

# %%
mermaid = f"""```mermaid
flowchart LR
  A["Divvy S3<br/>12 zips mensuales<br/>(manifest + SHA-256)"] -->|descarga.py| B["bronze.viajes_raw<br/>{nb:,} filas<br/>member_casual: {mb:,} member"]
  B -->|"02_silver: DQ01-DQ05 → cuarentena<br/>({nb-ns:,} filas)"| C["silver.viajes<br/>{ns:,} filas<br/>tipo_usuario: {ms:,} member"]
  C -->|"DQ09 en_ventana<br/>(−{ns-nw:,})"| D["gold.fact_viajes<br/>{nf:,} filas<br/>usuario_key → dim_usuario"]
  D -->|"08_gold: SUM"| E["gold.agg_panel_mes<br/>viajes_miembro = {int(a[1]):,}"]
  E -->|"10_panel"| F["Panel · K2<br/>% viajes de miembros<br/>= {100*k2:.2f} %"]
  G["gold.kpi_definiciones<br/>(definición, fuente, dueño)"] -.-> F
```"""
md = [
    "# Linaje del indicador K2 · % viajes de miembros (generado)",
    "",
    f"Generado por `notebooks/11_gobierno.ipynb` el {dt.datetime.now(dt.timezone.utc):%Y-%m-%d %H:%M} UTC con los conteos reales de cada capa.",
    "",
    "**Dueño del indicador:** Gerencia de Operaciones (dominio *viajes*). **Steward:** Analista de datos de Operaciones.",
    "**Definición:** viajes de usuarios con membresía anual sobre el total de viajes del período.",
    "",
    mermaid,
    "",
    "## Conteos por paso",
    "",
    md_tabla(linaje.astype(str)),
    "",
    "## Por qué se pierden filas entre bronze y gold",
    "",
    md_tabla(explicacion.astype(str)),
    "",
    "Toda diferencia entre capas está explicada por una regla de calidad documentada (`silver.dq_resultados`).",
    "",
    "## Linaje a nivel de columna",
    "",
    md_tabla(pd.DataFrame([
        {"origen": "CSV `member_casual`", "destino": "bronze `member_casual`", "transformación": "ninguna (texto)", "código": "notebooks/01_bronze.py"},
        {"origen": "bronze `member_casual`", "destino": "silver `tipo_usuario`", "transformación": "validación de dominio (DQ03); renombre", "código": "notebooks/02_silver.py"},
        {"origen": "silver `tipo_usuario`", "destino": "gold `fact_viajes.usuario_key`", "transformación": "búsqueda de clave sustituta en `dim_usuario`", "código": "notebooks/08_gold_modelo_dimensional.py"},
        {"origen": "gold `fact_viajes` × `dim_usuario`", "destino": "gold `agg_panel_mes.viajes_miembro`", "transformación": "SUM(CASE tipo_usuario = 'member')", "código": "notebooks/08_gold_modelo_dimensional.py"},
        {"origen": "gold `agg_panel_mes`", "destino": "Panel K2", "transformación": "Σ viajes_miembro / Σ viajes según filtros", "código": "panel/plantilla_panel.html (función kpis)"},
    ])),
]
(config.DOCS / "gobierno" / "linaje_K2.md").write_text("\n".join(md) + "\n", encoding="utf-8")
print("linaje_K2.md escrito")

# %% [markdown]
# ## 3. Reglas de calidad: responsables e historial

# %%
dq = spark.table("silver.dq_resultados").toPandas().sort_values(["ejecucion_utc", "regla_id"])
ultima = dq[dq.ejecucion_utc == dq.ejecucion_utc.max()]
display(ultima[["regla_id", "regla", "dimension", "accion", "pct_afectadas", "umbral_pct", "estado", "responsable"]])
print(f"Ejecuciones registradas: {dq.ejecucion_id.nunique()} · reglas en ALERTA en la última: {(ultima.estado == 'ALERTA').sum()}")

# %% [markdown]
# ## 4. Auditoría: historial de operaciones de Delta
# Cada escritura, `OPTIMIZE`, `MERGE`, `DELETE` o `RESTORE` queda en el log de Delta. Es la
# evidencia para el proceso de incidentes y de cambios.

# %%
audit = []
for t in ["bronze.viajes_raw", "silver.viajes", "gold.dim_segmento", "gold.fact_viajes"]:
    h = spark.sql(f"DESCRIBE HISTORY {t}").select("version", "timestamp", "operation").toPandas()
    audit.append(h.groupby("operation").agg(versiones=("version", "count"), ultima=("timestamp", "max")).assign(tabla=t).reset_index())
pd.concat(audit)[["tabla", "operation", "versiones", "ultima"]]
