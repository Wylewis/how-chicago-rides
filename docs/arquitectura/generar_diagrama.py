"""Genera docs/arquitectura/arquitectura_referencia.svg (sin dependencias externas).

Convenciones del diagrama:
  * caja con borde continuo azul  = construido en este proyecto
  * caja con borde punteado gris  = propuesto (arquitectura objetivo)
  * etiqueta roja "SPOF"          = punto único de falla
  * flecha gris continua = batch · naranja = streaming · punteada = metadatos de gobierno
Uso: python docs/arquitectura/generar_diagrama.py
"""

from __future__ import annotations

from html import escape
from pathlib import Path

W, H = 1500, 1000
AZUL, AZUL_FONDO, GRIS, TINTA, TINTA2, ROJO, NARANJA = "#2a78d6", "#eaf2fc", "#898781", "#0b0b0b", "#52514e", "#d03b3b", "#eb6834"

cajas: dict[str, dict] = {}
partes: list[str] = []


def caja(cid, x, y, w, h, titulo, lineas=(), estado="c", spof=False):
    cajas[cid] = dict(x=x, y=y, w=w, h=h)
    if estado == "c":
        partes.append(f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="8" fill="{AZUL_FONDO}" stroke="{AZUL}" stroke-width="1.6"/>')
    else:
        partes.append(f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="8" fill="#ffffff" stroke="{GRIS}" stroke-width="1.4" stroke-dasharray="6 4"/>')
    partes.append(f'<text x="{x + 10}" y="{y + 20}" font-size="13" font-weight="600" fill="{TINTA}">{escape(titulo)}</text>')
    for i, l in enumerate(lineas):
        partes.append(f'<text x="{x + 10}" y="{y + 38 + i * 15}" font-size="11.5" fill="{TINTA2}">{escape(l)}</text>')
    if spof:
        partes.append(f'<rect x="{x + w - 52}" y="{y - 9}" width="48" height="18" rx="9" fill="{ROJO}"/>'
                      f'<text x="{x + w - 28}" y="{y + 4}" font-size="10.5" font-weight="700" fill="#fff" text-anchor="middle">⚠ SPOF</text>')


def borde(cid, lado):
    c = cajas[cid]
    return {"r": (c["x"] + c["w"], c["y"] + c["h"] / 2), "l": (c["x"], c["y"] + c["h"] / 2),
            "t": (c["x"] + c["w"] / 2, c["y"]), "b": (c["x"] + c["w"] / 2, c["y"] + c["h"])}[lado]


def flecha(a, la, b, lb, tipo="batch", etiqueta=None, codo=None, etq_dx=0, etq_dy=-6):
    (x1, y1), (x2, y2) = borde(a, la), borde(b, lb)
    color = {"batch": "#5f5e5a", "stream": NARANJA, "gob": GRIS}[tipo]
    dash = ' stroke-dasharray="2 4"' if tipo == "gob" else (' stroke-dasharray="7 4"' if tipo == "stream" else "")
    marcador = {"batch": "fb", "stream": "fs", "gob": "fg"}[tipo]
    if codo == "h":      # horizontal, vertical, horizontal
        xm = (x1 + x2) / 2
        d = f"M{x1},{y1} H{xm} V{y2} H{x2}"
        lx, ly = xm, (y1 + y2) / 2
    elif codo == "v":    # vertical, horizontal, vertical
        ym = (y1 + y2) / 2
        d = f"M{x1},{y1} V{ym} H{x2} V{y2}"
        lx, ly = (x1 + x2) / 2, ym
    else:
        d = f"M{x1},{y1} L{x2},{y2}"
        lx, ly = (x1 + x2) / 2, (y1 + y2) / 2
    partes.append(f'<path d="{d}" fill="none" stroke="{color}" stroke-width="1.6"{dash} marker-end="url(#{marcador})"/>')
    if etiqueta:
        partes.append(f'<text x="{lx + etq_dx}" y="{ly + etq_dy}" font-size="10.5" fill="{TINTA2}" text-anchor="middle" '
                      f'paint-order="stroke" stroke="#ffffff" stroke-width="4">{escape(etiqueta)}</text>')


# ---------- títulos y regiones ----------
partes.append(f'<text x="30" y="38" font-size="20" font-weight="700" fill="{TINTA}">Arquitectura de referencia · plataforma de movilidad (Divvy)</text>')
partes.append(f'<text x="30" y="60" font-size="12.5" fill="{TINTA2}">Lo construido en este proyecto (borde continuo) y la arquitectura objetivo propuesta (borde punteado), de las fuentes al consumo, con gobierno transversal.</text>')
for x, t in [(30, "1 · Fuentes"), (300, "2 · Ingesta y orquestación"), (590, "3 · Lakehouse (Delta Lake) y analítica"), (1150, "4 · Consumo")]:
    partes.append(f'<text x="{x}" y="96" font-size="13" font-weight="700" fill="{AZUL}">{t}</text>')
partes.append(f'<rect x="585" y="104" width="530" height="690" rx="12" fill="none" stroke="#c3c2b7" stroke-width="1"/>')
partes.append(f'<rect x="20" y="812" width="1460" height="170" rx="12" fill="#f9f9f7" stroke="#c3c2b7" stroke-width="1"/>')
partes.append(f'<text x="34" y="836" font-size="13" font-weight="700" fill="{AZUL}">5 · Gobierno de datos (transversal)</text>')

# ---------- fuentes ----------
caja("F1", 30, 115, 240, 78, "Viajes Divvy (batch)", ["CSV mensual en S3 público", "~500 mil viajes/mes · construido"], "c", spof=True)
caja("F2", 30, 213, 240, 66, "GBFS: estado de estaciones", ["JSON cada 60 s (docks y bicis libres)"], "p")
caja("F3", 30, 299, 240, 66, "Telemetría GPS de e-bikes", ["eventos cada 10–30 s (streaming)"], "p")
caja("F4", 30, 385, 240, 52, "Clima (NOAA, diario)", [], "p")
caja("F5", 30, 457, 240, 52, "CRM / membresías", ["(identidad del usuario)"], "p")

# ---------- ingesta ----------
caja("I1", 300, 115, 250, 78, "descarga.py", ["HTTPS + verificación de tamaño", "manifest.json con SHA-256"], "c")
caja("I2", 300, 225, 250, 92, "Kafka (2 tópicos)", ["estado-estaciones · gps-eventos", "particiones por estación / bici", "replicación ×3 (sin SPOF)"], "p")
caja("I3", 300, 335, 250, 66, "Spark Structured Streaming", ["micro-lotes de 1 min · checkpoints"], "p")
caja("I4", 300, 421, 250, 66, "Conectores batch", ["clima y CRM → landing"], "p")
caja("I5", 300, 560, 250, 66, "run_pipeline.sh", ["dispara los cuadernos 01→11", "en orden; sin reintentos"], "c", spof=True)
caja("I6", 300, 646, 250, 66, "Airflow / Databricks Workflows", ["reintentos, SLA, alertas, backfill"], "p")

# ---------- lakehouse ----------
caja("L0", 605, 115, 495, 50, "Landing: archivos crudos (zips, CSV) — inmutables", [], "c")
caja("BR", 605, 190, 155, 170, "Bronze", ["viajes_raw (texto tal cual)", "+ linaje por fila", "partición: mes", "OPTIMIZE (238→12)", "", "prop.: gps_eventos,", "estado_estaciones"], "c")
caja("SI", 775, 190, 155, 170, "Silver", ["viajes (tipados)", "cuarentena + motivo", "dq_resultados", "estaciones, zonas", "segmentos (v1, v2)", "tipologías (AFM)", "time travel / RESTORE"], "c")
caja("GO", 945, 190, 155, 170, "Gold", ["fact_viajes (grano viaje)", "5 dimensiones", "dim_segmento SCD2", "agregados mensuales", "kpi_definiciones", "", "prop.: disponibilidad RT"], "c")
caja("ML", 605, 385, 495, 70, "Analítica y segmentación (cuadernos 03–07)", ["DBSCAN / OPTICS (zonas) · MLlib Bisecting K-Means (segmentos)", "ACM / AFM (perfiles y tipologías) · fichas de acción"], "c")
caja("MR", 605, 475, 240, 60, "Modelos versionados", ["reports/modelos (seg-v1, seg-v2)"], "c")
caja("MF", 860, 475, 240, 60, "MLflow: registro de modelos", ["promoción y monitoreo de deriva"], "p")
caja("CP", 605, 560, 240, 70, "Cómputo: Spark local[*]", ["1 máquina, 18 núcleos, driver único"], "c", spof=True)
caja("CQ", 860, 560, 240, 70, "Cluster Spark autoescalable", ["ejecutores elásticos; jobs con reintentos"], "p")
caja("ST", 605, 650, 240, 70, "Almacenamiento: disco local", ["data/lakehouse (Delta)"], "c", spof=True)
caja("SU", 860, 650, 240, 70, "Object storage (S3 / ADLS)", ["durabilidad 11 nueves; versionado"], "p")
partes.append(f'<text x="615" y="760" font-size="11.5" fill="{TINTA2}">Migración prevista: mismas tablas Delta y mismo código; cambian solo rutas y cómputo.</text>')
partes.append(f'<text x="615" y="776" font-size="11.5" fill="{TINTA2}">Delta en object storage + cluster quita los dos SPOF de la plataforma.</text>')

# ---------- consumo ----------
caja("C1", 1150, 115, 320, 66, "Panel HTML de la gerencia", ["6 indicadores, filtros, definición y fuente"], "c")
caja("C2", 1150, 199, 320, 66, "Consultas OLAP (Spark SQL)", ["roll-up, drill-down, slice, dice, pivot"], "c")
caja("C3", 1150, 283, 320, 66, "SQL warehouse + herramienta BI", ["acceso gobernado; caché de agregados"], "p")
caja("C4", 1150, 367, 320, 66, "Alertas de rebalanceo en tiempo real", ["estación por vaciarse / llenarse → camión"], "p")
caja("C5", 1150, 451, 320, 66, "API de segmentos para la app / CRM", ["mensaje de conversión al desbloquear"], "p")

# ---------- gobierno ----------
gx = [34, 216, 398, 580, 762, 944, 1126, 1308]
gob = [("Catálogo", ["catalogo.yaml →", "comentarios Delta +", "catalogo.md"], "c"),
       ("Calidad", ["DQ01–DQ09 con", "responsable; controles", "entre capas"], "c"),
       ("Linaje", ["K2 de zip a panel", "con conteos reales"], "c"),
       ("Roles y procesos", ["owner / steward por", "dominio; incidentes;", "cambios"], "c"),
       ("Auditoría Delta", ["DESCRIBE HISTORY,", "time travel, RESTORE"], "c"),
       ("Catálogo central", ["Unity Catalog /", "OpenMetadata + accesos"], "p"),
       ("Linaje automático", ["OpenLineage desde", "Spark y Airflow"], "p"),
       ("Monitoreo y guardia", ["alertas de DQ y", "frescura → on-call"], "p")]
for i, (t, ls, e) in enumerate(gob):
    caja(f"G{i}", gx[i], 850, 166, 110, t, ls, e)

# ---------- flujos ----------
flecha("F1", "r", "I1", "l", "batch")
flecha("I1", "r", "L0", "l", "batch", codo="h")
flecha("L0", "b", "BR", "t", "batch")
flecha("BR", "r", "SI", "l", "batch")
flecha("SI", "r", "GO", "l", "batch")
flecha("SI", "b", "ML", "t", "batch")
flecha("ML", "t", "GO", "b", "batch", "segmentos, zonas", etq_dx=60, etq_dy=4)
flecha("F2", "r", "I2", "l", "stream", codo="h")
flecha("F3", "r", "I2", "l", "stream", codo="h")
flecha("I2", "b", "I3", "t", "stream")
flecha("I3", "r", "BR", "l", "stream", codo="h")
flecha("F4", "r", "I4", "l", "batch", codo="h")
flecha("F5", "r", "I4", "l", "batch", codo="h")
flecha("GO", "r", "C1", "l", "batch", codo="h")
flecha("GO", "r", "C2", "l", "batch", codo="h")
flecha("GO", "r", "C3", "l", "batch", codo="h")
flecha("GO", "r", "C4", "l", "stream", codo="h")
flecha("GO", "r", "C5", "l", "batch", codo="h")
flecha("I5", "r", "CP", "l", "gob", codo="h")
flecha("I6", "t", "I5", "b", "gob")
partes.append(f'<text x="435" y="642" font-size="10.5" fill="{TINTA2}">reemplaza</text>')
partes.append(f'<path d="M850,846 V800" stroke="{GRIS}" stroke-width="1.6" stroke-dasharray="2 4" marker-end="url(#fg)"/>')
partes.append(f'<text x="858" y="826" font-size="10.5" fill="{TINTA2}">metadatos, reglas y linaje de todas las capas</text>')

# ---------- leyenda ----------
lx, ly = 1150, 560
partes.append(f'<text x="{lx}" y="{ly}" font-size="12.5" font-weight="700" fill="{TINTA}">Leyenda</text>')
partes.append(f'<rect x="{lx}" y="{ly + 12}" width="34" height="20" rx="5" fill="{AZUL_FONDO}" stroke="{AZUL}" stroke-width="1.6"/>'
              f'<text x="{lx + 44}" y="{ly + 27}" font-size="11.5" fill="{TINTA2}">Construido y ejecutado en este proyecto</text>')
partes.append(f'<rect x="{lx}" y="{ly + 42}" width="34" height="20" rx="5" fill="#fff" stroke="{GRIS}" stroke-width="1.4" stroke-dasharray="6 4"/>'
              f'<text x="{lx + 44}" y="{ly + 57}" font-size="11.5" fill="{TINTA2}">Propuesto (arquitectura objetivo)</text>')
partes.append(f'<rect x="{lx}" y="{ly + 72}" width="48" height="18" rx="9" fill="{ROJO}"/><text x="{lx + 24}" y="{ly + 85}" font-size="10.5" font-weight="700" fill="#fff" text-anchor="middle">⚠ SPOF</text>'
              f'<text x="{lx + 58}" y="{ly + 85}" font-size="11.5" fill="{TINTA2}">Punto único de falla</text>')
for i, (tipo, txt) in enumerate([("batch", "Flujo batch"), ("stream", "Flujo streaming"), ("gob", "Control / metadatos")]):
    y0 = ly + 110 + i * 22
    color = {"batch": "#5f5e5a", "stream": NARANJA, "gob": GRIS}[tipo]
    dash = ' stroke-dasharray="2 4"' if tipo == "gob" else (' stroke-dasharray="7 4"' if tipo == "stream" else "")
    partes.append(f'<path d="M{lx},{y0} H{lx + 34}" stroke="{color}" stroke-width="1.6"{dash}/><text x="{lx + 44}" y="{y0 + 4}" font-size="11.5" fill="{TINTA2}">{txt}</text>')

defs = "".join(
    f'<marker id="{i}" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse">'
    f'<path d="M0,0 L10,5 L0,10 z" fill="{c}"/></marker>'
    for i, c in [("fb", "#5f5e5a"), ("fs", NARANJA), ("fg", GRIS)]
)
svg = (f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" width="{W}" height="{H}" '
       f'font-family="system-ui, -apple-system, Segoe UI, sans-serif">'
       f'<rect width="{W}" height="{H}" fill="#ffffff"/><defs>{defs}</defs>' + "".join(partes) + "</svg>")
salida = Path(__file__).with_name("arquitectura_referencia.svg")
salida.write_text(svg, encoding="utf-8")
print(f"escrito {salida}")
