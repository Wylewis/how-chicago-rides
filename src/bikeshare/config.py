"""Configuración central: rutas, período, semillas y supuestos de negocio.

Todo parámetro que cambie un resultado vive acá, para que los cuadernos sean
reproducibles y los supuestos queden a la vista.
"""

from __future__ import annotations

from pathlib import Path

# --- Rutas -----------------------------------------------------------------
ROOT = Path(__file__).resolve().parents[2]
DATA = ROOT / "data"
LANDING = DATA / "landing" / "divvy"
LANDING_ZIPS = LANDING / "zips"
LANDING_CSV = LANDING / "csv"
MANIFEST = LANDING / "manifest.json"

LAKEHOUSE = DATA / "lakehouse"
BRONZE = LAKEHOUSE / "bronze"
SILVER = LAKEHOUSE / "silver"
GOLD = LAKEHOUSE / "gold"

REPORTS = ROOT / "reports"
FIGURAS = REPORTS / "figuras"
MODELOS = REPORTS / "modelos"
PANEL_DIR = ROOT / "panel"
DOCS = ROOT / "docs"
CATALOGO_YAML = DOCS / "gobierno" / "catalogo.yaml"

# --- Fuente ----------------------------------------------------------------
FUENTE_URL = "https://divvy-tripdata.s3.amazonaws.com"
FUENTE_NOMBRE = "Divvy (Lyft) – datos públicos de viajes, Chicago"
# 12 meses: nov-2025 a oct-2026 (captura un ciclo estacional completo)
PERIODOS = [
    "202511", "202512", "202601", "202602", "202603", "202604",
    "202605", "202606", "202607", "202608", "202609", "202610",
]

# Ventana de análisis: viajes que *empiezan* dentro de estas fechas (inclusive).
VENTANA_INICIO = "2025-11-01"
VENTANA_FIN = "2026-10-31"

# --- Reproducibilidad --------------------------------------------------------
SEED = 42

# --- Geografía de Chicago -----------------------------------------------------
# Caja que contiene el área de servicio de Divvy (Chicago + Evanston + Oak Park).
BBOX = {"lat_min": 41.60, "lat_max": 42.10, "lng_min": -87.95, "lng_max": -87.50}
# Centro del Loop (Madison & State): referencia para "distancia al centro".
LOOP = (41.8820, -87.6278)
RADIO_TIERRA_KM = 6371.0088

# --- Reglas de calidad (silver) -------------------------------------------------
DURACION_MIN_SEG = 60            # < 1 min: arranque falso (Divvy declara que los filtra)
DURACION_MAX_SEG = 24 * 3600     # > 24 h: bici no devuelta / extraviada (se conserva con marca)
TIPOS_USUARIO = ["member", "casual"]
TIPOS_BICI = ["classic_bike", "electric_bike", "electric_scooter"]

# --- Spark -----------------------------------------------------------------------
SPARK_DRIVER_MEMORY = __import__("os").environ.get("BIKESHARE_DRIVER_MEMORY", "12g")
SPARK_SHUFFLE_PARTITIONS = 36

# --- Supuestos de negocio para estimar impacto (explícitos y editables) ----------
# Son supuestos de trabajo, no tarifas oficiales: verificar con el área comercial.
SUPUESTOS = {
    "precio_membresia_anual_usd": 143.90,        # tarifa de lista de referencia
    "ingreso_promedio_viaje_casual_usd": 4.50,   # desbloqueo + minutos, viaje casual típico
    "ingreso_promedio_viaje_miembro_usd": 1.00,  # minutos de e-bike que paga un miembro
    "viajes_por_casual_anual": 8,                # frecuencia media de un usuario casual
    "tasa_conversion_campana": 0.03,             # casuales alcanzados que se hacen miembros
    "tasa_viajes_perdidos_pico": 0.02,           # viajes que no ocurren por estación vacía/llena
    "fraccion_recuperable_rebalanceo": 0.50,     # parte de esos viajes que rescata el rebalanceo
    "costo_rebalanceo_por_bici_usd": 3.00,
    "viajes_recuperados_por_bici_rebalanceada": 1.5,
    "incremento_paseos_con_pase": 0.05,          # viajes recreativos extra con un pase de fin de semana
    "canibalizacion_pase": 0.30,                 # parte de esos ingresos que ya se habría cobrado
    "crecimiento_viajes_barrios": 0.08,          # viajes extra con más e-bikes/puntos en barrios
    "costo_anual_ampliacion_barrios_usd": 60_000,
}
# Rango de sensibilidad de los supuestos para el escenario bajo/alto (± 50 %)
SENSIBILIDAD_SUPUESTOS = 0.5
