"""Variables de comportamiento de los viajes y reglas para nombrar segmentos.

Se usa en el cuaderno 04 (modelo vigente y versión anterior), así ambas versiones
del modelo se construyen y se nombran con la misma lógica.
"""

from __future__ import annotations

import math

import numpy as np
import pandas as pd

from bikeshare import config

# Variables del clustering: solo COMPORTAMIENTO (cuándo, cuánto, dónde, cómo).
# El tipo de usuario y el tipo de bici quedan fuera a propósito: se usan para describir los
# segmentos y así detectar, por ejemplo, casuales que se comportan como commuters.
VARIABLES = {
    "x_log_duracion": "log(1 + duración en min, tope 240)",
    "x_log_distancia": "log(1 + distancia origen-destino en km)",
    "x_hora_sin": "seno de la hora del día (ciclo de 24 h)",
    "x_hora_cos": "coseno de la hora del día (ciclo de 24 h)",
    "x_fin_de_semana": "1 si es fin de semana o feriado",
    "x_ida_vuelta": "1 si vuelve a la estación de origen",
    "x_log_dist_loop": "log(1 + km del origen al Loop)",
}


def construir_variables(df):
    """Agrega las columnas x_* a un DataFrame de silver.viajes (Spark)."""
    from pyspark.sql import functions as F

    from bikeshare.geo import haversine_km_col

    hora_dec = F.hour("inicio_ts") + F.minute("inicio_ts") / 60.0
    return (
        df.withColumn("x_log_duracion", F.log1p(F.least(F.col("duracion_min"), F.lit(240.0))))
        .withColumn("x_log_distancia", F.log1p(F.col("distancia_km")))
        .withColumn("x_hora_sin", F.sin(2 * math.pi * hora_dec / 24))
        .withColumn("x_hora_cos", F.cos(2 * math.pi * hora_dec / 24))
        .withColumn("x_fin_de_semana", (F.col("tipo_dia") != "Laborable").cast("double"))
        .withColumn("x_ida_vuelta", F.col("es_ida_vuelta").cast("double"))
        .withColumn(
            "x_log_dist_loop",
            F.log1p(haversine_km_col(F.col("origen_lat"), F.col("origen_lng"),
                                     F.lit(config.LOOP[0]), F.lit(config.LOOP[1]))),
        )
    )


def estandarizar(df, stats: dict | None = None):
    """Imputa con la mediana y estandariza las x_* → z_*. Devuelve (df, stats)."""
    from pyspark.sql import functions as F

    xs = list(VARIABLES)
    if stats is None:
        medianas = dict(zip(xs, [q[0] for q in df.approxQuantile(xs, [0.5], 0.001)]))
        df_imp = df.fillna(medianas)
        fila = df_imp.select(*[F.mean(c).alias(f"m_{c}") for c in xs],
                             *[F.stddev(c).alias(f"s_{c}") for c in xs]).collect()[0]
        stats = {c: {"mediana": medianas[c], "media": fila[f"m_{c}"], "desvio": fila[f"s_{c}"]} for c in xs}
    df = df.fillna({c: stats[c]["mediana"] for c in xs})
    for c in xs:
        df = df.withColumn("z" + c[1:], (F.col(c) - stats[c]["media"]) / stats[c]["desvio"])
    return df, stats


def columnas_z():
    return ["z" + c[1:] for c in VARIABLES]


FRANJA_TXT = {"MAÑANA": "de mañana", "MEDIODIA": "de mediodía", "TARDE": "de tarde",
              "NOCHE": "de noche", "DIA": "diurno"}


def nombrar(perfil: pd.DataFrame) -> pd.DataFrame:
    """Asigna código (clave de negocio) y nombre legible a cada cluster según su perfil.

    Reglas, en orden:
      * momento: FDS si ≥ 65 % de los viajes es fin de semana/feriado, LAB si ≤ 35 %, MIX si no.
      * duración: LARGO si la mediana es ≥ 12 min, CORTO si no.
      * franja: la de mayor intensidad por hora (MAÑANA 6-9, MEDIODIA 10-15, TARDE 16-19,
        NOCHE 20-5), si reúne al menos el 30 % de los viajes; DIA si no.
      * IDAVUELTA si ≥ 30 % vuelve a la estación de origen.
      * lugar: CENTRO si la mediana de distancia del origen al Loop es ≤ 2,5 km, BARRIO si es
        ≥ 6 km.
    Espera columnas: pct_fin_de_semana, duracion_mediana, pct_manana, pct_mediodia, pct_tarde,
    pct_noche, pct_ida_vuelta, dist_loop_mediana.
    """
    p = perfil.copy()
    fds = p["pct_fin_de_semana"]
    momento = np.where(fds >= 0.65, "FDS", np.where(fds <= 0.35, "LAB", "MIX"))
    largo = np.where(p["duracion_mediana"] >= 12, "LARGO", "CORTO")
    franjas = p[["pct_manana", "pct_mediodia", "pct_tarde", "pct_noche"]].to_numpy()
    etiquetas = np.array(["MAÑANA", "MEDIODIA", "TARDE", "NOCHE"])
    # Las franjas duran distinto (4, 6, 4 y 10 h): se compara la intensidad por hora, para que
    # el mediodía (6 h) no le gane al pico de la mañana (4 h) solo por ser más largo.
    intensidad = franjas / np.array([4, 6, 4, 10])
    idx = intensidad.argmax(1)
    franja = np.where(franjas[np.arange(len(p)), idx] >= 0.3, etiquetas[idx], "DIA")
    lugar = np.where(p["dist_loop_mediana"] <= 2.5, "CENTRO", np.where(p["dist_loop_mediana"] >= 6, "BARRIO", ""))
    idav = np.where(p["pct_ida_vuelta"] >= 0.3, "IDAVUELTA", "")
    codigos = []
    for partes in zip(momento, largo, franja, idav, lugar):
        codigos.append("-".join(x for x in partes if x))
    codigo = pd.Series(codigos, index=p.index)
    # Si aún hay duplicados, se distinguen por orden de distancia al centro
    for cod in codigo[codigo.duplicated(keep=False)].unique():
        idx = codigo[codigo == cod].index
        orden = p.loc[idx, "dist_loop_mediana"].rank(method="first").astype(int)
        codigo.loc[idx] = [f"{cod}-{o}" for o in orden]
    p["segmento_id"] = codigo.to_numpy()
    p["segmento_nombre"] = [_nombre_legible(c) for c in p["segmento_id"]]
    return p


def _nombre_legible(codigo: str) -> str:
    partes = codigo.split("-")
    momento, largo, franja = partes[0], partes[1], partes[2]
    extra = partes[3:]
    es_largo = largo == "LARGO"
    if momento == "LAB":
        if franja == "MAÑANA":
            base = "Commute matutino " + ("largo" if es_largo else "corto")
        elif franja == "TARDE":
            base = "Regreso de tarde " + ("largo" if es_largo else "corto")
        elif franja == "NOCHE":
            base = "Salida nocturna " + ("larga" if es_largo else "corta")
        else:
            base = "Trayecto laborable " + ("largo " if es_largo else "corto ") + FRANJA_TXT[franja]
    elif momento == "FDS":
        if es_largo:
            base = "Paseo de fin de semana"
        elif franja == "NOCHE":
            base = "Salida nocturna de fin de semana"
        else:
            base = "Recado de fin de semana " + FRANJA_TXT[franja]
    else:
        base = ("Paseo " if es_largo else "Trayecto corto ") + FRANJA_TXT[franja] + " (toda la semana)"
    if "IDAVUELTA" in extra:
        base += ", ida y vuelta"
    if "CENTRO" in extra:
        base += " · centro"
    if "BARRIO" in extra:
        base += " · barrios"
    numeros = [x for x in extra if x.isdigit()]
    if numeros:
        base += f" ({numeros[0]})"
    return base
