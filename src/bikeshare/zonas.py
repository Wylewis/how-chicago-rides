"""Asignación de zonas espaciales a puntos (estaciones o coordenadas GPS de viajes sin estación).

Regla (definida y justificada en el cuaderno 03):
  1. Si el punto es una estación de un núcleo denso de OPTICS → zona del núcleo ("Núcleo").
  2. Si está a ≤ eps_red km de alguna estación núcleo → zona de esa estación ("Borde").
  3. Si no → sector de periferia según el rumbo desde el Loop ("Periferia").
"""

from __future__ import annotations

import numpy as np
import pandas as pd
from sklearn.neighbors import NearestNeighbors

from bikeshare.geo import proyectar_km

SECTORES = {"PN": "Periferia Norte", "PO": "Periferia Oeste", "PS": "Periferia Sur"}


def sector(x_km, y_km) -> np.ndarray:
    """Sector por rumbo desde el Loop (x = este, y = norte). El este es el lago."""
    ang = np.degrees(np.arctan2(y_km, x_km))
    return np.where((ang >= 0) & (ang < 135), "N", np.where((ang >= 135) | (ang < -135), "O", "S"))


def macrozona(x_km, y_km, radio_centro_km: float = 3.0) -> np.ndarray:
    d = np.hypot(x_km, y_km)
    s = sector(x_km, y_km)
    return np.where(d <= radio_centro_km, "Centro", pd.Series(s).map({"N": "Norte", "O": "Oeste", "S": "Sur"}).to_numpy())


def asignar(lat, lng, nucleos: pd.DataFrame, eps_red_km: float) -> pd.DataFrame:
    """Asigna zona a coordenadas. `nucleos` tiene lat, lng y zona_id de las estaciones núcleo."""
    P = proyectar_km(lat, lng)
    N = proyectar_km(nucleos["lat"].to_numpy(), nucleos["lng"].to_numpy())
    nn = NearestNeighbors(n_neighbors=1).fit(N)
    dist, idx = nn.kneighbors(P)
    dist, idx = dist[:, 0], idx[:, 0]
    zona_cercana = nucleos["zona_id"].to_numpy()[idx]
    sec = sector(P[:, 0], P[:, 1])
    zona = np.where(dist <= eps_red_km, zona_cercana, np.char.add("P", sec))
    tipo = np.where(dist <= eps_red_km, "Borde", "Periferia")
    return pd.DataFrame({"zona_id": zona, "tipo_zona": tipo, "dist_nucleo_km": np.round(dist, 3)})


def referencia(spark) -> tuple[pd.DataFrame, float]:
    """Estaciones núcleo (lat, lng, zona_id) y eps de red, tal como los dejó el cuaderno 03."""
    import json

    from bikeshare import config

    eps = json.loads((config.REPORTS / "parametros_zonas.json").read_text())["EPS_RED_KM"]
    nucleos = (
        spark.table("silver.estaciones_zonas").where("tipo_zona = 'Núcleo'")
        .join(spark.table("silver.estaciones").select("estacion_id", "lat", "lng"), "estacion_id")
        .select("lat", "lng", "zona_id").toPandas()
    )
    return nucleos, float(eps)


def zonas_de_coordenadas(spark, df, lat_col: str, lng_col: str, prefijo: str):
    """Agrega <prefijo>_zona_id a un DataFrame de Spark asignando zona por coordenadas.

    Trabaja sobre los pares de coordenadas distintos (las de viajes sin estación vienen
    redondeadas a 0,01°, así que son pocas miles), y los vuelve a unir.
    """
    from pyspark.sql import functions as F

    nucleos, eps = referencia(spark)
    pares = (df.select(F.col(lat_col).alias("lat"), F.col(lng_col).alias("lng"))
             .where("lat IS NOT NULL AND lng IS NOT NULL").distinct().toPandas())
    if len(pares) == 0:
        return df.withColumn(f"{prefijo}_zona_id", F.lit(None).cast("string"))
    asig = asignar(pares["lat"].to_numpy(), pares["lng"].to_numpy(), nucleos, eps)
    pares[f"{prefijo}_zona_id"] = asig["zona_id"].to_numpy()
    tabla = spark.createDataFrame(pares).withColumnRenamed("lat", "_lat").withColumnRenamed("lng", "_lng")
    return (df.join(F.broadcast(tabla), (F.col(lat_col) == F.col("_lat")) & (F.col(lng_col) == F.col("_lng")), "left")
            .drop("_lat", "_lng"))
