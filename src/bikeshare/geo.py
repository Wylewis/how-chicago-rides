"""Funciones geográficas (Spark y NumPy)."""

from __future__ import annotations

import numpy as np

from bikeshare import config


def haversine_km_col(lat1, lng1, lat2, lng2):
    """Distancia de gran círculo en km entre dos columnas de coordenadas (Spark)."""
    from pyspark.sql import functions as F

    dlat = F.radians(lat2 - lat1)
    dlng = F.radians(lng2 - lng1)
    a = F.sin(dlat / 2) ** 2 + F.cos(F.radians(lat1)) * F.cos(F.radians(lat2)) * F.sin(dlng / 2) ** 2
    return 2 * config.RADIO_TIERRA_KM * F.asin(F.sqrt(a))


def haversine_km(lat1, lng1, lat2, lng2):
    """Distancia de gran círculo en km (NumPy, vectorizada)."""
    lat1, lng1, lat2, lng2 = map(np.radians, (lat1, lng1, lat2, lng2))
    a = np.sin((lat2 - lat1) / 2) ** 2 + np.cos(lat1) * np.cos(lat2) * np.sin((lng2 - lng1) / 2) ** 2
    return 2 * config.RADIO_TIERRA_KM * np.arcsin(np.sqrt(a))


def proyectar_km(lat, lng):
    """Proyección equirectangular centrada en el Loop, en km (x = este, y = norte).

    En los ~45 km del área de servicio el error frente a haversine es < 0,1 %, y permite
    usar distancia euclídea (y K-Means) con unidades interpretables.
    """
    lat0, lng0 = config.LOOP
    x = (np.asarray(lng) - lng0) * 111.320 * np.cos(np.radians(lat0))
    y = (np.asarray(lat) - lat0) * 110.574
    return np.c_[x, y]


def a_radianes(df, lat="lat", lng="lng"):
    """Matriz (n, 2) en radianes para usar con la métrica haversine de scikit-learn."""
    return np.radians(df[[lat, lng]].to_numpy())


def km_a_radianes(km: float) -> float:
    return km / config.RADIO_TIERRA_KM
