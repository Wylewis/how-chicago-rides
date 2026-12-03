"""Barrios de referencia para poner nombre a las zonas espaciales.

Coordenadas aproximadas del centro de cada barrio / community area de Chicago (y
Evanston / Oak Park). Solo se usan para nombrar un cluster por el barrio de referencia
más cercano a su centroide: el nombre es orientativo ("≈ Lincoln Park"), no un límite
administrativo.
"""

from __future__ import annotations

import numpy as np

from bikeshare.geo import haversine_km

BARRIOS = {
    "Loop": (41.8786, -87.6298),
    "River North / Streeterville": (41.8960, -87.6290),
    "West Loop": (41.8820, -87.6560),
    "South Loop": (41.8600, -87.6260),
    "Old Town / Gold Coast": (41.9080, -87.6350),
    "Lincoln Park": (41.9210, -87.6480),
    "Lakeview": (41.9430, -87.6540),
    "North Center": (41.9560, -87.6790),
    "Lincoln Square": (41.9710, -87.6880),
    "Uptown": (41.9660, -87.6560),
    "Edgewater": (41.9870, -87.6610),
    "Rogers Park": (42.0090, -87.6670),
    "West Ridge": (41.9990, -87.6920),
    "Evanston": (42.0450, -87.6880),
    "Logan Square": (41.9230, -87.7090),
    "Wicker Park / West Town": (41.8990, -87.6760),
    "Humboldt Park": (41.9010, -87.7210),
    "Avondale": (41.9390, -87.7110),
    "Irving Park": (41.9530, -87.7360),
    "Albany Park": (41.9680, -87.7230),
    "Pilsen": (41.8540, -87.6660),
    "Bridgeport": (41.8380, -87.6510),
    "Chinatown": (41.8520, -87.6330),
    "Bronzeville": (41.8250, -87.6180),
    "Kenwood": (41.8090, -87.5970),
    "Hyde Park": (41.7940, -87.5940),
    "Woodlawn": (41.7800, -87.5990),
    "South Shore": (41.7610, -87.5760),
    "Englewood": (41.7790, -87.6450),
    "Chatham": (41.7410, -87.6130),
    "Little Village": (41.8440, -87.7130),
    "Garfield Park": (41.8810, -87.7020),
    "Austin": (41.8940, -87.7650),
    "Oak Park": (41.8850, -87.7850),
}


def barrio_mas_cercano(lat: float, lng: float) -> tuple[str, float]:
    nombres = list(BARRIOS)
    coords = np.array([BARRIOS[n] for n in nombres])
    d = haversine_km(lat, lng, coords[:, 0], coords[:, 1])
    i = int(np.argmin(d))
    return nombres[i], float(d[i])
