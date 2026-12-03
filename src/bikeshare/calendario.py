"""Calendario de análisis: feriados de Illinois, franjas horarias y estaciones del año.

Se usa en silver (tipo de día) y en gold (dim_tiempo), así ambas capas comparten la
misma definición de "fin de semana o feriado" y de "franja horaria".
"""

from __future__ import annotations

import holidays
import pandas as pd

FRANJAS = [  # (hora_desde, hora_hasta_inclusive, nombre)
    (0, 5, "Madrugada (0-5)"),
    (6, 9, "Pico mañana (6-9)"),
    (10, 15, "Mediodía (10-15)"),
    (16, 19, "Pico tarde (16-19)"),
    (20, 23, "Noche (20-23)"),
]


def franja_horaria(hora: int) -> str:
    for desde, hasta, nombre in FRANJAS:
        if desde <= hora <= hasta:
            return nombre
    raise ValueError(hora)


def estacion_del_anio(mes: int) -> str:
    # Hemisferio norte (Chicago)
    return {12: "Invierno", 1: "Invierno", 2: "Invierno",
            3: "Primavera", 4: "Primavera", 5: "Primavera",
            6: "Verano", 7: "Verano", 8: "Verano"}.get(mes, "Otoño")


def tabla_fechas(desde: str, hasta: str) -> pd.DataFrame:
    """Una fila por fecha con atributos de calendario y feriados de EE. UU./Illinois."""
    fechas = pd.date_range(desde, hasta, freq="D")
    feriados = holidays.country_holidays("US", subdiv="IL", years=sorted({f.year for f in fechas}))
    df = pd.DataFrame({"fecha": fechas.date})
    df["anio"] = fechas.year
    df["trimestre"] = fechas.quarter
    df["mes"] = fechas.month
    df["anio_mes"] = fechas.strftime("%Y-%m")
    df["nombre_mes"] = fechas.month.map(
        {1: "Ene", 2: "Feb", 3: "Mar", 4: "Abr", 5: "May", 6: "Jun",
         7: "Jul", 8: "Ago", 9: "Sep", 10: "Oct", 11: "Nov", 12: "Dic"}
    )
    df["semana_iso"] = fechas.isocalendar().week.to_numpy()
    df["dia_semana_num"] = fechas.dayofweek + 1  # 1 = lunes
    df["dia_semana"] = df["dia_semana_num"].map(
        {1: "Lunes", 2: "Martes", 3: "Miércoles", 4: "Jueves", 5: "Viernes", 6: "Sábado", 7: "Domingo"}
    )
    df["es_feriado"] = [f in feriados for f in fechas.date]
    df["nombre_feriado"] = [feriados.get(f) for f in fechas.date]
    df["es_fin_de_semana"] = df["dia_semana_num"] >= 6
    df["tipo_dia"] = (df["es_fin_de_semana"] | df["es_feriado"]).map(
        {True: "Fin de semana/feriado", False: "Laborable"}
    )
    df["estacion_anio"] = df["mes"].map(estacion_del_anio)
    return df
