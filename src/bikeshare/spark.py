"""Sesión de Spark con Delta Lake y helpers del lakehouse (rutas, escritura, catálogo).

Las tablas se guardan por ruta (data/lakehouse/<capa>/<tabla>) y en cada sesión se
registran como tablas externas en las bases `bronze`, `silver` y `gold`, de modo
que las consultas se escriben como `SELECT ... FROM gold.fact_viajes`.
"""

from __future__ import annotations

import os
import subprocess
from pathlib import Path

import yaml

from bikeshare import config

CAPAS = {"bronze": config.BRONZE, "silver": config.SILVER, "gold": config.GOLD}


def _java_home() -> str | None:
    if os.environ.get("JAVA_HOME"):
        return os.environ["JAVA_HOME"]
    candidatos = [
        "/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home",
        "/usr/local/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home",
    ]
    for c in candidatos:
        if Path(c).exists():
            return c
    try:
        return subprocess.check_output(["/usr/libexec/java_home", "-v", "17"], text=True).strip()
    except Exception:
        return None


def get_spark(app: str = "bikeshare"):
    """Crea (o reutiliza) la SparkSession local con Delta Lake configurado."""
    import sys

    jh = _java_home()
    if jh:
        os.environ["JAVA_HOME"] = jh
    # Los workers de Python deben usar el mismo intérprete que el driver (el del venv).
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.appName(app)
        .master("local[*]")
        .config("spark.driver.memory", config.SPARK_DRIVER_MEMORY)
        .config("spark.sql.shuffle.partitions", config.SPARK_SHUFFLE_PARTITIONS)
        .config("spark.sql.adaptive.enabled", "true")
        # Los timestamps de Divvy son hora local de Chicago sin zona: se tratan como
        # "hora de reloj" fijando la sesión en UTC para que Spark no los desplace.
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.databricks.delta.schema.autoMerge.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.warehouse.dir", str(config.DATA / "spark-warehouse"))
    )
    # Si los jars de Delta ya están en la caché de Ivy se usan directo (sin resolver en Maven).
    from importlib.metadata import version

    v = version("delta-spark")
    jars = sorted((Path.home() / ".ivy2" / "jars").glob("*.jar"))
    delta_jars = [j for j in jars if j.name.startswith("io.delta_") and v in j.name]
    delta_jars += [j for j in jars if j.name.startswith("org.antlr_antlr4-runtime")]
    if len(delta_jars) >= 3:
        builder = builder.config("spark.jars", ",".join(str(j) for j in delta_jars))
        spark = builder.getOrCreate()
    else:
        spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    registrar_tablas(spark)
    return spark


def ruta(capa: str, tabla: str) -> str:
    return str(CAPAS[capa] / tabla)


def registrar_tablas(spark) -> list[str]:
    """Registra como tablas externas todas las tablas Delta existentes en el lakehouse."""
    registradas = []
    for capa, base in CAPAS.items():
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {capa}")
        if not base.exists():
            continue
        for d in sorted(base.iterdir()):
            if any((d / "_delta_log").glob("*.json")):
                spark.sql(f"CREATE TABLE IF NOT EXISTS {capa}.{d.name} USING DELTA LOCATION '{d}'")
                registradas.append(f"{capa}.{d.name}")
    if "gold.dim_estacion" in registradas:
        crear_vistas_de_rol(spark)
    return registradas


def crear_vistas_de_rol(spark):
    """Vistas de la dimensión con rol: una sola dim_estacion física, dos roles (origen y destino).

    Cada vista renombra las columnas con el prefijo del rol, para que una consulta que use
    ambos roles no tenga ambigüedad (origen_zona_nombre frente a destino_zona_nombre).
    """
    cols = [c for c in spark.table("gold.dim_estacion").columns]
    for rol in ("origen", "destino"):
        sel = ", ".join(f"{c} AS {rol}_{c}" if c != "estacion_key" else f"estacion_key AS estacion_{rol}_key" for c in cols)
        spark.sql(f"CREATE OR REPLACE TEMP VIEW dim_estacion_{rol} AS SELECT {sel} FROM gold.dim_estacion")


def _catalogo() -> dict:
    if config.CATALOGO_YAML.exists():
        return yaml.safe_load(config.CATALOGO_YAML.read_text()) or {}
    return {}


def con_comentarios(df, nombre_completo: str):
    """Adjunta como metadata de columna las descripciones del catálogo (quedan en el log de Delta)."""
    tabla = (_catalogo().get("tablas") or {}).get(nombre_completo) or {}
    columnas = tabla.get("columnas") or {}
    for c in df.columns:
        if c in columnas:
            df = df.withMetadata(c, {"comment": str(columnas[c])})
    return df


def escribir_delta(
    df,
    capa: str,
    tabla: str,
    modo: str = "overwrite",
    particion: list[str] | None = None,
    reemplazar_esquema: bool = True,
    n_archivos: int | None = None,
):
    """Escribe un DataFrame como tabla Delta, con comentarios del catálogo, y la registra.

    Para evitar archivos pequeños: si la tabla está particionada se escribe un archivo por
    partición; si se indica `n_archivos`, se reparte en esa cantidad.
    """
    from pyspark.sql import functions as F

    spark = df.sparkSession
    nombre = f"{capa}.{tabla}"
    df = con_comentarios(df, nombre)
    if n_archivos:
        df = df.repartition(n_archivos)
    elif particion:
        df = df.repartition(*[F.col(p) for p in particion])
    w = df.write.format("delta").mode(modo)
    if modo == "overwrite" and reemplazar_esquema:
        w = w.option("overwriteSchema", "true")
    if particion:
        w = w.partitionBy(*particion)
    w.save(ruta(capa, tabla))
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {capa}")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {nombre} USING DELTA LOCATION '{ruta(capa, tabla)}'")
    descripcion = ((_catalogo().get("tablas") or {}).get(nombre) or {}).get("descripcion")
    if descripcion:
        desc = str(descripcion).replace("'", "’").strip()
        spark.sql(f"ALTER TABLE {nombre} SET TBLPROPERTIES ('comment' = '{desc}')")
    return nombre


def detalle(spark, nombre: str) -> dict:
    """Número de archivos, tamaño y versión de una tabla Delta."""
    d = spark.sql(f"DESCRIBE DETAIL {nombre}").collect()[0].asDict()
    version = spark.sql(f"DESCRIBE HISTORY {nombre} LIMIT 1").collect()[0]["version"]
    return {
        "tabla": nombre,
        "archivos": d["numFiles"],
        "mb": round(d["sizeInBytes"] / 1e6, 1),
        "mb_por_archivo": round(d["sizeInBytes"] / 1e6 / max(d["numFiles"], 1), 2),
        "particiones": d["partitionColumns"],
        "version": version,
    }


def info_entorno() -> dict:
    """Versiones del entorno, para dejar fijado con qué se ejecutó cada cuaderno."""
    import platform
    import sys

    import numpy
    import pandas
    import pyspark
    import sklearn

    out = {
        "python": sys.version.split()[0],
        "plataforma": platform.platform(),
        "pyspark": pyspark.__version__,
        "numpy": numpy.__version__,
        "pandas": pandas.__version__,
        "scikit-learn": sklearn.__version__,
        "seed": config.SEED,
    }
    try:
        from importlib.metadata import version

        out["delta-spark"] = version("delta-spark")
        out["prince"] = version("prince")
    except Exception:
        pass
    return out
