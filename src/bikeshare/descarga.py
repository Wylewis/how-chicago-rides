"""Descarga de los archivos mensuales de Divvy a la zona de aterrizaje (landing).

Cada zip se descarga una sola vez; se valida el tamaño contra el que declara S3,
se calcula su SHA-256 y se registra en un manifiesto. El manifiesto es el primer
eslabón del linaje: permite saber de qué archivo exacto viene cada fila de bronze.

Uso:  python -I -m bikeshare.descarga
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import shutil
import urllib.request
import zipfile
from pathlib import Path

from bikeshare import config


def _url(periodo: str) -> str:
    return f"{config.FUENTE_URL}/{periodo}-divvy-tripdata.zip"


def _tamano_remoto(url: str) -> int:
    req = urllib.request.Request(url, method="HEAD")
    with urllib.request.urlopen(req, timeout=60) as r:
        return int(r.headers["Content-Length"])


def _sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for bloque in iter(lambda: f.read(1 << 20), b""):
            h.update(bloque)
    return h.hexdigest()


def descargar(periodos: list[str] | None = None) -> list[dict]:
    periodos = periodos or config.PERIODOS
    config.LANDING_ZIPS.mkdir(parents=True, exist_ok=True)
    config.LANDING_CSV.mkdir(parents=True, exist_ok=True)
    manifiesto = []
    if config.MANIFEST.exists():
        manifiesto = json.loads(config.MANIFEST.read_text())
    previos = {m["periodo"]: m for m in manifiesto}

    for periodo in periodos:
        url = _url(periodo)
        destino = config.LANDING_ZIPS / f"{periodo}-divvy-tripdata.zip"
        esperado = _tamano_remoto(url)
        if not (destino.exists() and destino.stat().st_size == esperado):
            tmp = destino.with_suffix(".part")
            with urllib.request.urlopen(url, timeout=300) as r, tmp.open("wb") as f:
                shutil.copyfileobj(r, f, length=1 << 20)
            if tmp.stat().st_size != esperado:
                raise IOError(f"{url}: tamaño {tmp.stat().st_size} != {esperado}")
            tmp.rename(destino)
            print(f"descargado {destino.name} ({esperado/1e6:.1f} MB)")
        else:
            print(f"ya existe {destino.name}")

        # Extrae solo el CSV de datos (ignora carpetas __MACOSX y otros archivos)
        csv_destino = config.LANDING_CSV / f"{periodo}-divvy-tripdata.csv"
        if not csv_destino.exists():
            with zipfile.ZipFile(destino) as z:
                miembros = [
                    n for n in z.namelist()
                    if n.lower().endswith(".csv") and "__macosx" not in n.lower()
                ]
                if len(miembros) != 1:
                    raise ValueError(f"{destino.name}: se esperaba 1 CSV, hay {miembros}")
                with z.open(miembros[0]) as src, csv_destino.open("wb") as dst:
                    shutil.copyfileobj(src, dst, length=1 << 20)

        registro = previos.get(periodo, {})
        if registro.get("sha256_zip"):
            # Ya hay un hash registrado: el zip local debe ser exactamente el mismo archivo.
            # Si Divvy reemplazó el archivo, se frena para no mezclar versiones de la fuente.
            sha = _sha256(destino)
            if sha != registro["sha256_zip"]:
                raise ValueError(
                    f"{destino.name}: SHA-256 {sha[:12]}… distinto del registrado "
                    f"({registro['sha256_zip'][:12]}…). La fuente cambió: revisar antes de recargar "
                    "(ver gestión de cambios en docs/gobierno/README.md)."
                )
        if registro.get("bytes_zip") != esperado:
            registro = {
                "periodo": periodo,
                "url": url,
                "archivo_zip": destino.name,
                "archivo_csv": csv_destino.name,
                "bytes_zip": esperado,
                "sha256_zip": _sha256(destino),
                "descargado_utc": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
            }
        previos[periodo] = registro

    manifiesto = [previos[p] for p in sorted(previos)]
    config.MANIFEST.write_text(json.dumps(manifiesto, indent=2, ensure_ascii=False))
    return manifiesto


if __name__ == "__main__":
    for m in descargar():
        print(m["periodo"], m["bytes_zip"], m["sha256_zip"][:12])
