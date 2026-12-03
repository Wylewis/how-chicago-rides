#!/usr/bin/env bash
# Ejecuta el pipeline de punta a punta (o los cuadernos indicados).
#   ./run_pipeline.sh              -> descarga + todos los cuadernos en orden
#   ./run_pipeline.sh 08_gold 09_olap   -> solo esos cuadernos
set -euo pipefail
cd "$(dirname "$0")"
BIN=.venv/bin
mkdir -p data/logs

TODOS=(
  01_bronze
  02_silver
  03_clustering_espacial
  04_clustering_spark
  05_acm
  06_afm
  07_segmentos_negocio
  08_gold_modelo_dimensional
  09_olap
  10_panel
  11_gobierno
)

if [ $# -gt 0 ]; then
  CUADERNOS=("$@")
else
  echo ">> 00 descarga (landing)"
  "$BIN/python" -I -m bikeshare.descarga
  CUADERNOS=("${TODOS[@]}")
fi

for nb in "${CUADERNOS[@]}"; do
  echo ">> $nb  ($(date '+%H:%M:%S'))"
  "$BIN/jupytext" --to ipynb "notebooks/$nb.py" -q
  # --allow-errors guarda el cuaderno con sus salidas aunque una celda falle; después se
  # revisa si hubo errores y, si los hubo, se corta el pipeline.
  "$BIN/jupyter" nbconvert --to notebook --execute --inplace --allow-errors \
    --ExecutePreprocessor.timeout=7200 "notebooks/$nb.ipynb" > "data/logs/$nb.log" 2>&1
  if grep -q '"output_type": "error"' "notebooks/$nb.ipynb"; then
    echo "!! $nb terminó con error (ver la celda con error en notebooks/$nb.ipynb y data/logs/$nb.log)"
    "$BIN/python" - "notebooks/$nb.ipynb" <<'PY'
import json, sys
nb = json.load(open(sys.argv[1]))
for i, c in enumerate(nb["cells"]):
    for o in c.get("outputs", []):
        if o.get("output_type") == "error":
            print(f"   celda {i}: {o['ename']}: {o['evalue'][:300]}")
PY
    exit 1
  fi
done
echo ">> listo ($(date '+%H:%M:%S'))"
