# Inteligencia de movilidad para bicicletas compartidas · Divvy Chicago

Proyecto integrador de Ingeniería de Datos. Con datos públicos reales de **Divvy (Chicago,
nov-2025 a oct-2026, 6,3 M de viajes)** se construye un pipeline de punta a punta. Empieza en la
descarga verificada, sigue con un lakehouse Delta (bronze / silver / gold), segmentación
(DBSCAN / OPTICS, Spark MLlib, ACM, AFM) y un modelo estrella con SCD2, y termina en un panel
para la gerencia, la arquitectura de referencia y el gobierno de datos.

**Informe final:** [`docs/informe_final_divvy.pdf`](docs/informe_final_divvy.pdf) (37 páginas). **Panel:**
[`panel/panel_gerencia.html`](panel/panel_gerencia.html) (se abre con doble clic).

| Hito | Pregunta de negocio | Dónde |
|---|---|---|
| 1. Segmentación | ¿Qué tipos de usuarios y qué zonas de la ciudad tienen comportamientos distintos? | Cuadernos `03`–`07` |
| 2. Almacenamiento analítico | ¿Cómo consume la gerencia estos segmentos y estos datos de forma confiable? | Cuadernos `01`, `02`, `08`–`10`, `panel/` |
| 3. Arquitectura y gobierno | ¿Cómo se convierte esto en una plataforma que la empresa pueda sostener? | `docs/arquitectura`, `docs/gobierno`, cuaderno `11` |

## Cómo ejecutarlo

Requisitos: macOS o Linux, Java 17 y [uv](https://docs.astral.sh/uv/). Unos 2 GB libres.

```bash
uv venv .venv --python 3.11
```

```bash
uv pip install --python .venv/bin/python -r requirements.txt && uv pip install --python .venv/bin/python -e .
```

```bash
./run_pipeline.sh
```

`run_pipeline.sh` descarga los 12 meses (≈250 MB, se omite lo ya descargado) y ejecuta los 11
cuadernos en orden con `nbconvert`. Corta en el primer error y deja el log en `data/logs/`.
Para correr solo algunos: `./run_pipeline.sh 08_gold_modelo_dimensional 09_olap`. En una
laptop de 18 núcleos y 24 GB, la corrida completa desde un lakehouse vacío tardó 24 minutos.
El cuaderno 04 (clustering sobre 6,1 M de viajes, con pruebas de escalado) se lleva 20 de ellos.
El panel es un HTML autocontenido; si el navegador no lo abre con doble clic, servirlo con
`python3 -m http.server --directory panel` y abrir `http://localhost:8000/panel_gerencia.html`.

**Reproducibilidad:** versiones fijadas en `requirements.txt` (Python 3.11.16, PySpark 3.5.10,
Delta 3.3.3), semilla única `SEED = 42` en `src/bikeshare/config.py` y muestras deterministas
(hash de `ride_id`). Cada cuaderno imprime al inicio las versiones con que se ejecutó, y los
cuadernos `.ipynb` se entregan ejecutados.

## Estructura

```
├── run_pipeline.sh              # orquestación de punta a punta
├── requirements.txt             # entorno fijado
├── src/bikeshare/               # código compartido (config, Spark/Delta, geo, zonas, segmentos, calendario)
├── notebooks/                   # .py (fuente, formato jupytext) + .ipynb ejecutados
│   ├── 01_bronze                # ingesta cruda, contrato de esquema, OPTIMIZE
│   ├── 02_silver                # tipos, reglas DQ01–DQ09, cuarentena, maestro de estaciones, time travel
│   ├── 03_clustering_espacial   # k-distancia, DBSCAN, OPTICS vs K-Means, sensibilidad, ruido → zonas
│   ├── 04_clustering_spark      # Bisecting K-Means en MLlib, 4 métricas, estabilidad, escalado, v1/v2
│   ├── 05_acm                   # ACM: categorías raras, ejes, contribuciones, perfiles, validación
│   ├── 06_afm                   # AFM: 3 grupos, pesos, Lg/RV, puntos parciales, tipologías
│   ├── 07_segmentos_negocio     # nombre, acción, impacto (bajo/base/alto), riesgo y prioridad
│   ├── 08_gold_modelo_dimensional  # estrella, dimensiones con rol, SCD2 con MERGE, agregados
│   ├── 09_olap                  # roll-up, drill-down, slice, dice, pivot y pregunta de negocio
│   ├── 10_panel                 # KPI, conciliación y generación del panel HTML
│   └── 11_gobierno              # catálogo y linaje generados, calidad, auditoría
├── panel/panel_gerencia.html    # panel autocontenido (se abre con doble clic)
├── docs/arquitectura/           # diagrama de referencia (SVG) y decisiones
├── docs/gobierno/               # roles, reglas, incidentes, cambios; catálogo y linaje generados
├── docs/informe_final_divvy.pdf # informe final del proyecto
├── reports/                     # figuras, métricas (CSV) y modelos versionados
└── data/                        # landing + lakehouse Delta (no versionado; lo crea el pipeline)
```

## Rúbrica → evidencia

| Criterio | Evidencia principal |
|---|---|
| **Clustering espacial (DBSCAN/OPTICS vs K-Means)** | `03`: eps y minPts con el gráfico de k-distancia; DBSCAN con un solo eps falla (gigante o 55 % de ruido); el gráfico de alcanzabilidad de OPTICS separa densidades distintas (14 núcleos); comparación cuantitativa con K-Means (parte 4 de 14 núcleos, radio p95 7,8 km frente a 3,3 km); sensibilidad con grillas para DBSCAN y OPTICS; ruido leído como borde, periferia y estaciones aisladas |
| **Clustering escalable en Spark MLlib** | `04`: Bisecting K-Means sobre los 6,1 M de viajes; k = 2…10 con silueta, Davies-Bouldin, Calinski-Harabasz e inercia; discusión de por qué no coinciden; estabilidad con otras semillas y con K-Means; tiempo al escalar por volumen y por paralelismo |
| **ACM** | `05`: tratamiento de categorías raras (fusión y ventilación, mostrando el eje que generan si no se tratan); retención con 1/Q, Benzécri y codo; contribuciones y cos²; perfiles nombrados; suplementarias; validación con *lift* sobre los datos completos; asociación frente a causalidad con estratificación |
| **AFM** | `06`: 3 grupos (temporal, usuarios, espacio y flujos), pesos 1/λ₁ justificados, contribución de cada grupo, Lg y RV interpretados, puntos parciales, comparación con un ACP sin ponderar y con el ACM, tipologías de estación |
| **Interpretación y reproducibilidad** | `07`: cada segmento con nombre, acción, KPI, responsable, impacto bajo/base/alto y riesgo, priorizado; entorno y semillas fijados; `run_pipeline.sh` de punta a punta |
| **Lakehouse medallion** | `01`: bronze crudo con linaje y contrato; 238 → 12 archivos con `OPTIMIZE`. `02`: 9 reglas documentadas, cuarentena auditable, viajes sin estación de destino conservados (20 %), incidente simulado y `RESTORE` con *time travel* |
| **Modelo dimensional** | `08`: grano viaje; `fact_viajes` + `dim_tiempo`, `dim_estacion`, `dim_usuario`, `dim_bicicleta`, `dim_segmento` con claves sustitutas; dimensión con rol (origen/destino) con vistas y miembros especiales; `dim_segmento` SCD2 con `MERGE`; consulta que prueba que el informe histórico no cambia y contrafáctico tipo 1 |
| **Consultas OLAP** | `09`: roll-up (`ROLLUP`), drill-down, slice, dice, pivot origen-destino y la pregunta "¿dónde y cuándo convertir casuales en miembros?" en 4 pasos con interpretación |
| **Panel** | `panel/panel_gerencia.html`: 6 KPI con definición, fuente y fecha visibles; filtros por tiempo, zona, segmento y usuario; recuadro "Para decidir"; estaciones a rebalancear; conciliado contra `fact_viajes` (`10`) |
| **Diagrama de arquitectura** | `docs/arquitectura`: fuentes batch y GPS en streaming, ingesta, capas, consumo y gobierno con flujos; construido frente a propuesto; SPOF marcados; escalado por componente |
| **Gobierno de datos** | `docs/gobierno`: catálogo (YAML → Delta → `catalogo.md`), linaje de K2 con conteos, owner y steward por dominio, RACI, reglas con responsables, proceso de incidentes y gestión de cambios |

## Resultados principales (corrida final)

**Datos y calidad**
* Se ingirieron 6.294.451 filas crudas. El 2,5 % (159.707) fue a cuarentena, casi todo por la
  regla DQ05 (viajes de menos de 60 s). Quedaron 6.134.616 viajes en la ventana de análisis.
* El 20 % de los viajes termina fuera de una estación (bicis eléctricas). Se conservan y se les
  asigna zona por coordenadas. Las 9 reglas de calidad están en estado OK.

**Zonas (OPTICS)**
* 14 núcleos densos (Loop, Lakeview, Wicker Park, Lincoln Park, West Loop, Hyde Park, Evanston…)
  con el 55 % de las estaciones y el 63 % de los viajes.
* El ruido se leyó como información: el **borde** (25 % de las estaciones, 29 % de los viajes),
  la **periferia** (20 %, 8 %) y **41 estaciones aisladas** (0,3 % de los viajes).
* K-Means parte 4 de los 14 núcleos y estira su radio p95 a 7,8 km (OPTICS: 3,3 km).

**Segmentos de viaje (Spark MLlib, 6,1 M de viajes)**
* La regla explícita da k = 8: *commute* matutino corto (25 %), regreso de tarde corto en
  barrios (16 %), paseo de tarde en barrios (13 %), regreso de tarde corto en el centro (13 %),
  regreso de tarde largo en el centro (12 %), paseo de fin de semana (10 %), *commute* matutino
  largo (9 %) y paseo de ida y vuelta (2,6 %).
* Estabilidad moderada: ARI de 0,57 a 0,63 con otras semillas. El núcleo de cada segmento es
  robusto y lo que se mueve son las fronteras entre los segmentos de tarde.
* El modelo con datos hasta julio (v1) y el de 12 meses (v2) encuentran los mismos 8 segmentos.

**ACM y AFM**
* ACM: 3 ejes reúnen el 86 % de la inercia corregida de Benzécri: largo del viaje, paseo frente
  a trayecto útil, y casual sin dock frente a miembro con dock.
* La validación sobre los datos completos confirma ida y vuelta → casual (*lift* 1,81) y
  descarta centro → casual (0,98).
* La estratificación muestra que en días laborables de invierno los casuales viajan igual que
  los miembros (cociente de duraciones 0,99).
* AFM: los tres grupos aportan información propia (RV de 0,16 a 0,27).
* Cinco tipologías de estación: centro laboral (142 estaciones, 28 % de los viajes),
  residencial, urbana mixta, recreativa/turística y periférica de baja intensidad.

**Acciones priorizadas** (supuestos explícitos en `config.py`, escenarios bajo/base/alto)
* Las dos primeras son la conversión de casuales en el Loop y una membresía con minutos de
  e-bike para los regresos de tarde desde el centro: unos 220.000 USD al año en el escenario base.
* Siguen el pase de fin de semana, más e-bikes y puntos en barrios (por cobertura y equidad) y
  el rebalanceo de la mañana (que se mide por retención de miembros).

**Gold, OLAP y panel**
* La estrella tiene 6.134.616 hechos y todos los controles entre capas pasan.
* Con `dim_segmento` como SCD2, el informe del primer trimestre es idéntico antes y después del
  recálculo; con un tipo 1 cambiarían 3.405 viajes.
* OLAP: el 40,7 % de los viajes casuales en días laborables tiene patrón de *commute*, y el Loop
  reúne el 43 % de ellos. Las estaciones turísticas de esa lista se excluyen de la campaña de
  membresía.
* Panel, conciliado contra `fact_viajes`:

| K1 Viajes | K2 % miembros | K3 Duración media | K4 % eléctrica | K5 % fuera de estación | K6 Estaciones con desbalance en la mañana |
|---|---|---|---|---|---|
| 6.134.616 | 64,7 % | 14,2 min | 71,3 % | 20,6 % | 115 |

## Limitaciones

* Los datos de Divvy son **anónimos**: los segmentos son de viajes, no de personas, y
  `dim_usuario` tiene grano de tipo de usuario. Con el CRM pasaría a una fila por cliente sin
  cambiar la tabla de hechos.
* Los impactos en USD dependen de **supuestos** (tarifas, conversión, viajes perdidos) que deben
  validarse. Las acciones se proponen como pilotos con grupo de control, para medir el efecto
  causal en vez de suponerlo.
* La ingesta en streaming (GPS, GBFS), el orquestador y el catálogo central están
  **propuestos** en la arquitectura, no construidos. El diagrama marca qué está construido y
  qué no.
