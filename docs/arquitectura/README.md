# Arquitectura de referencia

**Hito 3 – ¿Cómo se convierte esto en una plataforma que la empresa pueda sostener?**

![Arquitectura de referencia](arquitectura_referencia.svg)

El diagrama se genera con `python docs/arquitectura/generar_diagrama.py`. Convenciones:

* **Borde azul continuo:** construido y ejecutado en este proyecto.
* **Borde gris punteado:** propuesto, es decir, la arquitectura objetivo.
* **⚠ SPOF:** punto único de falla.
* **Flechas:** gris continuo para batch, naranja punteado para streaming y punteado fino para control y metadatos.

## 1. Recorrido de punta a punta

| Capa | Construido | Propuesto | Por qué |
|---|---|---|---|
| **Fuentes batch** | Viajes Divvy: CSV mensual en S3 público (12 meses, 6,3 M filas) | Clima (NOAA, diario), CRM de membresías | El clima es el principal factor de confusión del uso casual (cuaderno 05); el CRM permite pasar de "tipo de usuario" a "usuario" |
| **Fuentes streaming** | — | Telemetría GPS de e-bikes (eventos cada 10–30 s) y GBFS `station_status` (cada 60 s) | El rebalanceo se decide en minutos, no con un archivo mensual |
| **Ingesta batch** | `bikeshare/descarga.py`: HTTPS, verificación de tamaño, SHA-256 y `manifest.json`; contrato de esquema en bronze | Conectores para clima y CRM | Reproducibilidad: cada fila de bronze apunta a un zip con hash conocido |
| **Ingesta streaming** | — | Kafka (tópicos `gps-eventos` particionado por `bike_id` y `estado-estaciones` por `station_id`, replicación ×3) → Spark Structured Streaming → bronze en *append* con *checkpoints* | Kafka desacopla productores y consumidores y permite reprocesar; los *checkpoints* dan exactamente una vez sobre Delta |
| **Orquestación** | `run_pipeline.sh` ejecuta los cuadernos 01→11 en orden | Airflow o Databricks Workflows: reintentos, SLA, alertas, *backfill* | El script no reintenta ni alerta |
| **Almacenamiento** | Delta Lake en disco local, capas landing / bronze / silver / gold | Delta en object storage (S3/ADLS) con versionado | Mismo formato y código; cambia la ruta |
| **Procesamiento** | Spark 3.5 `local[*]` (18 núcleos) | Cluster Spark autoescalable | Ver §3 |
| **Analítica / ML** | OPTICS, Bisecting K-Means (MLlib), ACM/AFM; modelos versionados `seg-v1`, `seg-v2` | MLflow (registro, promoción, monitoreo de deriva) | La deriva v1→v2 se mide hoy a mano (cuaderno 04) |
| **Consumo** | Panel HTML con 6 indicadores; consultas OLAP en Spark SQL | SQL warehouse + BI; alertas de rebalanceo en tiempo real; API de segmentos para la app | Gerencia (panel), analistas (SQL), operaciones (alertas), producto (API) |
| **Gobierno** | Catálogo YAML → comentarios en Delta → `catalogo.md`; reglas DQ01–DQ09 con responsable; linaje de K2; roles; auditoría con el historial de Delta | Catálogo central con control de acceso (Unity Catalog u OpenMetadata), linaje automático (OpenLineage), monitoreo con guardia | Ver `docs/gobierno/README.md` |

### Flujo de datos

1. **Batch (construido):** Divvy S3 → `descarga.py` → landing (zip + CSV inmutables) →
   `bronze.viajes_raw` (texto tal cual, partición por mes, `OPTIMIZE`) → `silver.viajes`
   (tipos, reglas DQ, cuarentena) → cuadernos de segmentación → `silver.*` (zonas, segmentos,
   tipologías) → `gold` (estrella con `dim_segmento` SCD2 y agregados) → panel y OLAP.
2. **Streaming (propuesto):** GPS y GBFS → Kafka → Structured Streaming →
   `bronze.gps_eventos` / `bronze.estado_estaciones` → `silver` (sesiones de viaje
   reconstruidas, disponibilidad por estación y minuto) → `gold.disponibilidad_tiempo_real` →
   alertas de rebalanceo. Las mismas zonas y tipologías del batch etiquetan cada evento, así
   una alerta dice "Z01 Loop, estación de destino laboral, se llena en 25 min".

## 2. Puntos únicos de falla

| Componente | Estado | Qué pasa si falla | Mitigación propuesta |
|---|---|---|---|
| **Máquina local (cómputo + disco)** | Construido · SPOF | Se pierde el lakehouse y no hay procesamiento | Delta en object storage (durabilidad y versionado) y cómputo efímero en cluster: si un nodo cae, el job se reintenta y los datos no se pierden |
| **Driver de Spark** | Construido · SPOF (también en cluster) | El job en curso falla | Jobs idempotentes (bronze usa `replaceWhere` por mes; gold se reconstruye) y reintentos del orquestador; en streaming, reinicio desde el *checkpoint* |
| **`run_pipeline.sh`** | Construido · SPOF | Nadie se entera si un cuaderno falla a mitad | Orquestador con reintentos, alertas y SLA de frescura |
| **Fuente Divvy (S3 público)** | Externo · SPOF | No llega el mes nuevo, o llega con otro esquema | Landing inmutable (los meses ya descargados no dependen de la fuente); el contrato de esquema frena la carga si cambia el formato; alerta de frescura si el archivo no aparece en la fecha esperada |
| **Kafka** | Propuesto | Se pierden eventos GPS | Replicación ×3, `acks=all`, retención de 7 días para reprocesar |
| **Catálogo / metastore** | Construido sin servidor (las tablas se registran por ruta) | — | En el objetivo, el catálogo central debe tener alta disponibilidad; las tablas Delta siguen legibles por ruta aunque el catálogo caiga |

## 3. Cómo escala cada componente

| Componente | Cómo escala | Evidencia en el proyecto |
|---|---|---|
| **Almacenamiento Delta** | Horizontal y prácticamente ilimitado en object storage. La partición por mes limita lo que lee cada consulta; `OPTIMIZE` evita los archivos pequeños | Bronze: 238 → 12 archivos sin perder filas (cuaderno 01) |
| **Spark (batch)** | Horizontal: más ejecutores. Las transformaciones son por partición y los *joins* con dimensiones chicas usan *broadcast* | El pipeline completo corre en una máquina; con 10× datos se agregan nodos sin cambiar código |
| **Clustering (MLlib)** | Bisecting K-Means escala lineal en n | Pendiente log-log del tiempo frente a n y aceleración con particiones (cuaderno 04, §5) |
| **ACM / AFM** | Corren sobre una muestra (ACM, 200 mil viajes) o sobre estaciones (AFM, 957 filas): su costo no crece con los viajes | Los perfiles se validan después contra los 6,1 M de viajes con Spark (cuaderno 05, §6) |
| **Kafka** | Horizontal por particiones; los grupos de consumidores reparten la carga | Propuesto: particionar por `bike_id` mantiene el orden por bici |
| **Structured Streaming** | Más núcleos o micro-lotes más grandes; el *autoscaling* del cluster sigue la carga horaria (picos 8 h y 17 h) | Propuesto |
| **Gold / consumo** | Los agregados son chicos (miles de filas), así que el panel no escala con los viajes. Un SQL warehouse con caché atiende a muchos usuarios | `agg_panel_mes` tiene unas pocas miles de filas frente a 6,1 M en `fact_viajes` |
| **Panel** | HTML estático: se sirve desde un CDN, sin servidor | 1 archivo autocontenido |

## 4. Decisiones de diseño

* **Lakehouse con Delta en vez de un data warehouse aparte.** Una sola copia de los datos sirve
  para ML (Spark), SQL y el panel. Delta aporta ACID, `MERGE` (necesario para el SCD2),
  *time travel* (necesario para los incidentes) y `OPTIMIZE`.
* **Bronze como texto.** Ninguna conversión de tipos puede perder datos en la ingesta. Los
  errores se registran en silver con una regla.
* **Gold como estrella.** El negocio pregunta por estación, zona, mes, segmento y usuario: las
  dimensiones son las preguntas. El grano viaje permite cualquier agregado.
* **Panel autocontenido.** No requiere licencia ni servidor, y los números se concilian contra
  `fact_viajes` cada vez que se genera.
