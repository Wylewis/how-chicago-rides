# Catálogo de datos (generado)

Generado por `notebooks/11_gobierno.ipynb` el 2026-11-28 16:48 UTC a partir de `docs/gobierno/catalogo.yaml` y de los metadatos de Delta. No editar a mano: editar el YAML y volver a ejecutar.

## Dominios y responsables

| dominio | descripción | data owner | data steward |
|---|---|---|---|
| viajes | Viajes realizados en el sistema (uso del servicio). | Gerencia de Operaciones | Analista de datos de Operaciones |
| estaciones | Red física (estaciones, zonas, tipologías) y flujos entre estaciones. | Gerencia de Planificación de Red | Analista GIS de Red |
| segmentacion | Segmentos de comportamiento, modelos y acciones comerciales asociadas. | Gerencia de Marketing y Crecimiento | Científico/a de datos de Clientes |
| indicadores | Indicadores y agregados que consume la gerencia. | Dirección General (comité de gerencia) | Analista BI |

Custodio técnico de todas las tablas: Equipo de Ingeniería de Datos (opera el lakehouse; no decide sobre el contenido).

## Tablas

| tabla | dominio | data_owner | grano | clasificacion | filas | archivos | mb | % columnas documentadas | version_delta | actualizado_utc |
|---|---|---|---|---|---|---|---|---|---|---|
| bronze.viajes_raw | viajes | Gerencia de Operaciones | Una fila por línea del CSV fuente (puede haber duplicados entre meses). | Pública (datos abiertos de Divvy) | 6294451 | 12 | 306.3 | 100.0 | 12 | 2026-11-28 16:24 |
| silver.dq_resultados | viajes | Gerencia de Operaciones | Una regla en una ejecución. | Interna | 9 | 1 | 0.0 | 67.0 | 1 | 2026-11-28 16:25 |
| silver.estaciones | estaciones | Gerencia de Planificación de Red | Una estación (estacion_id). | Pública | 2026 | 1 | 0.1 | 67.0 | 1 | 2026-11-28 16:25 |
| silver.estaciones_tipologia | estaciones | Gerencia de Planificación de Red | Una estación activa. | Interna | 957 | 1 | 0.0 | 0.0 | 1 | 2026-11-28 16:46 |
| silver.estaciones_zonas | estaciones | Gerencia de Planificación de Red | Una estación. | Interna | 2026 | 1 | 0.1 | 36.0 | 1 | 2026-11-28 16:25 |
| silver.segmentos_modelo | segmentacion | Gerencia de Marketing y Crecimiento | Un segmento en una versión de modelo. | Interna | 16 | 1 | 0.0 | 0.0 | 1 | 2026-11-28 16:46 |
| silver.segmentos_negocio | segmentacion | Gerencia de Marketing y Crecimiento | Un segmento vigente. | Interna (contiene supuestos comerciales) | 8 | 1 | 0.0 | 0.0 | 1 | 2026-11-28 16:47 |
| silver.viajes | viajes | Gerencia de Operaciones | Un viaje (ride_id único). | Pública | 6134744 | 13 | 317.5 | 100.0 | 3 | 2026-11-28 16:25 |
| silver.viajes_cuarentena | viajes | Gerencia de Operaciones | Una fila de bronze rechazada. | Pública | 159707 | 12 | 8.5 | 15.0 | 1 | 2026-11-28 16:25 |
| silver.viajes_segmentos | segmentacion | Gerencia de Marketing y Crecimiento | Un viaje en una versión de modelo. | Interna | 9918935 | 2 | 148.0 | 0.0 | 1 | 2026-11-28 16:46 |
| silver.zonas | estaciones | Gerencia de Planificación de Red | Una zona. | Interna | 17 | 1 | 0.0 | 0.0 | 1 | 2026-11-28 16:25 |
| gold.agg_estacion_segmento_mes | indicadores | Dirección General (comité de gerencia) | Estación de origen × segmento × mes. | Interna | 85063 | 2 | 2.1 | 100.0 | 1 | 2026-11-28 16:47 |
| gold.agg_flujo_estacion_mes | estaciones | Gerencia de Planificación de Red | Estación × mes. | Interna | 17565 | 1 | 0.3 | 100.0 | 1 | 2026-11-28 16:47 |
| gold.agg_panel_mes | indicadores | Dirección General (comité de gerencia) | Mes × zona × segmento × usuario × bici. | Interna | 5805 | 1 | 0.2 | 100.0 | 1 | 2026-11-28 16:47 |
| gold.dim_bicicleta | viajes | Gerencia de Operaciones | Un tipo de bicicleta. | Pública | 3 | 1 | 0.0 | 100.0 | 1 | 2026-11-28 16:47 |
| gold.dim_estacion | estaciones | Gerencia de Planificación de Red | Una estación o miembro especial. | Pública | 2044 | 1 | 0.1 | 100.0 | 1 | 2026-11-28 16:47 |
| gold.dim_segmento | segmentacion | Gerencia de Marketing y Crecimiento | Una versión de un segmento. | Interna | 17 | 1 | 0.0 | 100.0 | 2 | 2026-11-28 16:47 |
| gold.dim_tiempo | indicadores | Dirección General (comité de gerencia) | Una hora de un día. | Pública | 8784 | 1 | 0.0 | 100.0 | 1 | 2026-11-28 16:47 |
| gold.dim_usuario | viajes | Gerencia de Operaciones | Un tipo de usuario. | Pública | 2 | 1 | 0.0 | 100.0 | 1 | 2026-11-28 16:47 |
| gold.fact_viajes | viajes | Gerencia de Operaciones | Un viaje dentro de la ventana de análisis. | Interna | 6134616 | 12 | 158.0 | 100.0 | 3 | 2026-11-28 16:47 |
| gold.kpi_definiciones | indicadores | Dirección General (comité de gerencia) | Un indicador. | Interna | 6 | 1 | 0.0 | 100.0 | 1 | 2026-11-28 16:48 |

## Detalle por tabla

### `bronze.viajes_raw`

Copia fiel de los CSV mensuales de Divvy, todas las columnas como texto, más columnas de linaje.

- **Grano:** Una fila por línea del CSV fuente (puede haber duplicados entre meses).
- **Clave:** ninguna (bronze no deduplica)
- **Particion:** _periodo
- **Actualizacion:** Mensual, al publicarse el archivo de Divvy
- **Clasificacion:** Pública (datos abiertos de Divvy)
- **Retencion:** Indefinida (permite reprocesar todo)

| columna | tipo | descripción |
|---|---|---|
| ride_id | string | Identificador del viaje asignado por Divvy (texto, tal cual la fuente). |
| rideable_type | string | Tipo de vehículo según la fuente (classic_bike, electric_bike, electric_scooter). |
| started_at | string | Fecha y hora de inicio, hora local de Chicago, texto sin tipar. |
| ended_at | string | Fecha y hora de fin, hora local de Chicago, texto sin tipar. |
| start_station_name | string | Nombre de la estación de origen; vacío si la bici no salió de un dock. |
| start_station_id | string | Identificador de la estación de origen (formato CHIxxxxx). |
| end_station_name | string | Nombre de la estación de destino; vacío si terminó fuera de un dock. |
| end_station_id | string | Identificador de la estación de destino. |
| start_lat | string | Latitud de origen (texto). Redondeada a 0,01° en viajes sin estación. |
| start_lng | string | Longitud de origen (texto). |
| end_lat | string | Latitud de destino (texto). |
| end_lng | string | Longitud de destino (texto). |
| member_casual | string | Tipo de usuario según la fuente (member, casual). |
| _archivo_origen | string | Nombre del zip del que proviene la fila (ver data/landing/divvy/manifest.json). |
| _periodo | string | Mes del archivo fuente (aaaamm). Columna de partición. |
| _ingesta_utc | timestamp | Momento de la ingesta (UTC). |
| _lote_id | string | Identificador de la ejecución de ingesta. |

### `silver.dq_resultados`

Historial de resultados de las reglas de calidad por ejecución.

- **Grano:** Una regla en una ejecución.
- **Clave:** ejecucion_id + regla_id
- **Actualizacion:** En cada ejecución de silver (append)
- **Clasificacion:** Interna

| columna | tipo | descripción |
|---|---|---|
| ejecucion_id | string | Identificador de la ejecución de silver. |
| ejecucion_utc | timestamp | Momento de la ejecución. |
| regla_id | string | Identificador de la regla (DQ01-DQ09). |
| regla | string | ⚠ sin documentar |
| dimension | string | ⚠ sin documentar |
| accion | string | ⚠ sin documentar |
| filas_evaluadas | bigint | ⚠ sin documentar |
| filas_afectadas | bigint | Filas rechazadas o marcadas por la regla. |
| pct_afectadas | double | Porcentaje sobre las filas de bronze. |
| umbral_pct | double | Umbral a partir del cual la regla pasa a ALERTA. |
| estado | string | OK o ALERTA. |
| responsable | string | Rol que responde ante una ALERTA. |

### `silver.estaciones`

Maestro de estaciones reconstruido a partir de los viajes.

- **Grano:** Una estación (estacion_id).
- **Clave:** estacion_id
- **Actualizacion:** Mensual
- **Clasificacion:** Pública

| columna | tipo | descripción |
|---|---|---|
| estacion_id | string | Identificador de la estación (CHIxxxxx). |
| nombre | string | Nombre más frecuente en el período. |
| nombres_alternativos | array<string> | Otros nombres observados (renombres, prefijo [Archived]). |
| lat | double | Mediana de latitud de salidas y llegadas. |
| lng | double | Mediana de longitud de salidas y llegadas. |
| n_salidas | bigint | ⚠ sin documentar |
| n_llegadas | bigint | ⚠ sin documentar |
| n_viajes | bigint | Salidas + llegadas en el período. |
| primera_actividad | date | ⚠ sin documentar |
| ultima_actividad | date | ⚠ sin documentar |
| es_public_rack | boolean | Verdadero si es un Public Rack (anclaje para e-bikes). |
| es_activa | boolean | Verdadero si tuvo al menos 365 movimientos en el período. |

### `silver.estaciones_tipologia`

Tipología de cada estación activa según el AFM (cuándo, quién y dónde).

- **Grano:** Una estación activa.
- **Clave:** estacion_id
- **Clasificacion:** Interna

| columna | tipo | descripción |
|---|---|---|
| estacion_id | string | ⚠ sin documentar |
| tipologia | string | ⚠ sin documentar |
| discrepancia_grupos | double | ⚠ sin documentar |
| afm_f1 | double | ⚠ sin documentar |
| afm_f2 | double | ⚠ sin documentar |
| afm_f3 | double | ⚠ sin documentar |

### `silver.estaciones_zonas`

Zona espacial de cada estación (OPTICS) con su tipo (Núcleo, Borde, Periferia).

- **Grano:** Una estación.
- **Clave:** estacion_id
- **Actualizacion:** Por temporada (recalcular y versionar)
- **Clasificacion:** Interna

| columna | tipo | descripción |
|---|---|---|
| estacion_id | string | ⚠ sin documentar |
| zona_id | string | Zona (Z01-Z14 núcleos, PN/PO/PS periferia). |
| zona_nombre | string | ⚠ sin documentar |
| tipo_zona | string | Núcleo, Borde o Periferia (y sufijo inactiva). |
| es_activa | boolean | ⚠ sin documentar |
| es_aislada | boolean | Ruido de DBSCAN con eps de red (sin 5 vecinas a ~1,2 km). |
| dist_nucleo_km | double | Distancia a la estación núcleo más cercana. |
| alcanzabilidad_km | double | ⚠ sin documentar |
| x_km | double | ⚠ sin documentar |
| y_km | double | ⚠ sin documentar |
| metodo | string | ⚠ sin documentar |

### `silver.segmentos_modelo`

Perfil, centroide y metadatos de cada segmento por versión de modelo.

- **Grano:** Un segmento en una versión de modelo.
- **Clave:** segmento_id + modelo_version
- **Clasificacion:** Interna

| columna | tipo | descripción |
|---|---|---|
| cluster | bigint | ⚠ sin documentar |
| viajes | bigint | ⚠ sin documentar |
| duracion_mediana | double | ⚠ sin documentar |
| distancia_mediana | double | ⚠ sin documentar |
| pct_fin_de_semana | double | ⚠ sin documentar |
| pct_ida_vuelta | double | ⚠ sin documentar |
| dist_loop_mediana | double | ⚠ sin documentar |
| pct_manana | double | ⚠ sin documentar |
| pct_mediodia | double | ⚠ sin documentar |
| pct_tarde | double | ⚠ sin documentar |
| pct_noche | double | ⚠ sin documentar |
| pct_miembro | double | ⚠ sin documentar |
| pct_electrica | double | ⚠ sin documentar |
| pct_sin_estacion_destino | double | ⚠ sin documentar |
| pct_viajes | double | ⚠ sin documentar |
| segmento_id | string | ⚠ sin documentar |
| segmento_nombre | string | ⚠ sin documentar |
| modelo_version | string | ⚠ sin documentar |
| centroide_z | string | ⚠ sin documentar |
| variables | string | ⚠ sin documentar |
| fecha_calculo | string | ⚠ sin documentar |
| datos_desde | string | ⚠ sin documentar |
| datos_hasta | string | ⚠ sin documentar |
| k | bigint | ⚠ sin documentar |

### `silver.segmentos_negocio`

Ficha de negocio de cada segmento vigente (acción, impacto estimado, riesgo, prioridad).

- **Grano:** Un segmento vigente.
- **Clave:** segmento_id
- **Clasificacion:** Interna (contiene supuestos comerciales)

| columna | tipo | descripción |
|---|---|---|
| segmento_id | string | ⚠ sin documentar |
| segmento_nombre | string | ⚠ sin documentar |
| descripcion | string | ⚠ sin documentar |
| accion_recomendada | string | ⚠ sin documentar |
| tipo_accion | string | ⚠ sin documentar |
| kpi_seguimiento | string | ⚠ sin documentar |
| area_responsable | string | ⚠ sin documentar |
| prioridad | bigint | ⚠ sin documentar |
| facilidad | bigint | ⚠ sin documentar |
| impacto_bajo_usd | double | ⚠ sin documentar |
| impacto_base_usd | double | ⚠ sin documentar |
| impacto_alto_usd | double | ⚠ sin documentar |
| riesgo_principal | string | ⚠ sin documentar |
| zonas_principales | string | ⚠ sin documentar |
| tipologia_estacion_principal | string | ⚠ sin documentar |
| pct_casual | double | ⚠ sin documentar |
| viajes | bigint | ⚠ sin documentar |

### `silver.viajes`

Viajes tipados y validados. Conserva los casos de calidad con marcas en vez de borrarlos.

- **Grano:** Un viaje (ride_id único).
- **Clave:** ride_id
- **Particion:** anio_mes
- **Actualizacion:** Mensual, después de bronze
- **Clasificacion:** Pública
- **Retencion:** Indefinida; log de Delta 30 días para time travel
- **Reglas de calidad:** DQ01, DQ02, DQ03, DQ04, DQ05, DQ06, DQ07, DQ08, DQ09

| columna | tipo | descripción |
|---|---|---|
| ride_id | string | Identificador único del viaje (DQ01). |
| tipo_bici | string | Tipo de bicicleta (classic_bike, electric_bike, electric_scooter) validado contra el dominio (DQ03). |
| tipo_usuario | string | member o casual, validado contra el dominio (DQ03). |
| inicio_ts | timestamp | Inicio del viaje, hora de reloj de Chicago. |
| fin_ts | timestamp | Fin del viaje, hora de reloj de Chicago. |
| fecha | date | Fecha de inicio. |
| hora | int | Hora de inicio (0-23). |
| anio_mes | string | Mes de inicio (aaaa-mm). Columna de partición. |
| tipo_dia | string | Laborable o Fin de semana/feriado (feriados de Illinois). |
| duracion_min | double | Duración en minutos (≥ 1, DQ05). |
| estacion_origen_id | string | Estación de origen; nulo si salió fuera de un dock. |
| estacion_origen_nombre | string | Nombre de la estación de origen tal como lo informa el viaje. |
| estacion_destino_id | string | Estación de destino; nulo si terminó fuera de un dock (DQ08). |
| estacion_destino_nombre | string | Nombre de la estación de destino tal como lo informa el viaje. |
| origen_lat | double | Latitud de origen; nula si cae fuera del área de servicio (DQ07). |
| origen_lng | double | Longitud de origen; nula si cae fuera del área de servicio (DQ07). |
| destino_lat | double | Latitud de destino; nula si falta o cae fuera del área (DQ07). |
| destino_lng | double | Longitud de destino; nula si falta o cae fuera del área (DQ07). |
| distancia_km | double | Distancia en línea recta (haversine) origen-destino, km. |
| es_ida_vuelta | boolean | Verdadero si vuelve a la estación de origen. |
| tipo_origen | string | estacion o sin_estacion_con_gps. |
| tipo_destino | string | estacion, sin_estacion_con_gps o sin_datos (DQ08). |
| es_duracion_atipica | boolean | Verdadero si dura más de 24 h (DQ06); se excluye de métricas de duración. |
| en_ventana | boolean | Verdadero si empieza dentro de la ventana de análisis (DQ09). |
| banderas_calidad | array<string> | Lista de reglas de calidad que marcaron el viaje. |
| _periodo | string | Mes del archivo bronze de origen (linaje). |
| _archivo_origen | string | Zip de origen (linaje). |
| _lote_id | string | Lote de ingesta de bronze (linaje). |

### `silver.viajes_cuarentena`

Filas de bronze rechazadas por una regla de calidad, con la regla y el motivo. Permite auditar y reprocesar.

- **Grano:** Una fila de bronze rechazada.
- **Clave:** ride_id + _periodo
- **Particion:** _periodo
- **Actualizacion:** Mensual
- **Clasificacion:** Pública

| columna | tipo | descripción |
|---|---|---|
| ride_id | string | ⚠ sin documentar |
| rideable_type | string | ⚠ sin documentar |
| started_at | string | ⚠ sin documentar |
| ended_at | string | ⚠ sin documentar |
| start_station_name | string | ⚠ sin documentar |
| start_station_id | string | ⚠ sin documentar |
| end_station_name | string | ⚠ sin documentar |
| end_station_id | string | ⚠ sin documentar |
| start_lat | string | ⚠ sin documentar |
| start_lng | string | ⚠ sin documentar |
| end_lat | string | ⚠ sin documentar |
| end_lng | string | ⚠ sin documentar |
| member_casual | string | ⚠ sin documentar |
| _archivo_origen | string | ⚠ sin documentar |
| _periodo | string | ⚠ sin documentar |
| _ingesta_utc | timestamp | ⚠ sin documentar |
| _lote_id | string | ⚠ sin documentar |
| regla_id | string | Regla que rechazó la fila (DQ01-DQ05). |
| motivo | string | Descripción legible del rechazo. |
| _ejecucion_id | string | Ejecución de silver que la rechazó. |

### `silver.viajes_segmentos`

Segmento asignado a cada viaje por cada versión del modelo.

- **Grano:** Un viaje en una versión de modelo.
- **Clave:** ride_id + modelo_version
- **Particion:** modelo_version
- **Clasificacion:** Interna

| columna | tipo | descripción |
|---|---|---|
| ride_id | string | ⚠ sin documentar |
| modelo_version | string | ⚠ sin documentar |
| cluster | int | ⚠ sin documentar |
| segmento_id | string | ⚠ sin documentar |
| fecha_calculo | date | ⚠ sin documentar |

### `silver.zonas`

Catálogo de zonas con nombre, macrozona y centroide.

- **Grano:** Una zona.
- **Clave:** zona_id
- **Clasificacion:** Interna

| columna | tipo | descripción |
|---|---|---|
| zona_id | string | ⚠ sin documentar |
| zona_nombre | string | ⚠ sin documentar |
| barrio_referencia | string | ⚠ sin documentar |
| tipo | string | ⚠ sin documentar |
| lat | double | ⚠ sin documentar |
| lng | double | ⚠ sin documentar |
| estaciones | double | ⚠ sin documentar |
| estaciones_activas | double | ⚠ sin documentar |
| viajes | double | ⚠ sin documentar |
| macrozona | string | ⚠ sin documentar |
| pct_viajes | double | ⚠ sin documentar |

### `gold.agg_estacion_segmento_mes`

Viajes y medidas por estación de origen, segmento y mes.

- **Grano:** Estación de origen × segmento × mes.
- **Clasificacion:** Interna

| columna | tipo | descripción |
|---|---|---|
| mes_key | int | Mes aaaamm. |
| anio_mes | string | aaaa-mm. |
| estacion_id | string | Estación de origen. |
| estacion_nombre | string | Nombre de la estación. |
| zona_id | string | Zona de origen. |
| zona_nombre | string | Nombre de la zona. |
| segmento_id | string | Clave natural del segmento. |
| segmento_nombre | string | Nombre de la versión a la que apunta el viaje. |
| viajes | bigint | Cantidad de viajes (Σ cantidad_viajes). |
| viajes_miembro | bigint | Viajes de miembros (numerador de K2). |
| viajes_electrica | bigint | Viajes en bici eléctrica (numerador de K4). |
| duracion_total_min | double | Suma de minutos de viajes no atípicos (numerador de K3). |
| viajes_duracion_valida | bigint | Viajes de ≤ 24 h (denominador de K3). |
| distancia_total_km | double | Suma de distancias en línea recta, km. |
| viajes_destino_fuera_de_estacion | bigint | Viajes sin dock de destino (numerador de K5). |
| viajes_ida_vuelta | bigint | Viajes que vuelven a la estación de origen. |
| viajes_atipicos | bigint | Viajes de más de 24 h (DQ06). |

### `gold.agg_flujo_estacion_mes`

Salidas y llegadas por estación y mes (fuente de K6, desbalance).

- **Grano:** Estación × mes.
- **Clasificacion:** Interna

| columna | tipo | descripción |
|---|---|---|
| estacion_key | bigint | Clave de la estación. |
| mes_key | bigint | Mes de inicio del viaje. |
| salidas | bigint | Viajes que salen. |
| salidas_am | bigint | Salidas 6-9 h. |
| llegadas | bigint | Viajes que llegan (por mes de inicio). |
| llegadas_am | bigint | Llegadas 6-9 h. |
| estacion_id | string | Clave natural. |
| nombre | string | Nombre. |
| zona_id | string | Zona. |
| zona_nombre | string | Nombre de la zona. |
| tipologia | string | Tipología AFM. |
| es_virtual | boolean | Miembro especial (fuera de estación). |
| balance_neto | double | (llegadas − salidas) / (llegadas + salidas). |

### `gold.agg_panel_mes`

Cubo mensual por zona de origen, segmento, tipo de usuario y bici. Fuente del panel.

- **Grano:** Mes × zona × segmento × usuario × bici.
- **Clasificacion:** Interna

| columna | tipo | descripción |
|---|---|---|
| mes_key | int | Mes aaaamm. |
| anio_mes | string | aaaa-mm. |
| zona_id | string | Zona de origen. |
| zona_nombre | string | Nombre de la zona. |
| macrozona | string | Centro, Norte, Oeste o Sur. |
| segmento_id | string | Clave natural del segmento. |
| segmento_nombre | string | Nombre de la versión a la que apunta el viaje. |
| tipo_usuario | string | member o casual. |
| tipo_bici | string | Tipo de bici. |
| viajes | bigint | Cantidad de viajes (Σ cantidad_viajes). |
| viajes_miembro | bigint | Viajes de miembros (numerador de K2). |
| viajes_electrica | bigint | Viajes en bici eléctrica (numerador de K4). |
| duracion_total_min | double | Suma de minutos de viajes no atípicos (numerador de K3). |
| viajes_duracion_valida | bigint | Viajes de ≤ 24 h (denominador de K3). |
| distancia_total_km | double | Suma de distancias en línea recta, km. |
| viajes_destino_fuera_de_estacion | bigint | Viajes sin dock de destino (numerador de K5). |
| viajes_ida_vuelta | bigint | Viajes que vuelven a la estación de origen. |
| viajes_atipicos | bigint | Viajes de más de 24 h (DQ06). |

### `gold.dim_bicicleta`

Tipo de bicicleta.

- **Grano:** Un tipo de bicicleta.
- **Clave:** bici_key
- **Clasificacion:** Pública

| columna | tipo | descripción |
|---|---|---|
| bici_key | bigint | Clave sustituta. |
| tipo_bici | string | Valor de la fuente. |
| bicicleta | string | Etiqueta. |
| es_electrica | boolean | Verdadero para eléctricas. |
| requiere_dock | boolean | La clásica debe terminar en un dock. |

### `gold.dim_estacion`

Estaciones con jerarquía estación → zona → macrozona → ciudad, y miembros especiales para viajes sin dock.

- **Grano:** Una estación o miembro especial.
- **Clave:** estacion_key (sustituta); estacion_id (natural)
- **Actualizacion:** Mensual, tipo 1
- **Clasificacion:** Pública

| columna | tipo | descripción |
|---|---|---|
| estacion_key | bigint | Clave sustituta. Negativas = miembros especiales (−1 desconocida, −101… fuera de estación por zona). |
| estacion_id | string | Clave natural. |
| nombre | string | Nombre de la estación o del miembro especial. |
| lat | double | Latitud (mediana de los viajes). |
| lng | double | Longitud (mediana de los viajes). |
| zona_id | string | Zona espacial. |
| zona_nombre | string | Nombre de la zona (barrio de referencia o sector de periferia). |
| tipo_zona | string | Núcleo, Borde, Periferia, Fuera de estación o Desconocido. |
| macrozona | string | Centro, Norte, Oeste, Sur. |
| ciudad | string | Chicago o Evanston. |
| tipologia | string | Tipología de estación del AFM. |
| es_public_rack | boolean | Anclaje Public Rack para e-bikes. |
| es_activa | boolean | ≥ 365 movimientos en el período. |
| es_aislada | boolean | Ruido de DBSCAN con eps de red. |
| es_virtual | boolean | Verdadero para miembros especiales. |

### `gold.dim_segmento`

Segmentos de comportamiento versionados como SCD tipo 2.

- **Grano:** Una versión de un segmento.
- **Clave:** segmento_key (sustituta); segmento_id (natural)
- **Actualizacion:** Al recalcular el modelo (MERGE SCD2)
- **Clasificacion:** Interna

| columna | tipo | descripción |
|---|---|---|
| segmento_key | bigint | Clave sustituta de la versión. |
| segmento_id | string | Clave natural (código de negocio, p. ej. LAB-CORTO-MAÑANA). |
| segmento_nombre | string | Nombre legible. |
| descripcion | string | Ficha del segmento (cuaderno 07). |
| accion_recomendada | string | Acción de negocio vigente para la versión. |
| prioridad | bigint | Prioridad de la acción (1 = primera). |
| modelo_version | string | Versión del modelo que definió el segmento. |
| pct_viajes | double | Peso del segmento en su versión. |
| duracion_mediana | double | Mediana de minutos. |
| distancia_mediana | double | Mediana de km. |
| pct_fin_de_semana | double | Proporción en fin de semana/feriado. |
| pct_miembro | double | Proporción de miembros. |
| pct_electrica | double | Proporción en e-bike. |
| centroide_z | string | Centroide estandarizado (JSON). |
| fecha_calculo | string | Fecha de la corrida del modelo. |
| vigente_desde | date | Inicio de vigencia de la versión. |
| vigente_hasta | date | Fin de vigencia (9999-12-31 si está vigente). |
| es_vigente | boolean | Verdadero solo para la versión actual. |
| hash_atributos | string | Hash de los atributos versionados; detecta cambios. |

### `gold.dim_tiempo`

Calendario a nivel hora con feriados de Illinois, franjas y estaciones del año.

- **Grano:** Una hora de un día.
- **Clave:** tiempo_key (aaaammddhh)
- **Clasificacion:** Pública

| columna | tipo | descripción |
|---|---|---|
| tiempo_key | bigint | Clave aaaammddhh. |
| fecha | date | Fecha. |
| hora | bigint | Hora (0-23). |
| franja_horaria | string | Madrugada, pico mañana, mediodía, pico tarde o noche. |
| es_hora_pico | boolean | Verdadero entre 6-9 h y 16-19 h. |
| dia_semana_num | bigint | 1 = lunes … 7 = domingo. |
| dia_semana | string | Nombre del día. |
| es_fin_de_semana | boolean | Sábado o domingo. |
| es_feriado | boolean | Feriado de Illinois (paquete holidays). |
| nombre_feriado | string | Nombre del feriado. |
| tipo_dia | string | Laborable o Fin de semana/feriado. |
| semana_iso | bigint | Semana ISO. |
| mes_key | bigint | Mes aaaamm. |
| mes | bigint | Mes (1-12). |
| nombre_mes | string | Abreviatura del mes. |
| anio_mes | string | aaaa-mm. |
| trimestre | bigint | Trimestre (1-4). |
| estacion_anio | string | Invierno, primavera, verano u otoño (hemisferio norte). |
| anio | bigint | Año. |

### `gold.dim_usuario`

Tipo de usuario (grano tipo, porque los datos son anónimos).

- **Grano:** Un tipo de usuario.
- **Clave:** usuario_key
- **Clasificacion:** Pública

| columna | tipo | descripción |
|---|---|---|
| usuario_key | bigint | Clave sustituta. |
| tipo_usuario | string | Valor de la fuente (member, casual). |
| usuario | string | Etiqueta (Miembro, Casual). |
| descripcion | string | Producto asociado. |
| es_miembro | boolean | Verdadero para miembros. |

### `gold.fact_viajes`

Tabla de hechos de viajes (estrella). Solo claves sustitutas y medidas.

- **Grano:** Un viaje dentro de la ventana de análisis.
- **Clave:** ride_id (dimensión degenerada)
- **Particion:** mes_key
- **Actualizacion:** Mensual (append por carga)
- **Clasificacion:** Interna

| columna | tipo | descripción |
|---|---|---|
| ride_id | string | Dimensión degenerada; identificador del viaje. |
| tiempo_inicio_key | bigint | FK a dim_tiempo (rol inicio), aaaammddhh. |
| tiempo_fin_key | bigint | FK a dim_tiempo (rol fin), aaaammddhh. |
| estacion_origen_key | bigint | FK a dim_estacion (rol origen). Negativa para miembros especiales. |
| estacion_destino_key | bigint | FK a dim_estacion (rol destino). −1 si se desconoce el destino. |
| usuario_key | bigint | FK a dim_usuario. |
| bici_key | bigint | FK a dim_bicicleta. |
| segmento_key | bigint | FK a la versión de dim_segmento vigente al momento de la carga. |
| cantidad_viajes | int | Medida aditiva, siempre 1. |
| duracion_min | double | Medida, minutos. |
| distancia_km | double | Medida, km en línea recta; nula si falta el destino. |
| es_ida_vuelta | int | Medida 0/1. |
| es_duracion_atipica | int | Medida 0/1 (más de 24 h). |
| es_destino_fuera_de_estacion | int | Medida 0/1. |
| carga_id | string | Carga que insertó la fila (auditoría del SCD2). |
| mes_key | int | Mes de inicio aaaamm. Columna de partición física. |

### `gold.kpi_definiciones`

Definición, fórmula, fuente, dueño y fecha de actualización de cada indicador del panel.

- **Grano:** Un indicador.
- **Clave:** id
- **Clasificacion:** Interna

| columna | tipo | descripción |
|---|---|---|
| id | string | K1-K6. |
| nombre | string | Nombre del indicador. |
| definicion | string | Definición de negocio. |
| formula | string | Fórmula sobre medidas aditivas. |
| fuente | string | Tabla gold de origen. |
| dominio | string | Dominio de datos. |
| data_owner | string | Dueño del indicador. |
| data_steward | string | Steward. |
| frecuencia | string | Frecuencia de actualización. |
| actualizado | string | Último commit de la tabla fuente. |
