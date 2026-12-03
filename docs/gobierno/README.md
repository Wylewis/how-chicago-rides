# Gobierno de datos

**Hito 3 – Arquitectura y gobierno.** Este documento define **quién decide** sobre cada
dato, **cómo se controla su calidad**, **qué se hace cuando algo falla** y **cómo se cambia**
algo sin romper lo que ya consume la gerencia.

| Artefacto | Qué es | Cómo se mantiene |
|---|---|---|
| [`catalogo.yaml`](catalogo.yaml) | Fuente de verdad: dominios, dueños, descripción de tablas y columnas, clasificación | A mano, con revisión (ver §6) |
| [`catalogo.md`](catalogo.md) | Catálogo navegable: YAML cruzado con el esquema real de Delta, filas, archivos y fecha de actualización | **Generado** por `notebooks/11_gobierno` |
| [`linaje_K2.md`](linaje_K2.md) | Linaje del indicador K2 desde el zip de Divvy hasta el panel, con conteos reales | **Generado** por `notebooks/11_gobierno` |
| `silver.dq_resultados` | Historial de las reglas de calidad por ejecución | **Generado** por `notebooks/02_silver` |
| `gold.kpi_definiciones` | Definición, fórmula, fuente, dueño y fecha de cada indicador del panel | **Generado** por `notebooks/10_panel` |
| Historial de Delta | Quién y cuándo escribió, compactó, borró o restauró cada tabla | Automático (`DESCRIBE HISTORY`) |

## 1. Roles

| Rol | Responsabilidad | No hace |
|---|---|---|
| **Data owner** | Decide qué significa el dato, quién puede usarlo, aprueba cambios de definición y acepta el riesgo de calidad | Programar |
| **Data steward** | Mantiene el catálogo, define y monitorea las reglas de calidad, primer responsable de un incidente de contenido | Aprobar cambios de definición solo |
| **Custodio técnico** (Ingeniería de Datos) | Opera el lakehouse: pipelines, almacenamiento, seguridad, restauraciones | Decidir sobre el significado del dato |
| **Consumidor** | Usa los datos (gerencia, analistas, Marketing) y reporta problemas | — |

## 2. Dominios, dueños y stewards

| Dominio | Tablas | Data owner | Data steward |
|---|---|---|---|
| **Viajes** | `bronze.viajes_raw`, `silver.viajes`, `silver.viajes_cuarentena`, `silver.dq_resultados`, `gold.fact_viajes`, `gold.dim_usuario`, `gold.dim_bicicleta` | Gerencia de Operaciones | Analista de datos de Operaciones |
| **Estaciones** | `silver.estaciones`, `silver.estaciones_zonas`, `silver.zonas`, `silver.estaciones_tipologia`, `gold.dim_estacion`, `gold.agg_flujo_estacion_mes` | Gerencia de Planificación de Red | Analista GIS de Red |
| **Segmentación** | `silver.viajes_segmentos`, `silver.segmentos_modelo`, `silver.segmentos_negocio`, `gold.dim_segmento` | Gerencia de Marketing y Crecimiento | Científico/a de datos de Clientes |
| **Indicadores** | `gold.dim_tiempo`, `gold.agg_panel_mes`, `gold.agg_estacion_segmento_mes`, `gold.kpi_definiciones`, panel | Dirección General (comité de gerencia) | Analista BI |

Custodio técnico de todas las tablas: Equipo de Ingeniería de Datos.

### Matriz RACI de las decisiones frecuentes

R = ejecuta · A = aprueba y rinde cuentas · C = consultado · I = informado

| Decisión | Owner del dominio | Steward | Custodio técnico | Comité de gerencia |
|---|---|---|---|---|
| Crear o cambiar la definición de un indicador | A | R | C | C |
| Crear o cambiar una regla de calidad o su umbral | A | R | C | I |
| Recalcular segmentos (nueva versión del modelo) | A (Marketing) | R | C | I |
| Cambiar el esquema de una tabla gold | C | C | R | A si afecta al panel |
| Restaurar una tabla a una versión anterior | I | C | R | I |
| Dar acceso a una tabla interna | A | C | R | — |

## 3. Reglas de calidad con responsables

**Silver (por viaje):** se ejecutan en cada carga y su resultado queda en `silver.dq_resultados`.

| Regla | Qué valida | Dimensión | Acción | Umbral de alerta | Responsable | Escala a |
|---|---|---|---|---|---|---|
| DQ01 | `ride_id` único | Unicidad | Cuarentena del duplicado | 0,01 % | Steward de Viajes | Owner de Viajes |
| DQ02 | Campos obligatorios y fechas parseables | Completitud | Cuarentena | 0,01 % | Steward de Viajes | Custodio (posible cambio de formato) |
| DQ03 | Dominios de usuario y de bici | Validez | Cuarentena | 0,01 % | Steward de Viajes | Owner de Viajes (¿nuevo vehículo?) |
| DQ04 | Fin ≥ inicio | Consistencia | Cuarentena | 0,01 % | Steward de Viajes | Custodio |
| DQ05 | Duración ≥ 60 s | Validez | Cuarentena | 3 % | Steward de Viajes | Owner de Viajes |
| DQ06 | Duración ≤ 24 h | Validez | Se conserva marcado; excluido de K3 | 0,2 % | Steward de Viajes | Owner de Operaciones (pérdidas) |
| DQ07 | Coordenadas en el área de servicio | Exactitud | Se anula la coordenada | 0,01 % | Steward de Estaciones | Owner de Red |
| DQ08 | Estación de destino informada | Completitud | Se conserva; zona inferida | 30 % | Steward de Estaciones | Owner de Red |
| DQ09 | Inicio dentro de la ventana | Consistencia | Se conserva; excluido de gold | 0,1 % | Steward de Viajes | — |

**Controles entre capas:** se ejecutan como `assert`, así que un fallo **detiene** el pipeline
antes de publicar.

| Control | Dónde | Regla | Responsable |
|---|---|---|---|
| C01 Completitud de ingesta | `01_bronze` | Filas de cada CSV = filas en bronze, por mes | Custodio técnico |
| C02 Contrato de esquema | `01_bronze` | Encabezado del CSV = 13 columnas esperadas, en orden | Custodio técnico |
| C03 Conservación bronze → silver | `02_silver` | bronze = silver + cuarentena | Steward de Viajes |
| C04 Conservación silver → gold | `08_gold` | Viajes en ventana = filas de `fact_viajes` = Σ agregados | Analista BI |
| C05 Integridad referencial | `08_gold` | Sin claves huérfanas; ningún viaje sin segmento | Custodio técnico |
| C06 Historia inmutable (SCD2) | `08_gold` | El informe del Q1 es idéntico antes y después de recalcular segmentos | Steward de Segmentación |
| C07 Panel = modelo | `10_panel` | K1–K5 del panel = consulta directa a `fact_viajes` | Analista BI |
| C08 Linaje cerrado | `11_gobierno` | Toda caída de filas bronze → gold está explicada por una regla | Steward de Viajes |

## 4. Proceso de incidentes

**Qué es un incidente:** cualquier situación en la que un dato publicado (panel, tabla gold)
es incorrecto, está incompleto o atrasado, o puede estarlo.

| Severidad | Ejemplo | Respuesta | Resolución |
|---|---|---|---|
| **S1 – Crítica** | El panel muestra cifras erróneas o falta un mes; un control C0x falla en producción | 1 h hábil | 1 día hábil |
| **S2 – Alta** | Una regla DQ pasa a ALERTA; el archivo de Divvy no llegó en la fecha esperada | 1 día hábil | 3 días hábiles |
| **S3 – Baja** | Columna sin documentar; nombre de estación desactualizado | 5 días hábiles | Próxima versión |

**Pasos:**

1. **Detectar.** Alertas de reglas DQ (`estado = ALERTA`), un `assert` de control que detiene
   el pipeline, la alerta de frescura (el gold no se actualizó en la fecha esperada) o el
   reporte de un consumidor.
2. **Registrar.** Ticket con: qué se observó, tabla y versión Delta, regla o control
   involucrado, desde cuándo, quién reporta.
3. **Clasificar y comunicar.** El steward del dominio asigna la severidad. En S1 se marca el
   panel como "en revisión" y se avisa a los consumidores conocidos (dueños de los KPI
   afectados, que figuran en `gold.kpi_definiciones`).
4. **Contener.** El custodio identifica en `DESCRIBE HISTORY` la última versión buena y, si un
   dato malo ya se publicó, ejecuta `RESTORE TABLE … TO VERSION AS OF n`. Restaurar no
   borra el incidente: queda como una versión nueva y auditable.
5. **Corregir la causa.** Se corrige el código o la regla y se **reprocesa desde bronze**. Las
   cargas son idempotentes: bronze reemplaza el mes con `replaceWhere` y silver y gold se
   reconstruyen.
6. **Verificar.** Se corren de nuevo los controles C01–C08. Si pasan, se quita la marca del panel.
7. **Cerrar con post-mortem sin culpables.** Se documenta la causa raíz (5 porqués) y una
   **acción preventiva**, normalmente una regla o control nuevo.

**Requisito técnico:** el tiempo de detección debe ser menor que la retención del log de Delta
(`delta.logRetentionDuration`, 30 días por defecto) y que la de archivos borrados
(`delta.deletedFileRetentionDuration`, 7 días). Política: **no ejecutar `VACUUM` con menos de
30 días de retención** en silver y gold, de modo que cualquier incidente detectado en el mes
sea restaurable.

**Ejemplo ensayado** (cuaderno `02_silver`, §6): un job de mantenimiento con un filtro
equivocado borra los 846.786 viajes de julio de 2026 de `silver.viajes`. El control de conteo
lo detecta, `DESCRIBE HISTORY` muestra la operación `DELETE` y su predicado, se audita el
estado anterior con `VERSION AS OF` y se restaura con `RESTORE`. El post-mortem agregaría un
control nuevo: "ningún mes puede caer más del 20 % frente a la carga anterior sin aprobación".

## 5. Clasificación y acceso

* Los datos de Divvy son **públicos y anónimos** (no hay identificadores de persona). Las
  tablas derivadas se clasifican como **internas** porque contienen supuestos comerciales
  (`silver.segmentos_negocio`) o decisiones operativas.
* Si se integra el CRM (propuesto), `dim_usuario` pasaría a contener **datos personales**. Se
  aplicaría acceso mínimo por rol, enmascaramiento de columnas de contacto en gold y un
  dominio nuevo con su propio owner (Atención al Cliente).

## 6. Gestión de cambios

**Tipos de cambio y quién aprueba:**

| Cambio | Ejemplo | Aprueba | Mecanismo técnico |
|---|---|---|---|
| **Esquema de la fuente** | Divvy renombra o agrega columnas (ya pasó en 2020) o cambia el formato de los ids de estación | Owner de Viajes | **Contrato de esquema** en bronze (C02): la carga falla en vez de cargar columnas corridas. Se adapta el mapeo en silver y bronze conserva el original |
| **Definición de un KPI** | K3 pasa de promedio a mediana | Comité de gerencia | Nueva fila en `gold.kpi_definiciones` (el historial de Delta guarda la anterior) y nota visible en el panel durante un ciclo |
| **Regla de calidad o umbral** | DQ05 sube de 60 s a 90 s | Owner del dominio | Cambio en `02_silver`. La cuarentena guarda la regla que rechazó cada fila, así se puede reprocesar y comparar el antes y el después |
| **Modelo de segmentación** | Recalcular con datos nuevos (`seg-v1` → `seg-v2`) | Owner de Segmentación | Modelo versionado; `dim_segmento` como **SCD2**: la historia publicada no cambia (control C06) |
| **Zonas** | Recalcular OPTICS por temporada | Owner de Red | Nueva versión de `silver.estaciones_zonas`; en `dim_estacion` el cambio de zona es tipo 1. Si la gerencia necesitara la historia de zonas, se pasaría a SCD2 como los segmentos |
| **Esquema gold** | Agregar o quitar una columna de `fact_viajes` | Custodio + comité si afecta al panel | Delta con **schema enforcement** (`autoMerge` desactivado): ningún job cambia un esquema por accidente. Agregar columnas es un cambio menor; renombrar o quitar es un cambio mayor, con una vista de compatibilidad y un aviso de deprecación de un ciclo |

**Flujo:**

1. **Solicitud** con el qué, el porqué y la fecha deseada.
2. **Análisis de impacto con el linaje.** Qué tablas, indicadores y consumidores toca
   (`linaje_K2.md`, `catalogo.md`).
3. **Aprobación** según la tabla anterior.
4. **Implementación y prueba.** El cambio va en código versionado (cuadernos y `catalogo.yaml`)
   y se ejecutan de punta a punta los controles C01–C08.
5. **Despliegue.** Queda como una versión de Delta identificable.
6. **Comunicación.** Nota en el panel y en el catálogo, y aviso a los dueños de los
   indicadores afectados.

## 7. Cómo se mide el gobierno

| Indicador de gobierno | Valor actual | Meta |
|---|---|---|
| Columnas documentadas en el catálogo | ver `catalogo.md` | 100 % en gold, 80 % en silver |
| Reglas DQ en estado OK en la última carga | ver `silver.dq_resultados` / panel | 100 % |
| Controles entre capas que pasan | 8 de 8 en la última ejecución | 8 de 8 |
| Incidentes S1 por trimestre / tiempo medio de resolución | — (sin operación real) | 0 / < 1 día |
