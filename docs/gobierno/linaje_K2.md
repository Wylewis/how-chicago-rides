# Linaje del indicador K2 · % viajes de miembros (generado)

Generado por `notebooks/11_gobierno.ipynb` el 2026-11-28 16:48 UTC con los conteos reales de cada capa.

**Dueño del indicador:** Gerencia de Operaciones (dominio *viajes*). **Steward:** Analista de datos de Operaciones.
**Definición:** viajes de usuarios con membresía anual sobre el total de viajes del período.

```mermaid
flowchart LR
  A["Divvy S3<br/>12 zips mensuales<br/>(manifest + SHA-256)"] -->|descarga.py| B["bronze.viajes_raw<br/>6,294,451 filas<br/>member_casual: 4,055,038 member"]
  B -->|"02_silver: DQ01-DQ05 → cuarentena<br/>(159,707 filas)"| C["silver.viajes<br/>6,134,744 filas<br/>tipo_usuario: 3,968,734 member"]
  C -->|"DQ09 en_ventana<br/>(−128)"| D["gold.fact_viajes<br/>6,134,616 filas<br/>usuario_key → dim_usuario"]
  D -->|"08_gold: SUM"| E["gold.agg_panel_mes<br/>viajes_miembro = 3,968,669"]
  E -->|"10_panel"| F["Panel · K2<br/>% viajes de miembros<br/>= 64.69 %"]
  G["gold.kpi_definiciones<br/>(definición, fuente, dueño)"] -.-> F
```

## Conteos por paso

| paso | filas | viajes de miembros | transformación |
|---|---|---|---|
| Landing: 12 zips de Divvy (manifest.json, SHA-256) | — | — | Descarga verificada por tamaño y hash |
| bronze.viajes_raw | 6294451 | 4055038 | Sin cambios; `member_casual` como texto |
| silver.viajes | 6134744 | 3968734 | Reglas DQ01-DQ05: duplicados, fechas inválidas y < 60 s van a cuarentena; `member_casual` → `tipo_usuario` |
| silver.viajes (en_ventana) | 6134616 | 3968669 | Regla DQ09: solo viajes que empiezan en la ventana de 12 meses |
| gold.fact_viajes + gold.dim_usuario | 6134616 | 3968669 | `tipo_usuario` → `usuario_key` (clave sustituta) |
| gold.agg_panel_mes | 6134616 | 3968669 | SUM por mes × zona × segmento × usuario × bici |
| Panel · K2 | — | — | K2 = Σ viajes_miembro / Σ viajes = 64.69 % |

## Por qué se pierden filas entre bronze y gold

| regla_id | filas | miembros |
|---|---|---|
| DQ05 | 159643 | 86261 |
| DQ01 | 35 | 23 |
| DQ04 | 29 | 20 |
| DQ09 (fuera de ventana) | 128 | 65 |

Toda diferencia entre capas está explicada por una regla de calidad documentada (`silver.dq_resultados`).

## Linaje a nivel de columna

| origen | destino | transformación | código |
|---|---|---|---|
| CSV `member_casual` | bronze `member_casual` | ninguna (texto) | notebooks/01_bronze.py |
| bronze `member_casual` | silver `tipo_usuario` | validación de dominio (DQ03); renombre | notebooks/02_silver.py |
| silver `tipo_usuario` | gold `fact_viajes.usuario_key` | búsqueda de clave sustituta en `dim_usuario` | notebooks/08_gold_modelo_dimensional.py |
| gold `fact_viajes` × `dim_usuario` | gold `agg_panel_mes.viajes_miembro` | SUM(CASE tipo_usuario = 'member') | notebooks/08_gold_modelo_dimensional.py |
| gold `agg_panel_mes` | Panel K2 | Σ viajes_miembro / Σ viajes según filtros | panel/plantilla_panel.html (función kpis) |
