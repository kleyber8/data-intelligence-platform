# 🌐 Integración con Global Fishing Watch (Fuente Complementaria)

> **Datos proporcionados por Global Fishing Watch** — *Data provided by Global Fishing Watch*
>
> Esta atribución es obligatoria en toda vista, tabla, respuesta de API, log y documento que use datos GFW.

## 1. Qué es GFW y por qué se integra

**Global Fishing Watch (GFW)** es una organización sin ánimo de lucro que publica, mediante API abierta, eventos de actividad pesquera y comportamiento de embarcaciones derivados de AIS satelital y terrestre: visitas a puerto, eventos de pesca, encuentros (*encounters*), merodeo (*loitering*) y apagones de transmisor (*gaps*).

La integración responde a una limitación factual de NOAA: **el archivo diario público más reciente disponible al 2026-12-17 es `AIS_2023_12_31.zip`**, con posiciones hasta **2023-12-30**. Las fechas 2024, 2025 y 2026 devuelven HTTP 404. GFW, en cambio, tiene latencia del orden de **91 a 114 horas** y permitió construir un rango solapado con NOAA.

### 1.1 Comparación de fuentes

| Dimensión | NOAA AIS | GFW (complementaria) |
| :--- | :--- | :--- |
| Rol | **Fuente primaria**, inmutable | **ADD**, nunca REPLACE |
| Fecha real disponible | Último archivo: 2023-12-31 (datos hasta 2023-12-30) | Ventana consultada: 2023-12-23 → 2024-01-06 |
| Latencia observada | Años (publicación histórica) | 91,2 h – 114 h |
| Granularidad | Posiciones AIS (~7,3 M por archivo) | Eventos agregados por tipo |
| Identificador de barco | `mmsi` | `ssvid` (equivale al MMSI) |
| Identificador de puerto | `port_index` / `bronze_ports` | `anchorageId`, nombre y lat/lon |
| Autenticación | Pública | Token personal (Bearer) — **nunca commitear** |

> El token se guarda solo en `.env` y se enmascara siempre como `eyJ...M_B`.

## 2. Arquitectura: NOAA intacto + GFW como add

```
NOAA (intacto)                          GFW (ADD)
AIS_2023_12_31.zip                      API v3 (5 req/s, 50.000/día)
        │                                       │
   bronze.bronze_ais_position        bronze.bronze_gfw_*  (sin borrar nada)
        │                                       │
   silver.stg_ais_position           silver_gfw.stg_gfw_* / int_gfw_*
        │                                       │
   gold.fact_vessel_voyage            gold_gfw.fact_gfw_port_calls, aggs
        └──────────────┬────────────────────────┘
                       ▼
        reconciliation.reconciliation_port_visits
              cruce: noaa.mmsi = gfw.ssvid
```

**Regla de oro:** GFW **no sustituye** a NOAA. La capa Bronze de AIS, sus particiones, cuarentena y Quality Gates originales siguen intactos. GFW aporta una segunda opinión sobre los mismos barcos y ventanas.

### 2.1 Esquemas creados

| Esquema | Contenido | Atribución en comentario |
| :--- | :--- | :--- |
| `bronze_gfw` | 5 tablas de eventos crudos por endpoint + `metadata.gfw_runs` | `Data provided by Global Fishing Watch` |
| `silver_gfw` | `stg_gfw_*`, `int_gfw_events`, `int_gfw_ports`, `int_gfw_event_regions` | `Data provided by Global Fishing Watch` |
| `gold_gfw` | `fact_gfw_port_calls`, `gfw_vessel_intelligence`, 3 marts de agregación | `Data provided by Global Fishing Watch` |
| `reconciliation` | `port_mapping`, `port_mapping_review`, `reconciliation_port_visits` | `NOAA + Global Fishing Watch reconciliation` |

## 3. Cliente, rate limit e idempotencia

`src/clients/gfw_client.py` implementa:

*   **Autenticación:** Bearer con `GFW_API_TOKEN`, fallback a `GFW_API_ACCESS_TOKEN`. Validación *fail-fast* mediante `settings.require_gfw_token()`.
*   **Rate limit:** máximo **5 peticiones/segundo** y presupuesto de **50.000 peticiones/día**, con backoff exponencial y respeto del header `Retry-After` ante HTTP 429/5xx.
*   **Idempotencia:** checksum determinista calculado por `(endpoint, ventana)`; un re-trigger con la misma ventana devuelve `already_processed` y no duplica filas.
*   **Context manager:** todas las conexiones HTTP y de base de datos usan `with`.

`ingestion/gfw_events.py` descarga los cinco endpoints y hace COPY a Bronze por lotes, registrando el ciclo `landed → completed` en `metadata.gfw_runs`.

### 3.1 Deduplicación en Silver

Las reingestas pueden repetir un mismo `event_id`. Los modelos `stg_gfw_*` aplican:

```sql
ROW_NUMBER() OVER (
    PARTITION BY event_id ORDER BY start_ts DESC, record_id DESC
) = 1
```

Esto deduplica **en Silver** sin borrar ni alterar Bronze (principio de inmutabilidad).

## 4. Quality Gates específicos de GFW

| Gate | Capa | Reglas | Resultado final |
| :--- | :--- | :--- | :--- |
| **QG-GFW-1** | Bronze | No nulos en identificadores y timestamps; convenciones legítimas de GFW | `all_passed=true`, **0 violaciones** |
| **QG-GFW-2** | Silver | Unicidad de `event_id`, barco y puerto referenciados | `all_passed=true`, **0 violaciones** |
| **QG-GFW-3** | Gold | Completitud, consistencia Silver↔Gold y **freshness ≤ 120 h** | `all_passed=true`, **0 violaciones** |

### 4.1 Hallazgo de Fase 1–2: era un bug nuestro, no de GFW

El QG-GFW-1 original marcaba **2.060 violaciones** que en realidad eran convenciones correctas del productor:

*   **1.281 `port_visits` con `start_ts == end_ts`**: duración cero, convención de GFW para una visita instantánea.
*   **779 `gaps` con `end_ts = 1970-01-01T00:00:00Z` y posición `(0,0)`**: centinela de *gap abierto* (aún no cerrado).

Clasificación: **BUG_NUESTRO** (reglas demasiado estrictas). Tras corregir las reglas: **2.060 → 0 violaciones**.

### 4.2 Freshness parametrizada

El umbral original era de 72 h fijas. Se parametrizó como `gfw_freshness_hours` en `src/config.py` y en `vars:` de `dbt_project.yml`. La latencia real medida subió de **91,2 h a 114 h** durante la validación, por lo que el umbral se fijó en **120 h = observado + margen**. El valor es sobrescribible por entorno/vars sin tocar código.

## 5. Reconciliation Mart

`reconciliation.reconciliation_port_visits` cruza ambas fuentes con estas reglas:

*   **Barco:** `noaa.mmsi = gfw.ssvid` (equivalencia MMSI⇔ssvid). **No** se usa el UUID interno `vessel.id`.
*   **Puerto:** `anchorageId` / nombre / lat-lon de GFW contra `bronze.bronze_ports` (NOAA). **No** se usa `port_id` numérico de GFW.
*   **Tiempo:** ventana de 24 h alrededor de la visita.
*   **Ubicación:** bounding box de ±0,15° sobre coordenadas crudas de `bronze_ports`.

### 5.1 La causa del `both_agree = 0` inicial

El primer build dio `both_agree = 0` pese a existir solapamiento temporal. Diagnóstico: `gold.dim_port` tenía lat/lon convertidas **dos veces** desde Web Mercator (valores ~0.0004 en lugar de ~48°). El mart se corrigió para usar `bronze.bronze_ports` directamente, con coordenadas crudas y consistentes con el cruce.

> No se borraron ni recrearon datos: solo se cambió la fuente del CTE `noaa_visits` dentro del modelo.

### 5.2 Estados de matching

| `match_status` | Significado |
| :--- | :--- |
| `both_agree` | Mismo barco, mismo puerto mapeado y visita dentro de 24 h en ambas fuentes |
| `both_disagree` | Mismo barco y ventana, pero puertos distintos (discrepancia real) |
| `noaa_only` | Visita NOAA sin contraparte GFW (o sin mapeo de puerto) |
| `gfw_only` | Evento GFW sin contraparte NOAA (esperable: GFW cubre más fechas y barcos) |

## 6. Resultados con datos reales

Ventana GFW solicitada: **[2023-12-23, 2024-01-06]** (NOAA: archivo 2023-12-31, datos hasta 2023-12-30).

| Endpoint | Eventos ingestados |
| :--- | ---: |
| `port_visits` | 665.951 |
| `fishing_events` | 532.530 |
| `encounters` | 4.264 |
| `loitering` | 164.689 |
| `gaps` | 2.543 |
| **Total** | **1.369.977** |

**Reconciliación (1.035.671 filas):**

| `match_status` | Filas | % del total |
| :--- | ---: | ---: |
| `gfw_only` | 979.801 | 94,61 % |
| `noaa_only` | 55.086 | 5,32 % |
| **`both_agree`** | **784** | **0,08 %** |
| `both_disagree` | 0 | 0,00 % |

*   **`both_agree > 0`: SÍ — 784 acuerdos.**
*   **100 % de los pares comparables** (784 de 784) están en acuerdo; **0 discrepancias**.
*   El 0,08 % es sobre el **total** de filas del mart, no sobre los pares comparables. GFW aporta cobertura global y fechas posteriores; NOAA aporta un solo archivo diario, de ahí el dominio de `gfw_only`.

### 6.1 Verificación reproducible

```bash
docker exec -i dip-project-postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" \
  -c "SELECT match_status, COUNT(*) FROM reconciliation.reconciliation_port_visits GROUP BY 1 ORDER BY 2 DESC"
```

## 7. Atribución obligatoria

Toda respuesta de la API incluye:

```http
X-Data-Source: GFW / NOAA
X-GFW-Attribution: Data provided by Global Fishing Watch
```

Los esquemas `silver_gfw`, `gold_gfw` y `reconciliation`, la tabla `reconciliation_port_visits`, los modelos dbt (`-- Data provided by Global Fishing Watch`) y los logs de los DAGs 05/06/07 llevan la misma atribución.

## 8. Deuda técnica y límites conocidos

| Tema | Estado real |
| :--- | :--- |
| Mapeo de puertos | **2.563** de **56.741** puertos GFW con eventos mapeados → **54.178 pendientes**. `port_mapping_review` prioriza los candidatos por distancia y similitud de nombre. |
| Duplicados GFW | Deduplicados en Silver; Bronze conserva todas las reingestas (por diseño). |
| Rango GFW | Los datos en Bronze abarcan 2023-12-23 → 2026-12-13 aunque la ventana solicitada fuera de 14 días; conviene acotar explícitamente la ventana en el ingester. |
| Latencia | 91–114 h observadas; vigilar si supera 120 h. |
| Tests unitarios de los QG | Pendientes (Fase 10). |
| CI/CD | Pendiente (Fase 10 del roadmap). |
| Tablas `_legacy` | Script de exportación preparado, **no ejecutado**; requiere autorización para DROP. |

---
*Documento mantenido bajo el esquema: problema → alternativas → decisión → justificación → consecuencias.*
