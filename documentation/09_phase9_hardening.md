# 🛡️ Fase 9: Hardening de Producción con Datos Reales

**Fecha de cierre:** 2026-12-17 · **Tag:** `v0.9.0-hardening-gfw`

## 1. Qué significa "Hardening" aquí

*Hardening* es el conjunto de cambios que hacen que el pipeline **siga funcionando bajo condiciones reales adversas**: archivos publicados con años de retraso, reingestas, re-ejecuciones de quality gates, escrituras concurrentes, roles con privilegios mínimos y consumidores leyendo al mismo tiempo que el batch escribe.

La Fase 9 no añade una fuente nueva en lugar de NOAA: **conserva NOAA intacto** y añade GFW como fuente complementaria (ver [08_gfw_integration.md](./08_gfw_integration.md)).

## 2. Particiones y Shadow Partition en QG1

### 2.1 Particionado existente

`bronze.bronze_ais_position` está particionado por día (`bronze_ais_position_YYYY_MM_DD`) con una partición `DEFAULT`. Gold usa `gold.fact_vessel_voyage` incremental. La Fase 9 añade:

*   `airflow/dags/dag_00_partition_maintenance.py`: creación anticipada de particiones.
*   `docker/postgres/init/03_phase9_partitions.sql`: DDL de las estructuras de Fase 9.
*   Auto-reparación en DAG 01: `metadata.ensure_daily_partition()` corre **antes** de cualquier descarga.

### 2.2 QG1 por Shadow Partition

El QG1 original hacía un `UPDATE` masivo sobre millones de filas: MVCC, *bloat* y WAL. Se sustituyó por un patrón **shadow**:

1.  Crear `bronze_ais_position_YYYY_MM_DD_shadow` con `LIKE ... INCLUDING DEFAULTS` y un `CHECK` de ventana.
2.  `INSERT ... SELECT` con las reglas de calidad ya aplicadas (sin índices).
3.  Crear índices **después** del INSERT (`maintenance_work_mem=512MB`, paralelismo 4).
4.  Verificar conteos y enviar rechazos a `quarantine.quarantine_records`.
5.  Swap atómico: `DETACH` de la partición vieja → `ATTACH` de la sombra → verificación → `DROP` de la vieja.

**Incidencias resueltas durante la validación (documentadas por honestidad técnica):**

| Síntoma | Causa | Corrección |
| :--- | :--- | :--- |
| `WrongObjectType: cannot specify storage parameters for a partitioned table` | autovacuum configurado en el padre | Aplicar `autovacuum_enabled` solo a particiones hoja (`pg_partition_tree`) y restaurarlo siempre en `finally` |
| `UndefinedTable: bronze_ais_position_2023_12_30 does not exist` | la fecha del dato real no coincide con el `logical_date` del DAG | Derivar la ventana de `metadata.ingestion_runs` / de los datos reales; adjuntar la sombra sin DETACH si no había partición |
| `CheckViolation` al crear la partición | el `DEFAULT` contenía filas del día | Desacoplar `DEFAULT`, adjuntar la partición, conservar el DEFAULT antiguo como tabla histórica y crear uno nuevo vacío |
| `relation ..._shadow_pk already exists` | nombres de índice son únicos por schema y la partición canónica heredó los del shadow anterior | Sufijo UUID en todos los índices de la sombra; `DROP TABLE IF EXISTS shadow CASCADE` antes de recrear |

**Resultado del QG1 re-ejecutado:** `total=7.313.794`, `valid=7.294.484`, `invalid=19.310`, `strategy=shadow_partition_optimized`. Tiempos: INSERT **52,6 s**, índices **52,7 s**.

## 3. Incrementales sin `--full-refresh`

*   `dbt/maritime/macros/guard_full_refresh.sql` impide `--full-refresh` (macro `on-run-start`).
*   `stg_ais_position`: incremental `append`, exige `ingestion_run_id` por `--vars`, pre-hook con `guard_full_refresh()`, borrado acotado al run y reconstrucción de índices en post-hook.
*   `fact_vessel_voyage`: incremental `delete+insert`, `unique_key=['track_id','start_ts']`, `on_schema_change='append_new_columns'`, pre_hook con guard.
*   La Fase 8 usaba `ExternalTaskSensor`; en la Fase 9 se sustituyó por verificación directa del último QG2 exitoso en la BD de Airflow, porque las corridas manuales tienen `logical_date` distinto y el sensor esperaba medianoche.

## 4. RLS, vistas seguras y RBAC

*   `scripts/security/03_partition_rls.sql`: Row-Level Security sobre particiones.
*   `scripts/security/init_rbac_roles.sql`: creación **idempotente** de roles (ya no `DROP ROLE`, que rompía dependencias); `api_user` y `analyst_user` con `CONNECTION LIMIT 3`.
*   `api/app/routers/vessels.py`: la API consulta `gold.v_fact_vessel_voyage_current` (vista segura), nunca la tabla base.
*   `api/app/db.py`: `pool_size=3`, `max_overflow=0` para alinearse con el pool `api_pool` de Airflow y el límite de conexiones del rol.
*   `docker-compose.yml`: crea los pools `postgres_write` (1 slot, backpressure de escritura) y `api_pool` (3 slots, lectura).

## 5. Tiering (DAG 04)

`airflow/dags/dag_04_data_tiering.py` mueve datos fríos a almacenamiento de menor coste sin borrarlos, manteniendo el linaje por `ingestion_run_id`.

## 6. Validación con datos reales

### 6.1 NOAA — archivo real disponible

NOAA solo publica archival 2023 en la práctica: se sondearon fechas de 2023 a 2026 mediante HEAD y se encontró el último archivo real **`AIS_2023_12_31.zip`** (284.720.709 bytes), con datos hasta **2023-12-30**. Las fechas 2024-01-01, 2025-01-01 y 2026-01-01 devuelven **404**.

> El error original de DAG 01 era `ValueError: NOAA no tiene archivos publicados en los últimos 180 días`. El fix amplió el lookback a **1.460 días** con escaneo por año y búsqueda binaria (~8 HEAD requests, no 1.460).

| Capa | Antes | Después | Métrica |
| :--- | ---: | ---: | :--- |
| Bronze | 8.196.509 | **15.470.303** | `max(position_ts)=2023-12-30 23:59:59+00`, run `87836cc8-e287-47a3-94e5-4a750cc61718`, 7.313.794 filas cargadas |
| Silver | 8.108.862 | **15.422.656** | `stg_ais_position`, 2 runs, `max=2023-12-30 23:59:59+00` |
| Gold | — | **+36.219** | `fact_vessel_voyage INSERT 0 36219` |

### 6.2 GFW — solapamiento

Ventana **[2023-12-23, 2024-01-06]**, 1.369.977 eventos. DAG 05/06/07 en verde. Detalle en [08_gfw_integration.md](./08_gfw_integration.md).

### 6.3 Reconciliación — métrica reina

**`both_agree = 784` (0,08 % del total; 100 % de los pares comparables; 0 `both_disagree`).**

`gfw_only=979.801` (94,61 %) · `noaa_only=55.086` (5,32 %).

### 6.4 Quality Gates y tests

| Verificación | Resultado |
| :--- | :--- |
| QG1 | PASS — 7.313.794 filas, 19.310 en cuarentena |
| QG2 | PASS — 455 `temporal_duplicates`, 4.309 `spatial_speed` (dentro del threshold del 1 %) |
| QG3 | PASS — `cross_layer diff=3,78e-05`, completitud 0 violaciones |
| QG-GFW-1 / 2 / 3 | PASS — 0 violaciones cada uno |
| `dbt test --select tag:gfw` | PASS=11, WARN=0, ERROR=0 |
| `dbt test --select tag:silver` | PASS=21, WARN=0, ERROR=0 |
| `dbt test --select tag:gold` | PASS=36, WARN=0, ERROR=0 |
| `dbt parse` | Sin warnings de deprecación |
| DAGs 01/02/03/05/06/07 | `success` |
| API `GET /health` | HTTP 200, `database=connected`, headers de atribución presentes |

## 7. Deuda técnica reconocida

*   **54.178 puertos GFW sin mapear** de 56.741 con eventos (2.563 mapeados).
*   Tests **unitarios** de los Quality Gates: pendientes.
*   **CI/CD**: pasa a la Fase 10 del roadmap.
*   Tablas `_legacy` (`bronze_ais_position_legacy`, `fact_vessel_voyage_legacy`): script de exportación con verificación de conteos y SHA-256 preparado, **DROP comentado y no ejecutado**.
*   Rate limit GFW: 5 req/s y 50.000/día; vigilar presupuesto en ventanas amplias.

---
*Documento mantenido bajo el esquema: problema → alternativas → decisión → justificación → consecuencias.*
