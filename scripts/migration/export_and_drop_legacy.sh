#!/usr/bin/env bash
# ============================================================
# Exporta las tablas _legacy a Parquet, verifica integridad y
# (SOLO tras verificación explícita) permite DROP de las tablas.
# NO EJECUTAR sin autorización del usuario.
# ============================================================
set -euo pipefail

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$PROJECT_ROOT"
set -a; source "$PROJECT_ROOT/.env"; set +a

PG=dip-project-postgres
OUT="$PROJECT_ROOT/backups/legacy_exports"
mkdir -p "$OUT"

export_table () {
  local table="$1"
  local csv="$OUT/${table}.csv"
  local parquet="$OUT/${table}.parquet"

  echo "→ Exportando $table"
  docker exec -i "$PG" psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v ON_ERROR_STOP=1 \
    -c "COPY (SELECT * FROM $table) TO STDOUT WITH (FORMAT csv, HEADER true)" > "$csv"

  python - "$csv" "$parquet" <<'PY'
import sys
import polars as pl
src, dst = sys.argv[1], sys.argv[2]
pl.read_csv(src, infer_schema_length=0, truncate_ragged_lines=True).write_parquet(dst, compression="zstd")
PY

  local rows_csv rows_db sha
  rows_csv=$(( $(wc -l < "$csv") - 1 ))
  rows_db=$(docker exec -i "$PG" psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -Atc "SELECT COUNT(*) FROM $table")
  sha=$(sha256sum "$parquet" | cut -d' ' -f1)
  echo "$table | csv_rows=$rows_csv | db_rows=$rows_db | sha256=$sha"

  if [ "$rows_csv" != "$rows_db" ]; then
    echo "ERROR: conteos no coinciden para $table" >&2
    exit 1
  fi
  echo "$sha  $parquet" > "$parquet.sha256"
  rm -f "$csv"
}

export_table "bronze.bronze_ais_position_legacy"
export_table "gold.fact_vessel_voyage_legacy"

echo "Verificación completada. Revisar los .sha256 y los Parquet antes de cualquier DROP."
echo "Para eliminar las tablas (SOLO con autorización), descomenta las líneas siguientes:"
# docker exec -i "$PG" psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v ON_ERROR_STOP=1 \
#   -c "DROP TABLE bronze.bronze_ais_position_legacy; DROP TABLE gold.fact_vessel_voyage_legacy;"
