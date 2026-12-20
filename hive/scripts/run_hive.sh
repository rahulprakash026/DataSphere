#!/usr/bin/env bash
# ==============================================================================
# Run Apache Hive DDL & Analytical Queries via Beeline (HiveServer2)
# Usage: bash hive/scripts/run_hive.sh
# ==============================================================================
set -euo pipefail

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
HIVE_HOST="${HIVE_HOST:-localhost}"
HIVE_PORT="${HIVE_PORT:-10000}"
HIVE_USER="${HIVE_USER:-hive}"
JDBC_URL="jdbc:hive2://${HIVE_HOST}:${HIVE_PORT}/default;auth=noSasl"

echo "[Hive] Executing DDL and loading ORC tables on ${JDBC_URL} ..."
beeline -u "${JDBC_URL}" -n "${HIVE_USER}" -f "${PROJECT_ROOT}/hive/queries/01_create_database.hql"
beeline -u "${JDBC_URL}" -n "${HIVE_USER}" -f "${PROJECT_ROOT}/hive/queries/02_create_tables.hql"
beeline -u "${JDBC_URL}" -n "${HIVE_USER}" -f "${PROJECT_ROOT}/hive/queries/03_load_data.hql"

echo "[Hive] Running 10 analytical queries ..."
beeline -u "${JDBC_URL}" -n "${HIVE_USER}" --outputformat=csv2 \
  -f "${PROJECT_ROOT}/hive/queries/04_analytical_queries.hql" \
  > "${PROJECT_ROOT}/data/processed/hive/analytical_results.txt"

echo "[Hive] Done!"
