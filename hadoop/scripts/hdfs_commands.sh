#!/usr/bin/env bash
# ==============================================================================
# Hadoop HDFS Lifecycle & Directory Management Helper Script
# Usage: bash hadoop/scripts/hdfs_commands.sh <command> [args...]
# Commands: start | stop | status | init-dirs | upload | ls | download | delete | report
# ==============================================================================
set -euo pipefail

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
RAW_DIR="${PROJECT_ROOT}/data/raw"
LOCAL_OUT="${PROJECT_ROOT}/data/processed"
HDFS_BASE="${HDFS_BASE_PATH:-/ecommerce}"

cmd="${1:-help}"
shift || true

case "${cmd}" in
  start)
    echo "[HDFS] Starting Hadoop DFS and YARN daemons..."
    start-dfs.sh
    start-yarn.sh || true
    jps
    ;;
  stop)
    echo "[HDFS] Stopping Hadoop YARN and DFS daemons..."
    stop-yarn.sh || true
    stop-dfs.sh
    ;;
  status)
    echo "[HDFS] Checking cluster health and daemon processes..."
    jps || true
    hdfs dfsadmin -report
    ;;
  init-dirs)
    echo "[HDFS] Creating structured directory hierarchy under ${HDFS_BASE}..."
    hdfs dfs -mkdir -p \
      "${HDFS_BASE}/raw/customers" \
      "${HDFS_BASE}/raw/products" \
      "${HDFS_BASE}/raw/orders" \
      "${HDFS_BASE}/raw/order_items" \
      "${HDFS_BASE}/raw/payments" \
      "${HDFS_BASE}/raw/reviews" \
      "${HDFS_BASE}/processed/mapreduce" \
      "${HDFS_BASE}/analytics" \
      "${HDFS_BASE}/reports"
    hdfs dfs -ls -R "${HDFS_BASE}"
    ;;
  upload)
    echo "[HDFS] Uploading raw CSV datasets from ${RAW_DIR} to ${HDFS_BASE}/raw ..."
    for entity in customers products orders order_items payments reviews; do
      src="${RAW_DIR}/${entity}.csv"
      if [[ -f "${src}" ]]; then
        hdfs dfs -mkdir -p "${HDFS_BASE}/raw/${entity}"
        hdfs dfs -put -f "${src}" "${HDFS_BASE}/raw/${entity}/${entity}.csv"
        echo "  Uploaded ${entity}.csv -> ${HDFS_BASE}/raw/${entity}/${entity}.csv"
      else
        echo "  WARN: Missing ${src}"
      fi
    done
    ;;
  ls)
    target="${1:-${HDFS_BASE}}"
    hdfs dfs -ls -h -R "${target}"
    ;;
  view)
    target="${1:?Usage: view <hdfs-path>}"
    hdfs dfs -cat "${target}" | head -n 25
    ;;
  download)
    hdfs_path="${1:?Usage: download <hdfs-path> [local-dest]}"
    local_dest="${2:-${LOCAL_OUT}}"
    mkdir -p "${local_dest}"
    hdfs dfs -get -f "${hdfs_path}" "${local_dest}"
    echo "[HDFS] Downloaded ${hdfs_path} -> ${local_dest}"
    ;;
  delete)
    target="${1:?Usage: delete <hdfs-path>}"
    echo "[HDFS] Deleting ${target} ..."
    hdfs dfs -rm -r -f "${target}"
    ;;
  report)
    hdfs dfs -du -h "${HDFS_BASE}"
    ;;
  help|*)
    cat <<EOF
Hadoop HDFS Management Commands:
  bash hadoop/scripts/hdfs_commands.sh start
  bash hadoop/scripts/hdfs_commands.sh stop
  bash hadoop/scripts/hdfs_commands.sh status
  bash hadoop/scripts/hdfs_commands.sh init-dirs
  bash hadoop/scripts/hdfs_commands.sh upload
  bash hadoop/scripts/hdfs_commands.sh ls [/ecommerce]
  bash hadoop/scripts/hdfs_commands.sh view /ecommerce/raw/orders/orders.csv
  bash hadoop/scripts/hdfs_commands.sh download /ecommerce/processed/mapreduce data/processed
  bash hadoop/scripts/hdfs_commands.sh delete /ecommerce/tmp
  bash hadoop/scripts/hdfs_commands.sh report
EOF
    ;;
esac
