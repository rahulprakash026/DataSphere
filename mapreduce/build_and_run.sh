#!/usr/bin/env bash
# ==============================================================================
# Build and Execute All 7 Java MapReduce Analytics Jobs
#
# Supports two build modes:
#   --build javac  (default if hadoop CLI is installed; instant, zero extra disk)
#   --build maven  (uses mapreduce/pom.xml via Maven)
#
# Supports two execution modes:
#   --exec local   (runs Hadoop local runner against data/raw/*.csv)
#   --exec hdfs    (runs against /ecommerce/raw/*.csv on HDFS/YARN)
#
# Usage:
#   bash mapreduce/build_and_run.sh --build javac --exec local
#   bash mapreduce/build_and_run.sh --build maven --exec hdfs
# ==============================================================================
set -euo pipefail

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
MR_DIR="${PROJECT_ROOT}/mapreduce"
SRC_DIR="${MR_DIR}/src/main/java"
TARGET_DIR="${MR_DIR}/target"
CLASSES_DIR="${TARGET_DIR}/classes"
JAR_PATH="${TARGET_DIR}/ecommerce-mapreduce-1.0.0.jar"

BUILD_MODE="javac"
EXEC_MODE="local"
TOP_K="20"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --build) BUILD_MODE="$2"; shift 2 ;;
    --exec) EXEC_MODE="$2"; shift 2 ;;
    --topk) TOP_K="$2"; shift 2 ;;
    *) echo "Unknown arg: $1"; exit 1 ;;
  esac
done

echo "[MR] Build mode: ${BUILD_MODE} | Exec mode: ${EXEC_MODE}"
mkdir -p "${TARGET_DIR}"

if [[ "${BUILD_MODE}" == "maven" ]]; then
  (cd "${MR_DIR}" && mvn -q clean package -DskipTests)
else
  rm -rf "${CLASSES_DIR}"
  mkdir -p "${CLASSES_DIR}"
  HADOOP_CP="$(hadoop classpath)"
  javac --release 8 -cp "${HADOOP_CP}" -d "${CLASSES_DIR}" \
    "${SRC_DIR}"/com/ecommerce/analytics/*.java
  jar -cf "${JAR_PATH}" -C "${CLASSES_DIR}" .
fi

echo "[MR] Built JAR: ${JAR_PATH} ($(du -h "${JAR_PATH}" | awk '{print $1}'))"

if [[ "${EXEC_MODE}" == "hdfs" ]]; then
  HDFS_BASE="${HDFS_BASE_PATH:-/ecommerce}"
  IN_ORDERS="${HDFS_BASE}/raw/orders/orders.csv"
  IN_ITEMS="${HDFS_BASE}/raw/order_items/order_items.csv"
  IN_PAYMENTS="${HDFS_BASE}/raw/payments/payments.csv"
  OUT_BASE="${HDFS_BASE}/processed/mapreduce"
  EXTRA_CONF=""
  clean_out() { hdfs dfs -rm -r -f "$1" >/dev/null 2>&1 || true; }
else
  IN_ORDERS="file://${PROJECT_ROOT}/data/raw/orders.csv"
  IN_ITEMS="file://${PROJECT_ROOT}/data/raw/order_items.csv"
  IN_PAYMENTS="file://${PROJECT_ROOT}/data/raw/payments.csv"
  OUT_BASE="file://${PROJECT_ROOT}/data/processed/mapreduce"
  LOCAL_OUT="${PROJECT_ROOT}/data/processed/mapreduce"
  mkdir -p "${LOCAL_OUT}"
  EXTRA_CONF=""
  clean_out() { rm -rf "${1#file://}"; }
fi

run_job() {
  local name="$1"
  local main_class="$2"
  local input_path="$3"
  local output_path="$4"
  shift 4
  echo ""
  echo ">>> Running MapReduce Job: ${name} (${main_class})"
  clean_out "${output_path}"
  local tmp_log
  tmp_log="$(mktemp)"
  if ! hadoop jar "${JAR_PATH}" "${main_class}" "${input_path}" "${output_path}" "$@" >"${tmp_log}" 2>&1; then
    echo "ERROR: Job ${name} failed! Log output:"
    cat "${tmp_log}"
    rm -f "${tmp_log}"
    exit 1
  fi
  grep -E "Job job_|completed successfully|Map input records|Map output records|Reduce output records|MALFORMED_ROWS|NUMERIC_PARSE_ERRORS" "${tmp_log}" || true
  rm -f "${tmp_log}"
  echo "<<< Finished ${name} -> ${output_path}"
}

run_job "total_sales"           "com.ecommerce.analytics.TotalSalesJob"         "${IN_ORDERS}"   "${OUT_BASE}/total_sales"
run_job "product_sales"         "com.ecommerce.analytics.ProductSalesJob"       "${IN_ITEMS}"    "${OUT_BASE}/product_sales"
run_job "city_revenue"          "com.ecommerce.analytics.CityRevenueJob"        "${IN_ORDERS}"   "${OUT_BASE}/city_revenue"
run_job "monthly_sales"         "com.ecommerce.analytics.MonthlySalesJob"       "${IN_ORDERS}"   "${OUT_BASE}/monthly_sales"
run_job "top_selling_products"  "com.ecommerce.analytics.TopSellingProductsJob" "${IN_ITEMS}"    "${OUT_BASE}/top_selling_products" "${TOP_K}"
run_job "customer_frequency"    "com.ecommerce.analytics.CustomerFrequencyJob"  "${IN_ORDERS}"   "${OUT_BASE}/customer_frequency"
run_job "payment_method"        "com.ecommerce.analytics.PaymentMethodJob"      "${IN_PAYMENTS}" "${OUT_BASE}/payment_method"

echo ""
echo "[MR] All 7 MapReduce jobs completed!"
