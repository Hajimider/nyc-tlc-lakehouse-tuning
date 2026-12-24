#!/usr/bin/env bash
set -euo pipefail

# Batch runner for nyc-tlc-lakehouse-tuning (aligned with run_pipeline.py CLI)
# Usage:
#   ./scripts/run_lakehouse_batch.sh                 # defaults to RUN_MODE=full
#   RUN_MODE=demo ./scripts/run_lakehouse_batch.sh   # synthetic end-to-end check
#   RUN_MODE=benchmarks ./scripts/run_lakehouse_batch.sh  # re-run compaction + benchmarks/run_tuning_bench.py
#
# Environment variables (can be set via .env):
#   TLC_DATA_DIR, TLC_WAREHOUSE_DIR (fallback: ICEBERG_WAREHOUSE_DIR),
#   TLC_OUTPUT_DIR, SPARK_MASTER, SPARK_DRIVER_MEMORY, SPARK_SHUFFLE_PARTITIONS,
#   DEMO_ROWS_PER_MONTH, SMALL_FILES, SKIP_BENCHMARKS, ICEBERG_JAR_PATH,
#   PYTHON_BIN, LOG_DIR

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
cd "${PROJECT_ROOT}"

if [[ -f "${PROJECT_ROOT}/.env" ]]; then
  set -a
  # shellcheck disable=SC1091
  source "${PROJECT_ROOT}/.env"
  set +a
fi

PYTHON_BIN="${PYTHON_BIN:-python3}"
RUN_MODE="${RUN_MODE:-full}"
LOG_DIR="${LOG_DIR:-${PROJECT_ROOT}/logs}"
TIMESTAMP="$(date -u +%Y%m%dT%H%M%SZ)"
LOG_FILE="${LOG_DIR}/lakehouse_batch_${TIMESTAMP}.log"
mkdir -p "${LOG_DIR}"

log() {
  printf '[%s] %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*" | tee -a "${LOG_FILE}"
}

on_error() {
  local exit_code=$?
  log "ERROR: batch aborted at line ${1} (exit_code=${exit_code})"
  exit "${exit_code}"
}
trap 'on_error ${LINENO}' ERR

log "Starting lakehouse batch (mode=${RUN_MODE}, project=${PROJECT_ROOT})"

# 1. Pre-flight checks
if ! command -v "${PYTHON_BIN}" >/dev/null 2>&1; then
  log "ERROR: python binary not found: ${PYTHON_BIN}"
  exit 127
fi

if ! command -v java >/dev/null 2>&1; then
  log "ERROR: Java runtime is required for Spark / Iceberg batch jobs"
  exit 127
fi

if [[ ! -f "${PROJECT_ROOT}/run_pipeline.py" ]]; then
  log "ERROR: run_pipeline.py not found in ${PROJECT_ROOT}"
  exit 1
fi

if [[ ! -f "${PROJECT_ROOT}/benchmarks/run_tuning_bench.py" ]]; then
  log "ERROR: benchmarks/run_tuning_bench.py not found in ${PROJECT_ROOT}"
  exit 1
fi

# 2. Build CLI arguments matching run_pipeline.py --help
PIPELINE_ARGS=()
case "${RUN_MODE}" in
  full)
    TLC_DATA_DIR="${TLC_DATA_DIR:-${PROJECT_ROOT}/data/raw}"
    if [[ ! -d "${TLC_DATA_DIR}" ]]; then
      log "ERROR: TLC_DATA_DIR does not exist: ${TLC_DATA_DIR}"
      exit 1
    fi
    PIPELINE_ARGS+=("--full" "--data-dir" "${TLC_DATA_DIR}")
    ;;
  demo)
    TLC_DATA_DIR="${TLC_DATA_DIR:-${PROJECT_ROOT}/data/demo_raw}"
    PIPELINE_ARGS+=("--demo" "--data-dir" "${TLC_DATA_DIR}")
    if [[ -n "${DEMO_ROWS_PER_MONTH:-}" ]]; then
      PIPELINE_ARGS+=("--demo-rows-per-month" "${DEMO_ROWS_PER_MONTH}")
    fi
    ;;
  benchmarks)
    PIPELINE_ARGS+=("--full" "--only-benchmarks")
    ;;
  *)
    log "ERROR: unsupported RUN_MODE='${RUN_MODE}' (expected: full, demo, or benchmarks)"
    exit 2
    ;;
esac

WAREHOUSE_DIR="${TLC_WAREHOUSE_DIR:-${ICEBERG_WAREHOUSE_DIR:-}}"
if [[ -n "${WAREHOUSE_DIR}" ]]; then
  PIPELINE_ARGS+=("--warehouse-dir" "${WAREHOUSE_DIR}")
fi

OUTPUT_DIR="${TLC_OUTPUT_DIR:-${PROJECT_ROOT}/outputs}"
PIPELINE_ARGS+=("--output-dir" "${OUTPUT_DIR}")

if [[ -n "${SPARK_MASTER:-}" ]]; then
  PIPELINE_ARGS+=("--master" "${SPARK_MASTER}")
fi

if [[ -n "${SPARK_DRIVER_MEMORY:-}" ]]; then
  PIPELINE_ARGS+=("--driver-memory" "${SPARK_DRIVER_MEMORY}")
fi

if [[ -n "${SPARK_SHUFFLE_PARTITIONS:-}" ]]; then
  PIPELINE_ARGS+=("--shuffle-partitions" "${SPARK_SHUFFLE_PARTITIONS}")
fi

if [[ -n "${SMALL_FILES:-}" ]]; then
  PIPELINE_ARGS+=("--small-files" "${SMALL_FILES}")
fi

if [[ "${RUN_MODE}" != "benchmarks" && "${SKIP_BENCHMARKS:-0}" == "1" ]]; then
  PIPELINE_ARGS+=("--skip-benchmarks")
fi

# 3. Execute pipeline (invokes benchmarks/run_tuning_bench.py unless --skip-benchmarks)
log "Running pipeline: ${PYTHON_BIN} run_pipeline.py ${PIPELINE_ARGS[*]}"
"${PYTHON_BIN}" run_pipeline.py "${PIPELINE_ARGS[@]}" 2>&1 | tee -a "${LOG_FILE}"

# 4. Verify required static outputs for dashboard
REQUIRED_OUTPUTS=(
  "lakehouse_summary.json"
  "ads_borough_kpi.csv"
  "ads_zone_hourly_demand.csv"
  "ads_top_zones_skew.csv"
  "quarantine_summary.csv"
  "tuning_benchmarks.csv"
  "tuning_explain_plans.json"
  "iceberg_ops_audit.json"
)

missing=0
for filename in "${REQUIRED_OUTPUTS[@]}"; do
  if [[ ! -s "${OUTPUT_DIR}/${filename}" ]]; then
    log "ERROR: missing or empty output artifact: ${OUTPUT_DIR}/${filename}"
    missing=1
  fi
done

if [[ "${missing}" -ne 0 ]]; then
  log "ERROR: output contract check failed"
  exit 2
fi

log "Lakehouse batch completed successfully. Log saved to ${LOG_FILE}"
