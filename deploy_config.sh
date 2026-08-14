#!/usr/bin/env bash
# Usage: ./scripts/deploy_config.sh [target]
# Validates runtime config files, ensures UC schemas and volumes exist,
# deploys the DAB bundle, then uploads config files to the target UC Volume.
# Defaults to the lab target if no argument is supplied.
set -euo pipefail

TARGET=${1:-lab}
CATALOG="hfhi_irs_${TARGET}"

# Local dev only — CI uses DATABRICKS_HOST + DATABRICKS_CLIENT_ID (Databricks OIDC).
# Uses the ~/.databrickscfg profile named after the target (e.g. [lab]).
# Override with DATABRICKS_CONFIG_PROFILE=<name> if your profile is named differently.
if [ -z "${CI:-}" ]; then
  export DATABRICKS_CONFIG_PROFILE="${DATABRICKS_CONFIG_PROFILE:-$TARGET}"

  echo "--- Checking Databricks auth (profile: ${DATABRICKS_CONFIG_PROFILE})"
  if ! AUTH_ERR=$(databricks current-user me --output json 2>&1); then
    echo "ERROR: cannot authenticate to Databricks."
    echo "$AUTH_ERR"
    echo "Fix: run 'databricks auth login --profile ${DATABRICKS_CONFIG_PROFILE}'"
    echo "     or set DATABRICKS_CONFIG_PROFILE to an existing profile in ~/.databrickscfg"
    exit 1
  fi
  echo "OK"
fi

# ── Pre-flight checks ─────────────────────────────────────────────────────────

echo "--- Checking util/EIN_for_Affiliates.csv"
[ -f util/EIN_for_Affiliates.csv ] \
  || { echo "ERROR: util/EIN_for_Affiliates.csv not found"; exit 1; }
[ -s util/EIN_for_Affiliates.csv ] \
  || { echo "ERROR: util/EIN_for_Affiliates.csv is empty"; exit 1; }
echo "OK"

echo "--- Validating util/config.yaml"
python3 -c "import yaml" 2>/dev/null || python3 -m pip install "pyyaml==6.0.2" -q
python3 - <<'EOF'
import sys
import yaml

REQUIRED_KEYS = [
    "catalog", "bronze_schema", "audit_schema",
    "raw_xml_path", "filtered_xml_path", "ein_csv_path",
    "manifest_table", "lineage_table", "missing_eins_table",
    "pipeline_run_table", "bronze_table_990", "bronze_table_990ez",
    "bad_records_path", "irs_url", "user_agent",
    "max_retries", "retry_interval_minutes",
    "retry_backoff_base_seconds", "retry_backoff_max_seconds",
    "request_delay_seconds", "lookback_years", "amendment_lookback_years",
    "batch_size", "mode", "ein_column", "exclude_return_types",
    "alert_email",
    "bronze_max_duration_seconds", "silver_max_duration_seconds",
    "gold_max_duration_seconds",
]

VALID_MODES = {"incremental", "backfill", "manual"}

try:
    with open("util/config.yaml") as f:
        cfg = yaml.safe_load(f)
except yaml.YAMLError as e:
    print(f"ERROR: config.yaml is not valid YAML — {e}")
    sys.exit(1)

missing = [k for k in REQUIRED_KEYS if k not in cfg]
if missing:
    print(f"ERROR: config.yaml is missing required keys: {', '.join(missing)}")
    sys.exit(1)

if cfg["mode"] not in VALID_MODES:
    print(f"ERROR: config.yaml 'mode' must be one of {VALID_MODES}, got '{cfg['mode']}'")
    sys.exit(1)

if cfg["mode"] == "manual" and not cfg.get("years"):
    print("ERROR: config.yaml 'years' is required when mode is 'manual'")
    sys.exit(1)

print("OK")
EOF

# ── Verify UC schemas exist ───────────────────────────────────────────────────

echo "--- Verifying UC schemas exist in ${CATALOG}"
for SCHEMA in bronze audit; do
  if SCHEMA_ERR=$(databricks schemas get "${CATALOG}.${SCHEMA}" 2>&1 >/dev/null); then
    echo "  ${SCHEMA}: exists"
  else
    echo "ERROR: could not read schema ${CATALOG}.${SCHEMA}"
    echo "$SCHEMA_ERR"
    exit 1
  fi
done
echo "OK"

# ── Ensure UC Volumes exist ───────────────────────────────────────────────────

echo "--- Ensuring UC volumes exist under ${CATALOG}.bronze"
for VOL in irs_config irs_inbound irs_output irs_quarantine; do
  if databricks volumes read "${CATALOG}.bronze.${VOL}" > /dev/null 2>&1; then
    echo "  ${VOL}: exists"
  else
    echo "  ${VOL}: creating..."
    databricks volumes create --json \
      "{\"catalog_name\":\"${CATALOG}\",\"schema_name\":\"bronze\",\"name\":\"${VOL}\",\"volume_type\":\"MANAGED\"}"
  fi
done
echo "OK"

# ── Extract DAB variable values from util/config.yaml ─────────────────────────
# alert_email and duration thresholds are defined in util/config.yaml (single source
# of truth) and injected into the bundle as --var flags below.
# If these values change in config.yaml, re-run this script to redeploy the DAB.

_cfg() { python3 -c "import yaml; c=yaml.safe_load(open('util/config.yaml')); print(c['$1'])"; }

ALERT_EMAIL=$(_cfg alert_email)
BRONZE_MAX_DURATION_SECONDS=$(_cfg bronze_max_duration_seconds)
SILVER_MAX_DURATION_SECONDS=$(_cfg silver_max_duration_seconds)
GOLD_MAX_DURATION_SECONDS=$(_cfg gold_max_duration_seconds)

# ── Resolve SQL Warehouse ID ──────────────────────────────────────────────────
# Looks up the "test_cluster" by exact name in the target workspace
# so the ID does not need to be hardcoded per environment.

echo "--- Resolving SQL warehouse ID in ${TARGET} workspace"
WAREHOUSE_ID=$(python3 - <<'PYEOF'
import subprocess, json, sys

result = subprocess.run(
    ["databricks", "warehouses", "list", "--output", "json"],
    capture_output=True, text=True,
)
if result.returncode != 0:
    print(result.stderr.strip(), file=sys.stderr)
    sys.exit(1)

data = json.loads(result.stdout or "[]")
warehouses = data if isinstance(data, list) else data.get("warehouses", [])
warehouse = next(
    (w for w in warehouses if w.get("name") == "test_cluster"),
    None,
)
if warehouse is None:
    available = [w.get("name") for w in warehouses]
    sys.exit(f"ERROR: 'test_cluster' not found. Available warehouses: {available}")

print(warehouse["id"])
PYEOF
)
[ -n "$WAREHOUSE_ID" ] || { echo "ERROR: Could not resolve SQL warehouse ID"; exit 1; }
echo "  Resolved warehouse_id: ${WAREHOUSE_ID}"
echo "OK"

# ── Verify resolved deploy variables ─────────────────────────────────────────

CONFIG_PATH="/Volumes/${CATALOG}/bronze/irs_config/config.yaml"

echo "--- Deploy variables"
echo "  TARGET:                       ${TARGET}"
echo "  CATALOG:                      ${CATALOG}"
echo "  CONFIG_PATH:                  ${CONFIG_PATH}"
echo "  WAREHOUSE_ID:                 ${WAREHOUSE_ID}"
echo "  ALERT_EMAIL:                  ${ALERT_EMAIL}"
echo "  BRONZE_MAX_DURATION_SECONDS:  ${BRONZE_MAX_DURATION_SECONDS}"
echo "  SILVER_MAX_DURATION_SECONDS:  ${SILVER_MAX_DURATION_SECONDS}"
echo "  GOLD_MAX_DURATION_SECONDS:    ${GOLD_MAX_DURATION_SECONDS}"

# Guard: warehouse_id must be a real resolved value, not the placeholder default.
if [ "$WAREHOUSE_ID" = "unset-run-deploy-config-sh" ] || [ -z "$WAREHOUSE_ID" ]; then
  echo "ERROR: WAREHOUSE_ID was not resolved — ensure the test_cluster exists in the ${TARGET} workspace"
  exit 1
fi
echo "OK"

# ── Deploy ────────────────────────────────────────────────────────────────────

# DAB does not interpolate ${var.xxx} inside file_path-referenced JSON content,
# so substitute {catalog} in the dashboard JSON before deploying and restore after.
_DASH_FILE="dashboards/HFHI Affiliate Financial Overview.lvdash.json"
_DASH_BACKUP=$(mktemp /tmp/irs_dash_XXXXXX.json)
cp "$_DASH_FILE" "$_DASH_BACKUP"
sed "s/{catalog}/${CATALOG}/g" "$_DASH_BACKUP" > "$_DASH_FILE"
trap 'cp "$_DASH_BACKUP" "$_DASH_FILE" 2>/dev/null || true; rm -f "$_DASH_BACKUP"' EXIT

databricks bundle deploy --force --target "$TARGET" \
  --var="catalog=${CATALOG}" \
  --var="config_path=${CONFIG_PATH}" \
  --var="alert_email=${ALERT_EMAIL}" \
  --var="bronze_max_duration_seconds=${BRONZE_MAX_DURATION_SECONDS}" \
  --var="silver_max_duration_seconds=${SILVER_MAX_DURATION_SECONDS}" \
  --var="gold_max_duration_seconds=${GOLD_MAX_DURATION_SECONDS}" \
  --var="warehouse_id=${WAREHOUSE_ID}"

mv "$_DASH_BACKUP" "$_DASH_FILE"
trap - EXIT

# ── Upload config files to UC Volume ─────────────────────────────────────────

echo "--- Uploading config files to /Volumes/${CATALOG}/bronze/irs_config/"

TMPCONFIG=$(mktemp /tmp/irs_config_XXXXXX.yaml)
sed "s/{catalog}/$CATALOG/g" util/config.yaml > "$TMPCONFIG"
databricks fs cp "$TMPCONFIG" \
  dbfs:/Volumes/${CATALOG}/bronze/irs_config/config.yaml --overwrite
rm -f "$TMPCONFIG"

databricks fs cp util/EIN_for_Affiliates.csv \
  dbfs:/Volumes/${CATALOG}/bronze/irs_config/EIN_for_Affiliates.csv --overwrite

echo "OK"

# ── Deploy Genie Space ────────────────────────────────────────────────────────
# Genie Spaces API validates all data_sources.tables entries exist at deploy time.
# Pre-create empty placeholder tables so the deploy succeeds on the first run,
# before the gold dbt job has populated them. dbt uses CREATE OR REPLACE TABLE,
# so all schemas and data are fully replaced on each pipeline run.

python3 -c "import requests, databricks.sdk" 2>/dev/null \
  || python3 -m pip install -r genie-spaces/requirements.txt -q

echo "--- Creating gold schema and placeholder tables for Genie Space"
python3 - <<PYEOF
import sys
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import StatementState

w = WorkspaceClient()
statements = [
    "CREATE TABLE IF NOT EXISTS ${CATALOG}.gold.dim_affiliate (placeholder STRING) USING DELTA",
    "CREATE TABLE IF NOT EXISTS ${CATALOG}.gold.dim_date (placeholder STRING) USING DELTA",
    "CREATE TABLE IF NOT EXISTS ${CATALOG}.gold.fact_filing (placeholder STRING) USING DELTA",
    "CREATE TABLE IF NOT EXISTS ${CATALOG}.gold.fact_filing_schedule_r_related (placeholder STRING) USING DELTA",
    "CREATE TABLE IF NOT EXISTS ${CATALOG}.gold.rpt_affiliate_scorecard (placeholder STRING) USING DELTA",
    "CREATE TABLE IF NOT EXISTS ${CATALOG}.gold.rpt_affiliate_yoy_financial (placeholder STRING) USING DELTA",
    "CREATE TABLE IF NOT EXISTS ${CATALOG}.gold.rpt_form_schedule_coverage (placeholder STRING) USING DELTA",
    "CREATE TABLE IF NOT EXISTS ${CATALOG}.gold.rpt_government_grants_dashboard (placeholder STRING) USING DELTA",
    "CREATE TABLE IF NOT EXISTS ${CATALOG}.gold.rpt_net_revenue_dashboard (placeholder STRING) USING DELTA",
    "CREATE TABLE IF NOT EXISTS ${CATALOG}.gold.rpt_officer_detail (placeholder STRING) USING DELTA",
    "CREATE TABLE IF NOT EXISTS ${CATALOG}.gold.rpt_revenue_expense_sidebyside (placeholder STRING) USING DELTA",
    "CREATE TABLE IF NOT EXISTS ${CATALOG}.gold.rpt_total_expense_dashboard (placeholder STRING) USING DELTA",
    "CREATE TABLE IF NOT EXISTS ${CATALOG}.gold.rpt_total_revenue_dashboard (placeholder STRING) USING DELTA",
]
for stmt in statements:
    result = w.statement_execution.execute_statement(
        warehouse_id="${WAREHOUSE_ID}",
        statement=stmt,
        wait_timeout="30s",
    )
    if result.status.state != StatementState.SUCCEEDED:
        print(f"ERROR: Statement failed: {result.status.error}", file=sys.stderr)
        sys.exit(1)
PYEOF
echo "OK"

echo "--- Deploying Genie Space"

# Resolve workspace host using the same SDK auth chain as genie_space_manager.py.
# CI sets DATABRICKS_HOST directly; local dev reads it from the configured CLI profile.
# Strip any existing scheme so we can always prepend https:// cleanly.
WORKSPACE_HOST="${DATABRICKS_HOST:-$(python3 -c "from databricks.sdk.config import Config; print(Config().host)")}"
WORKSPACE_HOST="${WORKSPACE_HOST#https://}"
WORKSPACE_HOST="${WORKSPACE_HOST#http://}"

# Substitute {catalog} in space.serialized.json before deploying (catalog varies by target).
_GENIE_TMP=$(mktemp -d)
trap 'rm -rf "$_GENIE_TMP"' EXIT
sed "s/{catalog}/${CATALOG}/g" genie-spaces/space.serialized.json > "$_GENIE_TMP/space.serialized.json"
sed "s/{warehouse_id}/${WAREHOUSE_ID}/g" genie-spaces/space.json > "$_GENIE_TMP/space.json"

GENIE_SPACE_ID=$(
  python3 genie-spaces/genie_space_manager.py deploy \
    --target-host "https://$WORKSPACE_HOST" \
    --manifest    "$_GENIE_TMP/space.json" \
    --output-format json \
  | python3 -c "import json,sys; print(json.load(sys.stdin)['space_id'])"
)
[ -n "$GENIE_SPACE_ID" ] || { echo "ERROR: Could not resolve Genie Space ID"; exit 1; }
echo "  space_id: ${GENIE_SPACE_ID}"
echo "OK"

# Genie Space CAN_MANAGE grants — disabled: the lab-02 and dms groups do not exist
# in this workspace, so the grant fails. The deploying principal retains CAN_MANAGE.
# Re-enable once those groups are provisioned (matches the commented-out
# permissions blocks in resources/*.yml).
#
# echo "--- Granting CAN_MANAGE to lab-02 and dms on Genie Space"
# databricks permissions update genie "$GENIE_SPACE_ID" --json '{
#   "access_control_list": [
#     {"group_name": "lab-02", "permission_level": "CAN_MANAGE"},
#     {"group_name": "dms", "permission_level": "CAN_MANAGE"}
#   ]
# }'
# echo "OK"
