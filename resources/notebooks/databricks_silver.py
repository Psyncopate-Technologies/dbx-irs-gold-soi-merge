# Databricks notebook source

# COMMAND ----------

# MAGIC %pip install dbt-databricks --upgrade --quiet

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import os
import tempfile
import yaml

# Derive dbt project path relative to this notebook's location
_notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
PROJECT_DIR    = "/Workspace" + os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(_notebook_path))), "tasks", "dbt")
CONFIG_PATH    = "/Volumes/hfhi-irs-lab/bronze/irs_config/config.yaml"
EIN_CSV_PATH   = "/Volumes/hfhi-irs-lab/bronze/irs_config/EIN_for_Affiliates.csv"

# Pre-flight: fail fast if required files are missing from the Volume
_missing = [p for p in (CONFIG_PATH, EIN_CSV_PATH) if not os.path.exists(p)]
if _missing:
    raise FileNotFoundError(
        "Required files not found in Volume — upload them before running:\n"
        + "\n".join(f"  {p}" for p in _missing)
    )

# Load static configuration
with open(CONFIG_PATH) as _f:
    _cfg = yaml.safe_load(_f)

CATALOG   = _cfg["catalog"]
TARGET    = _cfg["target"]
HTTP_PATH = _cfg["http_path"]
THREADS   = _cfg.get("threads", 4)

# Databricks injects host and token automatically from the running cluster context
DATABRICKS_HOST  = spark.conf.get("spark.databricks.workspaceUrl", "")
DATABRICKS_TOKEN = dbutils.notebook.entry_point.getDbutils().notebook().getContext().apiToken().get()

print(f"Project dir : {PROJECT_DIR}")
print(f"Config      : {CONFIG_PATH}")
print(f"Catalog     : {CATALOG}")
print(f"Host        : {DATABRICKS_HOST}")
print(f"HTTP path   : {HTTP_PATH}")

# COMMAND ----------

# Write a runtime profiles.yml pointing at the SQL Warehouse
PROFILES = {
    "hfhi_irs990": {
        "target": TARGET,
        "outputs": {
            TARGET: {
                "type":      "databricks",
                "catalog":   CATALOG,
                "schema":    "silver",
                "host":      DATABRICKS_HOST,
                "http_path": HTTP_PATH,
                "token":     DATABRICKS_TOKEN,
                "threads":   THREADS,
            }
        }
    }
}

profiles_dir  = tempfile.mkdtemp(prefix="dbt_profiles_")
profiles_path = os.path.join(profiles_dir, "profiles.yml")

with open(profiles_path, "w") as f:
    yaml.dump(PROFILES, f, default_flow_style=False)

print(f"profiles.yml written to: {profiles_path}")

# COMMAND ----------

from dbt.cli.main import dbtRunner, dbtRunnerResult

dbt = dbtRunner()

def run_dbt(*args):
    base = ["--project-dir", PROJECT_DIR, "--profiles-dir", profiles_dir]
    result: dbtRunnerResult = dbt.invoke(list(args) + base)
    if result.exception:
        raise result.exception
    # Also raise on node-level failures so dbt test never runs against missing tables
    if hasattr(result, "result") and result.result is not None:
        failed = [
            r for r in result.result.results
            if hasattr(r, "status") and str(r.status) in ("error", "fail")
        ]
        if failed:
            msgs = "\n".join(
                f"  {r.node.unique_id}:\n    {getattr(r, 'message', str(r.status))}"
                for r in failed
            )
            raise RuntimeError(f"{len(failed)} dbt node(s) failed:\n{msgs}")
    return result

# COMMAND ----------

# Run silver models only — on-run-start hook in dbt_project.yml refreshes bronze.hfhi_affiliate_data first
run_dbt("run", "--exclude", "gold")

# COMMAND ----------

# Run tests for silver models only
run_dbt("test", "--exclude", "gold")
