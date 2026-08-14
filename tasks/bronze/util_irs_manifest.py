# Delta-backed manifest and lineage for the IRS 990 pipeline on Databricks.
#
# Replaces configs/scraper_manifest.json (local) with UC-managed Delta tables
# under the Unity Catalog. Storage is owned by Unity Catalog — no external
# locations or ADLS paths are required.
#
#   - manifest       — one row per IRS zip; tracks download / extract / filter timings
#   - lineage        — one row per matched XML; per-return dedup key + metadata for downstream bronze/silver consumers
#   - pipeline_run   — one row per job execution; whole-run observability
#
# Every write is captured in the Delta log — run `DESCRIBE HISTORY <table>` to
# see the change trail across ingest and filter job runs.
#
# Manifest schema:
#   filename           STRING  (PK)
#   url                STRING
#   etag               STRING
#   last_modified      STRING
#   size               BIGINT
#   content_hash       STRING
#   downloaded_at      TIMESTAMP
#   extracted_at       TIMESTAMP
#   filtered_at        TIMESTAMP
#   status             STRING   — zip processing state (DISCOVERED / DOWNLOADING /
#                                 EXTRACTED / SKIPPED / FAILED / FILTERING /
#                                 FILTERED / FILTER_FAILED)
#   xml_count          BIGINT   — number of XMLs extracted from the zip
#   download_attempts  INT      — retry count for the most recent download
#   error_message      STRING   — last error message (NULL on success)
#   run_id             STRING   — pipeline run that last touched this zip
#   discovery_method   STRING   — "auto" (year scan) or "config" (manual years list)
#   estimated_year     INT      — tax year parsed from the zip filename
#
# Lineage schema:
#   object_id, ein, tax_year, form_type, return_type_cd, is_amended, file_hash,
#   raw_adls_path, source_zip, file_size_kb, bronze_status, created_at, run_id,
#   silver_status, silver_path, silver_processed_at
#   (file_hash = SHA-256 of xml_content; used as the dedup key)
#
# Pipeline-run schema (whole-run observability):
#   run_id          STRING  (PK)
#   job_name        STRING  ("ingest" or "filter")
#   started_at      TIMESTAMP
#   completed_at    TIMESTAMP
#   status          STRING  (RUNNING / COMPLETED / FAILED)
#   zips_discovered INT
#   zips_downloaded INT
#   zips_skipped    INT
#   zips_failed     INT
#   xmls_ingested   BIGINT
#   xmls_filtered   BIGINT
#   error_count     INT
#   error_summary   STRING
#
# Pipeline-level control state lives as Delta TBLPROPERTIES on the manifest table:
#   - irs_pipeline.first_run_completed          — flips true after first successful ingest
#   - irs_pipeline.consecutive_zero_discoveries — counter for discovery-health monitoring

from datetime import datetime
from typing import Any

from pyspark.sql import Row, SparkSession
from pyspark.sql.types import (
    BooleanType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

MANIFEST_SCHEMA = StructType([
    StructField("run_id", StringType(), True),
    StructField("filename", StringType(), False),
    StructField("url", StringType(), True),
    StructField("etag", StringType(), True),
    StructField("last_modified", StringType(), True),
    StructField("size", LongType(), True),
    StructField("content_hash", StringType(), True),
    StructField("downloaded_at", TimestampType(), True),
    StructField("extracted_at", TimestampType(), True),
    StructField("filtered_at", TimestampType(), True),
    StructField("status", StringType(), True),
    StructField("xml_count", LongType(), True),
    StructField("download_attempts", IntegerType(), True),
    StructField("error_message", StringType(), True),
    StructField("discovery_method", StringType(), True),
    StructField("estimated_year", IntegerType(), True),
])

LINEAGE_SCHEMA = StructType([
    StructField("run_id", StringType(), False),
    StructField("object_id", StringType(), False),
    StructField("ein", StringType(), False),
    StructField("tax_year", StringType(), True),
    StructField("form_type", StringType(), True),
    StructField("return_type_cd", StringType(), True),
    StructField("is_amended", BooleanType(), False),
    StructField("bronze_status", StringType(), False),
    StructField("silver_status", StringType(), True),
    StructField("silver_path", StringType(), True),
    StructField("silver_processed_at", TimestampType(), True),
    StructField("raw_adls_path", StringType(), True),
    StructField("source_zip", StringType(), False),
    StructField("file_hash", StringType(), False),
    StructField("file_size_kb", LongType(), True),
    StructField("created_at", TimestampType(), False),
])

PIPELINE_RUN_SCHEMA = StructType([
    StructField("run_id", StringType(), False),
    StructField("job_name", StringType(), False),
    StructField("started_at", TimestampType(), False),
    StructField("completed_at", TimestampType(), True),
    StructField("status", StringType(), False),
    StructField("zips_discovered", IntegerType(), True),
    StructField("zips_downloaded", IntegerType(), True),
    StructField("zips_skipped", IntegerType(), True),
    StructField("zips_failed", IntegerType(), True),
    StructField("xmls_ingested", LongType(), True),
    StructField("xmls_filtered", LongType(), True),
    StructField("error_count", IntegerType(), True),
    StructField("error_summary", StringType(), True),
    StructField("run_summary", StringType(), True),
])

# Zip-level status constants
STATUS_DISCOVERED = "DISCOVERED"
STATUS_DOWNLOADING = "DOWNLOADING"
STATUS_EXTRACTED = "EXTRACTED"
STATUS_SKIPPED = "SKIPPED"
STATUS_FAILED = "FAILED"
STATUS_FILTERING = "FILTERING"
STATUS_FILTERED = "FILTERED"
STATUS_FILTER_FAILED = "FILTER_FAILED"

# Columns that may not exist on tables created before tracking was added.
_MANIFEST_UPGRADE_COLS = [
    ("status", "STRING"),
    ("xml_count", "BIGINT"),
    ("download_attempts", "INT"),
    ("error_message", "STRING"),
]

FIRST_RUN_PROP = "irs_pipeline.first_run_completed"
CONSECUTIVE_ZERO_PROP = "irs_pipeline.consecutive_zero_discoveries"


def _esc(s: str) -> str:
    return s.replace("'", "''")


def ensure_table(spark: SparkSession, table: str) -> None:
    """Create the manifest table as a UC-managed Delta table if it doesn't exist."""
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {table} (
            run_id STRING,
            filename STRING NOT NULL,
            url STRING,
            etag STRING,
            last_modified STRING,
            size BIGINT,
            content_hash STRING,
            downloaded_at TIMESTAMP,
            extracted_at TIMESTAMP,
            filtered_at TIMESTAMP,
            status STRING,
            xml_count BIGINT,
            download_attempts INT,
            error_message STRING,
            discovery_method STRING,
            estimated_year INT
        )
        USING DELTA
    """)
    _upgrade_manifest_schema(spark, table)


def _upgrade_manifest_schema(spark: SparkSession, table: str) -> None:
    """Add tracking columns to an existing manifest table (schema evolution)."""
    try:
        existing = {f.name for f in spark.table(table).schema.fields}
    except Exception:
        return
    for col_name, col_type in _MANIFEST_UPGRADE_COLS:
        if col_name not in existing:
            spark.sql(f"ALTER TABLE {table} ADD COLUMN {col_name} {col_type}")


def is_first_run(spark: SparkSession, table: str) -> bool:
    try:
        rows = spark.sql(f"SHOW TBLPROPERTIES {table}").collect()
    except Exception:
        return True
    for r in rows:
        if r["key"] == FIRST_RUN_PROP and str(r["value"]).lower() == "true":
            return False
    return True


def mark_first_run_completed(spark: SparkSession, table: str) -> None:
    spark.sql(
        f"ALTER TABLE {table} SET TBLPROPERTIES ('{FIRST_RUN_PROP}' = 'true')"
    )


def load_entries(spark: SparkSession, table: str) -> dict[str, dict[str, Any]]:
    """Return the full manifest as {filename: {column: value, ...}}."""
    out: dict[str, dict[str, Any]] = {}
    for r in spark.table(table).collect():
        d = r.asDict()
        out[d.pop("filename")] = d
    return out


def upsert_entry(spark: SparkSession, table: str, entry: dict[str, Any]) -> None:
    """Upsert a single manifest row. `entry` must include 'filename'."""
    # Row(**kwargs) always sorts keyword arguments alphabetically, so positional
    # schema matching would misalign columns (e.g. a filename string landing in a
    # TIMESTAMP slot).  Build a plain list in schema field order instead.
    values = [entry.get(f.name) for f in MANIFEST_SCHEMA.fields]
    df = spark.createDataFrame([values], schema=MANIFEST_SCHEMA)
    view = "_manifest_upsert_src"
    df.createOrReplaceTempView(view)
    cols = [f.name for f in MANIFEST_SCHEMA.fields]
    update_set = ", ".join(f"t.{c} = s.{c}" for c in cols)
    insert_cols = ", ".join(cols)
    insert_vals = ", ".join(f"s.{c}" for c in cols)
    try:
        spark.sql(f"""
            MERGE INTO {table} t
            USING {view} s
            ON t.filename = s.filename
            WHEN MATCHED THEN UPDATE SET {update_set}
            WHEN NOT MATCHED THEN INSERT ({insert_cols}) VALUES ({insert_vals})
        """)
    finally:
        spark.catalog.dropTempView(view)


def set_timestamp(
    spark: SparkSession, table: str, filename: str, column: str, ts: datetime
) -> None:
    """Narrow helper to bump a single timestamp column on an existing row."""
    if column not in {"downloaded_at", "extracted_at", "filtered_at"}:
        raise ValueError(f"Refusing to UPDATE unknown column: {column}")
    iso = ts.replace(microsecond=0).isoformat(sep=" ")
    spark.sql(f"""
        UPDATE {table}
        SET {column} = TIMESTAMP '{iso}'
        WHERE filename = '{_esc(filename)}'
    """)


def update_zip_status(
    spark: SparkSession,
    table: str,
    filename: str,
    *,
    status: str | None = None,
    xml_count: int | None = None,
    download_attempts: int | None = None,
    error_message: str | None = None,
) -> None:
    """Update tracking columns on an existing manifest row."""
    parts: list[str] = []
    if status is not None:
        parts.append(f"status = '{_esc(status)}'")
    if xml_count is not None:
        parts.append(f"xml_count = {int(xml_count)}")
    if download_attempts is not None:
        parts.append(f"download_attempts = {int(download_attempts)}")
    if error_message is not None:
        parts.append(f"error_message = '{_esc(error_message)}'")
    elif status is not None and status not in (STATUS_FAILED, STATUS_FILTER_FAILED):
        # Clear prior error on non-failure status transitions.
        parts.append("error_message = NULL")
    if not parts:
        return
    set_clause = ", ".join(parts)
    spark.sql(f"""
        UPDATE {table}
        SET {set_clause}
        WHERE filename = '{_esc(filename)}'
    """)


def batch_update_zip_status(
    spark: SparkSession,
    table: str,
    filenames: list[str],
    *,
    status: str | None = None,
    xml_count: int | None = None,
    download_attempts: int | None = None,
    error_message: str | None = None,
) -> None:
    """Update tracking columns for a list of filenames in a single SQL statement."""
    if not filenames:
        return
    parts: list[str] = []
    if status is not None:
        parts.append(f"status = '{_esc(status)}'")
    if xml_count is not None:
        parts.append(f"xml_count = {int(xml_count)}")
    if download_attempts is not None:
        parts.append(f"download_attempts = {int(download_attempts)}")
    if error_message is not None:
        parts.append(f"error_message = '{_esc(error_message)}'")
    elif status is not None and status not in (STATUS_FAILED, STATUS_FILTER_FAILED):
        parts.append("error_message = NULL")
    if not parts:
        return
    set_clause = ", ".join(parts)
    filenames_sql = ",".join("'" + _esc(f) + "'" for f in filenames)
    spark.sql(f"""
        UPDATE {table}
        SET {set_clause}
        WHERE filename IN ({filenames_sql})
    """)


def mark_zips_filtered(
    spark: SparkSession, table: str, filenames: list[str], ts: datetime
) -> None:
    """Set filtered_at, status=FILTERED, and clear error_message for a list of filenames.

    Combines the two-call pattern (set_timestamp + update_zip_status(FILTERED)) into
    a single SQL statement, halving the Delta log entries written at end-of-run.
    """
    if not filenames:
        return
    iso = ts.replace(microsecond=0).isoformat(sep=" ")
    filenames_sql = ",".join("'" + _esc(f) + "'" for f in filenames)
    spark.sql(f"""
        UPDATE {table}
        SET filtered_at   = TIMESTAMP '{iso}',
            status        = '{STATUS_FILTERED}',
            error_message = NULL
        WHERE filename IN ({filenames_sql})
    """)


# ---------------------------------------------------------------------------
# Discovery-health counter (TBLPROPERTY on the manifest table)
# ---------------------------------------------------------------------------
#
# Increments each run where the IRS page returns zero matching zip links and
# resets to 0 on any successful discovery. Surfaced in the ingest log as
# WARNING (1-2) or CRITICAL (3+) so ops gets a clear signal when the upstream
# HTML layout breaks or the IRS publication cadence lapses.

def get_zero_discovery_count(spark: SparkSession, table: str) -> int:
    try:
        rows = spark.sql(f"SHOW TBLPROPERTIES {table}").collect()
    except Exception:
        return 0
    for r in rows:
        if r["key"] == CONSECUTIVE_ZERO_PROP:
            try:
                return int(r["value"])
            except (TypeError, ValueError):
                return 0
    return 0


def increment_zero_discovery(spark: SparkSession, table: str) -> int:
    """Bump the consecutive zero-discovery counter and return the new value."""
    count = get_zero_discovery_count(spark, table) + 1
    spark.sql(
        f"ALTER TABLE {table} SET TBLPROPERTIES "
        f"('{CONSECUTIVE_ZERO_PROP}' = '{count}')"
    )
    return count


def reset_zero_discovery(spark: SparkSession, table: str) -> None:
    spark.sql(
        f"ALTER TABLE {table} SET TBLPROPERTIES "
        f"('{CONSECUTIVE_ZERO_PROP}' = '0')"
    )


# ---------------------------------------------------------------------------
# Lineage table (per-XML records for bronze/silver dedup + traceability)
# ---------------------------------------------------------------------------

def ensure_lineage_table(spark: SparkSession, table: str) -> None:
    """Create the lineage table as a UC-managed Delta table if it doesn't exist."""
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {table} (
            run_id STRING NOT NULL,
            object_id STRING NOT NULL,
            ein STRING NOT NULL,
            tax_year STRING,
            form_type STRING,
            return_type_cd STRING,
            is_amended BOOLEAN NOT NULL,
            bronze_status STRING NOT NULL,
            silver_status STRING,
            silver_path STRING,
            silver_processed_at TIMESTAMP,
            raw_adls_path STRING,
            source_zip STRING NOT NULL,
            file_hash STRING NOT NULL,
            file_size_kb BIGINT,
            created_at TIMESTAMP NOT NULL
        )
        USING DELTA
        PARTITIONED BY (source_zip)
    """)


def reset_filtered_at(spark: SparkSession, table: str, filenames: list[str]) -> None:
    """Reset filtered_at to NULL for the given zips.

    Used in backfill mode so the filter job re-processes these ZIPs even if
    filtered_at was previously set (i.e. extracted_at <= filtered_at).
    """
    if not filenames:
        return
    filenames_sql = ",".join("'" + _esc(f) + "'" for f in filenames)
    spark.sql(f"UPDATE {table} SET filtered_at = NULL WHERE filename IN ({filenames_sql})")


def delete_lineage_for_zips(spark: SparkSession, table: str, zips: list[str]) -> None:
    """Drop lineage records for the given zips so a re-filter can repopulate them.

    Without this, the SHA-256 dedup guard would skip every record from an amended
    bundle because its hash already exists in lineage from the prior extract.
    """
    if not zips:
        return
    zips_sql = ",".join("'" + _esc(z) + "'" for z in zips)
    spark.sql(f"DELETE FROM {table} WHERE source_zip IN ({zips_sql})")


def reset_parse_failed_for_years(
    spark: SparkSession, table: str, tax_years: set[str], run_id: str
) -> None:
    """Reset ALL PARSE_FAILED lineage rows for the given tax years to PENDING.

    Companion to reset_target_year_lineage_to_pending for records whose source zip
    is not tracked in the manifest (e.g. quarantined records from a previous broader
    backfill that extracted zips outside the current scan window). The filtered XMLs
    already exist in irs_output so only a lineage status reset is needed.
    No-ops for rows that are already PENDING or BRONZE_COMPLETE.
    """
    if not tax_years:
        return
    tax_years_sql = ",".join("'" + _esc(y) + "'" for y in tax_years)
    spark.sql(f"""
        UPDATE {table}
        SET bronze_status = 'PENDING',
            run_id        = '{_esc(run_id)}'
        WHERE tax_year IN ({tax_years_sql})
          AND bronze_status = 'PARSE_FAILED'
    """)


def reset_target_year_lineage_to_pending(
    spark: SparkSession, table: str, zips: list[str], tax_years: set[str], run_id: str
) -> None:
    """Reset PARSE_FAILED and BRONZE_COMPLETE lineage to PENDING for target tax_years.

    Used for re-filter zips where raw JSONL in irs_inbound has been deleted by the
    loader. Filtered XMLs persist in irs_output so only a status reset is needed —
    no JSONL re-reading or XML re-writing. Updates run_id so post-filter stats capture
    these records correctly. Non-target tax_year records are left untouched.
    """
    if not zips or not tax_years:
        return
    zips_sql      = ",".join("'" + _esc(z) + "'" for z in zips)
    tax_years_sql = ",".join("'" + _esc(y) + "'" for y in tax_years)
    spark.sql(f"""
        UPDATE {table}
        SET bronze_status = 'PENDING',
            run_id        = '{_esc(run_id)}'
        WHERE source_zip IN ({zips_sql})
          AND tax_year   IN ({tax_years_sql})
          AND bronze_status IN ('PARSE_FAILED', 'BRONZE_COMPLETE')
    """)


# ---------------------------------------------------------------------------
# Pipeline-run table (whole-run observability & auditing)
# ---------------------------------------------------------------------------
#
# One row per job execution. Tracks aggregate metrics (zips processed, XMLs
# ingested/filtered, error counts) so operators can audit pipeline health
# without scanning the full manifest or lineage tables.

_PIPELINE_RUN_UPGRADE_COLS = [
    ("run_summary", "STRING"),
]


def _upgrade_pipeline_run_schema(spark: SparkSession, table: str) -> None:
    """Add new columns to an existing pipeline-run table (schema evolution)."""
    try:
        existing = {f.name for f in spark.table(table).schema.fields}
    except Exception:
        return
    for col_name, col_type in _PIPELINE_RUN_UPGRADE_COLS:
        if col_name not in existing:
            spark.sql(f"ALTER TABLE {table} ADD COLUMN {col_name} {col_type}")


def ensure_pipeline_run_table(spark: SparkSession, table: str) -> None:
    """Create the pipeline-run table as a UC-managed Delta table if it doesn't exist."""
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {table} (
            run_id STRING NOT NULL,
            job_name STRING NOT NULL,
            started_at TIMESTAMP NOT NULL,
            completed_at TIMESTAMP,
            status STRING NOT NULL,
            zips_discovered INT,
            zips_downloaded INT,
            zips_skipped INT,
            zips_failed INT,
            xmls_ingested BIGINT,
            xmls_filtered BIGINT,
            error_count INT,
            error_summary STRING,
            run_summary STRING
        )
        USING DELTA
    """)
    _upgrade_pipeline_run_schema(spark, table)


def start_pipeline_run(
    spark: SparkSession, table: str, run_id: str, job_name: str
) -> None:
    """Insert a new pipeline-run record with status RUNNING."""
    entry = {
        "run_id": run_id,
        "job_name": job_name,
        "started_at": datetime.now(),
        "completed_at": None,
        "status": "RUNNING",
        "zips_discovered": None,
        "zips_downloaded": None,
        "zips_skipped": None,
        "zips_failed": None,
        "xmls_ingested": None,
        "xmls_filtered": None,
        "error_count": None,
        "error_summary": None,
        "run_summary": None,
    }
    values = [entry.get(f.name) for f in PIPELINE_RUN_SCHEMA.fields]
    df = spark.createDataFrame([values], schema=PIPELINE_RUN_SCHEMA)
    df.write.mode("append").format("delta").saveAsTable(table)


def complete_pipeline_run(
    spark: SparkSession, table: str, run_id: str, **metrics: Any
) -> None:
    """Update a pipeline-run record with final metrics and status.

    Accepted keyword args: status, zips_discovered, zips_downloaded,
    zips_skipped, zips_failed, xmls_ingested, xmls_filtered, error_count,
    error_summary, run_summary (dict or JSON string — persisted to the
    run_summary column for post-job observability).
    """
    import json as _json

    iso = datetime.now().replace(microsecond=0).isoformat(sep=" ")
    parts = [f"completed_at = TIMESTAMP '{iso}'"]
    _str_cols = {"status", "error_summary"}
    _int_cols = {
        "zips_discovered", "zips_downloaded", "zips_skipped", "zips_failed",
        "error_count",
    }
    _long_cols = {"xmls_ingested", "xmls_filtered"}
    for key, value in metrics.items():
        if key in _str_cols and value is not None:
            parts.append(f"{key} = '{_esc(str(value))}'")
        elif key in _int_cols | _long_cols and value is not None:
            parts.append(f"{key} = {int(value)}")
        elif key == "run_summary" and value is not None:
            if isinstance(value, dict):
                serialised = _json.dumps(value, default=str)
            else:
                serialised = str(value)
            parts.append(f"run_summary = '{_esc(serialised)}'")
    set_clause = ", ".join(parts)
    spark.sql(f"""
        UPDATE {table}
        SET {set_clause}
        WHERE run_id = '{_esc(run_id)}'
    """)