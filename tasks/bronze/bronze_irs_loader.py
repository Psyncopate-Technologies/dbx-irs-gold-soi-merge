"""
Bronze-layer loader for filtered IRS 990 XML files on Databricks.

Writes TWO Delta tables (each partitioned by tax_year):
  `{catalog}`.bronze.form_990_raw   – IRS 990 returns
  `{catalog}`.bronze.form_990ez_raw – IRS 990-EZ returns

Uses MERGE WITH SCHEMA EVOLUTION on file_hash for idempotent writes — safe to
re-run on backfill. New IRS fields in later years auto-append as columns.

Data Quality-failed records are written to the irs_quarantine UC Volume as JSON files and
marked PARSE_FAILED in the lineage table.

Bronze table columns (both tables)
────────────────────────────────────
  _run_id             STRING    — pipeline run identifier (internal tracking)
  file_hash           STRING    — SHA-256 of xml_content (dedup / MERGE key)
  ein                 STRING
  organization_name   STRING
  tax_period_begin    STRING
  tax_period_end      STRING
  tax_year            STRING    — year portion of tax_period_end (partition key)
  return_type_cd      STRING
  return_version      STRING    — returnVersion attribute from root <Return> element
  is_amended          BOOLEAN
  filer_state         STRING    — StateAbbreviationCd or CountryCd for foreign filers
  form_type           STRING    — '990' or '990EZ'
  _source_file        STRING    — standard audit column: source file path
  file_name           STRING
  return_ts           STRING    — ReturnTs from ReturnHeader (filing timestamp as ISO string)
  _ingested_at        TIMESTAMP — standard audit column: when record landed in bronze
  _schema_version     STRING    — bronze schema identifier: 'f990-bronze-v1' or 'f990ez-bronze-v1'
  return_data         STRING    — ReturnData element as JSON

Data Quality checks (routed to irs_quarantine as JSON)
─────────────────────────────────────────────
  parse_error              : XML malformed or ReturnData missing — record DROPPED from bronze
  return_data_null_dropped : ReturnData element absent (always co-occurs with parse_error in
                             practice) — record DROPPED from bronze
  ein_null                 : EIN missing or empty — record written to bronze AND quarantine
  ein_bad_length           : EIN not exactly 9 digits after stripping non-numerics — record
                             written to bronze AND quarantine

  Bronze is schema-pure: no DQ flag column is added to bronze rows. Quarantine is the
  sole place to inspect flagged records.

Config keys (config.yaml)
─────────────────────────
  Required : catalog, bronze_schema, bronze_table_990, bronze_table_990ez,
             raw_xml_path, filtered_xml_path, lineage_table, bad_records_path,
             pipeline_run_table
  Optional : run_id, mode, log_level, schema_version_990, schema_version_990ez

Note on schema inference
────────────────────────
  return_data is stored as a JSON string, so Spark schema inference does not
  apply.
"""

from __future__ import annotations

import json
import logging
import os
import shutil
import sys
import uuid
import re
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

try:
    _script_dir = os.path.dirname(os.path.abspath(__file__))
except NameError:
    import inspect
    _script_dir = os.path.dirname(os.path.abspath(
        inspect.getfile(inspect.currentframe())
    ))
sys.path.insert(0, _script_dir)

from util_irs_manifest import (  # noqa: E402
    ensure_pipeline_run_table,
    start_pipeline_run,
    complete_pipeline_run,
)

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------

def load_config():
    """Load and validate YAML config from --config-path CLI arg; return as SimpleNamespace."""
    import argparse
    import yaml
    from types import SimpleNamespace

    p = argparse.ArgumentParser(add_help=False)
    p.add_argument("--config-path", required=True)
    args, _ = p.parse_known_args()

    with open(args.config_path, "r") as f:
        content = f.read()
    m = re.search(r"hfhi-irs-([^/.]+)", args.config_path)
    if m:
        content = content.replace("{env}", m.group(1))
    raw = yaml.safe_load(content) or {}
    for _key in ("lineage_table", "pipeline_run_table"):
        if raw.get(_key):
            _catalog, _rest = str(raw[_key]).replace("`", "").split(".", 1)
            raw[_key] = f"`{_catalog}`.{_rest}"

    required = ["catalog", "bronze_schema", "bronze_table_990", "bronze_table_990ez",
                "raw_xml_path", "filtered_xml_path", "lineage_table", "manifest_table",
                "bad_records_path", "pipeline_run_table"]
    missing = [k for k in required if not raw.get(k)]
    if missing:
        raise ValueError(f"Missing required config keys: {missing}")

    raw.setdefault("run_id", None)
    # Optional: used to derive valid tax_year range for Data Quality checks.
    raw.setdefault("mode", "incremental")
    raw.setdefault("lookback_years", 5)
    raw.setdefault("amendment_lookback_years", 4)
    raw.setdefault("years", "")
    raw.setdefault("log_level", "WARNING")
    raw.setdefault("schema_version_990",   "f990-bronze-v1")
    raw.setdefault("schema_version_990ez", "f990ez-bronze-v1")
    return SimpleNamespace(**raw)


# ---------------------------------------------------------------------------
# XML parsing helpers
# ---------------------------------------------------------------------------

def _local(tag: str) -> str:
    """Strip XML namespace URI from a tag name, e.g. '{http://www.irs.gov/efile}Filer' -> 'Filer'."""
    return tag.split("}")[-1] if "}" in tag else tag


def _element_to_dict(element) -> dict | str | None:
    """
    Recursively convert an ElementTree Element to a plain Python dict.
    - Namespace URIs are stripped from all tag names.
    - XML attributes are ignored (IRS internal doc cross-references).
    - Repeated sibling elements with the same tag become a list.
    - Elements with only inner text return a plain string.
    - Empty elements return None.
    """
    children: dict = {}
    for child in element:
        tag = _local(child.tag)
        value = _element_to_dict(child)
        if tag in children:
            if not isinstance(children[tag], list):
                children[tag] = [children[tag]]
            children[tag].append(value)
        else:
            children[tag] = value

    text = (element.text or "").strip()
    if children:
        if text:
            children["_value"] = text
        return children
    return text if text else None


def _is_truthy(value) -> bool:
    """Return True for IRS indicator values that mean 'yes/checked' (true, 1, x, yes)."""
    return str(value or "").strip().lower() in ("true", "1", "x", "yes")


def _extract_header_fields(header_dictionary: dict | None) -> dict:
    """
    Extract flat scalar fields from a parsed ReturnHeader dict.

    is_amended logic (in priority order):
      1. AmendedReturnInd or AmendedReturn indicator is truthy
      2. ReturnTypeCd ends with 'A' (e.g. '990A')

    tax_year is derived from TaxPeriodEndDt (year portion), NOT TaxYr.

    filer_state uses StateAbbreviationCd for US filers and CountryCd for
    foreign filers — foreign filers are NOT dropped.
    """
    _empty = {
        "ein": None, "organization_name": None,
        "tax_period_begin": None, "tax_period_end": None, "tax_year": None,
        "return_type_cd": None, "is_amended": False, "filer_state": None,
        "return_ts": None,
    }
    if not isinstance(header_dictionary, dict):
        return _empty

    filer      = header_dictionary.get("Filer") or {}
    business_name   = filer.get("BusinessName") or {}
    us_address    = filer.get("USAddress") or {}
    foreign_address = filer.get("ForeignAddress") or {}

    ein = (filer.get("EIN") or "").strip() or None
    org_name = (
        business_name.get("BusinessNameLine1Txt")
        or business_name.get("BusinessNameLine1")
        or ""
    ).strip() or None

    tax_period_begin = (header_dictionary.get("TaxPeriodBeginDt") or "").strip() or None
    tax_period_end   = (header_dictionary.get("TaxPeriodEndDt")   or "").strip() or None
    tax_year         = tax_period_end[:4] if tax_period_end and len(tax_period_end) >= 4 else None

    return_type_cd = (header_dictionary.get("ReturnTypeCd") or "").strip() or None

    amended_ind = (
        _is_truthy(header_dictionary.get("AmendedReturnInd"))
        or _is_truthy(header_dictionary.get("AmendedReturn"))
    )
    amended_by_type = (return_type_cd or "").upper().endswith("A")
    is_amended = amended_ind or amended_by_type

    filer_state = (
        us_address.get("StateAbbreviationCd")
        or foreign_address.get("CountryCd")
        or ""
    ).strip() or None

    return_ts = (header_dictionary.get("ReturnTs") or "").strip() or None

    return {
        "ein": ein,
        "organization_name": org_name,
        "tax_period_begin": tax_period_begin,
        "tax_period_end": tax_period_end,
        "tax_year": tax_year,
        "return_type_cd": return_type_cd,
        "is_amended": is_amended,
        "filer_state": filer_state,
        "return_ts": return_ts,
    }


def _parse_xml(xml_string: str) -> dict:
    """
    Parse one XML document string.

    Returns a dict with keys matching _PARSE_SCHEMA.
    xml_snippet (first 500 chars) is included for bad-record diagnostics and
    dropped from good records before writing to bronze.
    """
    try:
        from lxml import etree as ET
        _parse_exc = ET.XMLSyntaxError
    except ImportError:
        import xml.etree.ElementTree as ET
        _parse_exc = ET.ParseError

    base: dict = {
        "return_data": None, "form_type": None, "parse_error": None,
        "ein": None, "organization_name": None,
        "tax_period_begin": None, "tax_period_end": None, "tax_year": None,
        "return_type_cd": None, "return_version": None,
        "is_amended": False, "filer_state": None, "return_ts": None,
        "xml_snippet": (xml_string or "")[:500],
    }

    try:
        xml_input = xml_string.encode() if isinstance(xml_string, str) else (xml_string or b"")
        root = ET.fromstring(xml_input)
    except _parse_exc as exc:
        base["parse_error"] = f"XMLParseError: {exc}"
        return base

    base["return_version"] = (root.get("returnVersion") or "").strip() or None

    header_element = next((c for c in root if _local(c.tag) == "ReturnHeader"), None)
    data_element   = next((c for c in root if _local(c.tag) == "ReturnData"),   None)

    header_dictionary = _element_to_dict(header_element) if header_element is not None else None
    base.update(_extract_header_fields(header_dictionary if isinstance(header_dictionary, dict) else None))

    if data_element is None:
        base["parse_error"] = "ReturnData element missing"
        return base

    form_type = None
    form_element = None
    for child in data_element:
        tag = _local(child.tag)
        if tag == "IRS990":
            form_type = "990"
            form_element = child
            break
        elif tag == "IRS990EZ":
            form_type = "990EZ"
            form_element = child
            break

    # AmendedReturnInd may appear in ReturnData (form body) rather than ReturnHeader
    if not base["is_amended"] and form_element is not None:
        for child in form_element:
            if _local(child.tag) == "AmendedReturnInd":
                base["is_amended"] = _is_truthy(child.text)
                break

    base["return_data"] = json.dumps(_element_to_dict(data_element))
    base["form_type"]   = form_type

    if form_type is None:
        base["parse_error"] = "Unknown form type: neither IRS990 nor IRS990EZ in ReturnData"

    return base


# ---------------------------------------------------------------------------
# mapInPandas schema + worker
# ---------------------------------------------------------------------------

_PARSE_SCHEMA = (
    "_source_file STRING, return_data STRING, form_type STRING, parse_error STRING, "
    "ein STRING, organization_name STRING, tax_period_begin STRING, tax_period_end STRING, "
    "tax_year STRING, return_type_cd STRING, return_version STRING, "
    "is_amended BOOLEAN, filer_state STRING, return_ts STRING, xml_snippet STRING"
)


def _parse_batch(iterator):
    """Distributed worker: parse each XML file and return a flat row per file."""
    import pandas as pd
    for pdf in iterator:
        records = []
        for _, row in pdf.iterrows():
            result = _parse_xml(row["value"])
            result["_source_file"] = row["source_file"]
            records.append(result)
        yield pd.DataFrame(records)


# ---------------------------------------------------------------------------
# Read
# ---------------------------------------------------------------------------

def read_and_parse(spark: SparkSession, paths: list[str]):
    """Read XML files as whole-file text, parse with ElementTree via mapInPandas."""
    return (
        spark.read
        .text(paths, wholetext=True)
        .withColumn("source_file", F.col("_metadata.file_path"))
        .mapInPandas(_parse_batch, schema=_PARSE_SCHEMA)
    )


# ---------------------------------------------------------------------------
# Data Quality checks
# ---------------------------------------------------------------------------

def apply_data_quality_checks(df, valid_years: set[str] | None = None):
    """
    Split parsed_df into (bronze_df, quarantine_df).

    quarantine_df — all records with any DQ issue; gains a 'data_quality_reason' column
                    (clean enum) plus the original 'parse_error' column for diagnostics.
                    Written to irs_quarantine for visibility.

    bronze_df     — records that pass all hard DQ checks.
                    Soft DQ issues (ein_null, ein_bad_length) do NOT exclude a record from
                    bronze; those records land in both bronze and quarantine.
                    Hard failures (parse_error, return_data_null_dropped,
                    tax_year_out_of_range) are excluded from bronze entirely.

    Data Quality reason priority order:
      parse_error > return_data_null_dropped > tax_year_out_of_range > ein_null > ein_bad_length

    tax_year_out_of_range is only applied when valid_years is provided (i.e. mode is not
    manual). Only records with a non-null tax_year outside the valid set are flagged;
    records with a null tax_year pass through (no TaxPeriodEndDt in source XML).

    Note: return_data_null_dropped always co-occurs with parse_error in practice (see
    _parse_xml), so the parse_error check already covers those records.
    """
    _HARD_FAILURES = {"parse_error", "return_data_null_dropped", "tax_year_out_of_range"}

    ein_column = F.col("ein")
    ein_digits = F.regexp_replace(ein_column, r"[^0-9]", "")

    data_quality_reason = (
        F.when(F.col("parse_error").isNotNull(), F.lit("parse_error"))
         .when(F.col("return_data").isNull(),    F.lit("return_data_null_dropped"))
    )
    if valid_years is not None:
        data_quality_reason = data_quality_reason.when(
            F.col("tax_year").isNotNull() & ~F.col("tax_year").isin(*valid_years),
            F.lit("tax_year_out_of_range"),
        )
    data_quality_reason = (
        data_quality_reason
         .when(ein_column.isNull() | (F.trim(ein_column) == ""), F.lit("ein_null"))
         .when(F.length(ein_digits) != 9,                        F.lit("ein_bad_length"))
    )

    df_with_reason = df.withColumn("data_quality_reason", data_quality_reason)
    # Quarantine: every record with any DQ issue
    quarantine_df = df_with_reason.filter(F.col("data_quality_reason").isNotNull())
    # Bronze: exclude hard failures; soft DQ (ein_null, ein_bad_length) still go to bronze
    bronze_df = df_with_reason.filter(
        F.col("data_quality_reason").isNull()
        | ~F.col("data_quality_reason").isin(*_HARD_FAILURES)
    ).drop("data_quality_reason")
    return bronze_df, quarantine_df


# ---------------------------------------------------------------------------
# Bad records
# ---------------------------------------------------------------------------

def handle_bad_records(quarantine_df, configuration, spark, run_id: str) -> tuple[int, dict]:
    """
    Write all DQ-flagged records to irs_quarantine as JSON files.

    Lineage update — only hard failures are marked PARSE_FAILED:
      parse_error / return_data_null_dropped  →  PARSE_FAILED in lineage (excluded from bronze)
      ein_null / ein_bad_length               →  no lineage change here; update_lineage will
                                                 mark them BRONZE_COMPLETE after the bronze write

    Returns (total_quarantine_count, data_quality_counts_by_reason).
    """
    _DATA_QUALITY_REASONS = (
        "parse_error", "return_data_null_dropped",
        "tax_year_out_of_range", "ein_null", "ein_bad_length",
    )
    _HARD_FAILURES = {"parse_error", "return_data_null_dropped", "tax_year_out_of_range"}

    data_quality_counts = {r: 0 for r in _DATA_QUALITY_REASONS}

    bad_rows = quarantine_df.select(
        "_source_file", "ein", "tax_year",
        "data_quality_reason", "parse_error", "xml_snippet",
    ).collect()

    if not bad_rows:
        return 0, data_quality_counts

    os.makedirs(configuration.bad_records_path, exist_ok=True)
    all_quarantine_files = []
    parse_failed_files = []  # hard failures only — marked PARSE_FAILED in lineage

    for row in bad_rows:
        reason = row["data_quality_reason"] or "parse_error"
        data_quality_counts[reason if reason in data_quality_counts else "parse_error"] += 1

        src = row["_source_file"] or ""
        for _pfx in ("dbfs:", "file://", "file:"):
            if src.startswith(_pfx):
                src_clean = src[len(_pfx):]
                break
        else:
            src_clean = src

        rel = src_clean.replace(configuration.filtered_xml_path.rstrip("/") + "/", "", 1)
        json_rel = (rel[:-4] if rel.endswith(".xml") else rel) + ".json"
        dst = os.path.join(configuration.bad_records_path, json_rel)
        os.makedirs(os.path.dirname(dst), exist_ok=True)

        record = {
            "run_id":               run_id,
            "source_file":          src,
            "ein":                  row["ein"],
            "tax_year":             row["tax_year"],
            "data_quality_reason":  reason,
            "error_detail":         row["parse_error"],
            "xml_snippet":          row["xml_snippet"],
        }
        try:
            with open(dst, "w", encoding="utf-8") as fh:
                json.dump(record, fh, ensure_ascii=False, indent=2)
        except Exception as exc:
            logger.warning("Could not write quarantine record %s: %s", dst, exc, exc_info=True)

        all_quarantine_files.append(src)
        if reason in _HARD_FAILURES:
            parse_failed_files.append(src)
        logger.warning("[QUARANTINE] %s — %s", rel, reason)

    # Mark PARSE_FAILED in lineage only for hard failures.
    # Soft DQ records (ein_null, ein_bad_length) go to bronze and are marked
    # BRONZE_COMPLETE by update_lineage after the bronze write.
    if parse_failed_files:
        spark.createDataFrame(
            [(p,) for p in parse_failed_files], "source_file STRING"
        ).createOrReplaceTempView("_parse_failed_files")

        spark.sql(f"""
            MERGE INTO {configuration.lineage_table} AS tgt
            USING (
                SELECT raw_adls_path, 'PARSE_FAILED' AS new_status, '{run_id}' AS run_id
                FROM   {configuration.lineage_table}
                JOIN   _parse_failed_files ON source_file LIKE CONCAT('%', raw_adls_path)
            ) AS src
            ON tgt.raw_adls_path = src.raw_adls_path
            WHEN MATCHED THEN UPDATE SET
                tgt.bronze_status = src.new_status,
                tgt.run_id        = src.run_id
        """)
        logger.info(
            "%d parse-failed record(s) marked PARSE_FAILED in lineage.", len(parse_failed_files),
        )

    logger.info(
        "%d record(s) written to quarantine at %s.",
        len(all_quarantine_files), configuration.bad_records_path,
    )
    return len(all_quarantine_files), data_quality_counts


# ---------------------------------------------------------------------------
# Write
# ---------------------------------------------------------------------------

def _evolve_schema(spark: SparkSession, bronze_table_name: str, df) -> None:
    """Add columns present in df but missing from the target table.

    ALTER TABLE ADD COLUMN is a metadata-only operation against Unity Catalog —
    safe in serverless and avoids the spark.conf / DeltaMergeBuilder.option()
    approaches that are unavailable in serverless environments.
    """
    target_cols = {f.name for f in spark.table(bronze_table_name).schema.fields}
    for field in df.schema.fields:
        if field.name not in target_cols:
            spark.sql(
                f"ALTER TABLE {bronze_table_name} ADD COLUMN `{field.name}` {field.dataType.simpleString()}"
            )
            logger.info("Schema evolution: added column %s %s to %s", field.name, field.dataType.simpleString(), bronze_table_name)


def write_bronze(spark: SparkSession, df, bronze_table_name: str, form_type: str) -> None:
    """
    Merge a single form_type slice into its Bronze Delta table, partitioned by tax_year.

    First run  : df.write.saveAsTable(...) partitioned by tax_year
    Subsequent : _evolve_schema() adds any new IRS columns, then DeltaTable.merge()
                 ON file_hash — idempotent, safe for backfill re-runs.

    Uses the DataFrame/Delta Python API instead of SQL CTAS/MERGE to avoid Unity Catalog's
    SQL-layer file-permission check (INSUFFICIENT_PERMISSIONS on lineage back to raw file reads).
    """
    from delta.tables import DeltaTable

    if not spark.catalog.tableExists(bronze_table_name):
        (
            df.write
            .format("delta")
            .partitionBy("tax_year")
            .option("delta.autoOptimize.optimizeWrite", "true")
            .saveAsTable(bronze_table_name)
        )
    else:
        _evolve_schema(spark, bronze_table_name, df)
        (
            DeltaTable.forName(spark, bronze_table_name).alias("t")
            .merge(df.alias("s"), "t.file_hash = s.file_hash")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )


# ---------------------------------------------------------------------------
# Lineage update
# ---------------------------------------------------------------------------

def update_lineage(spark: SparkSession, lineage_table: str,
                   xml_paths: list[str], status: str, run_id: str) -> None:
    """MERGE the given status and run_id into the lineage table for all non-PARSE_FAILED source files."""
    spark.createDataFrame([(p,) for p in xml_paths], "source_file STRING") \
         .createOrReplaceTempView("_bronze_done")
    spark.sql(f"""
        MERGE INTO {lineage_table} AS tgt
        USING (
            SELECT raw_adls_path, '{status}' AS new_status, '{run_id}' AS run_id
            FROM   {lineage_table}
            JOIN   _bronze_done ON source_file LIKE CONCAT('%', raw_adls_path)
            WHERE  bronze_status != 'PARSE_FAILED'
        ) AS src
        ON tgt.raw_adls_path = src.raw_adls_path
        WHEN MATCHED THEN UPDATE SET
            tgt.bronze_status = src.new_status,
            tgt.run_id        = src.run_id
    """)
    logger.info("Lineage -> %s for %d file(s).", status, len(xml_paths))


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _esc(s: str) -> str:
    return s.replace("'", "''")


def fqn(catalog: str, schema: str, table: str) -> str:
    """Return a backtick-quoted fully-qualified three-part Delta table name."""
    return f"`{catalog}`.{schema}.{table}"


def _reset_lineage_for_backfill(
    spark: SparkSession,
    lineage_table: str,
    bad_records_path: str,
    valid_years: set[str],
    run_id: str,
) -> None:
    """Reset lineage before a backfill re-run.

    Two steps:
    1. Scan irs_quarantine for JSON records with data_quality_reason='tax_year_out_of_range'
       and tax_year in valid_years.  Reset those PARSE_FAILED lineage rows to PENDING so
       the loader re-processes the already-filtered XMLs in irs_output.
    2. Reset ALL BRONZE_COMPLETE lineage rows for valid_years to PENDING so previously
       loaded records are always re-processed on a targeted backfill.

    """
    source_files: list[str] = []
    if os.path.isdir(bad_records_path):
        for dirpath, _, filenames in os.walk(bad_records_path):
            for fname in filenames:
                if not fname.endswith(".json"):
                    continue
                fpath = os.path.join(dirpath, fname)
                try:
                    with open(fpath, "r", encoding="utf-8") as fh:
                        record = json.load(fh)
                    if (
                        record.get("data_quality_reason") == "tax_year_out_of_range"
                        and record.get("tax_year") in valid_years
                        and record.get("source_file")
                    ):
                        source_files.append(record["source_file"])
                except Exception as exc:
                    logger.warning("Could not read quarantine record %s: %s", fpath, exc)

    source_files = list(set(source_files))

    if source_files:
        logger.info(
            "Resetting %d quarantined tax_year_out_of_range record(s) for tax_year(s) %s to PENDING.",
            len(source_files), sorted(valid_years),
        )
        spark.createDataFrame(
            [(p,) for p in source_files], "source_file STRING"
        ).createOrReplaceTempView("_quarantine_reset_files")
        spark.sql(f"""
            MERGE INTO {lineage_table} AS tgt
            USING (
                SELECT raw_adls_path, 'PENDING' AS new_status, '{_esc(run_id)}' AS run_id
                FROM   {lineage_table}
                JOIN   _quarantine_reset_files ON source_file LIKE CONCAT('%', raw_adls_path)
                WHERE  bronze_status = 'PARSE_FAILED'
            ) AS src
            ON tgt.raw_adls_path = src.raw_adls_path
            WHEN MATCHED THEN UPDATE SET
                tgt.bronze_status = src.new_status,
                tgt.run_id        = src.run_id
        """)
    else:
        logger.info(
            "No quarantined tax_year_out_of_range records found for tax_year(s) %s.",
            sorted(valid_years),
        )

    tax_years_sql = ",".join(f"'{_esc(y)}'" for y in valid_years)
    spark.sql(f"""
        UPDATE {lineage_table}
        SET bronze_status = 'PENDING',
            run_id        = '{_esc(run_id)}'
        WHERE tax_year IN ({tax_years_sql})
          AND bronze_status = 'BRONZE_COMPLETE'
    """)
    logger.info(
        "Reset BRONZE_COMPLETE lineage rows for tax_year(s) %s to PENDING.",
        sorted(valid_years),
    )


def _valid_tax_years(config) -> set[str] | None:
    """Return the set of valid tax year strings for the configured mode.

    incremental : [current_year - amendment_lookback_years, current_year]
    backfill    : if years is set, use those explicit years;
                  otherwise [current_year - lookback_years, current_year]
    manual      : None — caller must bypass the tax-year filter entirely.
    """
    mode = (getattr(config, "mode", "") or "").strip().lower()
    if mode == "manual":
        return None
    if mode == "backfill" and (getattr(config, "years", "") or "").strip():
        return {y.strip() for y in config.years.split(",") if y.strip()}
    current = datetime.now().year
    span = (
        int(config.amendment_lookback_years)
        if mode == "incremental"
        else int(config.lookback_years)
    )
    return {str(y) for y in range(current - span, current + 1)}


def pending_xml_paths(spark: SparkSession, lineage_table: str,
                      filtered_xml_root: str) -> list[str]:
    """Query the lineage table for PENDING records and return their absolute filtered XML paths.

    Raises on any Spark/lineage error so the caller can fail the pipeline run cleanly.
    The previous fallback to a wildcard glob is intentionally removed: silently processing
    all files on a lineage failure risks massive duplicate ingestion.
    """
    rows = (
        spark.table(lineage_table)
        .filter(F.col("bronze_status") == "PENDING")
        .select("raw_adls_path")
        .collect()
    )

    if not rows:
        return []

    paths = [f"{filtered_xml_root}/{r['raw_adls_path']}" for r in rows]
    logger.info("%d PENDING XML file(s) from lineage.", len(paths))
    return paths


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def _delete_raw_zips(raw_xml_path: str, zips: list[str]) -> list[str]:
    """Remove the raw JSONL zip directories from irs_inbound after successful bronze write.

    Returns a list of zip filenames whose directories were not found.
    """
    not_found = []
    for z in zips:
        raw_zip_dir = os.path.join(raw_xml_path, z)
        if os.path.exists(raw_zip_dir):
            shutil.rmtree(raw_zip_dir)
            logger.info("Deleted raw zip dir: %s", raw_zip_dir)
        else:
            logger.warning(
                "Raw zip dir not found during cleanup (may have been removed already): %s",
                raw_zip_dir,
            )
            not_found.append(z)
    return not_found


def _inbound_zips_for_years(
    spark: SparkSession,
    manifest_table: str,
    valid_years: set[str],
) -> list[str]:
    """Return zip filenames from the manifest for the given tax years.

    Queries the manifest rather than lineage so dirs are identified even
    when no EIN-matched XMLs were written (i.e. lineage has no rows for
    those years but ingest still extracted ZIPs to irs_inbound).
    """
    year_ints = [int(y) for y in valid_years if str(y).isdigit()]
    if not year_ints:
        return []
    rows = (
        spark.table(manifest_table)
        .filter(F.col("estimated_year").isin(*year_ints))
        .select("filename")
        .collect()
    )
    return [r["filename"] for r in rows if r["filename"]]


def _delete_inbound_backups(raw_xml_path: str) -> None:
    """Remove the _backups/ tree that backfill ingest creates before re-extracting ZIPs."""
    backup_root = os.path.join(raw_xml_path, "_backups")
    if os.path.isdir(backup_root):
        shutil.rmtree(backup_root)
        logger.info("Deleted irs_inbound backup dir: %s", backup_root)


def main() -> None:
    """Parse PENDING filtered XMLs, apply Data Quality checks, and write results to the bronze Delta tables."""
    config    = load_config()
    log_level = getattr(logging, (config.log_level or "WARNING").upper(), logging.WARNING)
    logging.basicConfig(
        level=log_level,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
    )

    start_time = datetime.now()
    run_id = config.run_id or (
        f"bronze-{start_time.strftime('%Y%m%dT%H%M%S')}-{uuid.uuid4().hex[:8]}"
    )
    table_990   = fqn(config.catalog, config.bronze_schema, config.bronze_table_990)
    table_990ez = fqn(config.catalog, config.bronze_schema, config.bronze_table_990ez)

    valid_years = _valid_tax_years(config)

    logger.info("run_id            : %s", run_id)
    logger.info("bronze table 990  : %s", table_990)
    logger.info("bronze table 990ez: %s", table_990ez)
    logger.info("bad records       : %s", config.bad_records_path)
    if valid_years is not None:
        logger.info("tax year filter   : %s", sorted(valid_years))
    else:
        logger.info("tax year filter   : disabled (manual mode)")

    spark = SparkSession.builder.getOrCreate()
    try:
        spark.conf.set("spark.sql.shuffle.partitions", "auto")
    except Exception as _e:
        logger.warning("Could not set shuffle partitions: %s", _e, exc_info=True)

    # Hard failures before the pipeline run is registered — exit immediately, nothing to clean up.
    try:
        ensure_pipeline_run_table(spark, config.pipeline_run_table)
        start_pipeline_run(spark, config.pipeline_run_table, run_id, "loader")
    except Exception as exc:
        logger.critical(
            "Startup failed — cannot register pipeline run: %s", exc, exc_info=True,
        )
        sys.exit(1)

    # From here, complete_pipeline_run must always be called on exit.
    try:
        # 0. Backfill reset: scan irs_quarantine for tax_year_out_of_range records matching
        #    valid_years and reset their PARSE_FAILED lineage to PENDING; also reset all
        #    BRONZE_COMPLETE rows for those years so they are always re-processed.
        _loader_mode = (getattr(config, "mode", "") or "").strip().lower()
        if _loader_mode == "backfill" and (getattr(config, "years", "") or "").strip() and valid_years:
            logger.info(
                "[0/4] Resetting quarantined/complete records for backfill tax_year(s) %s ...",
                sorted(valid_years),
            )
            _reset_lineage_for_backfill(
                spark, config.lineage_table, config.bad_records_path, valid_years, run_id,
            )

        # 1. Resolve PENDING paths
        _s1 = "[1/4] Resolving PENDING files ..."
        logger.info(_s1); print(_s1)
        try:
            xml_paths = pending_xml_paths(spark, config.lineage_table, config.filtered_xml_path)
        except Exception as exc:
            logger.critical(
                "Cannot query lineage table for PENDING records: %s", exc, exc_info=True,
            )
            complete_pipeline_run(spark, config.pipeline_run_table, run_id,
                                  status="FAILED", error_count=1, error_summary=str(exc)[:500])
            sys.exit(1)

        if not xml_paths:
            logger.info("Nothing to process.")
            if _loader_mode == "backfill" and valid_years:
                try:
                    zips = _inbound_zips_for_years(spark, config.manifest_table, valid_years)
                    if zips:
                        _delete_raw_zips(config.raw_xml_path, zips)
                    _delete_inbound_backups(config.raw_xml_path)
                except Exception as exc:
                    logger.warning("Could not clean up irs_inbound after backfill: %s", exc)
            complete_pipeline_run(spark, config.pipeline_run_table, run_id,
                                  status="COMPLETED", zips_discovered=0)
            return

        # 2. Parse XML (distributed via mapInPandas)
        _s2 = f"[2/4] Parsing {len(xml_paths)} XML file(s) ..."
        logger.info(_s2); print(_s2)
        parsed_df = read_and_parse(spark, xml_paths)

        # 3. Data Quality checks — split for bronze vs quarantine
        # bronze_df : all records where parse_error is null (includes soft DQ issues)
        # quarantine_df : all records with any DQ issue (written to irs_quarantine)
        bronze_df, quarantine_df = apply_data_quality_checks(parsed_df, valid_years=valid_years)

        # Collect pre-DQ read counts per form_type (for summary)
        read_counts: dict[str, int] = {
            row["form_type"]: row["cnt"]
            for row in (
                parsed_df
                .filter(F.col("form_type").isNotNull())
                .groupBy("form_type").agg(F.count("*").alias("cnt"))
                .collect()
            )
        }

        # Quarantine counts per form_type (for summary)
        quarantined_by_form: dict[str, int] = {
            row["form_type"]: row["cnt"]
            for row in (
                quarantine_df
                .filter(F.col("form_type").isNotNull())
                .groupBy("form_type").agg(F.count("*").alias("cnt"))
                .collect()
            )
        }

        _s3 = "[3/4] Handling quarantine records ..."
        logger.info(_s3); print(_s3)
        quarantine_count, data_quality_counts = handle_bad_records(quarantine_df, config, spark, run_id)
        if quarantine_count == 0:
            logger.info("No quarantine records.")

        # Add pipeline metadata; derive file_name from _source_file
        bronze_df = (
            bronze_df
            .withColumn("_run_id",       F.lit(run_id))
            .withColumn("_ingested_at", F.current_timestamp())
            .withColumn("file_name",
                        F.element_at(F.split(F.col("_source_file"), "/"), -1))
            .withColumn("_schema_version",
                        F.when(F.col("form_type") == "990EZ",
                               F.lit(config.schema_version_990ez))
                         .otherwise(F.lit(config.schema_version_990)))
            .drop("parse_error", "xml_snippet")
        )

        # Join file_hash from lineage; fall back to hash of return_data if missing
        try:
            hash_map = spark.table(config.lineage_table).select("raw_adls_path", "file_hash")
            bronze_df = (
                bronze_df
                .join(F.broadcast(hash_map),
                      on=F.expr("_source_file LIKE CONCAT('%', raw_adls_path)"),
                      how="left")
                .drop("raw_adls_path")
            )
        except Exception as exc:
            logger.warning("Could not join file_hash from lineage: %s", exc, exc_info=True)
            bronze_df = bronze_df.withColumn("file_hash", F.lit(None).cast("string"))

        # Fallback hash so MERGE always has a non-null key
        bronze_df = bronze_df.withColumn(
            "file_hash",
            F.when(F.col("file_hash").isNull(), F.sha2(F.col("return_data"), 256))
             .otherwise(F.col("file_hash")),
        )

        # Enforce final column order
        _FINAL_COLS = [
            "_run_id", "file_hash", "ein", "organization_name",
            "tax_period_begin", "tax_period_end", "tax_year",
            "return_type_cd", "return_version", "is_amended", "filer_state",
            "form_type", "_source_file", "file_name",
            "return_ts", "_ingested_at", "_schema_version", "return_data",
        ]
        existing_cols = set(bronze_df.columns)
        bronze_df = bronze_df.select(*[c for c in _FINAL_COLS if c in existing_cols])

        # 4. Write to bronze — one table per form_type, each partitioned by tax_year
        _s4 = "[4/4] Writing to bronze tables ..."
        logger.info(_s4); print(_s4)
        df_990   = bronze_df.filter(F.col("form_type") == "990")
        df_990ez = bronze_df.filter(F.col("form_type") == "990EZ")
        write_bronze(spark, df_990,   table_990,   "990")
        write_bronze(spark, df_990ez, table_990ez, "990ez")

        count_990   = spark.table(table_990).filter(F.col("_run_id") == run_id).count()
        count_990ez = spark.table(table_990ez).filter(F.col("_run_id") == run_id).count()
        logger.info("990 rows      : %d", count_990)
        logger.info("990EZ rows    : %d", count_990ez)
        logger.info("Quarantined   : %d", quarantine_count)

        try:
            update_lineage(spark, config.lineage_table, xml_paths,
                           status="BRONZE_COMPLETE", run_id=run_id)
        except Exception as exc:
            logger.error(
                "Failed to update lineage to BRONZE_COMPLETE for %d file(s): %s. "
                "Records are in bronze but lineage shows PENDING — next loader run will "
                "attempt a duplicate write (file_hash MERGE will deduplicate bronze rows).",
                len(xml_paths), exc, exc_info=True,
            )

        # Delete raw JSONL batch directories from irs_inbound now that records are
        # committed to bronze. Zip name is the first path component after filtered_xml_path.
        filtered_root = config.filtered_xml_path.rstrip("/") + "/"
        source_zips = list({
            path[len(filtered_root):].split("/")[0]
            for path in xml_paths
            if path.startswith(filtered_root)
        })
        if source_zips:
            logger.info(
                "Deleting %d raw zip dir(s) from %s ...", len(source_zips), config.raw_xml_path,
            )
            not_found = _delete_raw_zips(config.raw_xml_path, source_zips)
            if not_found:
                logger.warning(
                    "%d raw zip dir(s) not found during cleanup: %s", len(not_found), not_found,
                )
            logger.info("Raw zip dir cleanup complete.")
        if _loader_mode == "backfill":
            _delete_inbound_backups(config.raw_xml_path)

        duration = int((datetime.now() - start_time).total_seconds())
        form_types_processed = sorted(
            ft for ft, cnt in [("990", count_990), ("990EZ", count_990ez)] if cnt > 0
        )

        summary = {
            "run_id":  run_id,
            "status":  "SUCCESS",
            "mode":    config.mode,
            "form_types_processed": form_types_processed,
            "records": {
                "990": {
                    "read":        read_counts.get("990", 0),
                    "written":     count_990,
                    "quarantined": quarantined_by_form.get("990", 0),   # subset also in bronze if soft DQ
                },
                "990EZ": {
                    "read":        read_counts.get("990EZ", 0),
                    "written":     count_990ez,
                    "quarantined": quarantined_by_form.get("990EZ", 0),  # subset also in bronze if soft DQ
                },
            },
            "data_quality": {
                "ein_null":                 data_quality_counts.get("ein_null", 0),
                "ein_bad_length":           data_quality_counts.get("ein_bad_length", 0),
                "return_data_null_dropped": data_quality_counts.get("return_data_null_dropped", 0),
                "tax_year_out_of_range":    data_quality_counts.get("tax_year_out_of_range", 0),
            },
            "duration_seconds": duration,
        }

        print(f"\n{'=' * 60}")
        print("Run Summary:")
        print(json.dumps(summary, indent=2))
        print("=" * 60)
        print(f"\nDone. run_id={run_id}  990={count_990:,}  990EZ={count_990ez:,}  quarantined={quarantine_count:,}")

        complete_pipeline_run(
            spark, config.pipeline_run_table, run_id,
            status="COMPLETED",
            xmls_ingested=count_990 + count_990ez,
            error_count=quarantine_count,
            run_summary=summary,
        )

    except Exception as exc:
        logger.error("Unhandled error in loader pipeline: %s", exc, exc_info=True)
        try:
            complete_pipeline_run(spark, config.pipeline_run_table, run_id,
                                  status="FAILED", error_count=1, error_summary=str(exc)[:500])
        except Exception:
            pass
        sys.exit(1)


if __name__ == "__main__":
    main()
