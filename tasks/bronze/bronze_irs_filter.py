# Filters IRS raw XMLs by EIN against the master affiliate list on Databricks.
#
# Configuration: reads all parameters from a config.yaml on a UC Volume.
# Pass --config-path /Volumes/hfhi-irs-lab/bronze/irs_config/config.yaml as the only
# spark_python_task argument.

import csv
import logging
import os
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
    for _key in ("manifest_table", "pipeline_run_table", "lineage_table", "missing_eins_table"):
        if raw.get(_key):
            _catalog, _rest = str(raw[_key]).replace("`", "").split(".", 1)
            raw[_key] = f"`{_catalog}`.{_rest}"

    required = ["manifest_table", "pipeline_run_table", "raw_xml_path",
                "filtered_xml_path", "lineage_table",
                "ein_csv_path", "missing_eins_table", "exclude_return_types", "mode"]
    missing = [k for k in required if not raw.get(k)]
    if missing:
        raise ValueError(f"Missing required config keys: {missing}")

    raw.setdefault("ein_column", "Employer Identification Number (EIN)")
    raw.setdefault("run_id",     None)
    raw.setdefault("years", "")
    raw.setdefault("amendment_lookback_years", 4)
    raw.setdefault("log_level", "WARNING")

    return SimpleNamespace(**raw)

logger = logging.getLogger(__name__)

from util_irs_manifest import (  # noqa: E402
    batch_update_zip_status,
    ensure_lineage_table,
    ensure_pipeline_run_table,
    ensure_table as ensure_manifest_table,
    load_entries,
    mark_zips_filtered,
    start_pipeline_run,
    complete_pipeline_run,
    STATUS_FAILED,
    STATUS_FILTERING,
    STATUS_FILTER_FAILED,
)

_JSONL_SCHEMA = "zip_filename STRING, xml_filename STRING, xml_content STRING, extracted_at STRING"

EIN_REGEX              = r"<EIN>(\d+)</EIN>"
RETURN_TYPE_REGEX      = r"<ReturnTypeCd>([^<]+)</ReturnTypeCd>"
TAX_PERIOD_END_REGEX   = r"<TaxPeriodEndDt>(\d{4})-\d{2}-\d{2}</TaxPeriodEndDt>"
AMENDED_RETURN_REGEX   = r"<AmendedReturnInd>([^<]+)</AmendedReturnInd>"
# Excluded return types — overridden at runtime by config.exclude_return_types from config.yaml.
_DEFAULT_EXCLUDE_RETURN_TYPES = ("990PF", "990T")
HEADER_BYTES = 4096


# Normalise IRS return type codes to canonical form_type.
# 990A (amended) -> 990. 990PF/990T are excluded upstream in _build_matched.
_FORM_TYPE_MAP = {
    "990":    "990",
    "990O":   "990",   # group return
    "990A":   "990",   # amended
    "990EZ":  "990EZ",
    "990EZO": "990EZ", # 990EZ group return
}

def _normalise_form_type(raw: str) -> str:
    """Map a raw IRS ReturnTypeCd to a canonical form_type string (e.g. '990A' -> '990')."""
    return _FORM_TYPE_MAP.get((raw or "").strip().upper(), raw)


def _normalize_ein(raw: str) -> str:
    """Strip hyphens/whitespace from an EIN string and zero-pad to 9 digits."""
    return raw.replace("-", "").strip().zfill(9)


def _get_valid_years(config) -> set[str] | None:
    """Return the tax year strings covered by this run's mode.

    incremental : current year back through amendment_lookback_years
    backfill    : explicit years if set, else current year back through lookback_years
    manual      : explicit years if set, else None (all years — no tax-year filter)
    """
    mode = (getattr(config, "mode", "") or "").strip().lower()
    if mode == "manual":
        years_str = (getattr(config, "years", "") or "").strip()
        return {y.strip() for y in years_str.split(",") if y.strip()} if years_str else None
    if mode == "backfill" and (getattr(config, "years", "") or "").strip():
        return {y.strip() for y in config.years.split(",") if y.strip()}
    current = datetime.now().year
    span = (
        int(config.amendment_lookback_years)
        if mode == "incremental"
        else int(getattr(config, "lookback_years", 5))
    )
    return {str(y) for y in range(current - span, current + 1)}


def load_affiliate_data(csv_path: str, ein_column: str) -> dict[str, dict]:
    """Read the affiliate CSV and return a dict keyed by normalised EIN with affiliate metadata."""
    affiliates: dict[str, dict] = {}
    with open(csv_path, newline="", encoding="utf-8-sig") as f:
        for row in csv.DictReader(f):
            ein_raw = (row.get(ein_column) or "").strip()
            ein_norm = _normalize_ein(ein_raw)
            if ein_norm:
                affiliates[ein_norm] = {
                    "ein_formatted":  ein_raw,
                    "partner_id":     row.get("HFHI Partner ID", ""),
                    "name":           row.get("Entity Communication Name", ""),
                    "state":          row.get("Preferred State/Province", ""),
                    "affiliate_type": row.get("Type", ""),
                    "website":        row.get("Website", ""),
                    "year":           row.get("Year", ""),
                    "revenue":        row.get("Revenue", ""),
                    "form_type":      row.get("Form Type", ""),
                }
    return affiliates


def ensure_missing_table(spark: SparkSession, table: str) -> None:
    """Create the missing-EINs Delta table if it does not already exist."""
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {table} (
            ein STRING NOT NULL, ein_formatted STRING, partner_id STRING,
            name STRING, state STRING, affiliate_type STRING, website STRING,
            year STRING, revenue STRING, form_type STRING, reported_at TIMESTAMP
        ) USING DELTA
    """)


def get_zips_to_filter(
    entries: dict[str, dict],
    year_set: set[int] | None = None,
) -> list[str]:
    """Return sorted list of zip filenames that have been extracted but not yet filtered.

    Zips with STATUS_FAILED are explicitly excluded: a FAILED status means the ingest job
    did not successfully commit the extraction to the manifest, so there is no reliable
    data on the volume to filter and no lineage rows to populate.

    If year_set is provided (backfill mode with explicit years), only zips whose
    estimated_year matches an entry in year_set are included.
    """
    return sorted(
        filename for filename, entry in entries.items()
        if entry.get("status") != STATUS_FAILED
        and entry.get("extracted_at")
        and (year_set is None or entry.get("estimated_year") in year_set)
        and (
            entry.get("filtered_at") is None
            or entry["extracted_at"] > entry["filtered_at"]
        )
    )


def _build_matched(spark, config, ein_set, zips_to_filter, existing_hash_set, excluded_types):
    """Build a Spark DataFrame of XMLs whose EIN is in ein_set, excluding already-seen hashes and unwanted return types."""
    zip_dirs = [os.path.join(config.raw_xml_path, z) for z in zips_to_filter]
    raw = spark.read.schema(_JSONL_SCHEMA).json(zip_dirs)
    header = F.substring(F.col("xml_content"), 1, HEADER_BYTES)
    enriched = (
        raw
        .withColumn("ein_raw", F.regexp_extract(header, EIN_REGEX, 1))
        .where(F.col("ein_raw") != "")
        .withColumn("ein", F.lpad(F.col("ein_raw"), 9, "0"))
        .withColumn("return_type_cd", F.regexp_extract(header, RETURN_TYPE_REGEX, 1))
        .withColumn("tax_year",       F.regexp_extract(header, TAX_PERIOD_END_REGEX, 1))
        .withColumn("is_amended",
            F.lower(F.regexp_extract(F.col("xml_content"), AMENDED_RETURN_REGEX, 1)).isin("true", "1", "x"))
    )
    ein_df = spark.createDataFrame([(e,) for e in ein_set], "ein STRING")
    existing_hashes_df = (
        spark.createDataFrame([(h,) for h in existing_hash_set], "file_hash STRING")
        if existing_hash_set
        else spark.createDataFrame([], "file_hash STRING")
    )
    return (
        enriched
        .where(~F.col("return_type_cd").isin(*excluded_types))
        .join(F.broadcast(ein_df), on="ein", how="inner")
        .withColumn("file_hash", F.sha2(F.col("xml_content"), 256))
        .join(F.broadcast(existing_hashes_df), on="file_hash", how="left_anti")
    )


def _refresh_missing_eins(spark, config, ein_set, affiliates, run_id, valid_years) -> dict:
    """Rebuild the missing-EINs table for EINs absent from the lineage within valid_years.

    found_eins_all is derived from the FULL lineage table (all historical runs) filtered
    to valid_years so the result is stable across re-runs and decreases monotonically as
    more filings are processed. EINs present in the lineage for the relevant years are
    removed from the table; EINs absent are inserted if not already tracked.
    """
    lineage_q = spark.table(config.lineage_table).select("ein", "tax_year")
    if valid_years is not None:
        lineage_q = lineage_q.where(F.col("tax_year").isin(*valid_years))
    found_eins_all = {
        r["ein"] for r in lineage_q.select("ein").distinct().collect()
        if r["ein"]
    }

    missing = ein_set - found_eins_all
    logger.info(
        "EIN Matching Summary (tax_years=%s): searched=%d  found_in_lineage=%d  missing=%d",
        sorted(valid_years) if valid_years else "all",
        len(ein_set), len(found_eins_all), len(missing),
    )

    # Remove EINs from the missing table that are now present in the lineage for valid_years
    if found_eins_all:
        found_df = spark.createDataFrame([(e,) for e in found_eins_all], "ein STRING")
        found_df.createOrReplaceTempView("_found_eins_all")
        spark.sql(
            f"DELETE FROM {config.missing_eins_table} WHERE ein IN (SELECT ein FROM _found_eins_all)"
        )

    if not missing:
        logger.info("No missing EINs for tax_years=%s.", sorted(valid_years) if valid_years else "all")
        return {
            "eins_searched": len(ein_set),
            "eins_found_in_lineage": len(found_eins_all),
            "eins_newly_added_to_missing_table": 0,
        }

    # Only insert EINs not already tracked in the missing table
    already_tracked = {
        r["ein"]
        for r in spark.table(config.missing_eins_table).select("ein").collect()
        if r["ein"]
    }
    new_missing = sorted(missing - already_tracked)
    if not new_missing:
        logger.info("No new missing EINs to add (all %d already tracked).", len(missing))
        return {
            "eins_searched": len(ein_set),
            "eins_found_in_lineage": len(found_eins_all),
            "eins_newly_added_to_missing_table": 0,
        }

    now = datetime.now()
    rows = [
        (ein, affiliates[ein]["ein_formatted"], affiliates[ein]["partner_id"],
         affiliates[ein]["name"], affiliates[ein]["state"], affiliates[ein]["affiliate_type"],
         affiliates[ein]["website"], affiliates[ein]["year"], affiliates[ein]["revenue"],
         affiliates[ein]["form_type"], now)
        for ein in new_missing
        if ein in affiliates
    ]
    spark.createDataFrame(rows, schema=(
        "ein STRING, ein_formatted STRING, partner_id STRING, name STRING, "
        "state STRING, affiliate_type STRING, website STRING, year STRING, "
        "revenue STRING, form_type STRING, reported_at TIMESTAMP"
    )).write.mode("append").format("delta").saveAsTable(config.missing_eins_table)
    logger.info("Added %d new missing EIN(s) to %s.", len(new_missing), config.missing_eins_table)
    return {
        "eins_searched": len(ein_set),
        "eins_found_in_lineage": len(found_eins_all),
        "eins_newly_added_to_missing_table": len(new_missing),
    }



def _write_xml_partition(filtered_xml_path: str):
    """Return a partition-writer closed over filtered_xml_path.

    Called via foreachPartition so each executor writes its own slice of rows
    in parallel.  Only captures a plain string — safe to pickle for Serverless.
    Note: speculative execution should be disabled on the job cluster
    (spark.speculation = false) to avoid concurrent writes to the same file.
    """
    import os

    def _write(rows):
        for row in rows:
            out_path = os.path.join(
                filtered_xml_path, row["zip_filename"], row["xml_filename"]
            )
            os.makedirs(os.path.dirname(out_path), exist_ok=True)
            with open(out_path, "w", encoding="utf-8") as f:
                f.write(row["xml_content"])

    return _write


def main():
    """Orchestrate EIN-based XML filtering: resolve pending zips, match against affiliates, write lineage and filtered files."""
    config = load_config()
    log_level = getattr(logging, (config.log_level or "WARNING").upper(), logging.WARNING)
    logging.basicConfig(
        level=log_level,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
    )

    spark = SparkSession.builder.getOrCreate()

    start_time = datetime.now()
    run_id = f"dbx-{start_time.strftime('%Y%m%dT%H%M%S')}-{uuid.uuid4().hex[:8]}"
    logger.info("run_id: %s", run_id)

    # Hard failures before the pipeline run is registered — exit immediately, nothing to clean up.
    try:
        ensure_manifest_table(spark, config.manifest_table)
        ensure_missing_table(spark, config.missing_eins_table)
        ensure_lineage_table(spark, config.lineage_table)
        ensure_pipeline_run_table(spark, config.pipeline_run_table)
        start_pipeline_run(spark, config.pipeline_run_table, run_id, "filter")
    except Exception as exc:
        logger.critical(
            "Startup failed — cannot initialise tables or register pipeline run: %s",
            exc, exc_info=True,
        )
        sys.exit(1)

    _step1 = "[Step 1/4] Loading affiliate EIN data ..."
    logger.info(_step1); print(_step1)
    try:
        affiliates = load_affiliate_data(config.ein_csv_path, config.ein_column)
    except Exception as exc:
        logger.critical(
            "Failed to load affiliate EIN data from %s: %s",
            config.ein_csv_path, exc, exc_info=True,
        )
        complete_pipeline_run(spark, config.pipeline_run_table, run_id,
                              status="FAILED", error_count=1, error_summary=str(exc)[:500])
        sys.exit(1)

    ein_set = set(affiliates.keys())
    _msg = f"  Loaded {len(ein_set)} EINs from {config.ein_csv_path}"
    logger.info(_msg); print(_msg)

    _step2 = "[Step 2/4] Resolving zips to filter ..."
    logger.info(_step2); print(_step2)
    try:
        entries = load_entries(spark, config.manifest_table)
    except Exception as exc:
        logger.critical("Failed to load manifest entries: %s", exc, exc_info=True)
        complete_pipeline_run(spark, config.pipeline_run_table, run_id,
                              status="FAILED", error_count=1, error_summary=str(exc)[:500])
        sys.exit(1)

    _mode = (config.mode or "").strip().lower()
    _year_set: set[int] | None = None
    if _mode == "backfill" and (config.years or "").strip():
        explicit_years = [int(y.strip()) for y in config.years.split(",") if y.strip()]
        _year_set = set(explicit_years)
        _msg = f"  Backfill explicit years: {sorted(explicit_years)}"
        logger.info(_msg); print(_msg)
    zips_to_filter = get_zips_to_filter(entries, year_set=_year_set)

    # Tax year window used for scoping the missing-EINs table (matches loader DQ filter).
    valid_years = _get_valid_years(config)

    if not zips_to_filter:
        _msg = "  No zip partitions need filtering."
        logger.info(_msg); print(_msg)
        ein_stats: dict = {"eins_searched": len(ein_set), "eins_found_in_lineage": 0,
                           "eins_newly_added_to_missing_table": 0}
        try:
            ein_stats = _refresh_missing_eins(spark, config, ein_set, affiliates, run_id, valid_years)
        except Exception as exc:
            logger.error(
                "Failed to refresh missing EINs table: %s",
                exc, exc_info=True,
            )
        duration_seconds = int((datetime.now() - start_time).total_seconds())
        complete_pipeline_run(spark, config.pipeline_run_table, run_id,
                              status="COMPLETED", zips_discovered=0,
                              run_summary={"mode": config.mode, "zips_filtered": 0,
                                           "xmls_filtered": 0, "duration_seconds": duration_seconds,
                                           **ein_stats})
        return

    _msg = f"  {len(zips_to_filter)} zip(s) to filter: {zips_to_filter}"
    logger.info(_msg); print(_msg)

    _step3 = f"[Step 3/4] Filtering {len(zips_to_filter)} zip(s) against {len(ein_set)} EINs ..."
    logger.info(_step3); print(_step3)
    try:
        batch_update_zip_status(spark, config.manifest_table, zips_to_filter, status=STATUS_FILTERING)

        if zips_to_filter:
            existing_hash_set = {
                r["file_hash"]
                for r in spark.table(config.lineage_table).select("file_hash").collect()
                if r["file_hash"]
            }
            if len(existing_hash_set) == 0:
                logger.info("First run: no existing lineage hashes.")
            else:
                logger.info("Existing lineage hashes: %d", len(existing_hash_set))

            excluded_types = tuple(t.strip() for t in config.exclude_return_types.split(",") if t.strip())
            matched = _build_matched(spark, config, ein_set, zips_to_filter, existing_hash_set, excluded_types)
            lineage_output = matched.select(
                F.regexp_replace(F.col("xml_filename"), r"\.xml$", "").alias("object_id"),
                "ein", "tax_year",
                F.when(F.upper(F.trim(F.col("return_type_cd"))).isin("990", "990O", "990A"), F.lit("990"))
             .when(F.upper(F.trim(F.col("return_type_cd"))).isin("990EZ", "990EZO"), F.lit("990EZ"))
             .otherwise(F.col("return_type_cd")).alias("form_type"),
                "return_type_cd", "is_amended", "file_hash",
                F.concat_ws("/", F.col("zip_filename"), F.col("xml_filename")).alias("raw_adls_path"),
                F.col("zip_filename").alias("source_zip"),
                (F.length(F.col("xml_content")) / 1024).cast("long").alias("file_size_kb"),
                F.lit("PENDING").alias("bronze_status"),
                F.current_timestamp().alias("created_at"),
                F.lit(run_id).alias("run_id"),
                F.lit(None).cast("string").alias("silver_status"),
                F.lit(None).cast("string").alias("silver_path"),
                F.lit(None).cast("timestamp").alias("silver_processed_at"),
            )
            lineage_output.write.mode("append").format("delta").saveAsTable(config.lineage_table)

            os.makedirs(config.filtered_xml_path, exist_ok=True)

            # Second read: separate Spark action to write the filtered XML files.
            # matched (above) was used solely to write lineage; caching it would hold the
            # full XML content in memory across the lineage write, so we re-read instead.
            # These two reads are NOT atomic — if source data changed between them, lineage
            # and filtered files could diverge, though that cannot happen in normal operation.
            # IMPORTANT: spark.speculation must be false on this job.  foreachPartition writes
            # each partition to local filesystem paths; if a speculative duplicate task runs
            # concurrently it will write the same files a second time, producing duplicate XMLs.
            matched2 = _build_matched(spark, config, ein_set, zips_to_filter, existing_hash_set, excluded_types)
            # Write filtered XMLs in parallel across executors.
            # Each executor writes its own partition slice; foreachPartition avoids
            # collecting all rows to the driver (toLocalIterator was single-threaded).
            matched2.select("zip_filename", "xml_filename", "xml_content") \
                    .foreachPartition(_write_xml_partition(config.filtered_xml_path))
            logger.info("Filtered XML files written to %s", config.filtered_xml_path)

        # Single pass over the lineage table for both the per-zip counts and
        # the found-EIN set, replacing two separate Spark actions with one.
        post_stats = (
            spark.table(config.lineage_table)
            .where(F.col("run_id") == run_id)
            .groupBy("source_zip")
            .agg(F.count("*").alias("cnt"), F.collect_set("ein").alias("eins"))
            .collect()
        )
        total_xmls_filtered = sum(r["cnt"] for r in post_stats)
        found_eins = {ein for r in post_stats for ein in r["eins"] if ein}

        mark_zips_filtered(spark, config.manifest_table, zips_to_filter, datetime.now())

        _msg = f"  Filtered {total_xmls_filtered} XML(s) across {len(zips_to_filter)} zip(s)."
        logger.info(_msg); print(_msg)

    except Exception as e:
        msg = str(e)
        logger.error("Error during filtering: %s", msg, exc_info=True)
        batch_update_zip_status(spark, config.manifest_table, zips_to_filter,
                                status=STATUS_FILTER_FAILED, error_message=msg)
        complete_pipeline_run(spark, config.pipeline_run_table, run_id,
                              status="FAILED", zips_discovered=len(zips_to_filter),
                              zips_failed=len(zips_to_filter),
                              error_count=1, error_summary=msg[:500])
        raise

    _step4 = "[Step 4/4] Updating missing-EIN report ..."
    logger.info(_step4); print(_step4)
    # _refresh_missing_eins is reporting-only — failure here must not prevent
    # complete_pipeline_run(COMPLETED) from firing since filtering already succeeded.
    ein_stats: dict = {
        "eins_searched": len(ein_set),
        "eins_found_this_run": len(found_eins),
        "eins_found_in_lineage": 0,
        "eins_newly_added_to_missing_table": 0,
    }
    try:
        ein_stats = {**ein_stats, **_refresh_missing_eins(spark, config, ein_set, affiliates, run_id, valid_years)}
    except Exception as exc:
        logger.error(
            "Failed to refresh missing EINs table — filtering completed but "
            "missing-EIN report may be stale: %s",
            exc, exc_info=True,
        )

    duration_seconds = int((datetime.now() - start_time).total_seconds())
    run_summary = {
        "mode": config.mode,
        "zips_filtered": len(zips_to_filter),
        "xmls_filtered": total_xmls_filtered,
        "duration_seconds": duration_seconds,
        **ein_stats,
    }
    complete_pipeline_run(spark, config.pipeline_run_table, run_id,
                          status="COMPLETED",
                          zips_discovered=len(zips_to_filter),
                          zips_downloaded=len(zips_to_filter),
                          zips_failed=0, xmls_filtered=total_xmls_filtered,
                          error_count=0,
                          run_summary=run_summary)

    done_msg = (
        f"\nDone. Filtered {total_xmls_filtered} XML(s) across {len(zips_to_filter)} zip(s). "
        f"Duration: {duration_seconds}s  run_id={run_id}\n"
        f"EINs: searched={ein_stats['eins_searched']}  "
        f"found_this_run={ein_stats.get('eins_found_this_run', 0)}  "
        f"found_in_lineage={ein_stats.get('eins_found_in_lineage', 0)}"
        + (f"  newly_added_to_missing_table={ein_stats['eins_newly_added_to_missing_table']}"
           if "eins_newly_added_to_missing_table" in ein_stats else "")
    )
    logger.info(done_msg.strip())
    print(done_msg)


if __name__ == "__main__":
    main()
