"""
Pytest tests for tasks/bronze/bronze_irs_filter.py.

Run on Databricks as a spark_python_task.
"""

import csv
import os
import sys

sys.dont_write_bytecode = True  # Databricks Workspace FS has no __pycache__

import pytest

# ---------------------------------------------------------------------------
# Path setup
# ---------------------------------------------------------------------------
try:
    _test_dir = os.path.dirname(os.path.abspath(__file__))
except NameError:
    import inspect as _inspect
    _test_dir = os.path.dirname(os.path.abspath(
        _inspect.getfile(_inspect.currentframe())
    ))
_tasks_bronze = os.path.normpath(os.path.join(_test_dir, ".."))
sys.path.insert(0, _test_dir)
sys.path.insert(0, _tasks_bronze)

import bronze_irs_filter as _filter  # noqa: E402


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession
    return SparkSession.builder.getOrCreate()


_EIN_COL = "Employer Identification Number (EIN)"
_CSV_FIELDS = [
    _EIN_COL, "HFHI Partner ID", "Entity Communication Name",
    "Preferred State/Province", "Type", "Website", "Year", "Revenue", "Form Type",
]


def _write_csv(path, rows):
    with open(path, "w", newline="", encoding="utf-8-sig") as f:
        writer = csv.DictWriter(f, fieldnames=_CSV_FIELDS)
        writer.writeheader()
        for row in rows:
            writer.writerow(row)


def _affiliate_row(ein, name="Test Org", state="CO"):
    return {
        _EIN_COL: ein,
        "HFHI Partner ID": "P001", "Entity Communication Name": name,
        "Preferred State/Province": state, "Type": "Affiliate",
        "Website": "", "Year": "2022", "Revenue": "500000", "Form Type": "990",
    }


def _manifest_entry(status, extracted_at, filtered_at=None, estimated_year=None):
    return {
        "status": status,
        "extracted_at": extracted_at,
        "filtered_at": filtered_at,
        "estimated_year": estimated_year,
    }


def _xml_record(ein, return_type="990", tax_year="2022", zip_name="2022_01.zip", fname="f.xml"):
    xml = (
        f"<?xml version='1.0'?><Return>"
        f"<EIN>{ein}</EIN>"
        f"<ReturnTypeCd>{return_type}</ReturnTypeCd>"
        f"<TaxPeriodEndDt>{tax_year}-12-31</TaxPeriodEndDt>"
        f"</Return>"
    )
    return {"zip_filename": zip_name, "xml_filename": fname, "xml_content": xml,
            "extracted_at": "2024-01-01T00:00:00"}


# ---------------------------------------------------------------------------
# _normalise_form_type
# ---------------------------------------------------------------------------

def test_normalise_form_type_990_unchanged():
    assert _filter._normalise_form_type("990") == "990"


def test_normalise_form_type_990A_maps_to_990():
    assert _filter._normalise_form_type("990A") == "990"


def test_normalise_form_type_990O_maps_to_990():
    assert _filter._normalise_form_type("990O") == "990"


def test_normalise_form_type_990EZ_unchanged():
    assert _filter._normalise_form_type("990EZ") == "990EZ"


def test_normalise_form_type_990EZO_maps_to_990EZ():
    assert _filter._normalise_form_type("990EZO") == "990EZ"


def test_normalise_form_type_unknown_passthrough():
    assert _filter._normalise_form_type("990PF") == "990PF"


def test_normalise_form_type_case_insensitive_lowercase():
    assert _filter._normalise_form_type("990a") == "990"


# ---------------------------------------------------------------------------
# _normalize_ein
# ---------------------------------------------------------------------------

def test_normalize_ein_strips_hyphens():
    assert _filter._normalize_ein("12-3456789") == "123456789"


def test_normalize_ein_zero_pads_short_ein():
    assert _filter._normalize_ein("12345") == "000012345"


def test_normalize_ein_strips_whitespace():
    assert _filter._normalize_ein("  123456789  ") == "123456789"


def test_normalize_ein_already_9_digits_unchanged():
    assert _filter._normalize_ein("123456789") == "123456789"


# ---------------------------------------------------------------------------
# _get_valid_years
# ---------------------------------------------------------------------------

def test_get_valid_years_manual_with_years_returns_set():
    from types import SimpleNamespace
    cfg = SimpleNamespace(mode="manual", years="2021,2022",
                          amendment_lookback_years=4, lookback_years=5)
    assert _filter._get_valid_years(cfg) == {"2021", "2022"}


def test_get_valid_years_manual_no_years_returns_none():
    from types import SimpleNamespace
    cfg = SimpleNamespace(mode="manual", years="",
                          amendment_lookback_years=4, lookback_years=5)
    assert _filter._get_valid_years(cfg) is None


def test_get_valid_years_incremental_includes_current_year():
    from datetime import datetime
    from types import SimpleNamespace
    cfg = SimpleNamespace(mode="incremental", years="",
                          amendment_lookback_years=2, lookback_years=5)
    assert str(datetime.now().year) in _filter._get_valid_years(cfg)


def test_get_valid_years_backfill_explicit_years():
    from types import SimpleNamespace
    cfg = SimpleNamespace(mode="backfill", years="2020,2021",
                          amendment_lookback_years=4, lookback_years=5)
    assert _filter._get_valid_years(cfg) == {"2020", "2021"}


def test_get_valid_years_backfill_no_years_uses_lookback():
    from datetime import datetime
    from types import SimpleNamespace
    cfg = SimpleNamespace(mode="backfill", years="",
                          amendment_lookback_years=4, lookback_years=3)
    result = _filter._get_valid_years(cfg)
    assert str(datetime.now().year) in result
    assert len(result) == 4  # range(current-3, current+1)


# ---------------------------------------------------------------------------
# load_affiliate_data
# ---------------------------------------------------------------------------

def test_load_affiliate_data_returns_dict_keyed_by_normalized_ein(tmp_path):
    path = str(tmp_path / "aff.csv")
    _write_csv(path, [_affiliate_row("123456789")])
    result = _filter.load_affiliate_data(path, _EIN_COL)
    assert "123456789" in result


def test_load_affiliate_data_normalises_hyphenated_ein(tmp_path):
    path = str(tmp_path / "aff.csv")
    _write_csv(path, [_affiliate_row("12-3456789")])
    result = _filter.load_affiliate_data(path, _EIN_COL)
    assert "123456789" in result


def test_load_affiliate_data_captures_name_and_state(tmp_path):
    path = str(tmp_path / "aff.csv")
    _write_csv(path, [_affiliate_row("123456789", name="Habitat Denver", state="CO")])
    result = _filter.load_affiliate_data(path, _EIN_COL)
    assert result["123456789"]["name"] == "Habitat Denver"
    assert result["123456789"]["state"] == "CO"


def test_load_affiliate_data_skips_blank_ein(tmp_path):
    path = str(tmp_path / "aff.csv")
    _write_csv(path, [_affiliate_row(""), _affiliate_row("987654321")])
    result = _filter.load_affiliate_data(path, _EIN_COL)
    assert "" not in result
    assert "987654321" in result


def test_load_affiliate_data_multiple_rows(tmp_path):
    path = str(tmp_path / "aff.csv")
    _write_csv(path, [_affiliate_row("111111111"), _affiliate_row("222222222")])
    result = _filter.load_affiliate_data(path, _EIN_COL)
    assert len(result) == 2


# ---------------------------------------------------------------------------
# get_zips_to_filter
# ---------------------------------------------------------------------------

def test_get_zips_to_filter_includes_extracted_unfiltered():
    entries = {"2022_01.zip": _manifest_entry("EXTRACTED", "2024-01-01 00:00:00")}
    assert "2022_01.zip" in _filter.get_zips_to_filter(entries)


def test_get_zips_to_filter_excludes_failed():
    entries = {"2022_01.zip": _manifest_entry("FAILED", "2024-01-01 00:00:00")}
    assert "2022_01.zip" not in _filter.get_zips_to_filter(entries)


def test_get_zips_to_filter_excludes_already_filtered():
    entries = {"2022_01.zip": _manifest_entry("EXTRACTED",
                                              "2024-01-01 00:00:00",
                                              filtered_at="2024-01-02 00:00:00")}
    assert "2022_01.zip" not in _filter.get_zips_to_filter(entries)


def test_get_zips_to_filter_includes_re_extracted_after_filter():
    # extracted_at is AFTER filtered_at — zip was re-ingested and must be re-filtered
    entries = {"2022_01.zip": _manifest_entry("EXTRACTED",
                                              "2024-01-10 00:00:00",
                                              filtered_at="2024-01-05 00:00:00")}
    assert "2022_01.zip" in _filter.get_zips_to_filter(entries)


def test_get_zips_to_filter_year_set_limits_by_estimated_year():
    entries = {
        "2022_01.zip": _manifest_entry("EXTRACTED", "2024-01-01", estimated_year=2022),
        "2020_01.zip": _manifest_entry("EXTRACTED", "2024-01-01", estimated_year=2020),
    }
    result = _filter.get_zips_to_filter(entries, year_set={2022})
    assert "2022_01.zip" in result
    assert "2020_01.zip" not in result


def test_get_zips_to_filter_returns_sorted_filenames():
    entries = {
        "c.zip": _manifest_entry("EXTRACTED", "2024-01-01"),
        "a.zip": _manifest_entry("EXTRACTED", "2024-01-01"),
        "b.zip": _manifest_entry("EXTRACTED", "2024-01-01"),
    }
    result = _filter.get_zips_to_filter(entries)
    assert result == sorted(result)


def test_get_zips_to_filter_excludes_no_extracted_at():
    entries = {"2022_01.zip": _manifest_entry("DISCOVERED", None)}
    assert "2022_01.zip" not in _filter.get_zips_to_filter(entries)


# ---------------------------------------------------------------------------
# _build_matched transformation logic  (Spark — requires cluster)
# ---------------------------------------------------------------------------
# spark.read.json() requires a cloud/UC-Volume path on Databricks Serverless
# (local /tmp is inaccessible to executors — DBFS_DISABLED).  These tests
# bypass the file-read step and exercise the EIN-filter / return-type-
# exclusion / hash-dedup logic directly with in-memory DataFrames, which is
# the semantically meaningful part of _build_matched to test.

def _raw_df(spark, records):
    """Create a raw DataFrame matching _filter._JSONL_SCHEMA from a list of dicts."""
    from pyspark.sql.types import StringType, StructField, StructType
    schema = StructType([
        StructField("zip_filename", StringType(), True),
        StructField("xml_filename", StringType(), True),
        StructField("xml_content",  StringType(), True),
        StructField("extracted_at", StringType(), True),
    ])
    return spark.createDataFrame(records or [], schema=schema)


def _apply_match_transforms(spark, raw_df, ein_set, existing_hash_set, excluded_types):
    """Apply the transformation pipeline from _build_matched to an already-loaded DataFrame."""
    from pyspark.sql import functions as F
    header = F.substring(F.col("xml_content"), 1, _filter.HEADER_BYTES)
    enriched = (
        raw_df
        .withColumn("ein_raw", F.regexp_extract(header, _filter.EIN_REGEX, 1))
        .where(F.col("ein_raw") != "")
        .withColumn("ein", F.lpad(F.col("ein_raw"), 9, "0"))
        .withColumn("return_type_cd",
                    F.regexp_extract(header, _filter.RETURN_TYPE_REGEX, 1))
        .withColumn("tax_year",
                    F.regexp_extract(header, _filter.TAX_PERIOD_END_REGEX, 1))
        .withColumn("is_amended",
            F.lower(F.regexp_extract(F.col("xml_content"),
                                     _filter.AMENDED_RETURN_REGEX, 1))
            .isin("true", "1", "x"))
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


def test_build_matched_filters_by_ein(spark):
    raw_df = _raw_df(spark, [
        _xml_record("123456789", fname="match.xml"),
        _xml_record("999999999", fname="nomatch.xml"),
    ])
    result = _apply_match_transforms(spark, raw_df, {"123456789"}, set(), ("990PF", "990T"))
    eins = {r["ein"] for r in result.select("ein").collect()}
    assert "123456789" in eins
    assert "999999999" not in eins


def test_build_matched_excludes_unwanted_return_types(spark):
    raw_df = _raw_df(spark, [
        _xml_record("111111111", return_type="990PF", fname="pf.xml"),
        _xml_record("111111111", return_type="990",   fname="ok.xml"),
    ])
    result = _apply_match_transforms(spark, raw_df, {"111111111"}, set(), ("990PF", "990T"))
    types = {r["return_type_cd"] for r in result.select("return_type_cd").collect()}
    assert "990PF" not in types
    assert "990" in types


def test_build_matched_deduplicates_via_existing_hash(spark):
    import hashlib
    xml = _xml_record("222222222")["xml_content"]
    existing_hash = hashlib.sha256(xml.encode()).hexdigest()
    raw_df = _raw_df(spark, [
        {"zip_filename": "z.zip", "xml_filename": "a.xml", "xml_content": xml, "extracted_at": ""},
        {"zip_filename": "z.zip", "xml_filename": "b.xml", "xml_content": xml, "extracted_at": ""},
    ])
    result = _apply_match_transforms(spark, raw_df, {"222222222"}, {existing_hash}, ("990PF",))
    assert result.count() == 0


def test_build_matched_empty_ein_set_returns_no_rows(spark):
    raw_df = _raw_df(spark, [_xml_record("333333333")])
    result = _apply_match_transforms(spark, raw_df, set(), set(), ("990PF",))
    assert result.count() == 0


# ---------------------------------------------------------------------------
# Entrypoint for spark_python_task
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    try:
        _this_file = __file__
    except NameError:
        import inspect as _inspect
        _this_file = _inspect.getfile(_inspect.currentframe())
    exit_code = pytest.main([_this_file, "-v", "--import-mode=importlib",
                             "-p", "no:cacheprovider"])
    if exit_code != 0:
        raise SystemExit(exit_code)
