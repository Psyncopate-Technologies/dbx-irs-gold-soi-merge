"""
Pytest tests for tasks/bronze/bronze_irs_loader.py.

Run on Databricks as a spark_python_task.
"""

import json
import os
import sys
import xml.etree.ElementTree as ET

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

import bronze_irs_loader as _loader  # noqa: E402


# ---------------------------------------------------------------------------
# XML fixtures
# ---------------------------------------------------------------------------

_NS = "http://www.irs.gov/efile"


def _make_990_xml(
    ein="123456789",
    org_name="Test Org",
    tax_period_end="2022-12-31",
    return_type="990",
    amended=False,
    state="CO",
    return_ts="2023-03-15T12:00:00",
):
    amended_tag = "<AmendedReturnInd>true</AmendedReturnInd>" if amended else ""
    return f"""<?xml version='1.0' encoding='utf-8'?>
<Return xmlns="{_NS}" returnVersion="2022v5.0">
  <ReturnHeader>
    <ReturnTs>{return_ts}</ReturnTs>
    <ReturnTypeCd>{return_type}</ReturnTypeCd>
    <TaxPeriodBeginDt>2022-01-01</TaxPeriodBeginDt>
    <TaxPeriodEndDt>{tax_period_end}</TaxPeriodEndDt>
    {amended_tag}
    <Filer>
      <EIN>{ein}</EIN>
      <BusinessName><BusinessNameLine1Txt>{org_name}</BusinessNameLine1Txt></BusinessName>
      <USAddress><StateAbbreviationCd>{state}</StateAbbreviationCd></USAddress>
    </Filer>
  </ReturnHeader>
  <ReturnData documentCnt="1">
    <IRS990><GrossReceiptsAmt>500000</GrossReceiptsAmt></IRS990>
  </ReturnData>
</Return>"""


def _make_990ez_xml(ein="987654321", org_name="EZ Org"):
    return f"""<?xml version='1.0' encoding='utf-8'?>
<Return xmlns="{_NS}" returnVersion="2022v5.0">
  <ReturnHeader>
    <ReturnTypeCd>990EZ</ReturnTypeCd>
    <TaxPeriodBeginDt>2022-01-01</TaxPeriodBeginDt>
    <TaxPeriodEndDt>2022-12-31</TaxPeriodEndDt>
    <Filer>
      <EIN>{ein}</EIN>
      <BusinessName><BusinessNameLine1Txt>{org_name}</BusinessNameLine1Txt></BusinessName>
      <USAddress><StateAbbreviationCd>TX</StateAbbreviationCd></USAddress>
    </Filer>
  </ReturnHeader>
  <ReturnData documentCnt="1">
    <IRS990EZ><TotalRevenueAmt>100000</TotalRevenueAmt></IRS990EZ>
  </ReturnData>
</Return>"""


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession
    return SparkSession.builder.getOrCreate()


# ---------------------------------------------------------------------------
# _local
# ---------------------------------------------------------------------------

def test_local_strips_namespace_uri():
    assert _loader._local("{http://www.irs.gov/efile}EIN") == "EIN"


def test_local_no_namespace_unchanged():
    assert _loader._local("EIN") == "EIN"


def test_local_empty_string():
    assert _loader._local("") == ""


# ---------------------------------------------------------------------------
# _element_to_dict
# ---------------------------------------------------------------------------

def test_element_to_dict_text_only_returns_string():
    el = ET.fromstring("<EIN>123456789</EIN>")
    assert _loader._element_to_dict(el) == "123456789"


def test_element_to_dict_nested_returns_dict():
    el = ET.fromstring("<BusinessName><BusinessNameLine1Txt>Habitat</BusinessNameLine1Txt></BusinessName>")
    result = _loader._element_to_dict(el)
    assert isinstance(result, dict)
    assert result["BusinessNameLine1Txt"] == "Habitat"


def test_element_to_dict_empty_element_returns_none():
    assert _loader._element_to_dict(ET.fromstring("<EmptyEl/>")) is None


def test_element_to_dict_repeated_children_become_list():
    el = ET.fromstring("<Root><Item>A</Item><Item>B</Item></Root>")
    result = _loader._element_to_dict(el)
    assert isinstance(result["Item"], list)
    assert set(result["Item"]) == {"A", "B"}


def test_element_to_dict_strips_namespace_from_child_tags():
    xml = f'<Root xmlns="{_NS}"><Child>val</Child></Root>'
    el = ET.fromstring(xml)
    result = _loader._element_to_dict(el)
    assert "Child" in result


def test_element_to_dict_deep_nesting():
    xml = "<A><B><C>deep</C></B></A>"
    result = _loader._element_to_dict(ET.fromstring(xml))
    assert result["B"]["C"] == "deep"


# ---------------------------------------------------------------------------
# _is_truthy
# ---------------------------------------------------------------------------

def test_is_truthy_true_string():
    assert _loader._is_truthy("true") is True


def test_is_truthy_numeric_one():
    assert _loader._is_truthy("1") is True


def test_is_truthy_x():
    assert _loader._is_truthy("X") is True


def test_is_truthy_yes():
    assert _loader._is_truthy("yes") is True


def test_is_truthy_false_string():
    assert _loader._is_truthy("false") is False


def test_is_truthy_none():
    assert _loader._is_truthy(None) is False


def test_is_truthy_empty_string():
    assert _loader._is_truthy("") is False


# ---------------------------------------------------------------------------
# _extract_header_fields  (tested via parsed XML dict)
# ---------------------------------------------------------------------------

def _header_dict(xml_str):
    """Parse XML and return _extract_header_fields result from its ReturnHeader."""
    root = ET.fromstring(xml_str)
    header_el = next((c for c in root if _loader._local(c.tag) == "ReturnHeader"), None)
    hd = _loader._element_to_dict(header_el)
    return _loader._extract_header_fields(hd if isinstance(hd, dict) else None)


def test_extract_header_fields_ein():
    assert _header_dict(_make_990_xml(ein="123456789"))["ein"] == "123456789"


def test_extract_header_fields_org_name():
    assert _header_dict(_make_990_xml(org_name="Habitat Denver"))["organization_name"] == "Habitat Denver"


def test_extract_header_fields_tax_year():
    assert _header_dict(_make_990_xml(tax_period_end="2021-12-31"))["tax_year"] == "2021"


def test_extract_header_fields_is_amended_from_indicator():
    assert _header_dict(_make_990_xml(amended=True))["is_amended"] is True


def test_extract_header_fields_is_amended_from_return_type_suffix():
    assert _header_dict(_make_990_xml(return_type="990A"))["is_amended"] is True


def test_extract_header_fields_not_amended_when_neither():
    assert _header_dict(_make_990_xml(amended=False))["is_amended"] is False


def test_extract_header_fields_filer_state():
    assert _header_dict(_make_990_xml(state="TX"))["filer_state"] == "TX"


def test_extract_header_fields_return_ts():
    assert _header_dict(_make_990_xml(return_ts="2023-03-15T12:00:00"))["return_ts"] == "2023-03-15T12:00:00"


def test_extract_header_fields_none_input_returns_empty():
    result = _loader._extract_header_fields(None)
    assert result["ein"] is None
    assert result["is_amended"] is False


# ---------------------------------------------------------------------------
# _parse_xml
# ---------------------------------------------------------------------------

def test_parse_xml_990_form_type():
    assert _loader._parse_xml(_make_990_xml())["form_type"] == "990"


def test_parse_xml_990ez_form_type():
    assert _loader._parse_xml(_make_990ez_xml())["form_type"] == "990EZ"


def test_parse_xml_extracts_ein():
    assert _loader._parse_xml(_make_990_xml(ein="555666777"))["ein"] == "555666777"


def test_parse_xml_extracts_tax_year():
    assert _loader._parse_xml(_make_990_xml(tax_period_end="2021-12-31"))["tax_year"] == "2021"


def test_parse_xml_return_data_is_valid_json():
    result = _loader._parse_xml(_make_990_xml())
    assert result["parse_error"] is None
    parsed = json.loads(result["return_data"])
    assert isinstance(parsed, dict)


def test_parse_xml_malformed_xml_sets_parse_error():
    result = _loader._parse_xml("<not valid xml<<<")
    assert result["parse_error"] is not None
    assert result["return_data"] is None


def test_parse_xml_missing_return_data_sets_error():
    xml = f'<Return xmlns="{_NS}"><ReturnHeader><Filer><EIN>123</EIN></Filer></ReturnHeader></Return>'
    result = _loader._parse_xml(xml)
    assert result["parse_error"] == "ReturnData element missing"


def test_parse_xml_unknown_form_type_in_return_data_sets_error():
    xml = f"""<Return xmlns="{_NS}">
      <ReturnHeader><Filer><EIN>123456789</EIN></Filer></ReturnHeader>
      <ReturnData><IRS990PF/></ReturnData>
    </Return>"""
    result = _loader._parse_xml(xml)
    assert result["parse_error"] is not None
    assert result["form_type"] is None


def test_parse_xml_amended_indicator_in_form_body():
    xml = f"""<Return xmlns="{_NS}">
      <ReturnHeader>
        <ReturnTypeCd>990</ReturnTypeCd>
        <TaxPeriodEndDt>2022-12-31</TaxPeriodEndDt>
        <Filer><EIN>123456789</EIN></Filer>
      </ReturnHeader>
      <ReturnData>
        <IRS990><AmendedReturnInd>true</AmendedReturnInd></IRS990>
      </ReturnData>
    </Return>"""
    assert _loader._parse_xml(xml)["is_amended"] is True


def test_parse_xml_return_version_extracted():
    result = _loader._parse_xml(_make_990_xml())
    assert result["return_version"] == "2022v5.0"


# ---------------------------------------------------------------------------
# fqn
# ---------------------------------------------------------------------------

def test_fqn_three_part_name():
    assert _loader.fqn("cat", "schema", "table") == "`cat`.schema.table"


def test_fqn_with_production_names():
    assert _loader.fqn("hfhi-irs-lab", "bronze", "form_990_raw") == "`hfhi-irs-lab`.bronze.form_990_raw"


# ---------------------------------------------------------------------------
# _valid_tax_years
# ---------------------------------------------------------------------------

def test_valid_tax_years_manual_returns_none():
    from types import SimpleNamespace
    cfg = SimpleNamespace(mode="manual", years="", lookback_years=5, amendment_lookback_years=4)
    assert _loader._valid_tax_years(cfg) is None


def test_valid_tax_years_backfill_explicit_years():
    from types import SimpleNamespace
    cfg = SimpleNamespace(mode="backfill", years="2021,2022", lookback_years=5, amendment_lookback_years=4)
    assert _loader._valid_tax_years(cfg) == {"2021", "2022"}


def test_valid_tax_years_incremental_includes_current():
    from datetime import datetime
    from types import SimpleNamespace
    cfg = SimpleNamespace(mode="incremental", years="", lookback_years=5, amendment_lookback_years=2)
    assert str(datetime.now().year) in _loader._valid_tax_years(cfg)


def test_valid_tax_years_backfill_no_years_uses_lookback():
    from types import SimpleNamespace
    cfg = SimpleNamespace(mode="backfill", years="", lookback_years=3, amendment_lookback_years=4)
    result = _loader._valid_tax_years(cfg)
    assert len(result) == 4  # range(current-3, current+1)


# ---------------------------------------------------------------------------
# apply_data_quality_checks  (Spark — requires cluster)
# ---------------------------------------------------------------------------

def _make_parsed_df(spark, rows):
    from pyspark.sql.types import BooleanType, StringType, StructField, StructType
    schema = StructType([
        StructField("_source_file",      StringType(), True),
        StructField("return_data",       StringType(), True),
        StructField("form_type",         StringType(), True),
        StructField("parse_error",       StringType(), True),
        StructField("ein",               StringType(), True),
        StructField("organization_name", StringType(), True),
        StructField("tax_period_begin",  StringType(), True),
        StructField("tax_period_end",    StringType(), True),
        StructField("tax_year",          StringType(), True),
        StructField("return_type_cd",    StringType(), True),
        StructField("return_version",    StringType(), True),
        StructField("is_amended",        BooleanType(), True),
        StructField("filer_state",       StringType(), True),
        StructField("return_ts",         StringType(), True),
        StructField("xml_snippet",       StringType(), True),
    ])
    return spark.createDataFrame(rows, schema=schema)


def _good_row(**overrides):
    base = {
        "_source_file": "zip/file.xml", "return_data": '{"IRS990": {}}',
        "form_type": "990", "parse_error": None,
        "ein": "123456789", "organization_name": "Test Org",
        "tax_period_begin": "2022-01-01", "tax_period_end": "2022-12-31",
        "tax_year": "2022", "return_type_cd": "990", "return_version": "2022v5.0",
        "is_amended": False, "filer_state": "CO",
        "return_ts": "2023-01-01T00:00:00", "xml_snippet": "<Return/>",
    }
    base.update(overrides)
    return base


def test_dq_clean_record_lands_in_bronze_only(spark):
    df = _make_parsed_df(spark, [_good_row()])
    bronze_df, quarantine_df = _loader.apply_data_quality_checks(df)
    assert bronze_df.count() == 1
    assert quarantine_df.count() == 0


def test_dq_parse_error_excluded_from_bronze(spark):
    df = _make_parsed_df(spark, [_good_row(parse_error="XMLParseError", return_data=None)])
    bronze_df, quarantine_df = _loader.apply_data_quality_checks(df)
    assert bronze_df.count() == 0
    assert quarantine_df.count() == 1


def test_dq_ein_null_lands_in_both_bronze_and_quarantine(spark):
    df = _make_parsed_df(spark, [_good_row(ein=None)])
    bronze_df, quarantine_df = _loader.apply_data_quality_checks(df)
    assert bronze_df.count() == 1    # soft DQ — stays in bronze
    assert quarantine_df.count() == 1


def test_dq_ein_bad_length_lands_in_both(spark):
    df = _make_parsed_df(spark, [_good_row(ein="12345")])   # 5 digits — too short
    bronze_df, quarantine_df = _loader.apply_data_quality_checks(df)
    assert bronze_df.count() == 1
    assert quarantine_df.count() == 1


def test_dq_tax_year_out_of_range_excluded_from_bronze(spark):
    df = _make_parsed_df(spark, [_good_row(tax_year="2005")])
    bronze_df, quarantine_df = _loader.apply_data_quality_checks(
        df, valid_years={"2021", "2022", "2023"}
    )
    assert bronze_df.count() == 0
    assert quarantine_df.count() == 1


def test_dq_null_tax_year_passes_when_valid_years_set(spark):
    """Records without TaxPeriodEndDt must not be flagged as out-of-range."""
    df = _make_parsed_df(spark, [_good_row(tax_year=None, tax_period_end=None)])
    bronze_df, quarantine_df = _loader.apply_data_quality_checks(
        df, valid_years={"2022", "2023"}
    )
    assert bronze_df.count() == 1
    assert quarantine_df.count() == 0


def test_dq_parse_error_takes_priority_over_ein_null(spark):
    """parse_error is the highest-priority reason; ein_null is secondary."""
    df = _make_parsed_df(spark, [_good_row(parse_error="bad xml", ein=None, return_data=None)])
    _, quarantine_df = _loader.apply_data_quality_checks(df)
    reasons = {r["data_quality_reason"]
               for r in quarantine_df.select("data_quality_reason").collect()}
    assert "parse_error" in reasons


def test_dq_multiple_records_split_correctly(spark):
    rows = [
        _good_row(ein="111111111"),                              # clean → bronze only
        _good_row(ein="222222222", parse_error="err",
                  return_data=None),                             # hard fail → quarantine only
        _good_row(ein=None),                                     # soft DQ → both
    ]
    df = _make_parsed_df(spark, rows)
    bronze_df, quarantine_df = _loader.apply_data_quality_checks(df)
    assert bronze_df.count() == 2      # clean + soft DQ
    assert quarantine_df.count() == 2  # hard fail + soft DQ


# ---------------------------------------------------------------------------
# _delete_raw_zips
# ---------------------------------------------------------------------------

def test_delete_raw_zips_removes_directory(tmp_path):
    zip_dir = tmp_path / "2022_01.zip"
    zip_dir.mkdir()
    (zip_dir / "batch_0000.jsonl").write_text("{}")
    not_found = _loader._delete_raw_zips(str(tmp_path), ["2022_01.zip"])
    assert not zip_dir.exists()
    assert not_found == []


def test_delete_raw_zips_reports_missing_dirs(tmp_path):
    not_found = _loader._delete_raw_zips(str(tmp_path), ["nonexistent.zip"])
    assert "nonexistent.zip" in not_found


def test_delete_raw_zips_handles_multiple_zips(tmp_path):
    for name in ["a.zip", "b.zip"]:
        d = tmp_path / name
        d.mkdir()
        (d / "batch_0000.jsonl").write_text("{}")
    not_found = _loader._delete_raw_zips(str(tmp_path), ["a.zip", "b.zip"])
    assert not (tmp_path / "a.zip").exists()
    assert not (tmp_path / "b.zip").exists()
    assert not_found == []


def test_delete_raw_zips_partial_missing(tmp_path):
    present = tmp_path / "present.zip"
    present.mkdir()
    not_found = _loader._delete_raw_zips(str(tmp_path), ["present.zip", "absent.zip"])
    assert not present.exists()
    assert not_found == ["absent.zip"]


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
