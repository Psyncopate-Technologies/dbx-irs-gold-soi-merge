"""
Pytest tests for tasks/bronze/check_pending_silver.py.

Run on Databricks as a spark_python_task — the if-__name__-__main__ block
invokes pytest so the task exit code reflects pass/fail.

Temp views (session-scoped) are used for lineage fixture data so no Unity
Catalog schema or Delta write permissions are required.
"""

import os
import sys
import uuid

sys.dont_write_bytecode = True  # Databricks Workspace FS does not support __pycache__

import pytest
import yaml
from pyspark.sql.types import StringType, StructField, StructType

# -- path: import the module under test ----------------------------------------
try:
    _test_dir = os.path.dirname(os.path.abspath(__file__))
except NameError:
    import inspect as _inspect
    _test_dir = os.path.dirname(os.path.abspath(
        _inspect.getfile(_inspect.currentframe())
    ))
_tasks_bronze = os.path.normpath(os.path.join(_test_dir, ".."))
sys.path.insert(0, _test_dir)      # lets pytest import this module by name during collection
sys.path.insert(0, _tasks_bronze)  # lets the test import check_pending_silver

import check_pending_silver as _cps  # noqa: E402

# Minimal schema matching the two columns the gate query touches
_LINEAGE_SCHEMA = StructType([
    StructField("bronze_status", StringType(), True),
    StructField("silver_status", StringType(), True),
])


# -- session fixtures ----------------------------------------------------------

@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession
    return SparkSession.builder.getOrCreate()


# -- per-test fixtures ---------------------------------------------------------

@pytest.fixture
def lineage_view(spark):
    """Yield a unique temp-view name; drop it after each test."""
    name = f"lineage_test_{uuid.uuid4().hex[:8]}"
    yield name
    spark.catalog.dropTempView(name)


def _load_view(spark, view_name, rows):
    """Populate a temp view with the given list-of-dicts rows."""
    df = spark.createDataFrame(rows or [], schema=_LINEAGE_SCHEMA)
    df.createOrReplaceTempView(view_name)


@pytest.fixture
def tmp_config(tmp_path, lineage_view):
    """Write a minimal config.yaml whose lineage_table points at the temp view."""
    cfg = {"lineage_table": lineage_view}
    p = tmp_path / "config.yaml"
    p.write_text(yaml.dump(cfg))
    return str(p)


# -- helpers -------------------------------------------------------------------

def _run_main(spark, monkeypatch, tmp_config, lineage_view, rows):
    """Populate the view, run main(), and return the captured task-value dict."""
    _load_view(spark, lineage_view, rows)
    monkeypatch.setattr(sys, "argv", ["prog", "--config-path", tmp_config])
    captured = {}

    def _capture(spark, key, value):
        captured[key] = value

    monkeypatch.setattr(_cps, "_set_task_value", _capture)
    _cps.main()
    return captured


# -- _load_lineage_table -------------------------------------------------------

def test_load_lineage_table_returns_table_name(tmp_path, monkeypatch):
    cfg_path = tmp_path / "hfhi-irs-lab" / "config.yaml"
    cfg_path.parent.mkdir(parents=True, exist_ok=True)
    cfg_path.write_text(yaml.dump({"lineage_table": "hfhi-irs-{env}.audit.lineage"}))
    monkeypatch.setattr(sys, "argv", ["prog", "--config-path", str(cfg_path)])
    assert _cps._load_lineage_table() == "`hfhi-irs-lab`.audit.lineage"


def test_load_lineage_table_already_backtick_quoted(tmp_path, monkeypatch):
    """Old config format with backtick-quoted catalog must not produce double backticks."""
    cfg_path = tmp_path / "hfhi-irs-lab" / "config.yaml"
    cfg_path.parent.mkdir(parents=True, exist_ok=True)
    cfg_path.write_text(yaml.dump({"lineage_table": "`hfhi-irs-lab`.audit.lineage"}))
    monkeypatch.setattr(sys, "argv", ["prog", "--config-path", str(cfg_path)])
    assert _cps._load_lineage_table() == "`hfhi-irs-lab`.audit.lineage"


def test_load_lineage_table_missing_key_raises(tmp_path, monkeypatch):
    cfg_path = tmp_path / "config.yaml"
    cfg_path.write_text(yaml.dump({"other_key": "value"}))
    monkeypatch.setattr(sys, "argv", ["prog", "--config-path", str(cfg_path)])
    with pytest.raises(ValueError, match="lineage_table not set"):
        _cps._load_lineage_table()


def test_load_lineage_table_empty_yaml_raises(tmp_path, monkeypatch):
    cfg_path = tmp_path / "config.yaml"
    cfg_path.write_text("")
    monkeypatch.setattr(sys, "argv", ["prog", "--config-path", str(cfg_path)])
    with pytest.raises(ValueError, match="lineage_table not set"):
        _cps._load_lineage_table()


def test_load_lineage_table_config_file_not_found(monkeypatch):
    monkeypatch.setattr(sys, "argv", ["prog", "--config-path", "/nonexistent/path/config.yaml"])
    with pytest.raises(FileNotFoundError):
        _cps._load_lineage_table()


# -- _set_task_value -----------------------------------------------------------

def test_set_task_value_silent_without_dbutils(spark):
    """Must not raise when DBUtils.jobs is unavailable (local run / outside a job)."""
    _cps._set_task_value(spark, "pending_silver", True)
    _cps._set_task_value(spark, "pending_silver", False)


# -- main() — gate logic -------------------------------------------------------

def test_pending_true_when_bronze_complete_and_silver_null(
    spark, monkeypatch, tmp_config, lineage_view
):
    rows = [{"bronze_status": "BRONZE_COMPLETE", "silver_status": None}]
    captured = _run_main(spark, monkeypatch, tmp_config, lineage_view, rows)
    assert captured["pending_silver"] is True


def test_pending_false_when_all_silver_complete(
    spark, monkeypatch, tmp_config, lineage_view
):
    rows = [
        {"bronze_status": "BRONZE_COMPLETE", "silver_status": "SILVER_COMPLETE"},
        {"bronze_status": "BRONZE_COMPLETE", "silver_status": "SILVER_COMPLETE"},
    ]
    captured = _run_main(spark, monkeypatch, tmp_config, lineage_view, rows)
    assert captured["pending_silver"] is False


def test_pending_false_when_only_parse_failed(
    spark, monkeypatch, tmp_config, lineage_view
):
    """PARSE_FAILED rows must not trigger silver — gate requires BRONZE_COMPLETE."""
    rows = [{"bronze_status": "PARSE_FAILED", "silver_status": None}]
    captured = _run_main(spark, monkeypatch, tmp_config, lineage_view, rows)
    assert captured["pending_silver"] is False


def test_pending_false_when_silver_failed(
    spark, monkeypatch, tmp_config, lineage_view
):
    """SILVER_FAILED rows must not re-trigger silver — gate requires silver_status IS NULL."""
    rows = [{"bronze_status": "BRONZE_COMPLETE", "silver_status": "SILVER_FAILED"}]
    captured = _run_main(spark, monkeypatch, tmp_config, lineage_view, rows)
    assert captured["pending_silver"] is False


def test_pending_false_when_table_is_empty(
    spark, monkeypatch, tmp_config, lineage_view
):
    captured = _run_main(spark, monkeypatch, tmp_config, lineage_view, rows=[])
    assert captured["pending_silver"] is False


def test_pending_true_with_mixed_rows(
    spark, monkeypatch, tmp_config, lineage_view
):
    """One complete row + one pending row: gate must still fire."""
    rows = [
        {"bronze_status": "BRONZE_COMPLETE", "silver_status": "SILVER_COMPLETE"},
        {"bronze_status": "BRONZE_COMPLETE", "silver_status": None},
    ]
    captured = _run_main(spark, monkeypatch, tmp_config, lineage_view, rows)
    assert captured["pending_silver"] is True


def test_pending_false_multiple_non_complete_statuses(
    spark, monkeypatch, tmp_config, lineage_view
):
    """Mixed non-BRONZE_COMPLETE statuses (PARSE_FAILED, PENDING, None) → no trigger."""
    rows = [
        {"bronze_status": "PARSE_FAILED", "silver_status": None},
        {"bronze_status": "PENDING", "silver_status": None},
        {"bronze_status": None, "silver_status": None},
    ]
    captured = _run_main(spark, monkeypatch, tmp_config, lineage_view, rows)
    assert captured["pending_silver"] is False


def test_pending_false_when_table_unreadable(spark, monkeypatch, tmp_path):
    """Unreadable/missing table must default to False without raising."""
    cfg_path = tmp_path / "config.yaml"
    cfg_path.write_text(
        yaml.dump({"lineage_table": "nonexistent_catalog.nonexistent_schema.no_table"})
    )
    monkeypatch.setattr(sys, "argv", ["prog", "--config-path", str(cfg_path)])
    captured = {}

    def _capture(spark, key, value):
        captured[key] = value

    monkeypatch.setattr(_cps, "_set_task_value", _capture)
    _cps.main()
    assert captured["pending_silver"] is False


def test_warning_message_printed_when_table_unreadable(spark, monkeypatch, tmp_path, capsys):
    """WARNING must be printed to stdout when the lineage table cannot be read."""
    cfg_path = tmp_path / "config.yaml"
    cfg_path.write_text(
        yaml.dump({"lineage_table": "nonexistent_catalog.nonexistent_schema.no_table"})
    )
    monkeypatch.setattr(sys, "argv", ["prog", "--config-path", str(cfg_path)])
    monkeypatch.setattr(_cps, "_set_task_value", lambda *a, **kw: None)
    _cps.main()
    out = capsys.readouterr().out
    assert "WARNING" in out
    assert "nonexistent_catalog.nonexistent_schema.no_table" in out


# -- entrypoint for spark_python_task ------------------------------------------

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
