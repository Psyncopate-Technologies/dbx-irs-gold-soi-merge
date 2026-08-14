"""
Pytest tests for tasks/bronze/bronze_irs_ingest.py.

Run on Databricks as a spark_python_task.
Requires zipfile_deflate64 to be installed on the cluster (configure under
job libraries in databricks.yml — it patches stdlib zipfile at import time).
"""

import io
import json
import os
import sys
import zipfile

sys.dont_write_bytecode = True  # Databricks Workspace FS has no __pycache__

import pytest

# ---------------------------------------------------------------------------
# Path setup — mirrors the pattern in test_check_pending_silver.py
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

import bronze_irs_ingest as _ingest  # noqa: E402


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _make_zip(xml_entries: dict) -> io.BytesIO:
    """Build an in-memory zip containing the given {filename: xml_string} pairs."""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        for name, content in xml_entries.items():
            zf.writestr(name, content)
    buf.seek(0)
    return buf


# ---------------------------------------------------------------------------
# _ZipLinkParser
# ---------------------------------------------------------------------------

def test_zip_link_parser_finds_matching_year():
    html = '<a href="/data/2022_TEOS_XML_01A.zip">2022 data</a>'
    parser = _ingest._ZipLinkParser(["2022"])
    parser.feed(html)
    assert len(parser.zip_links) == 1
    assert parser.zip_links[0]["filename"] == "2022_TEOS_XML_01A.zip"


def test_zip_link_parser_ignores_wrong_year():
    html = '<a href="/data/2019_TEOS_XML_01A.zip">2019 data</a>'
    parser = _ingest._ZipLinkParser(["2022"])
    parser.feed(html)
    assert parser.zip_links == []


def test_zip_link_parser_ignores_non_zip_links():
    html = '<a href="/data/2022_index.csv">CSV</a>'
    parser = _ingest._ZipLinkParser(["2022"])
    parser.feed(html)
    assert parser.zip_links == []


def test_zip_link_parser_collects_multiple_links():
    html = (
        '<a href="/data/2022_TEOS_XML_01A.zip">Part A</a>'
        '<a href="/data/2022_TEOS_XML_01B.zip">Part B</a>'
    )
    parser = _ingest._ZipLinkParser(["2022"])
    parser.feed(html)
    assert len(parser.zip_links) == 2


def test_zip_link_parser_captures_text_and_filename():
    html = '<a href="/bulk/2023_TEOS_XML_DEC.zip">December 2023</a>'
    parser = _ingest._ZipLinkParser(["2023"])
    parser.feed(html)
    assert parser.zip_links[0]["text"] == "December 2023"
    assert parser.zip_links[0]["filename"] == "2023_TEOS_XML_DEC.zip"


# ---------------------------------------------------------------------------
# get_year_filter
# ---------------------------------------------------------------------------

def test_get_year_filter_manual_with_explicit_years():
    from types import SimpleNamespace
    cfg = SimpleNamespace(mode="manual", years="2021,2022",
                          lookback_years=5, amendment_lookback_years=4)
    assert _ingest.get_year_filter(cfg) == ["2021", "2022"]


def test_get_year_filter_manual_no_years_raises():
    from types import SimpleNamespace
    cfg = SimpleNamespace(mode="manual", years="",
                          lookback_years=5, amendment_lookback_years=4)
    with pytest.raises(ValueError, match="no years provided"):
        _ingest.get_year_filter(cfg)


def test_get_year_filter_invalid_mode_raises():
    from types import SimpleNamespace
    cfg = SimpleNamespace(mode="unknown", years="",
                          lookback_years=5, amendment_lookback_years=4)
    with pytest.raises(ValueError, match="Invalid mode"):
        _ingest.get_year_filter(cfg)


def test_get_year_filter_incremental_includes_current_year():
    from datetime import datetime
    from types import SimpleNamespace
    cfg = SimpleNamespace(mode="incremental", years="",
                          lookback_years=5, amendment_lookback_years=2)
    assert str(datetime.now().year) in _ingest.get_year_filter(cfg)


def test_get_year_filter_incremental_correct_span():
    from types import SimpleNamespace
    cfg = SimpleNamespace(mode="incremental", years="",
                          lookback_years=5, amendment_lookback_years=3)
    result = _ingest.get_year_filter(cfg)
    assert len(result) == 4  # range(current-3, current+1)


def test_get_year_filter_backfill_explicit_years():
    from types import SimpleNamespace
    cfg = SimpleNamespace(mode="backfill", years="2020,2021",
                          lookback_years=5, amendment_lookback_years=4)
    assert _ingest.get_year_filter(cfg) == ["2020", "2021"]


def test_get_year_filter_backfill_no_years_uses_lookback():
    from datetime import datetime
    from types import SimpleNamespace
    cfg = SimpleNamespace(mode="backfill", years="",
                          lookback_years=3, amendment_lookback_years=4)
    result = _ingest.get_year_filter(cfg)
    assert str(datetime.now().year) in result
    assert len(result) == 4  # range(current-3, current+1)


# ---------------------------------------------------------------------------
# _parse_estimated_year
# ---------------------------------------------------------------------------

def test_parse_estimated_year_extracts_year():
    assert _ingest._parse_estimated_year("2021_TEOS_XML_01A.zip") == 2021


def test_parse_estimated_year_year_in_middle():
    assert _ingest._parse_estimated_year("bulk_2023_DEC.zip") == 2023


def test_parse_estimated_year_returns_none_when_absent():
    assert _ingest._parse_estimated_year("TEOS_XML_01A.zip") is None


# ---------------------------------------------------------------------------
# _is_content_unchanged
# ---------------------------------------------------------------------------

def test_is_content_unchanged_true_when_hash_matches():
    existing = {"content_hash": "abc123"}
    assert _ingest._is_content_unchanged(False, existing, "abc123") is True


def test_is_content_unchanged_false_when_backfill():
    existing = {"content_hash": "abc123"}
    assert _ingest._is_content_unchanged(True, existing, "abc123") is False


def test_is_content_unchanged_false_when_existing_none():
    assert _ingest._is_content_unchanged(False, None, "abc123") is False


def test_is_content_unchanged_false_when_hash_differs():
    existing = {"content_hash": "old_hash"}
    assert _ingest._is_content_unchanged(False, existing, "new_hash") is False


# ---------------------------------------------------------------------------
# _NoEscapeEncoder
# ---------------------------------------------------------------------------

def test_no_escape_encoder_preserves_angle_brackets():
    data = {"xml": "<Return><EIN>123</EIN></Return>"}
    result = json.dumps(data, cls=_ingest._NoEscapeEncoder)
    assert "<Return>" in result
    assert "\\u003c" not in result


def test_no_escape_encoder_preserves_ampersand():
    data = {"text": "A & B"}
    result = json.dumps(data, cls=_ingest._NoEscapeEncoder)
    assert "&" in result
    assert "\\u0026" not in result


# ---------------------------------------------------------------------------
# compute_sha256
# ---------------------------------------------------------------------------

def test_compute_sha256_returns_64_char_hex():
    buf = io.BytesIO(b"hello world")
    result = _ingest.compute_sha256(buf)
    assert len(result) == 64
    assert all(c in "0123456789abcdef" for c in result)


def test_compute_sha256_consistent_for_same_content():
    content = b"deterministic content"
    assert _ingest.compute_sha256(io.BytesIO(content)) == _ingest.compute_sha256(io.BytesIO(content))


def test_compute_sha256_resets_buffer_position():
    buf = io.BytesIO(b"data")
    _ingest.compute_sha256(buf)
    assert buf.tell() == 0


# ---------------------------------------------------------------------------
# _write_jsonl_batch
# ---------------------------------------------------------------------------

def test_write_jsonl_batch_creates_numbered_file(tmp_path):
    _ingest._write_jsonl_batch([{"k": "v"}], str(tmp_path), 0)
    assert (tmp_path / "batch_0000.jsonl").exists()


def test_write_jsonl_batch_one_line_per_record(tmp_path):
    records = [{"a": 1}, {"b": 2}, {"c": 3}]
    _ingest._write_jsonl_batch(records, str(tmp_path), 0)
    lines = (tmp_path / "batch_0000.jsonl").read_text().strip().split("\n")
    assert len(lines) == 3


def test_write_jsonl_batch_preserves_xml_angle_brackets(tmp_path):
    records = [{"xml_content": "<Return><EIN>123456789</EIN></Return>"}]
    _ingest._write_jsonl_batch(records, str(tmp_path), 0)
    text = (tmp_path / "batch_0000.jsonl").read_text()
    assert "<Return>" in text


# ---------------------------------------------------------------------------
# extract_and_write
# ---------------------------------------------------------------------------

def test_extract_and_write_returns_xml_count(tmp_path):
    buf = _make_zip({"filing001.xml": "<Return/>", "filing002.xml": "<Return/>"})
    count = _ingest.extract_and_write(buf, "test.zip", str(tmp_path / "raw"), batch_size=100)
    assert count == 2


def test_extract_and_write_creates_zip_subdirectory(tmp_path):
    buf = _make_zip({"f.xml": "<Return/>"})
    out = str(tmp_path / "raw")
    _ingest.extract_and_write(buf, "2022_01.zip", out, batch_size=100)
    assert os.path.isdir(os.path.join(out, "2022_01.zip"))


def test_extract_and_write_batches_into_multiple_files(tmp_path):
    entries = {f"file{i:03d}.xml": f"<R>{i}</R>" for i in range(5)}
    buf = _make_zip(entries)
    out = str(tmp_path / "raw")
    _ingest.extract_and_write(buf, "batch.zip", out, batch_size=2)
    batch_dir = os.path.join(out, "batch.zip")
    jsonl_files = [f for f in os.listdir(batch_dir) if f.endswith(".jsonl")]
    assert len(jsonl_files) == 3  # batches: [2, 2, 1]


def test_extract_and_write_skips_non_xml_entries(tmp_path):
    buf = _make_zip({"filing.xml": "<Return/>", "readme.txt": "ignore"})
    out = str(tmp_path / "raw")
    count = _ingest.extract_and_write(buf, "mixed.zip", out, batch_size=100)
    assert count == 1


def test_extract_and_write_overwrites_existing_zip_dir(tmp_path):
    out = str(tmp_path / "raw")
    buf1 = _make_zip({"a.xml": "<Old/>"})
    _ingest.extract_and_write(buf1, "2022.zip", out, batch_size=100)
    buf2 = _make_zip({"b.xml": "<New/>"})
    count = _ingest.extract_and_write(buf2, "2022.zip", out, batch_size=100)
    assert count == 1  # only b.xml in the new zip


# ---------------------------------------------------------------------------
# _backup_zip_dir
# ---------------------------------------------------------------------------

def test_backup_zip_dir_moves_directory(tmp_path):
    src = tmp_path / "raw" / "test.zip"
    src.mkdir(parents=True)
    (src / "batch_0000.jsonl").write_text("{}")
    _ingest._backup_zip_dir(str(tmp_path / "raw"), "test.zip", "run001")
    assert not src.exists()
    assert (tmp_path / "raw" / "_backups" / "run001" / "test.zip").exists()


def test_backup_zip_dir_noop_when_source_absent(tmp_path):
    _ingest._backup_zip_dir(str(tmp_path), "nonexistent.zip", "run001")
    # No exception raised


# ---------------------------------------------------------------------------
# needs_download
# ---------------------------------------------------------------------------

def test_needs_download_true_when_no_existing_entry(monkeypatch):
    monkeypatch.setattr(_ingest, "head_request",
                        lambda url, h: {"etag": "abc", "last_modified": "Mon", "size": 1000})
    result, _ = _ingest.needs_download("http://example.com/f.zip", None, {})
    assert result is True


def test_needs_download_false_when_etag_and_size_match(monkeypatch):
    monkeypatch.setattr(_ingest, "head_request",
                        lambda url, h: {"etag": "abc", "last_modified": "Mon", "size": 1000})
    entry = {"etag": "abc", "last_modified": "Mon", "size": 1000}
    result, _ = _ingest.needs_download("http://example.com/f.zip", entry, {})
    assert result is False


def test_needs_download_true_when_etag_changed(monkeypatch):
    monkeypatch.setattr(_ingest, "head_request",
                        lambda url, h: {"etag": "new", "last_modified": "Mon", "size": 1000})
    entry = {"etag": "old", "last_modified": "Mon", "size": 1000}
    result, _ = _ingest.needs_download("http://example.com/f.zip", entry, {})
    assert result is True


def test_needs_download_true_when_size_changed(monkeypatch):
    monkeypatch.setattr(_ingest, "head_request",
                        lambda url, h: {"etag": None, "last_modified": None, "size": 2000})
    entry = {"etag": None, "last_modified": None, "size": 1000}
    result, _ = _ingest.needs_download("http://example.com/f.zip", entry, {})
    assert result is True


def test_needs_download_true_when_head_fails(monkeypatch):
    import urllib.error
    monkeypatch.setattr(_ingest, "head_request",
                        lambda url, h: (_ for _ in ()).throw(urllib.error.URLError("refused")))
    result, _ = _ingest.needs_download("http://example.com/f.zip", {"etag": "abc"}, {})
    assert result is True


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
