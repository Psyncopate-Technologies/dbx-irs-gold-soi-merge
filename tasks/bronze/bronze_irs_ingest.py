# Combined IRS 990 scraper + unzip for Databricks (spark_python_task).
#
# Downloads matching zip files to memory, extracts XML entries, and writes them
# as JSONL files to a UC Volume using pure Python I/O (no Spark DataFrames).
# Tracks state in a Delta manifest so only new/changed zips are (re)processed.
#
# Configuration: reads all parameters from a config.yaml on a UC Volume.
# Pass --config-path /Volumes/hfhi-irs-lab/bronze/irs_config/config.yaml as the only
# spark_python_task argument.

import hashlib
import io
import json
import logging
import os
import shutil
import sys
import time
import urllib.error
import urllib.request
import uuid
import zipfile
import re
from datetime import datetime
from html.parser import HTMLParser
from urllib.parse import urljoin

try:
    import zipfile_deflate64  # noqa: F401  (patches stdlib zipfile)
except ImportError as e:
    raise RuntimeError(
        "zipfile-deflate64 not installed. Add it as a PyPI library on the "
        "Databricks task or job cluster."
    ) from e

from pyspark.sql import SparkSession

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
    for _key in ("manifest_table", "pipeline_run_table"):
        if raw.get(_key):
            _catalog, _rest = str(raw[_key]).replace("`", "").split(".", 1)
            raw[_key] = f"`{_catalog}`.{_rest}"

    required = ["ein_column", "mode"]
    missing = [k for k in required if not raw.get(k)]
    if missing:
        raise ValueError(f"Missing required config keys: {missing}")

    raw.setdefault("max_retries",              3)
    raw.setdefault("retry_interval_minutes",   5)
    raw.setdefault("lookback_years",           5)
    raw.setdefault("amendment_lookback_years", 4)
    raw.setdefault("batch_size",               5000)
    raw.setdefault("years",                    "")
    raw.setdefault("ein_column", "Employer Identification Number (EIN)")
    raw.setdefault("run_id",                   None)
    raw.setdefault("retry_backoff_base_seconds", 30)
    raw.setdefault("retry_backoff_max_seconds",  600)
    raw.setdefault("request_delay_seconds",      0)
    raw.setdefault("log_level",                  "WARNING")
    # Alert thresholds — override in config.yaml to tune without code changes.
    # zero_discovery_alert_weeks: raise (→ email) after this many consecutive empty runs.
    # max_zip_failures: raise (→ email) when this many zips fail in a single run (0 = never alert).
    # alert_email: recipient shown in the raised error message for traceability.
    raw.setdefault("zero_discovery_alert_weeks", 3)
    raw.setdefault("max_zip_failures",           1)
    raw.setdefault("alert_email",                "")

    return SimpleNamespace(**raw)

logger = logging.getLogger(__name__)

from util_irs_manifest import (  # noqa: E402
    ensure_table as ensure_manifest_table,
    ensure_pipeline_run_table,
    load_entries,
    upsert_entry,
    update_zip_status,
    reset_filtered_at,
    start_pipeline_run,
    complete_pipeline_run,
    increment_zero_discovery,
    reset_zero_discovery,
    STATUS_DISCOVERED,
    STATUS_DOWNLOADING,
    STATUS_EXTRACTED,
    STATUS_SKIPPED,
    STATUS_FAILED,
)


class _ZipLinkParser(HTMLParser):
    """HTML parser that scrapes .zip download links from the IRS bulk-data page, filtered by year."""

    def __init__(self, years: list[str]):
        """Initialise parser with a list of year strings to match against link hrefs/text."""
        super().__init__()
        self.years = years
        self.zip_links: list[dict] = []
        self._current_href: str | None = None
        self._current_text: list[str] = []

    def handle_starttag(self, tag, attrs):
        """Record the href of each <a> tag so its text can be captured."""
        if tag == "a":
            href = dict(attrs).get("href", "")
            if href:
                self._current_href = href
                self._current_text = []

    def handle_data(self, data):
        """Accumulate text content for the currently open <a> tag."""
        if self._current_href is not None:
            self._current_text.append(data)

    def handle_endtag(self, tag):
        """On </a>, save the link if it points to a matching-year .zip file."""
        if tag == "a" and self._current_href is not None:
            href = self._current_href
            text = "".join(self._current_text).strip()
            if href.endswith(".zip") and any(y in (href + text) for y in self.years):
                self.zip_links.append({
                    "url": href,
                    "text": text,
                    "filename": href.split("/")[-1],
                })
            self._current_href = None
            self._current_text = []


def _backoff_sleep(attempt: int, base_seconds: int, max_seconds: int) -> None:
    """Sleep for an exponentially increasing delay, capped at max_seconds."""
    delay = min(base_seconds * (2 ** (attempt - 1)), max_seconds)
    logger.info("Retrying in %ds (backoff attempt %d)", delay, attempt)
    time.sleep(delay)


def _upsert_with_retry(
    spark, manifest_table: str, entry_dict: dict,
    max_retries: int, backoff_base: int, backoff_max: int,
) -> bool:
    """Upsert a manifest entry with exponential backoff.

    Returns True on success, False when all retries are exhausted.
    Callers that receive False must handle the untracked-data state explicitly —
    typically by attempting update_zip_status(FAILED) so the next ingest run
    re-processes the zip rather than leaving extracted data permanently untracked.
    """
    filename = entry_dict.get("filename", "<unknown>")
    last_error = None
    for attempt in range(1, max_retries + 1):
        try:
            upsert_entry(spark, manifest_table, entry_dict)
            return True
        except Exception as exc:
            last_error = exc
            if attempt < max_retries:
                logger.warning(
                    "Manifest upsert attempt %d/%d failed for %s: %s",
                    attempt, max_retries, filename, exc, exc_info=True,
                )
                _backoff_sleep(attempt, backoff_base, backoff_max)
    logger.error(
        "All %d manifest upsert attempts exhausted for %s: %s",
        max_retries, filename, last_error,
    )
    return False


def fetch_page(url: str, headers: dict, max_retries: int, backoff_base: int, backoff_max: int) -> str:
    """Fetch a URL as text, retrying with exponential backoff on network errors."""
    req = urllib.request.Request(url, headers=headers)
    last_error: Exception | None = None
    for attempt in range(1, max_retries + 1):
        try:
            with urllib.request.urlopen(req, timeout=30) as r:
                return r.read().decode()
        except (urllib.error.URLError, OSError) as e:
            last_error = e
            if attempt < max_retries:
                logger.warning("Attempt %d/%d failed fetching %s: %s", attempt, max_retries, url, e)
                _backoff_sleep(attempt, backoff_base, backoff_max)
            else:
                logger.warning("Final attempt %d/%d failed fetching %s: %s", attempt, max_retries, url, e)
    raise ConnectionError(f"Failed to fetch {url} after {max_retries} attempts: {last_error}")


def get_zip_links(url, years, headers, max_retries, backoff_base, backoff_max):
    """Fetch the IRS bulk-data page and return a list of absolute .zip link dicts matching the given years."""
    html = fetch_page(url, headers, max_retries, backoff_base, backoff_max)
    parser = _ZipLinkParser(years)
    parser.feed(html)
    for link in parser.zip_links:
        link["url"] = urljoin(url, link["url"])
    return parser.zip_links


def get_year_filter(cfg) -> list[str]:
    """
    Resolve which years to scan based on the mode set in config.yaml.

    Modes
    ─────
    backfill    – if years is set, scans only those explicit years.
                  Otherwise scans current year back through lookback_years.
                  Use for initial load or full reload after a data incident.
    incremental – scans current year back through amendment_lookback_years.
                  Use for normal weekly runs to catch IRS amendments.
    manual      – uses the explicit years list from config.yaml.
                  Use when you need to target specific years without changing
                  lookback settings (e.g. ad-hoc reprocessing of 2022/2023).
    """
    mode = (cfg.mode or "").strip().lower()

    if mode == "manual":
        if not (cfg.years or "").strip():
            raise ValueError(
                "mode is 'manual' but no years provided. "
                "Set years in config.yaml, e.g.  years: '2022,2023'"
            )
        return [y.strip() for y in cfg.years.split(",") if y.strip()]

    current = datetime.now().year

    if mode == "backfill":
        if (cfg.years or "").strip():
            return [y.strip() for y in cfg.years.split(",") if y.strip()]
        span = cfg.lookback_years
    elif mode == "incremental":
        span = cfg.amendment_lookback_years
    else:
        raise ValueError(
            f"Invalid mode '{cfg.mode}' in config.yaml. "
            f"Must be one of: incremental, backfill, manual."
        )

    return [str(y) for y in range(current - span, current + 1)]


def head_request(url, headers):
    """Issue an HTTP HEAD request and return ETag, Last-Modified, and Content-Length."""
    req = urllib.request.Request(url, method="HEAD", headers=headers)
    with urllib.request.urlopen(req, timeout=30) as r:
        return {
            "etag": r.headers.get("ETag"),
            "last_modified": r.headers.get("Last-Modified"),
            "size": int(r.headers.get("Content-Length") or 0),
        }


def needs_download(url, entry, headers):
    """Compare HEAD metadata against the manifest entry; return (True, head_info) if the file has changed."""
    try:
        head_info = head_request(url, headers)
    except (urllib.error.URLError, OSError) as e:
        logger.warning("HEAD request failed for %s (%s); will attempt download.", url, e)
        return True, {"etag": None, "last_modified": None, "size": 0}
    if entry is None:
        return True, head_info
    if head_info["etag"] and head_info["etag"] != entry.get("etag"):
        return True, head_info
    if head_info["last_modified"] and head_info["last_modified"] != entry.get("last_modified"):
        return True, head_info
    if head_info["size"] and head_info["size"] != entry.get("size"):
        return True, head_info
    return False, head_info


def download_to_memory(url, headers, max_retries, backoff_base, backoff_max):
    """Download a URL to an in-memory BytesIO buffer with retry/backoff; return (buf, attempt_count)."""
    last_error = None
    for attempt in range(1, max_retries + 1):
        try:
            req = urllib.request.Request(url, headers=headers)
            with urllib.request.urlopen(req, timeout=300) as r:
                total = int(r.headers.get("Content-Length", 0) or 0)
                buf = io.BytesIO()
                read = 0
                while True:
                    chunk = r.read(8 * 1024 * 1024)
                    if not chunk:
                        break
                    buf.write(chunk)
                    read += len(chunk)
                    if total:
                        print(f"\r  {read:,}/{total:,} bytes ({read/total*100:.1f}%)",
                              end="", flush=True)
                print()
                buf.seek(0)
                return buf, attempt
        except (urllib.error.URLError, OSError) as e:
            last_error = e
            if attempt < max_retries:
                logger.warning(
                    "Download attempt %d/%d failed for %s: %s", attempt, max_retries, url, e,
                )
                _backoff_sleep(attempt, backoff_base, backoff_max)
    raise ConnectionError(f"Failed to download {url} after {max_retries} attempts: {last_error}")


def compute_sha256(buf):
    """Compute and return the SHA-256 hex digest of a BytesIO buffer, then seek back to 0."""
    h = hashlib.sha256()
    buf.seek(0)
    for chunk in iter(lambda: buf.read(8 * 1024 * 1024), b""):
        h.update(chunk)
    buf.seek(0)
    return h.hexdigest()


def _parse_estimated_year(filename: str) -> int | None:
    """Extract the 4-digit year from a zip filename, e.g. '2021_TEOS_XML_01A.zip' -> 2021."""
    import re
    match = re.search(r'(?<!\d)(20\d{2})(?!\d)', filename)
    return int(match.group(1)) if match else None


def _is_content_unchanged(is_backfill: bool, existing: dict | None, content_hash: str) -> bool:
    """Return True if the downloaded content matches the manifest and re-extraction can be skipped.

    Returns False when any of the following are true:
    - is_backfill is True  (backfill mode always forces re-extraction)
    - existing is None     (no prior manifest entry to compare against)
    - The stored content_hash differs from the newly-computed hash
    """
    return (
        not is_backfill
        and existing is not None
        and existing.get("content_hash") == content_hash
    )


class _NoEscapeEncoder(json.JSONEncoder):
    """JSON encoder that preserves literal <, >, and & characters instead of Unicode-escaping them."""
    def iterencode(self, o, _one_shot=False):
        """Yield encoded chunks, replacing Unicode-escaped HTML entities with literal characters."""
        for chunk in super().iterencode(o, _one_shot):
            yield chunk.replace("\\u003c", "<").replace("\\u003e", ">").replace("\\u0026", "&")


def _write_jsonl_batch(records, output_directory, batch_number):
    """Write a list of record dicts to a numbered JSONL batch file in out_dir."""
    filepath = os.path.join(output_directory, f"batch_{batch_number:04d}.jsonl")
    with open(filepath, "w", encoding="utf-8") as f:
        for rec in records:
            f.write(json.dumps(rec, cls=_NoEscapeEncoder, ensure_ascii=False, separators=(",", ":")))
            f.write("\n")


def extract_and_write(zip_bytes, zip_filename, raw_xml_path, batch_size):
    """Extract all XMLs from a zip buffer and write them as batched JSONL files; return total XML count."""
    extracted_at = datetime.now()
    ts_str = extracted_at.strftime("%Y-%m-%dT%H:%M:%S")
    zip_dir = os.path.join(raw_xml_path, zip_filename)
    if os.path.exists(zip_dir):
        shutil.rmtree(zip_dir)
    os.makedirs(zip_dir)
    written = 0
    batch: list[dict] = []
    batch_num = 0
    with zipfile.ZipFile(zip_bytes) as zf:
        names = [n for n in zf.namelist()
                 if n.lower().endswith(".xml") and not n.endswith("/")]
        total = len(names)
        logger.info("%s: %d XMLs in archive", zip_filename, total)
        for name in names:
            with zf.open(name) as inner:
                content = inner.read().decode("utf-8", errors="replace")
            batch.append({
                "zip_filename": zip_filename,
                "xml_filename": name,
                "xml_content": content,
                "extracted_at": ts_str,
            })
            if len(batch) >= batch_size:
                _write_jsonl_batch(batch, zip_dir, batch_num)
                written += len(batch)
                batch = []
                batch_num += 1
                logger.debug("%s: wrote batch %d (%d/%d)", zip_filename, batch_num, written, total)
        if batch:
            _write_jsonl_batch(batch, zip_dir, batch_num)
            written += len(batch)
    logger.info("%s: total XMLs written: %d", zip_filename, written)
    return written


def extract_and_write_with_retry(zip_bytes, zip_filename, raw_xml_path,
                                  batch_size, max_retries, backoff_base, backoff_max):
    """Call extract_and_write with retry/backoff on transient extraction errors."""
    for attempt in range(1, max_retries + 1):
        try:
            zip_bytes.seek(0)
            return extract_and_write(zip_bytes, zip_filename, raw_xml_path, batch_size)
        except Exception as e:
            if attempt < max_retries:
                logger.warning(
                    "Extraction error for %s (attempt %d/%d): %s",
                    zip_filename, attempt, max_retries, e, exc_info=True,
                )
                _backoff_sleep(attempt, backoff_base, backoff_max)
            else:
                raise


def _backup_zip_dir(raw_xml_path: str, zip_filename: str, run_id: str) -> None:
    """Move an existing zip dir to _backups/<run_id>/ before a backfill overwrite."""
    src = os.path.join(raw_xml_path, zip_filename)
    if not os.path.exists(src):
        return
    backup_root = os.path.join(raw_xml_path, "_backups", run_id)
    os.makedirs(backup_root, exist_ok=True)
    dst = os.path.join(backup_root, zip_filename)
    shutil.move(src, dst)
    logger.info("[BACKFILL] Backed up existing data -> _backups/%s/%s", run_id, zip_filename)


def main():
    """Discover IRS zip files, download changed ones, extract XMLs to JSONL, and update the manifest."""
    cfg = load_config()
    log_level = getattr(logging, (cfg.log_level or "WARNING").upper(), logging.WARNING)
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
        ensure_manifest_table(spark, cfg.manifest_table)
        os.makedirs(cfg.raw_xml_path, exist_ok=True)
        ensure_pipeline_run_table(spark, cfg.pipeline_run_table)
        start_pipeline_run(spark, cfg.pipeline_run_table, run_id, "ingest")
    except Exception as exc:
        logger.critical(
            "Startup failed — cannot initialise tables or register pipeline run: %s",
            exc, exc_info=True,
        )
        sys.exit(1)

    # From here, complete_pipeline_run must always be called on exit.
    try:
        years = get_year_filter(cfg)
        logger.info("Mode: %s — scanning IRS for years: %s", cfg.mode, years)
        logger.info("Fetching page: %s", cfg.irs_url)

        headers = {"User-Agent": cfg.user_agent}

        try:
            zip_links = get_zip_links(
                cfg.irs_url, years, headers, cfg.max_retries,
                cfg.retry_backoff_base_seconds, cfg.retry_backoff_max_seconds,
            )
        except ConnectionError as e:
            logger.error("Failed to fetch IRS bulk-data page: %s", e, exc_info=True)
            complete_pipeline_run(spark, cfg.pipeline_run_table, run_id,
                                  status="FAILED", error_count=1, error_summary=str(e))
            sys.exit(1)

        if not zip_links:
            try:
                count = increment_zero_discovery(spark, cfg.manifest_table)
            except Exception as exc:
                logger.warning(
                    "Could not increment zero-discovery counter: %s", exc, exc_info=True,
                )
                count = 0
            step_msg = (
                f"[Step 1/1] No IRS zips found for years {years}. "
                f"Zero-discovery streak: {count} consecutive run(s)."
            )
            logger.info(step_msg)
            print(step_msg)
            complete_pipeline_run(spark, cfg.pipeline_run_table, run_id,
                                  status="COMPLETED", zips_discovered=0,
                                  run_summary={"zero_discovery_streak": count})
            alert_threshold = int(getattr(cfg, "zero_discovery_alert_weeks", 3))
            if count >= alert_threshold:
                alert = (
                    f"ALERT: {count} consecutive weeks with zero IRS zip discoveries "
                    f"(threshold={alert_threshold}). "
                    f"Check the IRS bulk-data page layout or publication schedule. "
                    f"Alert recipient: {cfg.alert_email or '(not configured)'}"
                )
                logger.critical(alert)
                print(alert)
                raise RuntimeError(alert)
            return

        try:
            reset_zero_discovery(spark, cfg.manifest_table)
        except Exception as exc:
            logger.warning("Could not reset zero-discovery counter: %s", exc, exc_info=True)

        logger.info("Found %d zip(s): %s", len(zip_links), [lnk['filename'] for lnk in zip_links])

        try:
            entries = load_entries(spark, cfg.manifest_table)
        except Exception as exc:
            logger.critical(
                "Failed to load manifest entries — cannot determine which zips to skip: %s",
                exc, exc_info=True,
            )
            complete_pipeline_run(spark, cfg.pipeline_run_table, run_id,
                                  status="FAILED", error_count=1, error_summary=str(exc)[:500])
            sys.exit(1)

        new_or_updated = skipped_unchanged = redownloaded_identical = failed = 0
        total_xmls_ingested = 0
        errors: list[str] = []

        for i, link in enumerate(zip_links, 1):
            filename = link["filename"]
            existing = entries.get(filename)
            estimated_year   = _parse_estimated_year(filename)
            discovery_method = "config" if cfg.mode == "manual" else "auto"
            is_backfill      = (cfg.mode or "").strip().lower() == "backfill"

            if existing is None:
                try:
                    upsert_entry(spark, cfg.manifest_table, {
                        "filename": filename, "url": link["url"], "status": STATUS_DISCOVERED,
                        "run_id": run_id, "discovery_method": discovery_method,
                        "estimated_year": estimated_year,
                    })
                except Exception as exc:
                    logger.warning(
                        "Could not record discovery for %s in manifest: %s. Continuing.",
                        filename, exc, exc_info=True,
                    )

            if not is_backfill and existing is not None and existing.get("status") == STATUS_FAILED:
                _msg = f"[{i}/{len(zip_links)}] SKIP (previously failed — reset manifest to retry): {filename}"
                logger.info(_msg); print(_msg)
                skipped_unchanged += 1
                continue

            if is_backfill:
                # Backfill: always download; HEAD is only used for manifest metadata.
                try:
                    head_info = head_request(link["url"], headers)
                except Exception:
                    head_info = {"etag": None, "last_modified": None, "size": 0}
                should_dl = True
            else:
                try:
                    should_dl, head_info = needs_download(link["url"], existing, headers)
                except Exception as e:
                    msg = f"HEAD check failed for {filename}: {e}"
                    logger.error("[%d/%d] %s", i, len(zip_links), msg, exc_info=True)
                    try:
                        update_zip_status(spark, cfg.manifest_table, filename,
                                          status=STATUS_FAILED, error_message=msg)
                    except Exception as exc2:
                        logger.warning(
                            "Could not update manifest status for %s: %s", filename, exc2, exc_info=True,
                        )
                    errors.append(msg)
                    failed += 1
                    continue

            if not should_dl:
                _msg = f"[{i}/{len(zip_links)}] SKIP (up-to-date): {filename}"
                logger.info(_msg); print(_msg)
                try:
                    update_zip_status(spark, cfg.manifest_table, filename, status=STATUS_SKIPPED)
                except Exception as exc:
                    logger.warning(
                        "Could not update manifest status for %s: %s", filename, exc, exc_info=True,
                    )
                skipped_unchanged += 1
                continue

            action = "Re-downloading (changed)" if existing else "Downloading (new)"
            _msg = f"[{i}/{len(zip_links)}] {action.upper()}: {filename}"
            logger.info(_msg); print(_msg)
            try:
                update_zip_status(spark, cfg.manifest_table, filename, status=STATUS_DOWNLOADING)
            except Exception as exc:
                logger.warning(
                    "Could not update manifest status for %s: %s", filename, exc, exc_info=True,
                )

            if cfg.request_delay_seconds > 0:
                time.sleep(cfg.request_delay_seconds)

            try:
                buf, attempts = download_to_memory(
                    link["url"], headers, cfg.max_retries,
                    cfg.retry_backoff_base_seconds, cfg.retry_backoff_max_seconds,
                )
            except ConnectionError as e:
                msg = f"Download failed for {filename}: {e}"
                logger.error(msg, exc_info=True)
                try:
                    update_zip_status(spark, cfg.manifest_table, filename,
                                      status=STATUS_FAILED, download_attempts=cfg.max_retries,
                                      error_message=msg)
                except Exception as exc2:
                    logger.warning(
                        "Could not update manifest status for %s: %s", filename, exc2, exc_info=True,
                    )
                errors.append(msg)
                failed += 1
                continue

            content_hash = compute_sha256(buf)
            logger.debug("SHA-256 for %s: %s...", filename, content_hash[:12])
            now = datetime.now()
            actual_size = int(head_info.get("size") or buf.getbuffer().nbytes)
            # In backfill mode, always re-extract even if content hash matches.
            content_unchanged = _is_content_unchanged(is_backfill, existing, content_hash)

            if content_unchanged:
                _msg = f"[{i}/{len(zip_links)}] SKIP (content hash unchanged): {filename}"
                logger.info(_msg); print(_msg)
                try:
                    upsert_entry(spark, cfg.manifest_table, {
                        "filename": filename, "url": link["url"],
                        "etag": head_info.get("etag"),
                        "last_modified": head_info.get("last_modified"),
                        "size": actual_size, "content_hash": content_hash,
                        "downloaded_at": existing.get("downloaded_at") or now,
                        "extracted_at": existing.get("extracted_at"),
                        "filtered_at": existing.get("filtered_at"),
                        "status": STATUS_SKIPPED,
                        "xml_count": existing.get("xml_count"),
                        "download_attempts": attempts, "error_message": None,
                        "run_id": run_id, "discovery_method": discovery_method,
                        "estimated_year": estimated_year,
                    })
                except Exception as exc:
                    logger.warning(
                        "Could not update manifest for unchanged %s: %s", filename, exc, exc_info=True,
                    )
                buf.close()
                redownloaded_identical += 1
                continue

            if is_backfill:
                try:
                    _backup_zip_dir(cfg.raw_xml_path, filename, run_id)
                except Exception as exc:
                    msg = (
                        f"Backup failed for {filename} — skipping extraction to avoid "
                        f"data loss without a backup: {exc}"
                    )
                    logger.error(msg, exc_info=True)
                    try:
                        update_zip_status(spark, cfg.manifest_table, filename,
                                          status=STATUS_FAILED, error_message=msg)
                    except Exception as exc2:
                        logger.warning(
                            "Could not update manifest status for %s: %s", filename, exc2, exc_info=True,
                        )
                    errors.append(msg)
                    failed += 1
                    buf.close()
                    continue

            try:
                xml_count = extract_and_write_with_retry(
                    buf, filename, cfg.raw_xml_path, cfg.batch_size,
                    cfg.max_retries, cfg.retry_backoff_base_seconds, cfg.retry_backoff_max_seconds,
                )
            except Exception as e:
                msg = f"Extraction failed for {filename}: {e}"
                logger.error(msg, exc_info=True)
                try:
                    update_zip_status(spark, cfg.manifest_table, filename,
                                      status=STATUS_FAILED, download_attempts=attempts,
                                      error_message=msg)
                except Exception as exc2:
                    logger.warning(
                        "Could not update manifest status for %s: %s", filename, exc2, exc_info=True,
                    )
                errors.append(msg)
                failed += 1
                continue
            finally:
                buf.close()

            # Extraction succeeded — data is now on the volume at raw_xml_path/<filename>/.
            # Retry the manifest upsert with backoff. If all retries are exhausted, mark
            # STATUS_FAILED so the next ingest run re-downloads and re-extracts rather than
            # leaving extracted data permanently untracked.
            entry_dict = {
                "filename": filename, "url": link["url"],
                "etag": head_info.get("etag"),
                "last_modified": head_info.get("last_modified"),
                "size": actual_size, "content_hash": content_hash,
                "downloaded_at": now, "extracted_at": now, "filtered_at": None,
                "status": STATUS_EXTRACTED, "xml_count": xml_count,
                "download_attempts": attempts, "error_message": None,
                "run_id": run_id, "discovery_method": discovery_method,
                "estimated_year": estimated_year,
            }
            upserted = _upsert_with_retry(
                spark, cfg.manifest_table, entry_dict,
                cfg.max_retries, cfg.retry_backoff_base_seconds, cfg.retry_backoff_max_seconds,
            )
            if not upserted:
                msg = (
                    f"Manifest upsert exhausted all retries for {filename}. "
                    f"Extracted data at {cfg.raw_xml_path}/{filename} is untracked. "
                    f"Marking FAILED so next ingest run re-processes."
                )
                logger.error(msg)
                try:
                    update_zip_status(spark, cfg.manifest_table, filename,
                                      status=STATUS_FAILED, error_message=msg)
                except Exception as exc2:
                    logger.critical(
                        "Could not mark %s as FAILED after manifest upsert exhaustion. "
                        "Manual intervention required: data at %s/%s is untracked.",
                        filename, cfg.raw_xml_path, filename, exc_info=True,
                    )
                errors.append(msg)
                failed += 1
                continue

            if is_backfill:
                try:
                    # Reset filtered_at so the filter job re-processes this ZIP from scratch.
                    reset_filtered_at(spark, cfg.manifest_table, [filename])
                    logger.info(
                        "[BACKFILL] Reset filtered_at for %s — filter will re-process.", filename,
                    )
                except Exception as exc:
                    logger.error(
                        "Could not reset filtered_at for %s after backfill extraction: %s. "
                        "Filter job may not re-process this zip.",
                        filename, exc, exc_info=True,
                    )

            total_xmls_ingested += xml_count
            new_or_updated += 1

        if errors:
            logger.error(
                "FAILED ZIPS (%d):\n%s",
                len(errors),
                "\n".join(f"  - {e}" for e in errors),
            )

        duration_seconds = int((datetime.now() - start_time).total_seconds())
        run_status = "COMPLETED" if failed == 0 else "FAILED"
        run_summary = {
            "mode": cfg.mode,
            "years_scanned": years,
            "zips_discovered": len(zip_links),
            "zips_new_or_updated": new_or_updated,
            "zips_redownloaded_identical": redownloaded_identical,
            "zips_skipped_unchanged": skipped_unchanged,
            "zips_failed": failed,
            "xmls_ingested": total_xmls_ingested,
            "duration_seconds": duration_seconds,
            "failed_zip_errors": errors[:20],
        }
        complete_pipeline_run(
            spark, cfg.pipeline_run_table, run_id,
            status=run_status,
            zips_discovered=len(zip_links),
            zips_downloaded=new_or_updated,
            zips_skipped=skipped_unchanged + redownloaded_identical,
            zips_failed=failed,
            xmls_ingested=total_xmls_ingested,
            error_count=failed,
            error_summary="; ".join(errors[:10]) if errors else None,
            run_summary=run_summary,
        )
        done_msg = (
            f"\nDone. {new_or_updated} new/updated, "
            f"{redownloaded_identical} byte-identical, "
            f"{skipped_unchanged} unchanged, {failed} failed. "
            f"Duration: {duration_seconds}s"
        )
        logger.info(done_msg.strip())
        print(done_msg)

        max_failures = int(getattr(cfg, "max_zip_failures", 1))
        if max_failures > 0 and failed >= max_failures:
            alert = (
                f"ALERT: {failed} zip(s) failed during ingest "
                f"(threshold={max_failures}). "
                f"Failed zips: {[e.split(':')[0] for e in errors[:10]]}. "
                f"Alert recipient: {cfg.alert_email or '(not configured)'}"
            )
            logger.critical(alert)
            print(alert)
            raise RuntimeError(alert)

    except Exception as exc:
        logger.error("Unhandled error in ingest pipeline: %s", exc, exc_info=True)
        try:
            complete_pipeline_run(spark, cfg.pipeline_run_table, run_id,
                                  status="FAILED", error_count=1, error_summary=str(exc)[:500])
        except Exception:
            pass
        sys.exit(1)


if __name__ == "__main__":
    main()
