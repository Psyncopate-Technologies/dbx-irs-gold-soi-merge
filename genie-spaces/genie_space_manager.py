#!/usr/bin/env python3
"""
Idempotent Databricks Genie Space deployment via REST API.

Workflow:
  1. Export the space from a source workspace to a local manifest JSON.
  2. Review the manifest — update warehouse_id and catalog/schema names if needed.
  3. Deploy the manifest to a target workspace. Re-running is safe: it updates
     the existing space rather than creating a duplicate.

Idempotency: on first deploy the created space_id is written back into
_meta.target_space_id in the manifest. Commit that change so subsequent runs
update rather than recreate the space. In CI/CD, pass --target-space-id
explicitly instead to avoid the file write-back entirely.

Authentication: credentials are resolved automatically by the Databricks SDK in
this order of preference:
  1. DATABRICKS_TOKEN env var          → personal access token
  2. DATABRICKS_CLIENT_ID/SECRET       → OAuth M2M (service principal)
  3. ~/.databrickscfg CLI profile      → whatever auth the CLI is configured with
  4. Azure managed identity / GCP ADC  → ambient cloud credentials

The simplest way to authenticate interactively is via the Databricks CLI:
  databricks auth login --host https://adb-xxxx.azuredatabricks.net

Usage:
  # Export
  python genie_space_manager.py export \\
      --source-host https://adb-xxxx.azuredatabricks.net \\
      --space-id 01abc123def456 \\
      --output my_space.json

  # Deploy (first time — writes target_space_id back to manifest; commit the result)
  python genie_space_manager.py deploy \\
      --target-host https://adb-yyyy.azuredatabricks.net \\
      --manifest my_space.json

  # Deploy in CI/CD (space ID supplied externally, no file write-back)
  python genie_space_manager.py deploy \\
      --target-host https://adb-yyyy.azuredatabricks.net \\
      --manifest my_space.json \\
      --target-space-id $GENIE_SPACE_ID \\
      --output-format json

  # Dry-run — validate config and show what would happen without write API calls
  python genie_space_manager.py deploy --dry-run \\
      --target-host https://adb-yyyy.azuredatabricks.net \\
      --manifest my_space.json

Requirements: pip install requests databricks-sdk
"""

import argparse
import datetime
import json
import logging
import os
import re
import sys
import tempfile
from pathlib import Path
from urllib.parse import urlparse

import requests
from databricks.sdk.config import Config

# Fields the API returns that must be stripped before create/update calls.
_READ_ONLY_FIELDS = {
    "space_id",
    "created_at",
    "created_by",
    "updated_at",
    "created_timestamp",
    "updated_timestamp",
    "creator_user_name",
    "update_timestamp",
    "title",  # PATCH endpoint rejects title (changes via UI only); stripping here also
             # means create payloads lack a title — set definition.title manually in
             # the manifest when a specific name is required for the deployed space.
}

# Fields present after export that the PATCH endpoint also rejects.
# title is stripped on export (see _READ_ONLY_FIELDS) but may be manually set in
# the manifest for create; exclude it here so PATCH does not send it.
# etag is omitted so the deploy always overwrites regardless of intervening changes.
_UPDATE_EXCLUDED = {"parent_path", "title", "etag"}

# Fields stripped from the manifest on export because they are deployer-specific
# (e.g. contain the exporting user's identity) and must not be version-controlled.
# Deployers can supply these at deploy time via CLI flags.
_MANIFEST_EXCLUDED = {"parent_path"}

GENIE_API = "/api/2.0/genie/spaces"
_SPACE_ID_RE = re.compile(r"^[0-9a-f]{14,32}$")

log = logging.getLogger(__name__)


class _DeployError(Exception):
    pass


def _die(msg):
    log.error(msg)
    raise _DeployError(msg)


# ── Validation & normalisation ────────────────────────────────────────────────

def _validate_host(host, label="host"):
    parsed = urlparse(host)
    if parsed.scheme != "https":
        _die(f"{label} must start with https:// (got: {host!r})")
    if not parsed.netloc:
        _die(f"{label} has no hostname: {host!r}")


def _normalize_host(host):
    """Strip any path/query/fragment — return scheme://netloc only."""
    p = urlparse(host)
    return f"{p.scheme}://{p.netloc}"


def _validate_space_id(sid, label="space_id"):
    if not _SPACE_ID_RE.match(sid.lower()):
        _die(f"Invalid {label} format: {sid!r}")


# ── Authentication ────────────────────────────────────────────────────────────

def _get_auth_headers(host):
    """Return request headers with credentials resolved by the Databricks SDK.

    Supports PAT, OAuth M2M, Databricks CLI profile, and ambient cloud auth
    without any additional configuration beyond what the SDK auto-detects.
    """
    try:
        config = Config(host=host)
        auth = config.authenticate()
    except Exception as exc:
        _die(f"Authentication failed for {host}: {exc}")
        raise  # unreachable; satisfies static analysers that auth is bound below
    return {**auth, "Content-Type": "application/json"}


# ── File I/O ──────────────────────────────────────────────────────────────────

def _atomic_write_json(path, data):
    """Write data as JSON to path atomically (write to sibling temp file, then rename)."""
    try:
        tmp_fd, tmp_path = tempfile.mkstemp(dir=path.parent, prefix=".tmp_", suffix=".json")
    except OSError as exc:
        _die(f"Cannot write to {path}: {exc}")
    try:
        with os.fdopen(tmp_fd, "w", encoding="utf-8") as fh:
            json.dump(data, fh, indent=2)
        os.replace(tmp_path, path)
    except Exception:
        try:
            os.close(tmp_fd)
        except OSError:
            pass
        try:
            os.unlink(tmp_path)
        except OSError:
            pass
        raise


def _read_json(path):
    """Read and parse a JSON file, raising _DeployError on failure."""
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError) as exc:
        _die(f"Cannot read {path}: {exc}")


# ── API helpers ───────────────────────────────────────────────────────────────

def _raise_for_status(resp, context=""):
    if not resp.ok:
        prefix = f"[{context}] " if context else ""
        try:
            detail = resp.json()
            if isinstance(detail, dict):
                summary = detail.get("message") or detail.get("error") or str(detail)
            else:
                summary = str(detail)[:200]
        except json.JSONDecodeError:
            summary = resp.text[:200]
        log.debug("Full error response: %s", resp.text)
        _die(f"{prefix}HTTP {resp.status_code}: {summary}")


def _api_json(resp):
    """Return parsed response body, or {} for empty bodies (e.g. 204)."""
    try:
        return resp.json()
    except json.JSONDecodeError:
        return {}


def _get_space(host, headers, space_id, include_serialized=False):
    _validate_space_id(space_id)
    params = {"include_serialized_space": "true"} if include_serialized else {}
    try:
        resp = requests.get(
            f"{host}{GENIE_API}/{space_id}",
            headers=headers,
            params=params,
            timeout=30,
        )
    except requests.exceptions.RequestException as exc:
        _die(f"Network error fetching space {space_id}: {exc}")
    # Some Azure workspace versions return 404 when include_serialized_space=true
    # even though the space exists. Fall back to a plain GET so the space is
    # still found; serialized_space will simply be absent from the response.
    if resp.status_code == 404 and include_serialized:
        log.debug("include_serialized_space=true returned 404; retrying without it")
        try:
            resp = requests.get(
                f"{host}{GENIE_API}/{space_id}",
                headers=headers,
                timeout=30,
            )
        except requests.exceptions.RequestException as exc:
            _die(f"Network error fetching space {space_id}: {exc}")
    if resp.status_code == 404:
        return {}
    _raise_for_status(resp, context=f"GET space {space_id}")
    return _api_json(resp)


def _create_space(host, headers, payload):
    try:
        resp = requests.post(
            f"{host}{GENIE_API}", headers=headers, json=payload, timeout=30
        )
    except requests.exceptions.RequestException as exc:
        _die(f"Network error creating space: {exc}")
    _raise_for_status(resp, context="POST create space")
    return _api_json(resp)


def _update_space(host, headers, space_id, payload):
    try:
        resp = requests.patch(
            f"{host}{GENIE_API}/{space_id}",
            headers=headers,
            json=payload,
            timeout=30,
        )
    except requests.exceptions.RequestException as exc:
        _die(f"Network error updating space {space_id}: {exc}")
    _raise_for_status(resp, context=f"PATCH update space {space_id}")
    return _api_json(resp)


def _list_spaces(host, headers):
    """Return all Genie Spaces visible to the caller, handling pagination."""
    spaces = []
    params = {}
    while True:
        try:
            resp = requests.get(
                f"{host}{GENIE_API}",
                headers=headers,
                params=params,
                timeout=30,
            )
        except requests.exceptions.RequestException as exc:
            _die(f"Network error listing spaces: {exc}")
        _raise_for_status(resp, context="GET list spaces")
        body = _api_json(resp)
        if isinstance(body, list):
            spaces.extend(body)
            break
        # The list endpoint returns spaces under "spaces" on current workspace
        # versions; fall back to "genie_spaces" for older API revisions.
        page = body.get("spaces") or body.get("genie_spaces") or []
        spaces.extend(page)
        next_token = body.get("next_page_token")
        if not next_token:
            break
        params = {"page_token": next_token}
    return spaces


def _find_space_by_title(host, headers, title):
    """Return (space_dict, space_id) for a unique space matching title.

    Returns ({}, None) when no match exists.  If multiple matches are found,
    returns the most recently created one (by title sort) and logs a warning.
    """
    spaces = _list_spaces(host, headers)
    # Databricks appends a datetime suffix to titles on creation (e.g. "My Space 2024-01-15 10:30:00").
    # Match both exact titles and titles that start with the manifest title followed by a space.
    matches = [
        s for s in spaces
        if s.get("title") == title or s.get("title", "").startswith(title + " ")
    ]
    if not matches:
        return {}, None
    if len(matches) > 1:
        # Tie-breaker for the edge case where more than one instance exists.
        # Pick the most recently created space: the datetime suffix appended by
        # Databricks (e.g. "My Space 2026-06-18 19:34:31") sorts lexicographically,
        # so descending title order gives the newest first.
        matches.sort(key=lambda s: s.get("title", ""), reverse=True)
        ids = ", ".join(s.get("space_id", "?") for s in matches)
        log.warning(
            "Found %d Genie Spaces matching title %r: [%s]. "
            "Using the most recently created (%s).",
            len(matches), title, ids, matches[0].get("space_id"),
        )
    space = matches[0]
    return space, space.get("space_id")


# ── Commands ──────────────────────────────────────────────────────────────────

def cmd_export(args):
    _validate_host(args.source_host, label="--source-host")
    source_host = _normalize_host(args.source_host)
    _validate_space_id(args.space_id, label="--space-id")

    output = Path(args.output)
    serialized_file = output.with_name(output.stem + ".serialized.json")
    if output.exists() and not args.force:
        _die(f"Output file already exists: {output}. Use --force to overwrite.")

    headers = _get_auth_headers(source_host)

    log.info("Fetching Genie Space %s ...", args.space_id)
    space = _get_space(source_host, headers, args.space_id, include_serialized=True)
    if not space:
        _die(f"Space {args.space_id} not found in {source_host}")

    source_space_id = space.get("space_id")
    if not source_space_id:
        _die("API response did not include space_id")

    definition = {k: v for k, v in space.items() if k not in _READ_ONLY_FIELDS}

    stripped = {k: definition.pop(k) for k in _MANIFEST_EXCLUDED if k in definition}
    if stripped:
        log.info("Stripped deployer-specific fields from manifest (not for version control): %s",
                 ", ".join(stripped))

    serialized_raw = definition.pop("serialized_space", None)

    if serialized_raw:
        try:
            parsed_serialized = json.loads(serialized_raw)
        except json.JSONDecodeError as e:
            _die(f"serialized_space returned by API is not valid JSON: {e}")
        # Guard is deferred to here so it only fires when the file would actually
        # be written — the API response determines whether serialized_space is present.
        if serialized_file.exists() and not args.force:
            _die(f"Output file already exists: {serialized_file}. Use --force to overwrite.")
        # The filename only (no path) is stored; the file is always written
        # alongside the manifest and resolved via manifest_path.parent on deploy.
        _atomic_write_json(serialized_file, parsed_serialized)
        definition["serialized_space_file"] = serialized_file.name
    else:
        serialized_file = None

    manifest = {
        "_meta": {
            "source_host": source_host,
            "source_space_id": source_space_id,
            "exported_at": datetime.datetime.now(tz=datetime.timezone.utc).isoformat(),
            "note": (
                "Review 'definition.warehouse_id' before deploying — it is workspace-specific. "
                "If catalog/schema names differ, edit the serialized_space file."
            ),
        },
        "definition": definition,
    }

    _atomic_write_json(output, manifest)

    log.info("Exported to %s", output)
    log.info("  Title      : %s", space.get("title"))
    log.info("  Description: %s", space.get("description", "")[:80])
    log.info("  Warehouse  : %s", space.get("warehouse_id"))
    if serialized_file:
        log.info("  Full config: yes -> %s", serialized_file)
    else:
        log.warning("  Full config: serialized_space missing — only metadata exported")
    log.info(
        "Next steps:\n"
        "  1. Update definition.warehouse_id to a warehouse in the target workspace.\n"
        "  2. If catalog/schema names differ, edit %s.\n"
        "  3. Run: python genie_space_manager.py deploy --target-host ... --manifest %s",
        serialized_file if serialized_file else "the manifest",
        output,
    )


def cmd_deploy(args):
    _validate_host(args.target_host, label="--target-host")
    target_host = _normalize_host(args.target_host)

    manifest_path = Path(args.manifest)
    if not manifest_path.exists():
        _die(f"Manifest not found: {manifest_path}")

    manifest = _read_json(manifest_path)
    meta = manifest.get("_meta", {})

    if not meta.get("source_space_id"):
        _die("Manifest is missing _meta.source_space_id — was it created by the 'export' command?")

    if "definition" not in manifest:
        _die("Manifest is missing 'definition' key — was it created by the 'export' command?")
    definition = dict(manifest["definition"])

    serialized_file_name = definition.pop("serialized_space_file", None)
    if serialized_file_name:
        if Path(serialized_file_name).name != serialized_file_name:
            _die(f"serialized_space_file must be a plain filename, not a path: {serialized_file_name!r}")
        serialized_path = manifest_path.parent / serialized_file_name
        if not serialized_path.exists():
            _die(f"serialized_space file not found: {serialized_path}")
        serialized_data = _read_json(serialized_path)
        definition["serialized_space"] = json.dumps(serialized_data)

    if args.target_warehouse_id:
        definition["warehouse_id"] = args.target_warehouse_id

    if args.parent_path:
        definition["parent_path"] = args.parent_path

    if not definition.get("warehouse_id"):
        _die(
            "No warehouse_id in the manifest definition. "
            "Pass --target-warehouse-id or edit definition.warehouse_id in the manifest."
        )

    if args.dry_run:
        log.info(
            "Dry-run mode — no write API calls will be made. "
            "Read-only API calls still run to validate credentials and check the target space."
        )

    hdrs = _get_auth_headers(target_host)

    # Resolve target space: --target-space-id takes precedence; otherwise discover
    # by matching definition.title against all spaces visible to this caller.
    target_space_id = args.target_space_id
    existing = {}

    if target_space_id:
        _validate_space_id(target_space_id, label="--target-space-id")
        existing = _get_space(target_host, hdrs, target_space_id)
        if not existing:
            log.warning("Space %s not found in %s; a new space will be created.",
                        target_space_id, target_host)
            target_space_id = None
    else:
        title = definition.get("title")
        if title:
            log.info("Searching for existing space titled %r ...", title)
            existing, target_space_id = _find_space_by_title(target_host, hdrs, title)
            if target_space_id:
                log.info("Found existing space: space_id=%s", target_space_id)
            else:
                log.info("No existing space with title %r found; a new one will be created.", title)
        else:
            log.info("No title in definition and no --target-space-id given; a new space will be created.")

    if existing:
        action = "update"
        log.info("Existing space found (space_id: %s). %s ...",
                 target_space_id, "Would update" if args.dry_run else "Updating")
    else:
        action = "create"
        log.info("%s ...", "Would create a new space" if args.dry_run else "Creating a new space")

    if args.dry_run:
        result = {
            "space_id": target_space_id or "(new)",
            "title": existing.get("title") if existing else None,
        }
        log.info("Dry-run complete. Would %s: space_id=%s", action, result["space_id"])
    elif action == "update":
        ignored = [k for k in _UPDATE_EXCLUDED if k in definition]
        if ignored:
            log.warning(
                "The following fields cannot be updated via the API and will be ignored: %s. "
                "Update them manually via the Databricks UI if needed.",
                ", ".join(ignored),
            )
        update_payload = {k: v for k, v in definition.items() if k not in _UPDATE_EXCLUDED}
        result = _update_space(target_host, hdrs, target_space_id, update_payload)
        log.info("Updated: space_id=%s  title='%s'", result.get("space_id"), result.get("title"))
        log.info("Target workspace: %s", target_host)
    else:
        result = _create_space(target_host, hdrs, definition)
        new_id = result.get("space_id")
        if not new_id:
            _die("Create succeeded but response contained no space_id")
        log.info("Created: space_id=%s  title='%s'", new_id, result.get("title"))
        log.info("Target workspace: %s", target_host)

    if args.output_format == "json":
        print(json.dumps({
            "action": f"dry_run:{action}" if args.dry_run else action,
            "space_id": result.get("space_id"),
            "title": result.get("title"),
            "target_host": target_host,
        }))


# ── CLI ───────────────────────────────────────────────────────────────────────

def main():
    # Pre-parse --verbose so logging can be configured before the full parser
    # runs — log messages emitted during parsing would otherwise be silently
    # dropped by the default lastResort handler.
    pre = argparse.ArgumentParser(add_help=False)
    pre.add_argument("--verbose", "-v", action="store_true")
    known, _ = pre.parse_known_args()

    logging.basicConfig(
        level=logging.DEBUG if known.verbose else logging.INFO,
        format="%(levelname)s %(message)s",
        stream=sys.stderr,  # always stderr; stdout is reserved for machine-readable output
    )

    parser = argparse.ArgumentParser(
        description="Idempotently deploy a Databricks Genie Space to another workspace.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=__doc__,
    )
    parser.add_argument("--verbose", "-v", action="store_true", help="Enable debug logging")
    sub = parser.add_subparsers(dest="command", required=True)

    # ── export subcommand ──
    exp = sub.add_parser("export", help="Export a Genie Space to a local manifest file")
    exp.add_argument("--source-host", required=True, metavar="URL",
                     help="Source workspace, e.g. https://adb-xxxx.azuredatabricks.net")
    exp.add_argument("--space-id", required=True, help="Genie Space ID to export")
    exp.add_argument("--output", default="genie_space.json", metavar="FILE",
                     help="Output manifest file (default: genie_space.json)")
    exp.add_argument("--force", action="store_true",
                     help="Overwrite existing output files without error")
    exp.set_defaults(func=cmd_export)

    # ── deploy subcommand ──
    dep = sub.add_parser("deploy", help="Deploy a manifest to a target workspace (idempotent)")
    dep.add_argument("--target-host", required=True, metavar="URL",
                     help="Target workspace, e.g. https://adb-yyyy.azuredatabricks.net")
    dep.add_argument("--manifest", required=True, metavar="FILE",
                     help="Path to the manifest JSON produced by the 'export' command")
    dep.add_argument("--target-warehouse-id", metavar="ID",
                     help="SQL warehouse ID in the target workspace (overrides the value in the manifest)")
    dep.add_argument("--target-space-id", metavar="ID",
                     help=(
                         "Existing space ID in the target workspace. "
                         "Overrides title-based discovery. "
                         "If the space is not found, a new one is created."
                     ))
    dep.add_argument("--parent-path", metavar="PATH",
                     help=(
                         "Workspace folder path for the space (e.g. /Users/me@example.com or "
                         "/Shared/my-team). Omit to use the authenticated user's default location."
                     ))
    dep.add_argument("--dry-run", action="store_true",
                     help=(
                         "Validate config and show what would happen without making write API calls. "
                         "Read-only API calls are still made to validate credentials and check "
                         "whether the target space exists."
                     ))
    dep.add_argument("--output-format", choices=["text", "json"], default="text",
                     help="Output format (default: text). json sends logs to stderr and prints a "
                          "machine-readable result to stdout.")
    dep.set_defaults(func=cmd_deploy)

    args = parser.parse_args()

    try:
        args.func(args)
    except _DeployError:
        sys.exit(1)


if __name__ == "__main__":
    main()
