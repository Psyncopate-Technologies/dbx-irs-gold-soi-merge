"""
Integration tests — run against a real Databricks workspace.

These tests make real API calls and create/modify/delete Genie Spaces.
They are fully self-contained: a test space is created from test_space.serialized.json
at the start of each session and deleted on teardown. No pre-existing spaces are required.

They are skipped by default; run them explicitly with:

    pytest -m integration

Required environment variables:
    DATABRICKS_TOKEN        Personal access token
    DATABRICKS_HOST         Workspace URL (https://adb-xxxx.azuredatabricks.net)
    DATABRICKS_WAREHOUSE_ID SQL warehouse ID

Required file (committed to the repo):
    test_space.serialized.json   Serialized space content used to create the test space.
                                 Generate it once with:
                                     cp my_space.serialized.json test_space.serialized.json
"""

import json
import os
import uuid
from argparse import Namespace
from pathlib import Path

import pytest
import requests as requests_lib

from genie_space_manager import (
    GENIE_API,
    _DeployError,
    _get_auth_headers,
    _normalize_host,
    cmd_deploy,
    cmd_export,
)

pytestmark = pytest.mark.integration

# Unique suffix for every test run — prevents title collisions if a previous
# run was killed before cleanup, since Databricks rejects duplicate space names.
_RUN_ID = uuid.uuid4().hex[:8]

_SERIALIZED_SPACE_FILE = Path(__file__).parent / "test_space.serialized.json"


def _test_title(label):
    return f"[test] genie_space_manager — {label} — {_RUN_ID}"


def _load_serialized_space():
    if not _SERIALIZED_SPACE_FILE.exists():
        return None
    # Round-trip through json.loads/dumps to produce a compact single-line string
    # suitable for embedding directly in an API payload.
    return json.dumps(json.loads(_SERIALIZED_SPACE_FILE.read_text(encoding="utf-8")))


# ── Config & shared fixtures ──────────────────────────────────────────────────

@pytest.fixture(scope="session")
def cfg():
    host = os.environ.get("DATABRICKS_HOST")
    warehouse_id = os.environ.get("DATABRICKS_WAREHOUSE_ID")

    missing = [
        name for name, val in [
            ("DATABRICKS_HOST", host),
            ("DATABRICKS_WAREHOUSE_ID", warehouse_id),
        ]
        if not val
    ]
    if missing:
        pytest.skip(f"Integration tests require: {', '.join(missing)}")

    return {
        "host": _normalize_host(host),
        "warehouse_id": warehouse_id,
    }


def _delete_space(host, space_id):
    """Best-effort delete a space. Called from teardown — must not raise."""
    try:
        requests_lib.delete(
            f"{host}{GENIE_API}/{space_id}",
            headers=_get_auth_headers(host),
            timeout=30,
        )
    except Exception:
        pass


@pytest.fixture(scope="function")
def cleanup_spaces(cfg):
    """Append created space IDs; all are deleted on teardown."""
    created = []
    yield created
    for space_id in created:
        _delete_space(cfg["host"], space_id)


@pytest.fixture(scope="session")
def test_space(cfg):
    """Creates a Genie Space from test_space.serialized.json at session start.

    Yielded value is the space_id. Deleted on session teardown.
    Export and round-trip tests use this space as their source.
    """
    serialized_space = _load_serialized_space()
    if serialized_space is None:
        pytest.skip(
            f"{_SERIALIZED_SPACE_FILE.name} not found. "
            "Generate it once with: cp my_space.serialized.json test_space.serialized.json"
        )

    auth = _get_auth_headers(cfg["host"])

    # Resolve the current user's home path so the space appears in the UI.
    me = requests_lib.get(
        f"{cfg['host']}/api/2.0/preview/scim/v2/Me",
        headers=auth,
        timeout=30,
    )
    parent_path = f"/Users/{me.json()['userName']}" if me.ok else None

    payload = {
        "title": _test_title("fixture"),
        "description": "Session-scoped test space for genie_space_manager integration tests.",
        "warehouse_id": cfg["warehouse_id"],
        "serialized_space": serialized_space,
    }
    if parent_path:
        payload["parent_path"] = parent_path

    resp = requests_lib.post(
        f"{cfg['host']}{GENIE_API}",
        headers=auth,
        json=payload,
        timeout=30,
    )
    resp.raise_for_status()
    space_id = resp.json()["space_id"]

    yield space_id

    _delete_space(cfg["host"], space_id)


@pytest.fixture(scope="session", autouse=True)
def sweep_test_spaces(request):
    """Session-level safety net: delete any [test] spaces left over from a previous killed run.

    Only runs when -m integration is active — avoids live network calls during unit test runs.
    """
    yield
    if "integration" not in (request.config.getoption("-m", default="") or ""):
        return
    host = os.environ.get("DATABRICKS_HOST")
    if not host:
        return
    normalized_host = _normalize_host(host)
    try:
        auth = _get_auth_headers(normalized_host)
        resp = requests_lib.get(
            f"{normalized_host}{GENIE_API}",
            headers=auth,
            timeout=30,
        )
        if resp.ok:
            for space in resp.json().get("genie_spaces", []):
                if space.get("title", "").startswith("[test]"):
                    _delete_space(normalized_host, space["space_id"])
    except Exception:
        pass


def _deploy_args(cfg, manifest_path, **overrides):
    defaults = dict(
        target_host=cfg["host"],
        manifest=str(manifest_path),
        target_warehouse_id=None,
        target_space_id=None,
        parent_path=None,
        dry_run=False,
        output_format="text",
    )
    return Namespace(**{**defaults, **overrides})


def _write_minimal_manifest(path, cfg, title, source_space_id="01000000000000aa"):
    serialized_space = _load_serialized_space()
    if serialized_space is None:
        pytest.skip(
            f"{_SERIALIZED_SPACE_FILE.name} not found. "
            "Generate it once with: cp my_space.serialized.json test_space.serialized.json"
        )
    manifest = {
        "_meta": {"source_host": cfg["host"], "source_space_id": source_space_id},
        "definition": {
            "title": title,
            "description": "Created by genie_space_manager integration tests — safe to delete.",
            "warehouse_id": cfg["warehouse_id"],
            "serialized_space": serialized_space,
        },
    }
    path.write_text(json.dumps(manifest), encoding="utf-8")
    return path


# ── Export tests ──────────────────────────────────────────────────────────────

class TestExportIntegration:
    def test_manifest_has_required_fields(self, cfg, test_space, tmp_path):
        args = Namespace(
            source_host=cfg["host"],
            space_id=test_space,
            output=str(tmp_path / "space.json"),
            force=False,
        )
        cmd_export(args)

        manifest = json.loads((tmp_path / "space.json").read_text())
        assert manifest["_meta"]["source_space_id"] == test_space
        assert manifest["_meta"]["source_host"] == cfg["host"]
        assert "exported_at" in manifest["_meta"]
        assert "warehouse_id" in manifest["definition"]

    def test_serialized_space_is_valid_json(self, cfg, test_space, tmp_path):
        args = Namespace(
            source_host=cfg["host"],
            space_id=test_space,
            output=str(tmp_path / "space.json"),
            force=False,
        )
        cmd_export(args)

        serialized_path = tmp_path / "space.serialized.json"
        if not serialized_path.exists():
            pytest.skip("Space has no serialized_space — was configured via the UI only")

        content = json.loads(serialized_path.read_text())
        assert isinstance(content, dict)
        manifest = json.loads((tmp_path / "space.json").read_text())
        assert manifest["definition"]["serialized_space_file"] == "space.serialized.json"

    def test_fails_on_nonexistent_space(self, cfg, tmp_path):
        args = Namespace(
            source_host=cfg["host"],
            space_id="01000000000000ff",
            output=str(tmp_path / "space.json"),
            force=False,
        )
        # API returns 403 for spaces you don't own and 404 for truly absent ones;
        # either way the space can't be exported.
        with pytest.raises(_DeployError):
            cmd_export(args)


# ── Deploy tests ──────────────────────────────────────────────────────────────

class TestDeployIntegration:
    def test_creates_space_and_writes_back_id(self, cfg, cleanup_spaces, tmp_path):
        title = _test_title("create")
        manifest_path = _write_minimal_manifest(tmp_path / "space.json", cfg, title=title)
        cmd_deploy(_deploy_args(cfg, manifest_path))

        created_id = json.loads(manifest_path.read_text())["_meta"].get("target_space_id")
        assert created_id, "target_space_id should be written back to manifest"
        cleanup_spaces.append(created_id)

        resp = requests_lib.get(
            f"{cfg['host']}{GENIE_API}/{created_id}",
            headers=_get_auth_headers(cfg["host"]),
            timeout=30,
        )
        assert resp.status_code == 200
        assert resp.json()["title"] == title

    def test_updates_existing_space(self, cfg, cleanup_spaces, tmp_path):
        manifest_path = _write_minimal_manifest(
            tmp_path / "space.json", cfg,
            title=_test_title("update"),
            source_space_id="01000000000000bb",
        )
        cmd_deploy(_deploy_args(cfg, manifest_path))

        manifest = json.loads(manifest_path.read_text())
        created_id = manifest["_meta"]["target_space_id"]
        cleanup_spaces.append(created_id)

        manifest["definition"]["description"] = "updated by integration test"
        manifest_path.write_text(json.dumps(manifest), encoding="utf-8")

        cmd_deploy(_deploy_args(cfg, manifest_path, target_space_id=created_id))

        resp = requests_lib.get(
            f"{cfg['host']}{GENIE_API}/{created_id}",
            headers=_get_auth_headers(cfg["host"]),
            timeout=30,
        )
        assert resp.status_code == 200
        assert resp.json()["description"] == "updated by integration test"

    def test_idempotent_on_repeated_deploy(self, cfg, cleanup_spaces, tmp_path):
        manifest_path = _write_minimal_manifest(
            tmp_path / "space.json", cfg,
            title=_test_title("idempotency"),
            source_space_id="01000000000000cc",
        )
        cmd_deploy(_deploy_args(cfg, manifest_path))
        created_id = json.loads(manifest_path.read_text())["_meta"]["target_space_id"]
        cleanup_spaces.append(created_id)

        cmd_deploy(_deploy_args(cfg, manifest_path, target_space_id=created_id))

        resp = requests_lib.get(
            f"{cfg['host']}{GENIE_API}/{created_id}",
            headers=_get_auth_headers(cfg["host"]),
            timeout=30,
        )
        assert resp.status_code == 200

    def test_dry_run_does_not_create_space(self, cfg, tmp_path):
        manifest_path = _write_minimal_manifest(
            tmp_path / "space.json", cfg,
            title=_test_title("dry-run"),
            source_space_id="01000000000000dd",
        )
        cmd_deploy(_deploy_args(cfg, manifest_path, dry_run=True))

        assert "target_space_id" not in json.loads(manifest_path.read_text())["_meta"]


# ── Round-trip test ───────────────────────────────────────────────────────────

class TestRoundTripIntegration:
    def test_export_then_deploy(self, cfg, test_space, cleanup_spaces, tmp_path):
        export_args = Namespace(
            source_host=cfg["host"],
            space_id=test_space,
            output=str(tmp_path / "space.json"),
            force=False,
        )
        cmd_export(export_args)

        manifest = json.loads((tmp_path / "space.json").read_text())
        manifest["definition"]["warehouse_id"] = cfg["warehouse_id"]
        manifest["definition"]["title"] = _test_title("round-trip")
        (tmp_path / "space.json").write_text(json.dumps(manifest), encoding="utf-8")

        cmd_deploy(_deploy_args(cfg, tmp_path / "space.json"))

        created_id = json.loads((tmp_path / "space.json").read_text())["_meta"].get("target_space_id")
        assert created_id
        cleanup_spaces.append(created_id)

        resp = requests_lib.get(
            f"{cfg['host']}{GENIE_API}/{created_id}",
            headers=_get_auth_headers(cfg["host"]),
            timeout=30,
        )
        assert resp.status_code == 200
        assert resp.json()["title"] == _test_title("round-trip")
