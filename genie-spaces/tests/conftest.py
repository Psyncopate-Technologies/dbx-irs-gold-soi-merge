import json
import pytest
from argparse import Namespace

from helpers import HOST, SPACE_ID, TOKEN


def pytest_configure(config):
    config.addinivalue_line(
        "markers",
        "integration: mark test as an integration test requiring a real Databricks workspace",
    )


def pytest_collection_modifyitems(config, items):
    """Deselect integration tests unless the user explicitly passes -m integration."""
    if "integration" in (config.getoption("-m", default="") or ""):
        return
    skip = pytest.mark.skip(reason="use -m integration to run")
    for item in items:
        if item.get_closest_marker("integration"):
            item.add_marker(skip)


@pytest.fixture(autouse=True)
def mock_auth(request, monkeypatch):
    if not request.node.get_closest_marker("integration"):
        monkeypatch.setattr(
            "genie_space_manager._get_auth_headers",
            lambda host: {"Authorization": f"Bearer {TOKEN}", "Content-Type": "application/json"},
        )


@pytest.fixture(scope="function")
def write_manifest(tmp_path):
    def _write(meta_extra=None, def_extra=None, filename="space.json"):
        path = tmp_path / filename
        manifest = {
            "_meta": {
                "source_host": HOST,
                "source_space_id": SPACE_ID,
                **(meta_extra or {}),
            },
            "definition": {
                "warehouse_id": "warehouseid123456",
                **(def_extra or {}),
            },
        }
        path.write_text(json.dumps(manifest), encoding="utf-8")
        return path
    return _write


@pytest.fixture
def make_export_args(tmp_path):
    # Output path is fixed to tmp_path / "space.json" for this test's lifetime.
    # All calls to the returned factory share the same tmp_path instance.
    def _make(**overrides):
        defaults = dict(
            source_host=HOST,
            space_id=SPACE_ID,
            output=str(tmp_path / "space.json"),
            force=False,
        )
        return Namespace(**{**defaults, **overrides})
    return _make


@pytest.fixture
def make_deploy_args():
    def _make(manifest_path, **overrides):
        defaults = dict(
            target_host=HOST,
            manifest=str(manifest_path),
            target_warehouse_id=None,
            target_space_id=None,
            parent_path=None,
            dry_run=False,
            output_format="text",
        )
        return Namespace(**{**defaults, **overrides})
    return _make
