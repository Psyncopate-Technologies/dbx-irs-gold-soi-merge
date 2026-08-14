import json
import pytest
from pathlib import Path
from unittest.mock import Mock

import requests as requests_lib

from helpers import (
    HOST,
    SPACE_ID,
    SPACE_RESPONSE,
    SPACE_RESPONSE_WITH_SERIALIZED,
    SERIALIZED_CONTENT,
    TARGET_SPACE_ID,
    mock_empty_response,
    mock_response,
)
from genie_space_manager import (
    _DeployError,
    _api_json,
    _atomic_write_json,
    _create_space,
    _get_auth_headers,
    _get_space,
    _normalize_host,
    _raise_for_status,
    _read_json,
    _update_space,
    _validate_host,
    _validate_space_id,
    cmd_deploy,
    cmd_export,
)


# ── _validate_host ────────────────────────────────────────────────────────────

class TestValidateHost:
    def test_valid_https(self):
        _validate_host("https://adb-xxxx.azuredatabricks.net")

    @pytest.mark.parametrize("host,label,match", [
        ("http://adb.net",  "host",          "https://"),
        ("adb.net",         "host",          "https://"),
        ("",                "host",          "https://"),
        ("http://adb.net",  "--source-host", "--source-host"),
    ])
    def test_rejects_invalid(self, host, label, match):
        with pytest.raises(_DeployError, match=match):
            _validate_host(host, label=label)


# ── _normalize_host ───────────────────────────────────────────────────────────

class TestNormalizeHost:
    @pytest.mark.parametrize("raw,expected", [
        ("https://adb.net/some/path", "https://adb.net"),
        ("https://adb.net?foo=bar",   "https://adb.net"),
        ("https://adb.net/",          "https://adb.net"),
        ("https://adb.net",           "https://adb.net"),
    ])
    def test_normalizes(self, raw, expected):
        assert _normalize_host(raw) == expected


# ── _validate_space_id ────────────────────────────────────────────────────────

class TestValidateSpaceId:
    def test_valid_lowercase_id(self):
        _validate_space_id(SPACE_ID)

    def test_accepts_uppercase_by_normalising(self):
        _validate_space_id(SPACE_ID.upper())

    @pytest.mark.parametrize("sid", [
        "abc123",             # too short
        "zzzzzzzzzzzzzzzz",   # non-hex chars
        "bad-id!",            # special chars
    ])
    def test_rejects_invalid(self, sid):
        with pytest.raises(_DeployError, match="Invalid"):
            _validate_space_id(sid)

    def test_label_appears_in_error(self):
        with pytest.raises(_DeployError, match="--space-id"):
            _validate_space_id("bad", label="--space-id")


# ── _get_auth_headers ─────────────────────────────────────────────────────────

class TestGetAuthHeaders:
    def test_dies_when_sdk_raises(self, monkeypatch):
        monkeypatch.setattr(
            "genie_space_manager.Config",
            lambda **kw: (_ for _ in ()).throw(Exception("no credentials found")),
        )
        with pytest.raises(_DeployError, match="Authentication failed"):
            _get_auth_headers(HOST)

    def test_includes_content_type(self, monkeypatch):
        mock_config = Mock()
        mock_config.authenticate.return_value = {"Authorization": "Bearer tok"}
        monkeypatch.setattr("genie_space_manager.Config", lambda **kw: mock_config)
        h = _get_auth_headers(HOST)
        assert h["Content-Type"] == "application/json"
        assert h["Authorization"] == "Bearer tok"


# ── _atomic_write_json ────────────────────────────────────────────────────────

class TestAtomicWriteJson:
    def test_writes_correct_content(self, tmp_path):
        path = tmp_path / "out.json"
        _atomic_write_json(path, {"key": "value"})
        assert json.loads(path.read_text()) == {"key": "value"}

    def test_no_temp_files_left_on_success(self, tmp_path):
        _atomic_write_json(tmp_path / "out.json", {})
        assert list(tmp_path.glob(".tmp_*.json")) == []

    def test_overwrites_existing_file(self, tmp_path):
        path = tmp_path / "out.json"
        path.write_text('{"old": true}')
        _atomic_write_json(path, {"new": True})
        assert json.loads(path.read_text()) == {"new": True}

    def test_uses_utf8_encoding(self, tmp_path):
        path = tmp_path / "out.json"
        _atomic_write_json(path, {"key": "café"})
        assert json.loads(path.read_bytes().decode("utf-8"))["key"] == "café"


# ── _read_json ────────────────────────────────────────────────────────────────

class TestReadJson:
    def test_reads_valid_file(self, tmp_path):
        path = tmp_path / "data.json"
        path.write_text('{"a": 1}', encoding="utf-8")
        assert _read_json(path) == {"a": 1}

    def test_dies_on_invalid_json(self, tmp_path):
        path = tmp_path / "bad.json"
        path.write_text("not json", encoding="utf-8")
        with pytest.raises(_DeployError, match="Cannot read"):
            _read_json(path)

    def test_reads_utf8_content(self, tmp_path):
        path = tmp_path / "data.json"
        path.write_bytes('{"key": "café"}'.encode("utf-8"))
        assert _read_json(path)["key"] == "café"


# ── _raise_for_status ─────────────────────────────────────────────────────────

class TestRaiseForStatus:
    def test_passes_on_200(self):
        _raise_for_status(mock_response(200, {"space_id": SPACE_ID}))

    @pytest.mark.parametrize("status_code,json_data,match", [
        (401, {"message": "Unauthorized"},   "Unauthorized"),
        (500, {"error": "Internal error"},   "Internal error"),
        (404, {"message": "Not found"},      "Not found"),
    ])
    def test_dies_on_error_response(self, status_code, json_data, match):
        with pytest.raises(_DeployError, match=match):
            _raise_for_status(mock_response(status_code, json_data))

    def test_dies_on_non_json_error_body(self):
        resp = mock_empty_response(503)
        resp.text = "Service unavailable"
        with pytest.raises(_DeployError, match="503"):
            _raise_for_status(resp)

    def test_context_appears_in_error(self):
        with pytest.raises(_DeployError, match=r"\[my context\]"):
            _raise_for_status(mock_response(404, {"message": "Not found"}), context="my context")


# ── _api_json ─────────────────────────────────────────────────────────────────

class TestApiJson:
    def test_returns_parsed_body(self):
        assert _api_json(mock_response(200, {"key": "val"})) == {"key": "val"}

    def test_returns_empty_dict_on_empty_body(self):
        assert _api_json(mock_empty_response(204)) == {}


# ── _get_space ────────────────────────────────────────────────────────────────

class TestGetSpace:
    def test_returns_space_on_200(self, monkeypatch):
        monkeypatch.setattr("genie_space_manager.requests.get",
                            lambda *a, **kw: mock_response(200, SPACE_RESPONSE))
        assert _get_space(HOST, {}, SPACE_ID)["space_id"] == SPACE_ID

    def test_returns_empty_dict_on_404(self, monkeypatch):
        monkeypatch.setattr("genie_space_manager.requests.get",
                            lambda *a, **kw: mock_empty_response(404))
        assert _get_space(HOST, {}, SPACE_ID) == {}

    def test_dies_on_401(self, monkeypatch):
        monkeypatch.setattr("genie_space_manager.requests.get",
                            lambda *a, **kw: mock_response(401, {"message": "Unauthorized"}))
        with pytest.raises(_DeployError, match="Unauthorized"):
            _get_space(HOST, {}, SPACE_ID)

    @pytest.mark.parametrize("exc_class", [
        requests_lib.exceptions.ConnectionError,
        requests_lib.exceptions.Timeout,
    ])
    def test_dies_on_network_error(self, monkeypatch, exc_class):
        def raise_it(*a, **kw):
            raise exc_class("error")
        monkeypatch.setattr("genie_space_manager.requests.get", raise_it)
        with pytest.raises(_DeployError, match="Network error"):
            _get_space(HOST, {}, SPACE_ID)

    def test_dies_on_invalid_space_id(self):
        with pytest.raises(_DeployError, match="Invalid"):
            _get_space(HOST, {}, "not-a-valid-id")

    def test_include_serialized_param_sent_when_requested(self, monkeypatch):
        mock_get = Mock(return_value=mock_response(200, SPACE_RESPONSE))
        monkeypatch.setattr("genie_space_manager.requests.get", mock_get)
        _get_space(HOST, {}, SPACE_ID, include_serialized=True)
        assert mock_get.call_args.kwargs["params"]["include_serialized_space"] == "true"

    def test_include_serialized_param_omitted_by_default(self, monkeypatch):
        mock_get = Mock(return_value=mock_response(200, SPACE_RESPONSE))
        monkeypatch.setattr("genie_space_manager.requests.get", mock_get)
        _get_space(HOST, {}, SPACE_ID)
        assert mock_get.call_args.kwargs["params"] == {}


# ── _create_space ─────────────────────────────────────────────────────────────

class TestCreateSpace:
    def test_returns_created_space(self, monkeypatch):
        monkeypatch.setattr("genie_space_manager.requests.post",
                            lambda *a, **kw: mock_response(200, {"space_id": TARGET_SPACE_ID}))
        assert _create_space(HOST, {}, {"title": "New"})["space_id"] == TARGET_SPACE_ID

    def test_returns_empty_dict_on_empty_body(self, monkeypatch):
        monkeypatch.setattr("genie_space_manager.requests.post",
                            lambda *a, **kw: mock_empty_response(200))
        assert _create_space(HOST, {}, {}) == {}

    def test_dies_on_api_error(self, monkeypatch):
        monkeypatch.setattr("genie_space_manager.requests.post",
                            lambda *a, **kw: mock_response(400, {"message": "Bad request"}))
        with pytest.raises(_DeployError, match="Bad request"):
            _create_space(HOST, {}, {})

    def test_dies_on_network_error(self, monkeypatch):
        def raise_it(*a, **kw):
            raise requests_lib.exceptions.ConnectionError("refused")
        monkeypatch.setattr("genie_space_manager.requests.post", raise_it)
        with pytest.raises(_DeployError, match="Network error"):
            _create_space(HOST, {}, {})


# ── _update_space ─────────────────────────────────────────────────────────────

class TestUpdateSpace:
    def test_returns_updated_space(self, monkeypatch):
        monkeypatch.setattr("genie_space_manager.requests.patch",
                            lambda *a, **kw: mock_response(200, {"space_id": SPACE_ID}))
        assert _update_space(HOST, {}, SPACE_ID, {})["space_id"] == SPACE_ID

    def test_dies_on_409_conflict(self, monkeypatch):
        monkeypatch.setattr("genie_space_manager.requests.patch",
                            lambda *a, **kw: mock_response(409, {"message": "Conflict"}))
        with pytest.raises(_DeployError, match="Conflict"):
            _update_space(HOST, {}, SPACE_ID, {})

    def test_dies_on_network_error(self, monkeypatch):
        def raise_it(*a, **kw):
            raise requests_lib.exceptions.Timeout("timed out")
        monkeypatch.setattr("genie_space_manager.requests.patch", raise_it)
        with pytest.raises(_DeployError, match="Network error"):
            _update_space(HOST, {}, SPACE_ID, {})


# ── cmd_export ────────────────────────────────────────────────────────────────

class TestCmdExport:
    def test_creates_manifest_with_meta(self, tmp_path, make_export_args, monkeypatch):
        monkeypatch.setattr("genie_space_manager.requests.get",
                            lambda *a, **kw: mock_response(200, SPACE_RESPONSE))
        cmd_export(make_export_args())
        manifest = json.loads((tmp_path / "space.json").read_text())
        assert manifest["_meta"]["source_space_id"] == SPACE_ID
        assert manifest["_meta"]["source_host"] == HOST
        assert "exported_at" in manifest["_meta"]

    def test_strips_read_only_fields_from_definition(self, make_export_args, monkeypatch):
        response = {**SPACE_RESPONSE, "created_at": "2024-01-01", "created_by": "user@example.com"}
        monkeypatch.setattr("genie_space_manager.requests.get",
                            lambda *a, **kw: mock_response(200, response))
        args = make_export_args()
        cmd_export(args)
        definition = json.loads(Path(args.output).read_text(encoding="utf-8"))["definition"]
        assert "space_id" not in definition
        assert "created_at" not in definition
        assert "created_by" not in definition
        assert "title" not in definition
        assert "parent_path" not in definition

    def test_writes_serialized_file_and_stores_reference(self, tmp_path, make_export_args, monkeypatch):
        monkeypatch.setattr("genie_space_manager.requests.get",
                            lambda *a, **kw: mock_response(200, SPACE_RESPONSE_WITH_SERIALIZED))
        cmd_export(make_export_args())
        assert (tmp_path / "space.serialized.json").exists()
        assert json.loads((tmp_path / "space.serialized.json").read_text()) == SERIALIZED_CONTENT
        definition = json.loads((tmp_path / "space.json").read_text())["definition"]
        assert definition["serialized_space_file"] == "space.serialized.json"
        assert "serialized_space" not in definition

    def test_normalizes_host_in_meta(self, tmp_path, make_export_args, monkeypatch):
        monkeypatch.setattr("genie_space_manager.requests.get",
                            lambda *a, **kw: mock_response(200, SPACE_RESPONSE))
        cmd_export(make_export_args(source_host="https://adb-xxxx.azuredatabricks.net/extra/path"))
        manifest = json.loads((tmp_path / "space.json").read_text())
        assert manifest["_meta"]["source_host"] == "https://adb-xxxx.azuredatabricks.net"

    def test_dies_if_output_exists_without_force(self, tmp_path, make_export_args):
        (tmp_path / "space.json").write_text("{}")
        with pytest.raises(_DeployError, match="already exists"):
            cmd_export(make_export_args(force=False))

    def test_force_overwrites_existing_output(self, tmp_path, make_export_args, monkeypatch):
        (tmp_path / "space.json").write_text('{"old": true}')
        monkeypatch.setattr("genie_space_manager.requests.get",
                            lambda *a, **kw: mock_response(200, SPACE_RESPONSE))
        cmd_export(make_export_args(force=True))
        assert "_meta" in json.loads((tmp_path / "space.json").read_text())

    def test_dies_if_space_not_found(self, make_export_args, monkeypatch):
        monkeypatch.setattr("genie_space_manager.requests.get",
                            lambda *a, **kw: mock_response(404))
        with pytest.raises(_DeployError, match="not found"):
            cmd_export(make_export_args())

    def test_dies_on_http_scheme(self, make_export_args):
        with pytest.raises(_DeployError, match="https://"):
            cmd_export(make_export_args(source_host="http://insecure.net"))

    def test_dies_when_auth_fails(self, make_export_args, monkeypatch):
        monkeypatch.setattr(
            "genie_space_manager._get_auth_headers",
            lambda host: (_ for _ in ()).throw(_DeployError("Authentication failed")),
        )
        with pytest.raises(_DeployError, match="Authentication failed"):
            cmd_export(make_export_args())

    def test_dies_if_api_response_missing_space_id(self, make_export_args, monkeypatch):
        response = {k: v for k, v in SPACE_RESPONSE.items() if k != "space_id"}
        monkeypatch.setattr("genie_space_manager.requests.get",
                            lambda *a, **kw: mock_response(200, response))
        with pytest.raises(_DeployError, match="space_id"):
            cmd_export(make_export_args())


# ── cmd_deploy ────────────────────────────────────────────────────────────────

class TestCmdDeploy:
    def test_creates_new_space_and_writes_back_id(self, write_manifest, make_deploy_args, monkeypatch):
        manifest_path = write_manifest()
        monkeypatch.setattr("genie_space_manager.requests.get",
                            lambda *a, **kw: mock_response(404))
        monkeypatch.setattr("genie_space_manager.requests.post",
                            lambda *a, **kw: mock_response(200, {"space_id": TARGET_SPACE_ID, "title": "T"}))
        cmd_deploy(make_deploy_args(manifest_path))
        assert json.loads(manifest_path.read_text())["_meta"]["target_space_id"] == TARGET_SPACE_ID

    def test_no_writeback_when_target_space_id_passed(self, write_manifest, make_deploy_args, monkeypatch):
        manifest_path = write_manifest()
        original = manifest_path.read_text()
        monkeypatch.setattr("genie_space_manager.requests.get",
                            lambda *a, **kw: mock_response(404))
        monkeypatch.setattr("genie_space_manager.requests.post",
                            lambda *a, **kw: mock_response(200, {"space_id": TARGET_SPACE_ID, "title": "T"}))
        cmd_deploy(make_deploy_args(manifest_path, target_space_id=TARGET_SPACE_ID))
        assert manifest_path.read_text() == original

    def test_updates_existing_space(self, write_manifest, make_deploy_args, monkeypatch):
        manifest_path = write_manifest()
        monkeypatch.setattr("genie_space_manager.requests.get",
                            lambda *a, **kw: mock_response(200, {"space_id": TARGET_SPACE_ID}))
        mock_patch = Mock(return_value=mock_response(200, {"space_id": TARGET_SPACE_ID, "title": "T"}))
        monkeypatch.setattr("genie_space_manager.requests.patch", mock_patch)
        cmd_deploy(make_deploy_args(manifest_path, target_space_id=TARGET_SPACE_ID))
        mock_patch.assert_called_once()

    def test_update_excludes_parent_path(self, write_manifest, make_deploy_args, monkeypatch):
        manifest_path = write_manifest(def_extra={"parent_path": "/Users/test"})
        monkeypatch.setattr("genie_space_manager.requests.get",
                            lambda *a, **kw: mock_response(200, {"space_id": TARGET_SPACE_ID}))
        mock_patch = Mock(return_value=mock_response(200, {"space_id": TARGET_SPACE_ID, "title": "T"}))
        monkeypatch.setattr("genie_space_manager.requests.patch", mock_patch)
        cmd_deploy(make_deploy_args(manifest_path, target_space_id=TARGET_SPACE_ID))
        payload = mock_patch.call_args.kwargs["json"]
        assert "parent_path" not in payload

    def test_recreates_if_previously_recorded_space_deleted(self, write_manifest, make_deploy_args, monkeypatch):
        manifest_path = write_manifest(meta_extra={"target_space_id": TARGET_SPACE_ID})
        new_id = "01newspace123456ab"
        monkeypatch.setattr("genie_space_manager.requests.get",
                            lambda *a, **kw: mock_response(404))
        monkeypatch.setattr("genie_space_manager.requests.post",
                            lambda *a, **kw: mock_response(200, {"space_id": new_id, "title": "T"}))
        cmd_deploy(make_deploy_args(manifest_path))
        assert json.loads(manifest_path.read_text())["_meta"]["target_space_id"] == new_id

    def test_target_warehouse_id_overrides_manifest(self, write_manifest, make_deploy_args, monkeypatch):
        manifest_path = write_manifest()
        monkeypatch.setattr("genie_space_manager.requests.get",
                            lambda *a, **kw: mock_response(404))
        mock_post = Mock(return_value=mock_response(200, {"space_id": TARGET_SPACE_ID, "title": "T"}))
        monkeypatch.setattr("genie_space_manager.requests.post", mock_post)
        cmd_deploy(make_deploy_args(manifest_path, target_space_id=TARGET_SPACE_ID,
                                    target_warehouse_id="newwarehouse123456"))
        assert mock_post.call_args.kwargs["json"]["warehouse_id"] == "newwarehouse123456"

    def test_loads_and_inlines_serialized_space_file(self, tmp_path, write_manifest, make_deploy_args, monkeypatch):
        (tmp_path / "space.serialized.json").write_text(
            json.dumps(SERIALIZED_CONTENT), encoding="utf-8"
        )
        manifest_path = write_manifest(def_extra={"serialized_space_file": "space.serialized.json"})
        monkeypatch.setattr("genie_space_manager.requests.get",
                            lambda *a, **kw: mock_response(404))
        mock_post = Mock(return_value=mock_response(200, {"space_id": TARGET_SPACE_ID, "title": "T"}))
        monkeypatch.setattr("genie_space_manager.requests.post", mock_post)
        cmd_deploy(make_deploy_args(manifest_path, target_space_id=TARGET_SPACE_ID))
        payload = mock_post.call_args.kwargs["json"]
        assert "serialized_space" in payload
        assert json.loads(payload["serialized_space"]) == SERIALIZED_CONTENT

    def test_dry_run_makes_no_write_calls(self, write_manifest, make_deploy_args, monkeypatch):
        manifest_path = write_manifest()
        monkeypatch.setattr("genie_space_manager.requests.get",
                            lambda *a, **kw: mock_response(404))
        mock_post = Mock()
        monkeypatch.setattr("genie_space_manager.requests.post", mock_post)
        cmd_deploy(make_deploy_args(manifest_path, dry_run=True))
        mock_post.assert_not_called()

    def test_dry_run_does_not_modify_manifest(self, write_manifest, make_deploy_args, monkeypatch):
        manifest_path = write_manifest()
        original = manifest_path.read_text()
        monkeypatch.setattr("genie_space_manager.requests.get",
                            lambda *a, **kw: mock_response(404))
        cmd_deploy(make_deploy_args(manifest_path, dry_run=True))
        assert manifest_path.read_text() == original

    def test_json_output_format(self, write_manifest, make_deploy_args, monkeypatch, capsys):
        manifest_path = write_manifest()
        monkeypatch.setattr("genie_space_manager.requests.get",
                            lambda *a, **kw: mock_response(404))
        monkeypatch.setattr("genie_space_manager.requests.post",
                            lambda *a, **kw: mock_response(200, {"space_id": TARGET_SPACE_ID, "title": "T"}))
        cmd_deploy(make_deploy_args(manifest_path, target_space_id=TARGET_SPACE_ID, output_format="json"))
        output = json.loads(capsys.readouterr().out)
        assert output["action"] == "create"
        assert output["space_id"] == TARGET_SPACE_ID
        assert output["target_host"] == HOST

    def test_dry_run_json_output(self, write_manifest, make_deploy_args, monkeypatch, capsys):
        manifest_path = write_manifest()
        monkeypatch.setattr("genie_space_manager.requests.get",
                            lambda *a, **kw: mock_empty_response(404))
        cmd_deploy(make_deploy_args(manifest_path, dry_run=True, output_format="json"))
        output = json.loads(capsys.readouterr().out)
        assert output["action"] == "dry_run:create"
        assert output["title"] is None  # title stripped at export; None for create dry-run

    def test_dies_if_manifest_not_found(self, tmp_path, make_deploy_args):
        with pytest.raises(_DeployError, match="Manifest not found"):
            cmd_deploy(make_deploy_args(tmp_path / "nonexistent.json"))

    def test_dies_if_manifest_invalid_json(self, tmp_path, make_deploy_args):
        path = tmp_path / "bad.json"
        path.write_text("not json")
        with pytest.raises(_DeployError, match="Cannot read"):
            cmd_deploy(make_deploy_args(path))

    def test_dies_if_source_space_id_missing(self, tmp_path, make_deploy_args):
        path = tmp_path / "space.json"
        path.write_text(json.dumps({
            "_meta": {"source_host": HOST},
            "definition": {"warehouse_id": "abc"},
        }))
        with pytest.raises(_DeployError, match="source_space_id"):
            cmd_deploy(make_deploy_args(path))

    def test_dies_if_definition_key_missing(self, tmp_path, make_deploy_args):
        path = tmp_path / "space.json"
        path.write_text(json.dumps({"_meta": {"source_space_id": SPACE_ID}}))
        with pytest.raises(_DeployError, match="definition"):
            cmd_deploy(make_deploy_args(path))

    def test_dies_if_no_warehouse_id(self, tmp_path, make_deploy_args):
        path = tmp_path / "space.json"
        path.write_text(json.dumps({
            "_meta": {"source_host": HOST, "source_space_id": SPACE_ID},
            "definition": {"title": "Test"},
        }))
        with pytest.raises(_DeployError, match="warehouse_id"):
            cmd_deploy(make_deploy_args(path))

    def test_dies_if_serialized_file_missing(self, write_manifest, make_deploy_args):
        manifest_path = write_manifest(def_extra={"serialized_space_file": "missing.json"})
        with pytest.raises(_DeployError, match="serialized_space file not found"):
            cmd_deploy(make_deploy_args(manifest_path))

    def test_dies_if_create_returns_no_space_id(self, write_manifest, make_deploy_args, monkeypatch):
        manifest_path = write_manifest()
        monkeypatch.setattr("genie_space_manager.requests.get",
                            lambda *a, **kw: mock_response(404))
        monkeypatch.setattr("genie_space_manager.requests.post",
                            lambda *a, **kw: mock_response(200, {}))
        with pytest.raises(_DeployError, match="no space_id"):
            cmd_deploy(make_deploy_args(manifest_path, target_space_id=TARGET_SPACE_ID))

    def test_dies_on_invalid_target_host(self, write_manifest, make_deploy_args):
        manifest_path = write_manifest()
        with pytest.raises(_DeployError, match="https://"):
            cmd_deploy(make_deploy_args(manifest_path, target_host="http://insecure.net"))

    def test_dies_when_auth_fails(self, write_manifest, make_deploy_args, monkeypatch):
        manifest_path = write_manifest()
        monkeypatch.setattr(
            "genie_space_manager._get_auth_headers",
            lambda host: (_ for _ in ()).throw(_DeployError("Authentication failed")),
        )
        with pytest.raises(_DeployError, match="Authentication failed"):
            cmd_deploy(make_deploy_args(manifest_path))
