"""Shared test data and mock factories for unit tests."""

import json
from unittest.mock import MagicMock

HOST = "https://adb-xxxx.azuredatabricks.net"
SPACE_ID = "01abc123def456ab"
TARGET_SPACE_ID = "01def456abc123ef"
TOKEN = "dapitest1234567890"

SPACE_RESPONSE = {
    "space_id": SPACE_ID,
    "title": "Test Space",
    "description": "A test space",
    "warehouse_id": "warehouseid123456",
    "parent_path": "/Users/test@example.com",
}
SERIALIZED_CONTENT = {"instructions": {}, "sample_questions": []}
SPACE_RESPONSE_WITH_SERIALIZED = {
    **SPACE_RESPONSE,
    "serialized_space": json.dumps(SERIALIZED_CONTENT),
}


def mock_response(status_code=200, json_data=None):
    """Simulates a response with a JSON body. Use mock_empty_response for
    responses that truly have no body (e.g. 404 with no payload)."""
    resp = MagicMock()
    resp.status_code = status_code
    resp.ok = status_code < 400
    resp.text = json.dumps(json_data) if json_data else ""
    resp.json.return_value = json_data or {}
    return resp


def mock_empty_response(status_code=204):
    """Simulates a response with no body (e.g. 204 No Content, or a bare 404)."""
    resp = MagicMock()
    resp.status_code = status_code
    resp.ok = status_code < 400
    resp.text = ""
    resp.json.side_effect = json.JSONDecodeError("no JSON", "", 0)
    return resp
