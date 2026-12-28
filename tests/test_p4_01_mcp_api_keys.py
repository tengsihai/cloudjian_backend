"""P4-01 API Key 管理与 MCP 端点回归测试。"""

from __future__ import annotations

import contextlib
import importlib.util
import io
import json
import sys
import types
import unittest
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]

if "botocore.exceptions" not in sys.modules:
    boto3_mod = types.ModuleType("boto3")
    boto3_mod.client = lambda *a, **k: None
    boto3_mod.resource = lambda *a, **k: None
    sys.modules["boto3"] = boto3_mod

    class _Key:
        def __init__(self, *a, **k):
            pass

        def eq(self, *a, **k):
            return self

        def begins_with(self, *a, **k):
            return self

    ddb_cond = types.ModuleType("boto3.dynamodb.conditions")
    ddb_cond.Key = _Key
    sys.modules["boto3.dynamodb"] = types.ModuleType("boto3.dynamodb")
    sys.modules["boto3.dynamodb.conditions"] = ddb_cond

    botocore = types.ModuleType("botocore")
    bc_config = types.ModuleType("botocore.config")

    class _Config:
        def __init__(self, *a, **k):
            pass

    bc_config.Config = _Config
    bc_exc = types.ModuleType("botocore.exceptions")

    class ClientError(Exception):
        def __init__(self, response=None, op=""):
            self.response = response or {}
            super().__init__(op)

    bc_exc.ClientError = ClientError
    sys.modules["botocore"] = botocore
    sys.modules["botocore.config"] = bc_config
    sys.modules["botocore.exceptions"] = bc_exc

sys.path.insert(0, str(ROOT / "layers" / "cloudjian-common" / "python"))
from cloudjian_common import common, const, ddb, ddb_domains as ddbx  # noqa: E402


def _load_route(name: str, relative: str):
    path = ROOT / "src" / relative / "lambda_funtion.py"
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def _load_mcp_route():
    tools_path = ROOT / "src" / "cloudjian-post-mcp" / "mcp_tools.py"
    spec = importlib.util.spec_from_file_location("mcp_tools", tools_path)
    tools_mod = importlib.util.module_from_spec(spec)
    sys.modules["mcp_tools"] = tools_mod
    spec.loader.exec_module(tools_mod)
    return _load_route("cj_p4_mcp", "cloudjian-post-mcp")


LIST_MOD = _load_route("cj_p4_api_keys_list", "cloudjian-get-profile_api_keys")
CREATE_MOD = _load_route("cj_p4_api_keys_create", "cloudjian-post-profile_api_keys")
UPDATE_MOD = _load_route("cj_p4_api_keys_update", "cloudjian-patch-profile_api_keys")
DELETE_MOD = _load_route("cj_p4_api_keys_delete", "cloudjian-delete-profile_api_keys")
MCP_MOD = _load_mcp_route()

OWNER_UUID = "01JCG4A9P3R5S7W9W1Y3Z5B7C1"
KEY_ID = "a1b2c3d4e5f60718"
SECRET = "secret-token-value"


def invoke(mod, event):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        response = mod.handler(event, None)
    lines = [json.loads(line) for line in buf.getvalue().splitlines() if line.strip()]
    return response, lines[-1] if lines else {}


def body_of(response):
    return json.loads(response["body"]) if response.get("body") else None


def api_key_record(**overrides: Any) -> dict[str, Any]:
    record = {
        "key_id": KEY_ID,
        "owner_uuid": OWNER_UUID,
        "name": "Claude Code",
        "prefix": "cjmcp_a1b2c3d4",
        "secret_hash": common.sha256_text(SECRET),
        "scopes": ["read", "write"],
        "created_at": 1000,
        "expires_at": None,
        "last_used_at": None,
        "updated_at": 1000,
    }
    record.update(overrides)
    return record


class PatchCase(unittest.TestCase):
    def setUp(self):
        super().setUp()
        self._patches: list[tuple[Any, str, Any]] = []

    def patch(self, obj, name: str, value: Any):
        self._patches.append((obj, name, getattr(obj, name)))
        setattr(obj, name, value)
        return value

    def tearDown(self):
        for obj, name, original in reversed(self._patches):
            setattr(obj, name, original)
        super().tearDown()


class ApiKeyGuardTest(PatchCase):
    def setUp(self):
        super().setUp()
        self.record = api_key_record()
        self.registry = {"user_uuid": OWNER_UUID, "status": "active"}
        self.allowed = True
        self.touched: list[str] = []
        self.patch(ddbx, "get_api_key", lambda key_id, consistent=True: self.record if key_id == KEY_ID else None)
        self.patch(common, "registry_row", lambda uuid: self.registry)
        self.patch(common, "consume_rate_limit", lambda bucket, limit, window, now=None: (self.allowed, 1))
        self.patch(ddbx, "touch_api_key_last_used", lambda key_id, now: self.touched.append(key_id) or True)
        self.patch(common, "now_ms", lambda: 10_000_000)

    def event(self, auth: str | None):
        headers = {}
        if auth is not None:
            headers["Authorization"] = auth
        return {"headers": headers}

    def test_missing_or_malformed_key_is_invalid(self):
        for auth in (None, "", "Basic abc", "Bearer nope", f"Bearer cjmcp_bad_{SECRET}"):
            with self.assertRaises(common.ApiError) as ctx:
                common.api_key_guard(self.event(auth))
            self.assertEqual(ctx.exception.code, "API_KEY_INVALID")
            self.assertEqual(ctx.exception.status, 401)

    def test_hash_mismatch_is_invalid(self):
        with self.assertRaises(common.ApiError) as ctx:
            common.api_key_guard(self.event(f"Bearer cjmcp_{KEY_ID}_wrong"))
        self.assertEqual(ctx.exception.code, "API_KEY_INVALID")

    def test_expired_key(self):
        self.record = api_key_record(expires_at=9_999_999)
        with self.assertRaises(common.ApiError) as ctx:
            common.api_key_guard(self.event(f"Bearer cjmcp_{KEY_ID}_{SECRET}"))
        self.assertEqual(ctx.exception.code, "API_KEY_EXPIRED")

    def test_disabled_account_and_auth_pending(self):
        self.registry = {"user_uuid": OWNER_UUID, "status": "disabled"}
        with self.assertRaises(common.ApiError) as ctx:
            common.api_key_guard(self.event(f"Bearer cjmcp_{KEY_ID}_{SECRET}"))
        self.assertEqual(ctx.exception.code, "ACCOUNT_DISABLED")
        self.assertEqual(ctx.exception.status, 403)

        self.registry = {"user_uuid": OWNER_UUID, "status": "active", "auth_pending": "password_change"}
        with self.assertRaises(common.ApiError) as ctx:
            common.api_key_guard(self.event(f"Bearer cjmcp_{KEY_ID}_{SECRET}"))
        self.assertEqual(ctx.exception.code, "API_KEY_INVALID")

    def test_rate_limited_has_retry_after(self):
        self.allowed = False
        with self.assertRaises(common.ApiError) as ctx:
            common.api_key_guard(self.event(f"Bearer cjmcp_{KEY_ID}_{SECRET}"))
        self.assertEqual(ctx.exception.code, "API_KEY_RATE_LIMITED")
        self.assertEqual(ctx.exception.status, 429)
        self.assertIn("Retry-After", ctx.exception.headers)

    def test_success_returns_scopes_and_touches_last_used(self):
        event = self.event(f"Bearer cjmcp_{KEY_ID}_{SECRET}")
        caller = common.api_key_guard(event)
        self.assertEqual(caller["user_uuid"], OWNER_UUID)
        self.assertEqual(caller["scopes"], ["read", "write"])
        self.assertEqual(self.touched, [KEY_ID])
        self.assertEqual(event["_cloudjian"]["caller"]["key_id"], KEY_ID)


class ApiKeyRoutesTest(PatchCase):
    def setUp(self):
        super().setUp()
        self.patch(common, "auth_guard", lambda event, **kw: {"user_uuid": OWNER_UUID})
        self.patch(common, "now_ms", lambda: 1_000_000)

    def test_list_returns_view_without_secret(self):
        record = api_key_record(last_used_at=900)
        self.patch(ddbx, "list_api_keys", lambda owner: [record])
        response, _ = invoke(LIST_MOD, {"headers": {}})
        self.assertEqual(response["statusCode"], 200)
        items = body_of(response)["body"]["items"]
        self.assertEqual(items[0]["key_id"], KEY_ID)
        self.assertNotIn("secret_hash", items[0])

    def test_create_validation_and_success(self):
        self.patch(ddbx, "create_api_key", lambda record: "ok")
        bad = {"body": json.dumps({"name": "x", "scopes": ["write"], "expires_in": "30d"})}
        response, _ = invoke(CREATE_MOD, bad)
        self.assertEqual(response["statusCode"], 400)
        self.assertEqual(body_of(response)["error_message"], "API Key 设置不合法")

        good = {
            "body": json.dumps(
                {"name": " Claude ", "scopes": ["read", "write"], "expires_in": "30d"}
            )
        }
        response, _ = invoke(CREATE_MOD, good)
        self.assertEqual(response["statusCode"], 201)
        body = body_of(response)["body"]
        self.assertEqual(body["name"], "Claude")
        self.assertTrue(body["key"].startswith(f"cjmcp_{body['key_id']}_"))
        self.assertEqual(body["prefix"], f"cjmcp_{body['key_id'][:8]}")
        self.assertEqual(body["expires_at"], 1_000_000 + 30 * const.MS_PER_DAY)

    def test_create_limit(self):
        self.patch(ddbx, "create_api_key", lambda record: "limit")
        event = {"body": json.dumps({"name": "x", "scopes": ["read"], "expires_in": "never"})}
        response, _ = invoke(CREATE_MOD, event)
        self.assertEqual(response["statusCode"], 409)
        self.assertEqual(body_of(response)["error_message"], "API Key 数量已达上限")

    def test_patch_renew_rule_and_not_found(self):
        record = api_key_record(expires_at=1_000_000 + 10 * const.MS_PER_DAY)
        self.patch(
            ddbx,
            "get_api_key",
            lambda key_id, consistent=True: record if key_id == KEY_ID else None,
        )
        captured: dict[str, Any] = {}

        def fake_update(owner, key_id, sets):
            captured.update(sets)
            updated = dict(record)
            updated.update(sets)
            return updated

        self.patch(ddbx, "update_api_key", fake_update)
        event = {
            "pathParameters": {"key_id": KEY_ID},
            "body": json.dumps({"expires_in": "30d"}),
        }
        response, _ = invoke(UPDATE_MOD, event)
        self.assertEqual(response["statusCode"], 200)
        self.assertEqual(captured["expires_at"], record["expires_at"] + 30 * const.MS_PER_DAY)

        event["body"] = json.dumps({"expires_in": "never"})
        response, _ = invoke(UPDATE_MOD, event)
        self.assertEqual(response["statusCode"], 200)
        self.assertIsNone(captured["expires_at"])

        event["pathParameters"] = {"key_id": "ffffffffffffffff"}
        response, _ = invoke(UPDATE_MOD, event)
        self.assertEqual(response["statusCode"], 404)
        self.assertEqual(body_of(response)["error_message"], "API Key 不存在")

    def test_delete_missing_and_success(self):
        self.patch(ddbx, "get_api_key", lambda key_id, consistent=True: None)
        event = {"pathParameters": {"key_id": KEY_ID}}
        response, _ = invoke(DELETE_MOD, event)
        self.assertEqual(response["statusCode"], 404)

        record = api_key_record()
        self.patch(ddbx, "get_api_key", lambda key_id, consistent=True: record)
        self.patch(ddbx, "delete_api_key", lambda owner, key_id, created_at: True)
        response, _ = invoke(DELETE_MOD, event)
        self.assertEqual(response["statusCode"], 200)
        self.assertEqual(body_of(response)["body"], {"key_id": KEY_ID, "revoked": True})


class McpEndpointTest(PatchCase):
    def setUp(self):
        super().setUp()
        self.caller = {"user_uuid": OWNER_UUID, "key_id": KEY_ID, "scopes": ["read", "write"]}
        self.patch(common, "api_key_guard", lambda event: self.caller)

    def post(self, payload: Any):
        body = payload if isinstance(payload, str) else json.dumps(payload)
        return invoke(MCP_MOD, {"headers": {"content-type": "application/json"}, "body": body})

    def test_initialize_raw_response_and_version_negotiation(self):
        response, log = self.post(
            {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2024-11-05"}}
        )
        self.assertEqual(response["statusCode"], 200)
        data = body_of(response)
        self.assertNotIn("statuscode", data)
        self.assertEqual(data["result"]["protocolVersion"], "2024-11-05")
        self.assertEqual(data["result"]["serverInfo"], {"name": "cloudjian", "version": "1.0.0"})
        self.assertEqual(log["mcp_method"], "initialize")

        response, _ = self.post(
            {"jsonrpc": "2.0", "id": "x", "method": "initialize", "params": {"protocolVersion": "1999-01-01"}}
        )
        self.assertEqual(body_of(response)["result"]["protocolVersion"], const.MCP_PROTOCOL_LATEST)

    def test_notification_returns_202_empty_body(self):
        response, _ = self.post({"jsonrpc": "2.0", "method": "notifications/initialized"})
        self.assertEqual(response["statusCode"], 202)
        self.assertEqual(response["body"], "")

    def test_parse_and_protocol_errors(self):
        response, _ = self.post("{not-json")
        self.assertEqual(response["statusCode"], 200)
        self.assertEqual(body_of(response)["error"]["code"], -32700)

        response, _ = self.post({"jsonrpc": "2.0", "id": 1, "method": "nope"})
        self.assertEqual(response["statusCode"], 200)
        self.assertEqual(body_of(response)["error"]["code"], -32601)

    def test_tools_list_filters_write_tools_for_read_only_key(self):
        self.caller["scopes"] = ["read"]
        response, _ = self.post({"jsonrpc": "2.0", "id": 1, "method": "tools/list"})
        names = [tool["name"] for tool in body_of(response)["result"]["tools"]]
        self.assertEqual(names, ["list_notebooks", "list_notes", "search_notes", "get_note"])

        self.caller["scopes"] = ["read", "write"]
        response, _ = self.post({"jsonrpc": "2.0", "id": 1, "method": "tools/list"})
        names = [tool["name"] for tool in body_of(response)["result"]["tools"]]
        self.assertIn("create_note", names)
        self.assertIn("update_note", names)

    def test_unknown_tool_is_invalid_params(self):
        response, _ = self.post(
            {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "nope", "arguments": {}}}
        )
        self.assertEqual(body_of(response)["error"]["code"], -32602)

    def test_write_tool_with_read_only_key_is_forbidden(self):
        self.caller["scopes"] = ["read"]
        response, _ = self.post(
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {"name": "create_note", "arguments": {"category_path": "", "content": "x"}},
            }
        )
        result = body_of(response)["result"]
        self.assertTrue(result["isError"])
        payload = json.loads(result["content"][0]["text"])
        self.assertEqual(payload["error"], "API_KEY_FORBIDDEN")

    def test_get_note_success(self):
        self.patch(ddb, "get_note_item", lambda note_id, **kw: {"owner_uuid": OWNER_UUID})
        pointer = {"note_id": "01JCG4A9P3R5S7W9W1Y3Z5B7C1", "category_path": "工作", "slug": "周报"}
        frontmatter = {
            "note_id": pointer["note_id"],
            "title": "周报",
            "category": "工作",
            "slug": "周报",
            "tags": ["周报"],
            "lang": "zh-CN",
            "version": 3,
            "created_at": 1000,
            "updated_at": 2000,
        }
        self.patch(
            common,
            "get_note",
            lambda owner, note_id, **kw: (pointer, frontmatter, "# 周报", "raw", "etag"),
        )
        response, _ = self.post(
            {
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {"name": "get_note", "arguments": {"note_id": pointer["note_id"]}},
            }
        )
        result = body_of(response)["result"]
        self.assertFalse(result["isError"])
        payload = json.loads(result["content"][0]["text"])
        self.assertEqual(payload["version"], 3)
        self.assertEqual(payload["content"], "# 周报")

    def test_update_note_version_conflict_returns_current_content(self):
        note_id = "01JCG4A9P3R5S7W9W1Y3Z5B7C1"
        self.patch(ddb, "get_note_item", lambda nid, **kw: {"owner_uuid": OWNER_UUID})
        self.patch(common, "note_job_conflict", lambda owner, nid: None)

        @contextlib.contextmanager
        def lock(owner, nid, conflict_error=None):
            yield "token"

        self.patch(common, "note_write_lock", lock)
        self.patch(common, "active_index_generation", lambda owner: "0")
        self.patch(common, "public_index_write_generation", lambda: "0")
        self.patch(common, "get_note_map", lambda owner, nid, generation=None: {"note_id": nid, "state": "active"})
        frontmatter = {"title": "周报", "version": 3, "updated_at": 2000}
        self.patch(
            common,
            "get_note",
            lambda owner, nid, **kw: ({"note_id": nid, "state": "active"}, frontmatter, "最新正文", "raw", "etag"),
        )
        response, _ = self.post(
            {
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": {
                    "name": "update_note",
                    "arguments": {"note_id": note_id, "content": "新正文", "expected_version": 2},
                },
            }
        )
        result = body_of(response)["result"]
        self.assertTrue(result["isError"])
        payload = json.loads(result["content"][0]["text"])
        self.assertEqual(payload["error"], "VERSION_CONFLICT")
        self.assertEqual(payload["current_version"], 3)
        self.assertEqual(payload["content"], "最新正文")

    def test_auth_error_keeps_envelope(self):
        def fail(event):
            raise common.ApiError(401, "API_KEY_INVALID")

        self.patch(common, "api_key_guard", fail)
        response, _ = self.post({"jsonrpc": "2.0", "id": 1, "method": "ping"})
        self.assertEqual(response["statusCode"], 401)
        self.assertEqual(body_of(response)["error_message"], "API Key 无效")


if __name__ == "__main__":
    unittest.main()
