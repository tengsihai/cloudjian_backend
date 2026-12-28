"""P1-04 公开链接与账号删除失败路径测试。

覆盖：
- 公开链接创建/续期 pending → 正文与表项提交 → active，只有 active 可匿名读取；
- 创建/续期正文或表项失败回滚；回滚不完整/激活失败保持 pending 并返回
  PUBLIC_LINK_RECONCILE_PENDING；
- 撤销先 revoked（失败关闭），后续冲突/异常返回 202 reconcile_pending 而非普通 412；
- 账号删除路由不再同步撤销共享，invoke 失败时共享保持原状；
- 删除用户 worker 首阶段 revoke_shares 幂等、可重试，耗尽时 partial 且不进入清理。

运行：python -m unittest discover -s tests -v
"""

from __future__ import annotations

import contextlib
import copy
import importlib.util
import io
import json
import sys
import types
import unittest
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]

# ---- stub boto3 / botocore so layer imports cleanly when run standalone ----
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
from cloudjian_common import common, const, ddb, ddb_domains  # noqa: E402


def _load_route(name: str, relative: str):
    path = ROOT / "src" / relative / "lambda_funtion.py"
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


PUBLIC_LINK_MOD = _load_route("cj_p1_04_public_link", "cloudjian-post-notes_public_link")
PUBLIC_NOTE_MOD = _load_route("cj_p1_04_public_note", "cloudjian-get-public_note_get")
DELETE_USER_MOD = _load_route("cj_p1_04_delete_user", "cloudjian-delete-admin_users_delete")
JOBS_MOD = _load_route("cj_p1_04_jobs_run", "cloudjian-jobs_run")

OWNER_UUID = "01JCG4A9P3R5S7W9W1Y3Z5B7C1"
ADMIN_UUID = "01JCG4A9P3R5S7W9W1Y3Z5B7C2"
TARGET_UUID = "01JCG4A9P3R5S7W9W1Y3Z5B7C3"
NOTE_ID = "01JCG4A9P3R5S7W9W1Y3Z5B7C4"
JOB_ID = "01JCH6C1R5T7W9W1Y3A5B7C9D7"
NOTE_KEY = "users/test/notes/hello.md"
TOKEN = "TOKENEXISTING0000000000000"


def new_token_value(index: int = 1) -> str:
    return f"TOKNEW{index:020d}"


def invoke_module(mod, event):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        response = mod.handler(event, None)
    lines = [json.loads(line) for line in buf.getvalue().splitlines() if line.strip()]
    access = next((line for line in reversed(lines) if line.get("route_key")), {})
    return response, access, lines


def response_body(response) -> dict:
    return json.loads(response["body"])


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


class Clock:
    def __init__(self, start: int = 1795741200000):
        self.value = start

    def now(self) -> int:
        self.value += 100
        return self.value


class FakeJSONStore:
    def __init__(self, seq: list[Any] | None = None):
        self.data: dict[str, tuple[str, Any]] = {}
        self.tags: dict[str, Any] = {}
        self.put_calls: list[dict[str, Any]] = []
        self.delete_calls: list[str] = []
        self.counter = 0
        self.seq = seq
        self.fail_put = None

    def seed(self, key: str, value: Any, etag: str | None = None) -> str:
        self.counter += 1
        etag = etag or f'"json-{self.counter}"'
        self.data[key] = (etag, copy.deepcopy(value))
        return etag

    def get_json(self, key: str, missing_ok: bool = False):
        entry = self.data.get(key)
        if entry is None:
            if missing_ok:
                return None, None
            raise common.S3NotFound(key)
        return copy.deepcopy(entry[1]), entry[0]

    def put_json(self, key: str, value: Any, if_match=None, if_none_match=False, tags=None, **_kwargs):
        self.counter += 1
        call_index = len(self.put_calls) + 1
        self.put_calls.append(
            {
                "key": key,
                "value": copy.deepcopy(value),
                "if_match": if_match,
                "if_none_match": if_none_match,
                "tags": copy.deepcopy(tags),
            }
        )
        status = value.get("status") if isinstance(value, dict) else None
        if self.seq is not None:
            self.seq.append(("put_json", key, status))
        if self.fail_put is not None:
            exc = self.fail_put(key, value, call_index)
            if exc is not None:
                raise exc
        entry = self.data.get(key)
        if if_none_match and entry is not None:
            raise common.S3Conflict(key)
        if if_match is not None and (entry is None or entry[0] != if_match):
            raise common.S3Conflict(key)
        etag = f'"json-{self.counter}"'
        self.data[key] = (etag, copy.deepcopy(value))
        self.tags[key] = copy.deepcopy(tags)
        return etag

    def delete(self, key: str, missing_ok: bool = True):
        self.delete_calls.append(key)
        if self.seq is not None:
            self.seq.append(("delete_json", key))
        self.data.pop(key, None)
        self.tags.pop(key, None)


class FakeNoteStore:
    def __init__(self, raw: bytes, etag: str, seq: list[Any] | None = None):
        self.raw = raw
        self.etag = etag
        self.put_calls: list[dict[str, Any]] = []
        self.counter = 0
        self.seq = seq
        self.fail_put = None

    def put_bytes(self, key, data, content_type=None, if_match=None, if_none_match=False, **_kwargs):
        call_index = len(self.put_calls) + 1
        self.put_calls.append(
            {"key": key, "data": bytes(data), "if_match": if_match, "if_none_match": if_none_match}
        )
        if self.seq is not None:
            self.seq.append(("put_bytes", key, if_match))
        if self.fail_put is not None:
            exc = self.fail_put(call_index, key, if_match)
            if exc is not None:
                raise exc
        if if_none_match and self.raw is not None:
            raise common.S3Conflict(key)
        if if_match is not None and self.etag != if_match:
            raise common.S3Conflict(key)
        self.raw = bytes(data)
        self.counter += 1
        self.etag = f'"note-{self.counter}"'
        return self.etag

    def get_note(self, _owner_uuid, _note_id, missing_ok: bool = True, **_kwargs):
        if self.raw is None:
            return None
        frontmatter, body = common.document_from_bytes(self.raw)
        return (
            {"state": const.TARGET_ACTIVE, "key": NOTE_KEY},
            frontmatter,
            body,
            self.raw.decode("utf-8"),
            self.etag,
        )


class FakeNoteIndex:
    def __init__(self, row: dict[str, Any], seq: list[Any] | None = None):
        self.row = copy.deepcopy(row)
        self.updates: list[dict[str, Any]] = []
        self.seq = seq
        self.failures: dict[int, str] = {}

    def get_note_row(self, _owner_uuid, _note_id, generation=None):
        return copy.deepcopy(self.row)

    def update_index_row(
        self,
        owner_uuid,
        row,
        expected_version=None,
        expected_state=None,
        expected_key=None,
        generation=None,
    ):
        call_index = len(self.updates) + 1
        self.updates.append(
            {
                "row": copy.deepcopy(dict(row)),
                "expected_version": expected_version,
                "expected_state": expected_state,
                "expected_key": expected_key,
                "generation": generation,
            }
        )
        if self.seq is not None:
            self.seq.append(("index_update", expected_version))
        mode = self.failures.get(call_index)
        if mode == "raise":
            raise RuntimeError("ddb down")
        if mode == "false":
            return False
        if (
            expected_version != self.row.get("version")
            or expected_state != self.row.get("state")
            or expected_key != self.row.get("key")
        ):
            return False
        self.row = copy.deepcopy(dict(row))
        return True


class PublicLinkFailClosedTest(PatchCase):
    def setUp(self):
        super().setUp()
        self.clock = Clock()
        self.seq: list[Any] = []
        self.frontmatter = {
            "schema_version": const.SCHEMA_VERSION,
            "note_id": NOTE_ID,
            "title": "Hello",
            "slug": "hello",
            "category": "",
            "tags": ["tag"],
            "lang": "en",
            "public_token": None,
            "version": 3,
            "created_at": 1000,
            "updated_at": 2000,
            "updated_by": OWNER_UUID,
        }
        self.pointer = {
            "owner_uuid": OWNER_UUID,
            "note_id": NOTE_ID,
            "state": const.TARGET_ACTIVE,
            "key": NOTE_KEY,
            "category_path": "",
            "slug": "hello",
        }
        raw = common.render_document(self.frontmatter, "# Body\n").encode("utf-8")
        self.note_store = FakeNoteStore(raw, '"note-0"', self.seq)
        row = common.note_index_row(OWNER_UUID, self.pointer, self.frontmatter, len(raw), has_public_token=False)
        self.index = FakeNoteIndex(row, self.seq)
        self.json_store = FakeJSONStore(self.seq)
        self.search_calls: list[tuple[str, str]] = []
        self.token_counter = 0
        self.lock_calls: list[tuple[str, str]] = []

        self.patch(common, "now_ms", self.clock.now)
        self.patch(common, "consume_rate_limit", lambda bucket, limit, window_sec, now=None: (True, 1))
        self.patch(common, "auth_guard", lambda event, require_admin=False, **kw: {"user_uuid": OWNER_UUID})
        self.patch(common, "find_note_owner", lambda caller_uuid, note_id: OWNER_UUID)
        self.patch(common, "note_job_conflict", lambda owner_uuid, note_id: None)
        self.patch(common, "active_index_generation", lambda owner_uuid: const.DEFAULT_INDEX_GENERATION)
        self.patch(common, "public_index_write_generation", lambda: const.DEFAULT_INDEX_GENERATION)

        @contextlib.contextmanager
        def fake_lock(owner_uuid, note_id):
            self.lock_calls.append((owner_uuid, note_id))
            yield "note-lock"

        self.patch(common, "note_write_lock", fake_lock)
        self.patch(
            common,
            "get_note_map",
            lambda owner_uuid, note_id, generation=None: copy.deepcopy(self.pointer),
        )
        self.patch(common, "get_note", self.note_store.get_note)
        self.patch(common, "put_bytes", self.note_store.put_bytes)

        def fake_head(_key):
            if self.note_store.raw is None:
                return None
            return {"etag": self.note_store.etag, "content_length": len(self.note_store.raw)}

        self.patch(common, "head", fake_head)
        self.patch(common, "get_json", self.json_store.get_json)
        self.patch(common, "put_json", self.json_store.put_json)
        self.patch(common, "delete", self.json_store.delete)
        self.patch(common, "get_note_row", self.index.get_note_row)
        self.patch(common, "update_index_row", self.index.update_index_row)

        def new_token():
            self.token_counter += 1
            return f"TOKNEW{self.token_counter:020d}"

        self.patch(common, "new_public_token", new_token)

        def search_upsert(note_id, title, tags, body, **_kwargs):
            self.search_calls.append(("upsert", note_id))

        def search_delete(note_id, title, tags, body, **_kwargs):
            self.search_calls.append(("delete", note_id))

        self.patch(common, "write_public_search_upsert", search_upsert)
        self.patch(common, "write_public_search_delete", search_delete)

    def current_fm(self) -> dict[str, Any]:
        fm, _body = common.document_from_bytes(self.note_store.raw)
        return fm

    def publink(self, token: str) -> dict[str, Any]:
        return self.json_store.data[common.publish_key(token)][1]

    def owner_doc(self) -> dict[str, Any]:
        return self.json_store.data[common.publish_owner_key(OWNER_UUID)][1]

    def seed_active_link(self, token: str = TOKEN, expires_at: int | None = None):
        if expires_at is None:
            expires_at = self.clock.value + const.MS_PER_DAY * 7
        self.frontmatter["public_token"] = token
        raw = common.render_document(self.frontmatter, "# Body\n").encode("utf-8")
        self.note_store.raw = raw
        self.note_store.etag = '"note-active"'
        self.index.row = common.note_index_row(
            OWNER_UUID,
            self.pointer,
            self.frontmatter,
            len(raw),
            has_public_token=True,
        )
        record = {
            "schema_version": const.SCHEMA_VERSION,
            "link_version": 2,
            "token": token,
            "note_id": NOTE_ID,
            "owner_uuid": OWNER_UUID,
            "status": const.PUBLINK_STATUS_ACTIVE,
            "created_at": 1000,
            "updated_at": 2000,
            "revoked_at": None,
            "expires_at": expires_at,
        }
        self.json_store.seed(common.publish_key(token), record, etag='"publink-active"')
        self.json_store.seed(
            common.publish_owner_key(OWNER_UUID),
            {
                "schema_version": const.SCHEMA_VERSION,
                "owner_uuid": OWNER_UUID,
                "updated_at": 2000,
                "tokens": [{"token": token, "note_id": NOTE_ID, "status": const.PUBLINK_STATUS_ACTIVE}],
            },
            etag='"owner-active"',
        )
        self.seq.clear()

    def post_public_link(self, body: dict[str, Any]):
        event = {
            "pathParameters": {"note_id": NOTE_ID},
            "headers": {"content-type": "application/json"},
            "body": json.dumps(body),
            "requestContext": {"http": {"method": "POST", "sourceIp": "1.2.3.4"}},
        }
        return invoke_module(PUBLIC_LINK_MOD, event)

    # ---- create / renew ----
    def test_create_pending_then_commit_then_active(self):
        response, log, _lines = self.post_public_link({"expires_in": "7d"})
        self.assertEqual(response["statusCode"], 200)
        body = response_body(response)["body"]
        token = body["token"]
        self.assertTrue(token)
        self.assertGreater(body["expires_at"], self.clock.value)

        # order: pending -> body -> index -> active -> public search
        publink_statuses = [
            event[2]
            for event in self.seq
            if event[0] == "put_json" and event[1] == common.publish_key(token)
        ]
        self.assertEqual(publink_statuses, [const.PUBLINK_STATUS_PENDING, const.PUBLINK_STATUS_ACTIVE])
        pending_index = next(i for i, e in enumerate(self.seq) if e[0] == "put_json" and e[1] == common.publish_key(token) and e[2] == "pending")
        body_write = next(i for i, e in enumerate(self.seq) if e[0] == "put_bytes")
        index_write = next(i for i, e in enumerate(self.seq) if e[0] == "index_update")
        active_index = next(i for i, e in enumerate(self.seq) if e[0] == "put_json" and e[1] == common.publish_key(token) and e[2] == "active")
        self.assertLess(pending_index, body_write)
        self.assertLess(body_write, index_write)
        self.assertLess(index_write, active_index)

        fm = self.current_fm()
        self.assertEqual(fm["public_token"], token)
        self.assertEqual(fm["version"], 4)
        self.assertEqual(self.index.row["version"], 4)
        self.assertTrue(self.index.row["has_public_token"])
        self.assertEqual(self.publink(token)["status"], const.PUBLINK_STATUS_ACTIVE)
        self.assertEqual(self.owner_doc()["tokens"][-1]["status"], const.PUBLINK_STATUS_ACTIVE)
        self.assertEqual(self.search_calls, [("upsert", NOTE_ID)])
        self.assertEqual(log.get("action"), "share")

    def test_create_writes_by_note_index_and_revoke_clears_it(self):
        response, _log, _lines = self.post_public_link({"expires_in": "7d"})
        self.assertEqual(response["statusCode"], 200)
        token = response_body(response)["body"]["token"]
        pointer_key = common.publish_by_note_key(NOTE_ID)
        self.assertIn(pointer_key, self.json_store.data)
        pointer = self.json_store.data[pointer_key][1]
        self.assertEqual(pointer["token"], token)
        self.assertEqual(pointer["owner_uuid"], OWNER_UUID)

        response, _log, _lines = self.post_public_link({"revoke": True})
        self.assertEqual(response["statusCode"], 200)
        self.assertNotIn(pointer_key, self.json_store.data)

    def test_revoke_without_token_clears_stale_by_note_pointer(self):
        pointer_key = common.publish_by_note_key(NOTE_ID)
        self.json_store.seed(
            pointer_key,
            {"note_id": NOTE_ID, "owner_uuid": OWNER_UUID, "token": TOKEN},
        )
        response, _log, _lines = self.post_public_link({"revoke": True})
        self.assertEqual(response["statusCode"], 200)
        self.assertNotIn(pointer_key, self.json_store.data)

    def test_by_note_index_failure_is_soft_and_activation_still_succeeds(self):
        pointer_key = common.publish_by_note_key(NOTE_ID)
        self.json_store.fail_put = lambda key, value, _call_index: (
            RuntimeError("by-note down") if key == pointer_key else None
        )
        response, log, _lines = self.post_public_link({"expires_in": "7d"})
        self.assertEqual(response["statusCode"], 200)
        token = response_body(response)["body"]["token"]
        self.assertEqual(self.publink(token)["status"], const.PUBLINK_STATUS_ACTIVE)
        self.assertEqual(log.get("publink_by_note_index_failed"), "RuntimeError")

    def test_pending_and_revoked_links_are_denied_publicly(self):
        token = "TOKENPENDING00000000000000"
        record = {
            "schema_version": const.SCHEMA_VERSION,
            "link_version": 2,
            "token": token,
            "note_id": NOTE_ID,
            "owner_uuid": OWNER_UUID,
            "status": const.PUBLINK_STATUS_PENDING,
            "created_at": 1000,
            "updated_at": 2000,
            "revoked_at": None,
            "expires_at": self.clock.value + 10_000_000,
        }
        self.json_store.seed(common.publish_key(token), record)
        self.patch(common, "is_public_token", lambda value: bool(value))
        self.patch(common, "account_readable", lambda owner_uuid, cache=None: True)

        reached_note_map = {"count": 0}

        def fake_get_note_map(_owner_uuid, _note_id):
            reached_note_map["count"] += 1
            return None

        self.patch(common, "get_note_map", fake_get_note_map)

        def fetch():
            event = {
                "pathParameters": {"public_token": token},
                "requestContext": {"http": {"method": "GET", "sourceIp": "1.2.3.4"}},
            }
            return invoke_module(PUBLIC_NOTE_MOD, event)

        response, _log, _lines = fetch()
        self.assertEqual(response["statusCode"], 404)
        self.assertEqual(response_body(response)["error_message"], const.ERRORS["PUBLIC_NOTE_NOT_FOUND"][1])
        self.assertEqual(reached_note_map["count"], 0)

        record["status"] = const.PUBLINK_STATUS_REVOKED
        self.json_store.seed(common.publish_key(token), record)
        response, _log, _lines = fetch()
        self.assertEqual(response["statusCode"], 404)
        self.assertEqual(reached_note_map["count"], 0)

        record["status"] = const.PUBLINK_STATUS_ACTIVE
        self.json_store.seed(common.publish_key(token), record)
        response, _log, _lines = fetch()
        self.assertEqual(response["statusCode"], 404)
        self.assertEqual(reached_note_map["count"], 1)

    def test_deleting_owner_public_link_is_denied_immediately(self):
        self.seed_active_link(TOKEN)
        self.patch(common, "account_readable", lambda owner_uuid, cache=None: False)
        reached_note_map = {"count": 0}

        def fake_get_note_map(_owner_uuid, _note_id):
            reached_note_map["count"] += 1
            return copy.deepcopy(self.pointer)

        self.patch(common, "get_note_map", fake_get_note_map)
        event = {
            "pathParameters": {"public_token": TOKEN},
            "requestContext": {"http": {"method": "GET", "sourceIp": "1.2.3.4"}},
        }
        response, _log, _lines = invoke_module(PUBLIC_NOTE_MOD, event)
        self.assertEqual(response["statusCode"], 404)
        self.assertEqual(response_body(response)["error_message"], const.ERRORS["PUBLIC_NOTE_NOT_FOUND"][1])
        self.assertEqual(reached_note_map["count"], 0)

    def test_renew_active_link_keeps_token_and_updates_expiry(self):
        old_expires = self.clock.value + 60_000
        self.seed_active_link(TOKEN, expires_at=old_expires)
        response, _log, _lines = self.post_public_link({"expires_in": "30d"})
        self.assertEqual(response["statusCode"], 200)
        body = response_body(response)["body"]
        self.assertEqual(body["token"], TOKEN)
        self.assertGreater(body["expires_at"], old_expires)
        self.assertEqual(self.publink(TOKEN)["status"], const.PUBLINK_STATUS_ACTIVE)
        self.assertEqual(self.publink(TOKEN)["expires_at"], body["expires_at"])
        self.assertEqual(self.current_fm()["public_token"], TOKEN)
        self.assertEqual(self.current_fm()["version"], 4)
        self.assertEqual(self.index.row["version"], 4)
        self.assertEqual(self.search_calls, [("upsert", NOTE_ID)])

    def test_expired_active_link_issues_new_token(self):
        self.seed_active_link(TOKEN, expires_at=self.clock.value - 1_000)
        response, _log, _lines = self.post_public_link({"expires_in": "7d"})
        self.assertEqual(response["statusCode"], 200)
        body = response_body(response)["body"]
        self.assertEqual(body["token"], new_token_value())
        self.assertNotEqual(body["token"], TOKEN)
        self.assertEqual(self.publink(TOKEN)["status"], const.PUBLINK_STATUS_ACTIVE)
        self.assertEqual(self.publink(body["token"])["status"], const.PUBLINK_STATUS_ACTIVE)
        self.assertEqual(self.current_fm()["public_token"], body["token"])

    def test_create_body_conflict_rolls_back_new_pending_and_returns_412(self):
        self.note_store.fail_put = lambda call_index, _key, _if_match: (
            common.S3Conflict(NOTE_KEY) if call_index == 1 else None
        )
        response, log, _lines = self.post_public_link({"expires_in": "24h"})
        self.assertEqual(response["statusCode"], 412)
        self.assertEqual(response_body(response)["error_message"], const.ERRORS["NOTE_CONFLICT"][1])
        self.assertNotIn(common.publish_key(new_token_value()), self.json_store.data)
        self.assertEqual(self.note_store.raw, common.render_document(self.frontmatter, "# Body\n").encode("utf-8"))
        self.assertEqual(self.index.row["version"], 3)
        self.assertFalse(self.index.row["has_public_token"])
        self.assertEqual(self.search_calls, [])
        self.assertEqual(log.get("reason"), "note_conflict")

    def test_create_body_conflict_restores_previous_active_link(self):
        self.seed_active_link()
        original_publink = copy.deepcopy(self.publink(TOKEN))
        self.note_store.fail_put = lambda call_index, _key, _if_match: (
            common.S3Conflict(NOTE_KEY) if call_index == 1 else None
        )
        response, _log, _lines = self.post_public_link({"expires_in": "30d"})
        self.assertEqual(response["statusCode"], 412)
        self.assertEqual(self.publink(TOKEN), original_publink)
        self.assertEqual(self.publink(TOKEN)["status"], const.PUBLINK_STATUS_ACTIVE)
        self.assertEqual(self.owner_doc()["tokens"][0]["status"], const.PUBLINK_STATUS_ACTIVE)
        self.assertEqual(self.note_store.raw, common.render_document(self.frontmatter, "# Body\n").encode("utf-8"))
        self.assertEqual(self.index.row["version"], 3)

    def test_create_index_conflict_rolls_back_body_and_publink_returns_412(self):
        old_raw = self.note_store.raw
        self.index.failures[1] = "false"
        response, log, _lines = self.post_public_link({"expires_in": "7d"})
        self.assertEqual(response["statusCode"], 412)
        self.assertEqual(response_body(response)["error_message"], const.ERRORS["NOTE_CONFLICT"][1])
        self.assertEqual(self.note_store.raw, old_raw)
        self.assertEqual(self.current_fm()["version"], 3)
        self.assertIsNone(self.current_fm()["public_token"])
        self.assertNotIn(common.publish_key(new_token_value()), self.json_store.data)
        self.assertEqual(self.index.row["version"], 3)
        self.assertEqual(self.search_calls, [])
        self.assertEqual(log.get("reason"), "note_conflict")

    def test_create_index_exception_rolls_back_and_returns_500(self):
        old_raw = self.note_store.raw
        self.index.failures[1] = "raise"
        response, log, _lines = self.post_public_link({"expires_in": "7d"})
        self.assertEqual(response["statusCode"], 500)
        self.assertEqual(response_body(response)["error_message"], const.ERRORS["INTERNAL_ERROR"][1])
        self.assertEqual(self.note_store.raw, old_raw)
        self.assertEqual(self.index.row["version"], 3)
        self.assertNotIn(common.publish_key(new_token_value()), self.json_store.data)
        self.assertEqual(log.get("reason"), "index_failed")

    def test_create_rollback_failure_keeps_pending_and_never_restores_active(self):
        self.seed_active_link()
        # body write succeeds (call 1), rollback restore fails (call 2)
        self.note_store.fail_put = lambda call_index, _key, _if_match: (
            common.S3Conflict(NOTE_KEY) if call_index == 2 else None
        )
        self.index.failures[1] = "false"
        response, log, _lines = self.post_public_link({"expires_in": "7d"})
        self.assertEqual(response["statusCode"], 500)
        self.assertEqual(
            response_body(response)["error_message"],
            const.ERRORS["PUBLIC_LINK_RECONCILE_PENDING"][1],
        )
        self.assertEqual(log.get("error_code"), "PUBLIC_LINK_RECONCILE_PENDING")
        self.assertIs(log.get("reconcile_pending"), True)
        self.assertEqual(log.get("reason"), "rollback_failed")
        self.assertEqual(log.get("publink_rollback_failed"), "body_restore_failed")
        # active link was staged to pending; rollback of body failed so it must NOT be restored to active
        self.assertEqual(self.publink(TOKEN)["status"], const.PUBLINK_STATUS_PENDING)

    def test_create_activation_failure_keeps_pending_and_retry_converges(self):
        def fail_activate(key, value, _call_index):
            if key == common.publish_key(new_token_value()) and isinstance(value, dict):
                if value.get("status") == const.PUBLINK_STATUS_ACTIVE:
                    return RuntimeError("s3 activate failed")
            return None

        self.json_store.fail_put = fail_activate
        response, log, _lines = self.post_public_link({"expires_in": "7d"})
        self.assertEqual(response["statusCode"], 500)
        self.assertEqual(
            response_body(response)["error_message"],
            const.ERRORS["PUBLIC_LINK_RECONCILE_PENDING"][1],
        )
        self.assertEqual(log.get("error_code"), "PUBLIC_LINK_RECONCILE_PENDING")
        self.assertIs(log.get("reconcile_pending"), True)
        self.assertEqual(log.get("reason"), "publink_activate_failed")
        token = new_token_value()
        self.assertEqual(self.publink(token)["status"], const.PUBLINK_STATUS_PENDING)
        self.assertEqual(self.current_fm()["public_token"], token)
        self.assertEqual(self.current_fm()["version"], 4)
        self.assertEqual(self.index.row["version"], 4)
        self.assertTrue(self.index.row["has_public_token"])
        self.assertEqual(self.search_calls, [])

        self.json_store.fail_put = None
        response, _log, _lines = self.post_public_link({"expires_in": "7d"})
        self.assertEqual(response["statusCode"], 200)
        self.assertEqual(response_body(response)["body"]["token"], token)
        self.assertEqual(self.publink(token)["status"], const.PUBLINK_STATUS_ACTIVE)
        self.assertEqual(self.current_fm()["version"], 5)
        self.assertEqual(self.index.row["version"], 5)
        self.assertEqual(self.search_calls, [("upsert", NOTE_ID)])

    def test_owner_index_failure_is_soft_and_share_still_active(self):
        self.json_store.fail_put = lambda key, value, _call_index: (
            RuntimeError("owner index down") if key == common.publish_owner_key(OWNER_UUID) else None
        )
        response, log, _lines = self.post_public_link({"expires_in": "24h"})
        self.assertEqual(response["statusCode"], 200)
        token = response_body(response)["body"]["token"]
        self.assertEqual(self.publink(token)["status"], const.PUBLINK_STATUS_ACTIVE)
        self.assertEqual(log.get("publink_owner_index_failed"), "RuntimeError")

    # ---- revoke ----
    def test_revoke_marks_revoked_first_then_cleans_and_returns_200(self):
        self.seed_active_link()
        response, log, _lines = self.post_public_link({"revoke": True})
        self.assertEqual(response["statusCode"], 200)
        self.assertEqual(
            response_body(response)["body"],
            {"token": None, "expires_at": None, "reconcile_pending": False},
        )
        revoked_index = next(
            i for i, e in enumerate(self.seq)
            if e[0] == "put_json" and e[1] == common.publish_key(TOKEN) and e[2] == "revoked"
        )
        body_write = next(i for i, e in enumerate(self.seq) if e[0] == "put_bytes")
        index_write = next(i for i, e in enumerate(self.seq) if e[0] == "index_update")
        self.assertLess(revoked_index, body_write)
        self.assertLess(body_write, index_write)
        self.assertEqual(self.publink(TOKEN)["status"], const.PUBLINK_STATUS_REVOKED)
        self.assertEqual(
            self.json_store.tags[common.publish_key(TOKEN)],
            {const.TAG_RETENTION_KEY: const.TAG_RETENTION_30D},
        )
        self.assertIsNone(self.current_fm()["public_token"])
        self.assertEqual(self.current_fm()["version"], 4)
        self.assertEqual(self.index.row["version"], 4)
        self.assertFalse(self.index.row["has_public_token"])
        self.assertEqual(self.owner_doc()["tokens"][0]["status"], const.PUBLINK_STATUS_REVOKED)
        self.assertEqual(self.search_calls, [("delete", NOTE_ID)])
        self.assertNotEqual(log.get("reconcile_pending"), True)

    def test_revoke_body_conflict_returns_202_reconcile_and_keeps_revoked(self):
        self.seed_active_link()
        old_raw = self.note_store.raw
        self.note_store.fail_put = lambda call_index, _key, _if_match: (
            common.S3Conflict(NOTE_KEY) if call_index == 1 else None
        )
        response, log, _lines = self.post_public_link({"revoke": True})
        self.assertEqual(response["statusCode"], 202)
        self.assertEqual(
            response_body(response)["body"],
            {"token": None, "expires_at": None, "reconcile_pending": True},
        )
        self.assertEqual(self.publink(TOKEN)["status"], const.PUBLINK_STATUS_REVOKED)
        self.assertEqual(self.note_store.raw, old_raw)
        self.assertEqual(self.owner_doc()["tokens"][0]["status"], const.PUBLINK_STATUS_REVOKED)
        self.assertIs(log.get("reconcile_pending"), True)
        self.assertEqual(log.get("reason"), "note_conflict")
        self.assertEqual(self.search_calls, [])

        # retry converges idempotently
        self.note_store.fail_put = None
        response, _log, _lines = self.post_public_link({"revoke": True})
        self.assertEqual(response["statusCode"], 200)
        self.assertEqual(
            response_body(response)["body"],
            {"token": None, "expires_at": None, "reconcile_pending": False},
        )
        self.assertIsNone(self.current_fm()["public_token"])
        self.assertFalse(self.index.row["has_public_token"])
        self.assertEqual(self.search_calls, [("delete", NOTE_ID)])

    def test_revoke_body_exception_returns_202_reconcile(self):
        self.seed_active_link()
        self.note_store.fail_put = lambda call_index, _key, _if_match: (
            RuntimeError("s3 down") if call_index == 1 else None
        )
        response, log, _lines = self.post_public_link({"revoke": True})
        self.assertEqual(response["statusCode"], 202)
        self.assertIs(response_body(response)["body"]["reconcile_pending"], True)
        self.assertEqual(self.publink(TOKEN)["status"], const.PUBLINK_STATUS_REVOKED)
        self.assertIs(log.get("reconcile_pending"), True)
        self.assertEqual(log.get("reason"), "body_write_failed")
        self.assertEqual(log.get("publink_body_clear_failed"), "RuntimeError")

    def test_revoke_index_conflict_returns_202_not_412_and_retry_converges(self):
        self.seed_active_link()
        old_raw = self.note_store.raw
        self.index.failures[1] = "false"
        response, log, _lines = self.post_public_link({"revoke": True})
        self.assertEqual(response["statusCode"], 202)
        self.assertEqual(
            response_body(response)["body"],
            {"token": None, "expires_at": None, "reconcile_pending": True},
        )
        self.assertEqual(self.publink(TOKEN)["status"], const.PUBLINK_STATUS_REVOKED)
        self.assertEqual(self.note_store.raw, old_raw)
        self.assertEqual(self.index.row["version"], 3)
        self.assertTrue(self.index.row["has_public_token"])
        self.assertIs(log.get("reconcile_pending"), True)
        self.assertEqual(log.get("reason"), "note_conflict")
        self.assertEqual(log.get("publink_index_clear_failed"), "condition_failed")
        self.assertEqual(self.search_calls, [])

        # retry: link already revoked, body token restored, cleanup converges
        response, _log, _lines = self.post_public_link({"revoke": True})
        self.assertEqual(response["statusCode"], 200)
        self.assertEqual(
            response_body(response)["body"],
            {"token": None, "expires_at": None, "reconcile_pending": False},
        )
        self.assertEqual(self.publink(TOKEN)["status"], const.PUBLINK_STATUS_REVOKED)
        self.assertIsNone(self.current_fm()["public_token"])
        self.assertEqual(self.index.row["version"], 4)
        self.assertFalse(self.index.row["has_public_token"])
        self.assertEqual(self.search_calls, [("delete", NOTE_ID)])

    def test_revoke_index_exception_returns_202_reconcile(self):
        self.seed_active_link()
        self.index.failures[1] = "raise"
        response, log, _lines = self.post_public_link({"revoke": True})
        self.assertEqual(response["statusCode"], 202)
        self.assertEqual(self.publink(TOKEN)["status"], const.PUBLINK_STATUS_REVOKED)
        self.assertIs(log.get("reconcile_pending"), True)
        self.assertEqual(log.get("reason"), "index_failed")
        self.assertEqual(log.get("publink_index_clear_failed"), "RuntimeError")

    def test_revoke_record_write_failure_aborts_and_leaves_active_unchanged(self):
        self.seed_active_link()
        old_raw = self.note_store.raw
        self.json_store.fail_put = lambda key, value, _call_index: (
            RuntimeError("s3 down")
            if key == common.publish_key(TOKEN) and isinstance(value, dict) and value.get("status") == const.PUBLINK_STATUS_REVOKED
            else None
        )
        response, log, _lines = self.post_public_link({"revoke": True})
        self.assertEqual(response["statusCode"], 500)
        self.assertEqual(response_body(response)["error_message"], const.ERRORS["INTERNAL_ERROR"][1])
        self.assertEqual(self.publink(TOKEN)["status"], const.PUBLINK_STATUS_ACTIVE)
        self.assertEqual(self.note_store.raw, old_raw)
        self.assertEqual(self.index.row["version"], 3)
        self.assertEqual(self.note_store.put_calls, [])
        self.assertEqual(log.get("reason"), "publink_revoke_failed")
        self.assertEqual(log.get("error_type"), "RuntimeError")

    def test_revoke_without_public_token_is_noop_200(self):
        response, _log, _lines = self.post_public_link({"revoke": True})
        self.assertEqual(response["statusCode"], 200)
        self.assertEqual(
            response_body(response)["body"],
            {"token": None, "expires_at": None, "reconcile_pending": False},
        )
        self.assertEqual(self.json_store.put_calls, [])
        self.assertEqual(self.note_store.put_calls, [])
        self.assertEqual(self.index.updates, [])
        self.assertEqual(self.search_calls, [])

    def test_revoke_without_token_repairs_stale_public_flag(self):
        self.seed_active_link()
        # 模拟上次撤销已清正文但表项失败且正文回滚失败：正文无 token（version=4），表项仍 version=3 flag=true。
        fm = self.current_fm()
        fm["public_token"] = None
        fm["version"] = 4
        fm["updated_at"] = self.clock.now()
        self.note_store.raw = common.render_document(fm, "# Body\n").encode("utf-8")
        self.note_store.etag = '"note-cleared"'
        record = copy.deepcopy(self.publink(TOKEN))
        record["status"] = const.PUBLINK_STATUS_REVOKED
        record["revoked_at"] = self.clock.now()
        record["updated_at"] = record["revoked_at"]
        self.json_store.seed(common.publish_key(TOKEN), record)
        self.seq.clear()

        response, log, _lines = self.post_public_link({"revoke": True})
        self.assertEqual(response["statusCode"], 200)
        self.assertEqual(
            response_body(response)["body"],
            {"token": None, "expires_at": None, "reconcile_pending": False},
        )
        self.assertEqual(self.index.row["version"], 4)
        self.assertFalse(self.index.row["has_public_token"])
        self.assertEqual(self.search_calls, [("delete", NOTE_ID)])
        self.assertEqual(self.note_store.put_calls, [])
        self.assertEqual(self.publink(TOKEN)["status"], const.PUBLINK_STATUS_REVOKED)


class DeleteUserRouteTest(PatchCase):
    def setUp(self):
        super().setUp()
        self.clock = Clock()
        self.row = {
            "user_uuid": TARGET_UUID,
            "username": "bob",
            "role": "user",
            "status": const.USER_STATUS_ACTIVE,
            "created_at": 1,
            "updated_at": 100,
        }
        self.share_status = {"share-a": const.TARGET_ACTIVE, "share-b": const.TARGET_ACTIVE}
        self.share_calls: list[str] = []
        self.registry_updates: list[dict[str, Any]] = []
        self.jobs_created: list[tuple[Any, ...]] = []
        self.jobs_deleted: list[tuple[str, str]] = []
        self.locks_released: list[tuple[str, str, str]] = []
        self.worker_calls: list[tuple[str, str, str]] = []
        self.audit_calls: list[tuple[Any, ...]] = []
        self.fail_invoke = False

        self.patch(common, "now_ms", self.clock.now)
        self.patch(
            common,
            "auth_guard",
            lambda event, require_admin=False, **kw: {"user_uuid": ADMIN_UUID, "role": "admin"},
        )
        self.patch(common, "registry_row", lambda user_uuid: copy.deepcopy(self.row) if user_uuid == TARGET_UUID else None)
        self.patch(common, "read_index_rows", lambda user_uuid, missing_ok=True: [{"note_id": "n1"}, {"note_id": "n2"}])

        def update_registry_fields(user_uuid, fields, removes=(), **conds):
            call_index = len(self.registry_updates) + 1
            self.registry_updates.append(
                {
                    "user_uuid": user_uuid,
                    "sets": copy.deepcopy(dict(fields)),
                    "removes": tuple(removes),
                    "conds": dict(conds),
                    "call_index": call_index,
                }
            )
            expected_updated = conds.get("expected_updated_at")
            if expected_updated is not None and self.row.get("updated_at") != expected_updated:
                return False
            if conds.get("forbid_deleting") and self.row.get("status") == const.USER_STATUS_DELETING:
                return False
            for key, value in fields.items():
                if value is None:
                    self.row.pop(key, None)
                else:
                    self.row[key] = copy.deepcopy(value)
            for key in removes:
                self.row.pop(key, None)
            return True

        self.patch(common, "update_registry_fields", update_registry_fields)

        def create_job(owner_uuid, job_type, scope, total, result=None):
            self.jobs_created.append((owner_uuid, job_type, copy.deepcopy(scope), total, copy.deepcopy(result)))
            return {"job_id": JOB_ID, "job_type": job_type}

        self.patch(common, "create_job", create_job)
        self.patch(common, "acquire_lock", lambda owner_uuid, lock_value, job_id: None)
        self.patch(common, "delete_job", lambda owner_uuid, job_id: self.jobs_deleted.append((owner_uuid, job_id)))
        self.patch(
            common,
            "release_lock",
            lambda owner_uuid, lock_value, job_id: self.locks_released.append((owner_uuid, lock_value, job_id)),
        )

        def invoke_job_worker(job_id, reason, owner_uuid=None):
            self.worker_calls.append((job_id, reason, owner_uuid or ""))
            if self.fail_invoke:
                raise RuntimeError("lambda invoke failed")

        self.patch(common, "invoke_job_worker", invoke_job_worker)
        self.patch(common, "log_audit", lambda *args: self.audit_calls.append(args))

        def list_outgoing(owner_uuid):
            self.share_calls.append("list_outgoing")
            return [
                {"share_id": share_id, "owner_uuid": owner_uuid, "grantee_uuid": OWNER_UUID, "status": status}
                for share_id, status in self.share_status.items()
            ]

        def list_incoming(grantee_uuid):
            self.share_calls.append("list_incoming")
            return []

        def revoke_share(record, revoked_by, now):
            self.share_calls.append("revoke")
            share_id = str(record.get("share_id"))
            if self.share_status.get(share_id) != const.TARGET_ACTIVE:
                return False
            self.share_status[share_id] = const.TARGET_REVOKED if hasattr(const, "TARGET_REVOKED") else "revoked"
            return True

        self.patch(common, "list_outgoing_shares", list_outgoing)
        self.patch(common, "list_incoming_shares", list_incoming)
        self.patch(common, "revoke_share_record", revoke_share)

    def invoke_delete(self):
        event = {
            "pathParameters": {"sub": TARGET_UUID},
            "headers": {"content-type": "application/json"},
            "body": json.dumps({"confirm": "bob"}),
            "requestContext": {"http": {"method": "DELETE", "sourceIp": "1.2.3.4"}},
        }
        return invoke_module(DELETE_USER_MOD, event)

    def test_invoke_failure_rolls_back_status_job_lock_and_leaves_shares_untouched(self):
        self.fail_invoke = True
        response, log, _lines = self.invoke_delete()
        self.assertEqual(response["statusCode"], 500)
        self.assertEqual(response_body(response)["error_message"], const.ERRORS["COGNITO_ERROR"][1])
        self.assertEqual(log.get("error_code"), "COGNITO_ERROR")

        self.assertEqual(self.row["status"], const.USER_STATUS_ACTIVE)
        self.assertNotIn("deleted_at", self.row)
        self.assertNotIn("delete_job_id", self.row)
        self.assertEqual(len(self.jobs_created), 1)
        self.assertEqual(self.jobs_deleted, [(TARGET_UUID, JOB_ID)])
        self.assertEqual(len(self.locks_released), 1)
        self.assertEqual(len(self.worker_calls), 1)
        self.assertEqual(self.worker_calls[0][0], JOB_ID)
        self.assertEqual(self.worker_calls[0][1], "start")
        self.assertEqual(self.share_calls, [])
        self.assertEqual(
            self.share_status,
            {"share-a": const.TARGET_ACTIVE, "share-b": const.TARGET_ACTIVE},
        )
        self.assertEqual(self.audit_calls, [])

    def test_success_starts_worker_without_sync_share_revoke(self):
        response, log, _lines = self.invoke_delete()
        self.assertEqual(response["statusCode"], 202)
        self.assertEqual(response_body(response)["body"], {"job_id": JOB_ID, "user_uuid": TARGET_UUID})
        self.assertEqual(self.row["status"], const.USER_STATUS_DELETING)
        self.assertEqual(self.row["delete_job_id"], JOB_ID)
        self.assertIn("deleted_at", self.row)
        self.assertEqual(self.worker_calls, [(JOB_ID, "start", TARGET_UUID)])
        self.assertEqual(self.jobs_deleted, [])
        self.assertEqual(self.locks_released, [])
        self.assertEqual(self.share_calls, [])
        self.assertEqual(
            self.share_status,
            {"share-a": const.TARGET_ACTIVE, "share-b": const.TARGET_ACTIVE},
        )
        self.assertEqual(len(self.audit_calls), 1)
        self.assertNotIn("shares_revoked", self.audit_calls[0][2])
        self.assertNotIn("shares_revoked", log)


class DeleteUserWorkerTest(PatchCase):
    def setUp(self):
        super().setUp()
        self.clock = Clock()
        self.seq: list[Any] = []
        self.share_status: dict[str, str] = {}
        self.outgoing_ids: list[str] = []
        self.incoming_ids: list[str] = []
        self.revoke_calls: list[str] = []
        self.fail_shares: dict[str, int] = {}  # share_id -> remaining failures (-1 infinite handled separately)
        self.always_fail: set[str] = set()
        self.cleanup_calls: list[str] = []

        self.patch(common, "now_ms", self.clock.now)

        def list_outgoing(_owner_uuid):
            return [
                {"share_id": share_id, "owner_uuid": TARGET_UUID, "grantee_uuid": OWNER_UUID, "status": self.share_status[share_id]}
                for share_id in self.outgoing_ids
            ]

        def list_incoming(_grantee_uuid):
            return [
                {"share_id": share_id, "owner_uuid": OWNER_UUID, "grantee_uuid": TARGET_UUID, "status": self.share_status[share_id]}
                for share_id in self.incoming_ids
            ]

        def revoke_share_record(record, revoked_by, now):
            share_id = str(record.get("share_id"))
            self.revoke_calls.append(share_id)
            self.seq.append(("revoke_share", share_id))
            if share_id in self.always_fail:
                raise RuntimeError("shares ddb down")
            remaining = self.fail_shares.get(share_id, 0)
            if remaining > 0:
                self.fail_shares[share_id] = remaining - 1
                raise RuntimeError("shares ddb down")
            if self.share_status.get(share_id) != const.TARGET_ACTIVE:
                return False
            self.share_status[share_id] = const.TARGET_REVOKED if hasattr(const, "TARGET_REVOKED") else "revoked"
            return True

        self.patch(common, "list_outgoing_shares", list_outgoing)
        self.patch(common, "list_incoming_shares", list_incoming)
        self.patch(common, "revoke_share_record", revoke_share_record)
        self.patch(common, "index_generations", lambda owner_uuid: [const.DEFAULT_INDEX_GENERATION])
        self.patch(common, "active_index_generation", lambda owner_uuid: const.DEFAULT_INDEX_GENERATION)

        # cleanup stubs (used only if phase advances past revoke_shares)
        self.patch(common, "list_all", lambda prefix, **kw: [])
        self.patch(common, "delete_many", lambda keys: self.cleanup_calls.append("delete_many"))
        self.patch(common, "delete", lambda key, missing_ok=True: self.cleanup_calls.append("delete"))
        self.patch(common, "get_json", lambda key, missing_ok=True: (None, None))
        self.patch(common, "registry_row", lambda owner_uuid: {})
        self.patch(common, "delete_registry_row", lambda owner_uuid: self.cleanup_calls.append("delete_registry"))
        self.patch(ddb, "delete_notes_for_owner_batch", lambda owner, limit: (self.cleanup_calls.append("notes"), 0)[1])
        self.patch(ddb_domains, "delete_dirs_for_owner_batch", lambda owner, limit: (self.cleanup_calls.append("dirs"), 0)[1])
        self.patch(ddb_domains, "delete_shares_for_user_batch", lambda owner, limit: (self.cleanup_calls.append("shares"), 0)[1])
        self.patch(
            ddb_domains,
            "delete_jobs_for_owner_batch",
            lambda owner, **kw: (self.cleanup_calls.append("jobs"), 0)[1],
        )
        self.patch(ddb, "delete_index_generation_state", lambda owner: None)
        self.patch(ddb_domains, "delete_all_file_items", lambda owner: None)
        self.patch(ddb_domains, "delete_api_keys_for_user", lambda owner: 0)
        self.patch(ddb_domains, "delete_profile_item", lambda owner: None)
        self.patch(ddb_domains, "delete_username_item", lambda username: None)

    def default_job(self, cursor=None):
        return {
            "job_id": JOB_ID,
            "type": "delete_user",
            "owner_uuid": TARGET_UUID,
            "status": const.JOB_STATUS_RUNNING,
            "progress": 0,
            "total": 0,
            "attempts": 0,
            "result": {"deleted": 0, "failed": 0},
            "cursor": cursor,
            "scope": {"kind": "user", "user_uuid": TARGET_UUID},
            "expires_at": self.clock.value + 100_000_000,
        }

    def test_revoke_shares_first_dedup_retry_then_cleanup(self):
        self.share_status = {
            "share-a": const.TARGET_ACTIVE,
            "share-b": const.TARGET_ACTIVE,
            "share-c": const.TARGET_ACTIVE,
            "share-r": const.TARGET_REVOKED if hasattr(const, "TARGET_REVOKED") else "revoked",
        }
        self.outgoing_ids = ["share-a", "share-b"]
        self.incoming_ids = ["share-a", "share-c", "share-r"]
        self.fail_shares = {"share-b": 1}

        budget = JOBS_MOD._Budget(None)
        processed, failed, done, result = JOBS_MOD._job_delete_user(
            TARGET_UUID, self.default_job(), None, budget
        )
        self.assertEqual(processed, 3)
        self.assertEqual(failed, [])
        self.assertFalse(done)
        self.assertEqual(result["cursor"]["phase"], "revoke_shares")
        self.assertEqual(result["cursor"]["counts"]["shares_revoked"], 2)
        self.assertEqual(result["cursor"]["attempts"], {"share-b": 1})
        self.assertEqual(self.revoke_calls, ["share-a", "share-b", "share-c"])
        self.assertEqual(self.cleanup_calls, [])
        self.assertEqual(self.share_status["share-a"], "revoked")
        self.assertEqual(self.share_status["share-c"], "revoked")
        self.assertEqual(self.share_status["share-b"], const.TARGET_ACTIVE)

        cursor = result["cursor"]
        processed, failed, done, result = JOBS_MOD._job_delete_user(
            TARGET_UUID, self.default_job(cursor), cursor, budget
        )
        self.assertEqual(processed, 1)
        self.assertEqual(failed, [])
        self.assertFalse(done)
        self.assertEqual(result["cursor"]["counts"]["shares_revoked"], 3)
        self.assertEqual(result["cursor"]["attempts"], {})
        self.assertEqual(self.share_status["share-b"], "revoked")
        self.assertEqual(self.cleanup_calls, [])

        cursor = result["cursor"]
        processed, failed, done, result = JOBS_MOD._job_delete_user(
            TARGET_UUID, self.default_job(cursor), cursor, budget
        )
        self.assertTrue(done)
        self.assertEqual(failed, [])
        self.assertTrue(result["deleted"])
        self.assertEqual(result["shares_revoked"], 3)
        self.assertEqual(result["objects_deleted"], 0)
        self.assertEqual(result["shares_deleted"], 0)
        self.assertIn("notes", self.cleanup_calls)
        self.assertIn("shares", self.cleanup_calls)
        self.assertIn("delete_registry", self.cleanup_calls)

    def test_revoke_shares_exhaustion_returns_partial_without_cleanup(self):
        self.share_status = {"share-a": const.TARGET_ACTIVE}
        self.outgoing_ids = ["share-a"]
        self.always_fail = {"share-a"}

        budget = JOBS_MOD._Budget(None)
        processed, failed, done, result = JOBS_MOD._job_delete_user(
            TARGET_UUID, self.default_job(), None, budget
        )
        self.assertFalse(done)
        self.assertEqual(failed, [])
        self.assertEqual(result["cursor"]["attempts"], {"share-a": 1})
        self.assertEqual(result["cursor"]["counts"]["shares_revoked"], 0)
        self.assertEqual(self.cleanup_calls, [])

        cursor = result["cursor"]
        processed, failed, done, result = JOBS_MOD._job_delete_user(
            TARGET_UUID, self.default_job(cursor), cursor, budget
        )
        self.assertTrue(done)
        self.assertEqual(failed, ["share-a"])
        self.assertFalse(result["deleted"])
        self.assertEqual(result["shares_revoked"], 0)
        self.assertEqual(result["cursor"]["attempts"], {"share-a": 2})
        self.assertEqual(self.cleanup_calls, [])
        self.assertEqual(self.share_status["share-a"], const.TARGET_ACTIVE)

    def test_handle_marks_delete_user_partial_and_logs_counts(self):
        self.share_status = {"share-a": const.TARGET_ACTIVE}
        self.outgoing_ids = ["share-a"]
        self.always_fail = {"share-a"}
        current_job = self.default_job()
        worker_invokes: list[tuple[str, str, str]] = []
        locks_released: list[tuple[str, str, str]] = []

        self.patch(common, "get_job", lambda owner_uuid, job_id: copy.deepcopy(current_job))

        def update_job_fields(job, fields):
            current_job.update(copy.deepcopy(fields))
            return copy.deepcopy(current_job)

        self.patch(common, "update_job_fields", update_job_fields)
        self.patch(
            common,
            "invoke_job_worker",
            lambda job_id, reason, owner_uuid=None: worker_invokes.append((job_id, reason, owner_uuid or "")),
        )
        self.patch(
            common,
            "release_lock",
            lambda owner_uuid, lock_value, job_id: locks_released.append((owner_uuid, lock_value, job_id)),
        )

        event = {"job_id": JOB_ID, "reason": "start", "user_uuid": TARGET_UUID}
        _response, _access, lines = invoke_module(JOBS_MOD, event)
        self.assertEqual(current_job["status"], const.JOB_STATUS_RUNNING)
        self.assertEqual(current_job["cursor"]["attempts"], {"share-a": 1})
        self.assertEqual(worker_invokes, [(JOB_ID, "continue", TARGET_UUID)])

        event = {"job_id": JOB_ID, "reason": "continue", "user_uuid": TARGET_UUID}
        _response, _access, lines = invoke_module(JOBS_MOD, event)
        self.assertEqual(current_job["status"], const.JOB_STATUS_PARTIAL)
        self.assertEqual(current_job["error"]["code"], "JOB_PARTIAL")
        self.assertEqual(current_job["error"]["failed_keys"], ["share-a"])
        self.assertFalse(current_job["result"]["deleted"])
        self.assertEqual(current_job["result"]["shares_revoked"], 0)
        self.assertEqual(self.cleanup_calls, [])
        self.assertEqual(len(locks_released), 1)
        done_log = next(line for line in reversed(lines) if line.get("route_key") == "job:delete_user")
        self.assertEqual(done_log["status"], "partial")
        self.assertEqual(done_log["shares_revoked"], 0)
        self.assertEqual(done_log["objects_deleted"], 0)
        self.assertEqual(self.share_status["share-a"], const.TARGET_ACTIVE)


if __name__ == "__main__":
    unittest.main()
