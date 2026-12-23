"""P2-15 写路径并发行为回归测试（保存×删除、保存×移动）。

使用真实 common.note_write_lock / rebuild_write_guard 与内存锁管理器，验证：
- 同一笔记的保存、删除、移动通过写锁串行化；
- 保存进行中并发删除（携带旧 If-Match）等待后返回 412，不覆盖已保存内容；
- 删除进行中并发保存等待后看到 trashed 状态返回 409 DELETE_CONFLICT；
- 保存与移动互斥：先保存后移动保留新正文且 version 连续；
- 先移动后保存（携带旧 ETag）返回 412，不把笔记写回旧 key。
（管理员互相降权并发已在 test_p1_07_last_admin_guard.py 覆盖。）
"""

from __future__ import annotations

import contextlib
import copy
import importlib.util
import io
import json
import sys
import threading
import time
import types
import unittest
from pathlib import Path
from typing import Any, Callable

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
from cloudjian_common import common, const, ddb_domains as ddbx  # noqa: E402


def _load(name: str, relative: str):
    spec = importlib.util.spec_from_file_location(name, ROOT / "src" / relative / "lambda_funtion.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


SAVE = _load("cj_p2_15_save", "cloudjian-put-notes_save")
DELETE = _load("cj_p2_15_delete", "cloudjian-delete-notes_delete")
MOVE = _load("cj_p2_15_move", "cloudjian-post-notes_move")

OWNER = "01JCG4A9P3R5S7W9W1Y3Z5B7C1"
NOTE_ID = "01ARZ3NDEKTSV4RRFFQ69G5FAV"
TARGET = "target"


def _etag_eq(left: str | None, right: str | None) -> bool:
    if left is None or right is None:
        return False
    return left == right or str(left).strip('"') == str(right).strip('"')


class MemoryLocks:
    def __init__(self):
        self._mu = threading.Lock()
        self._locks: dict[str, dict[str, Any]] = {}

    def acquire(self, lock_key: str, job: dict[str, Any], ttl_sec: int) -> dict[str, Any] | None:
        now_ms = int(time.time() * 1000)
        with self._mu:
            current = self._locks.get(lock_key)
            if current and int(current.get("expires_at") or 0) > now_ms:
                return copy.deepcopy(current)
            self._locks[lock_key] = {
                "lock_key": lock_key,
                "job": copy.deepcopy(dict(job)),
                "expires_at": now_ms + int(ttl_sec) * 1000,
            }
            return None

    def release(self, lock_key: str, job_id: str) -> None:
        with self._mu:
            current = self._locks.get(lock_key)
            if not current:
                return
            job = current.get("job") if isinstance(current.get("job"), dict) else {}
            if str(job.get("job_id") or "") == str(job_id):
                self._locks.pop(lock_key, None)


class NoteHarness:
    def __init__(self):
        self.mu = threading.RLock()
        self.objects: dict[str, dict[str, Any]] = {}
        self.row: dict[str, Any] | None = None
        self.etag_seq = 2
        self.clock = 1000
        self.locks = MemoryLocks()
        self.hook: Callable[[str, dict[str, Any]], None] | None = None
        self.key0 = common.note_key(OWNER, "", "slug")
        fm = {
            "note_id": NOTE_ID,
            "title": "Title",
            "slug": "slug",
            "category": "",
            "version": 1,
            "created_at": 100,
            "updated_at": 200,
            "tags": [],
            "lang": "zh",
            "contributors": [OWNER],
        }
        doc = common.render_document(fm, "old body")
        self.objects[self.key0] = {"data": doc.encode("utf-8"), "etag": '"e1"'}
        self.row = common.note_index_row(
            OWNER,
            {"note_id": NOTE_ID, "key": self.key0, "category_path": "", "slug": "slug"},
            fm,
            len(doc.encode("utf-8")),
            links=[],
            files=[],
        )
        self.row["state"] = const.TARGET_ACTIVE

    def put_bytes(
        self,
        key: str,
        data: bytes,
        content_type: str = const.JSON_CONTENT_TYPE,
        if_match: str | None = None,
        if_none_match: bool = False,
        tags: Any = None,
        cache_control: str | None = None,
        metadata: Any = None,
    ) -> str:
        hook = self.hook
        if hook is not None:
            hook(key, {"if_match": if_match, "if_none_match": if_none_match})
        with self.mu:
            current = self.objects.get(key)
            if if_none_match and current is not None:
                raise common.S3Conflict(key)
            if if_match is not None:
                if current is None or not _etag_eq(if_match, current.get("etag")):
                    raise common.S3Conflict(key)
            etag = f'"e{self.etag_seq}"'
            self.etag_seq += 1
            self.objects[key] = {"data": bytes(data), "etag": etag}
            return etag

    def head(self, key: str):
        with self.mu:
            current = self.objects.get(key)
            if not current:
                return None
            return {"etag": current["etag"], "content_length": len(current["data"])}

    def delete(self, key: str, missing_ok: bool = True):
        with self.mu:
            self.objects.pop(key, None)

    def get_note_map(self, owner_uuid: str, note_id: str, generation: str | None = None):
        with self.mu:
            return copy.deepcopy(self.row)

    def get_note(self, owner_uuid: str, note_id: str, missing_ok: bool = True, generation: str | None = None):
        with self.mu:
            row = copy.deepcopy(self.row)
            if not row or row.get("state") != const.TARGET_ACTIVE:
                return None
            obj = self.objects.get(str(row.get("key") or ""))
            if not obj:
                return None
            fm, body = common.document_from_bytes(obj["data"])
            return row, fm, body, obj["data"].decode("utf-8"), obj["etag"]

    def update_index_row(
        self,
        user_uuid: str,
        row: dict[str, Any],
        expected_version: int | None = None,
        expected_state: str | None = None,
        expected_key: str | None = None,
        generation: str | None = None,
    ) -> bool:
        with self.mu:
            current = self.row
            if not current:
                return False
            if expected_version is not None and int(current.get("version") or 0) != int(expected_version):
                return False
            if expected_state is not None and str(current.get("state") or "") != str(expected_state):
                return False
            if expected_key is not None and str(current.get("key") or "") != str(expected_key):
                return False
            new_row = copy.deepcopy(row)
            new_row["active_share_count"] = int(current.get("active_share_count") or 0)
            self.row = new_row
            return True

    def restore(self, key: str, old_text: str, expected_etag: str | None) -> bool:
        if not key or expected_etag is None:
            return False
        try:
            self.put_bytes(key, old_text.encode("utf-8"), if_match=expected_etag)
            return True
        except Exception:
            return False

    def now_ms(self) -> int:
        with self.mu:
            self.clock += 1
            return self.clock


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

    def invoke(self, module, event):
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            response = module.handler(event, None)
        lines = [json.loads(line) for line in buf.getvalue().splitlines() if line.strip()]
        return response, lines[-1] if lines else {}


class ConcurrencyTestBase(PatchCase):
    def setUp(self):
        super().setUp()
        self.h = NoteHarness()
        self.patch(common, "auth_guard", lambda event, **kw: {"user_uuid": OWNER})
        self.patch(common, "find_note_owner", lambda caller, note_id: OWNER if note_id == NOTE_ID else None)
        self.patch(common, "note_job_conflict", lambda owner, note_id: None)
        self.patch(common, "dir_job_conflict", lambda owner, path: None)
        self.patch(common, "rebuild_conflict", lambda owner: None)
        self.patch(common, "active_index_generation", lambda owner: "0")
        self.patch(common, "public_index_write_generation", lambda: "0")
        self.patch(common, "now_ms", self.h.now_ms)
        self.patch(common, "put_bytes", self.h.put_bytes)
        self.patch(common, "head", self.h.head)
        self.patch(common, "delete", self.h.delete)
        self.patch(common, "get_note_map", self.h.get_note_map)
        self.patch(common, "get_note", self.h.get_note)
        self.patch(common, "update_index_row", self.h.update_index_row)
        self.patch(common, "restore_object_document", self.h.restore)
        self.patch(common, "require_note_access", lambda *a, **k: "owner")
        self.patch(common, "save_version_snapshot", lambda *a, **k: (True, "ts"))
        self.patch(common, "write_search_update", lambda *a, **k: None)
        self.patch(common, "write_search_delete", lambda *a, **k: None)
        self.patch(common, "write_public_search_update", lambda *a, **k: None)
        self.patch(common, "write_public_search_delete", lambda *a, **k: None)
        self.patch(common, "write_public_search_upsert", lambda *a, **k: None)
        self.patch(common, "read_refs", lambda owner, generation=None: {"refs": {}})
        self.patch(common, "write_refs", lambda *a, **k: None)
        self.patch(common, "sync_note_asset_refs", lambda *a, **k: True)
        self.patch(common, "asset_placeholders", lambda body: [])
        self.patch(common, "parse_wiki_links", lambda body: [])
        self.patch(common, "parse_file_refs", lambda body: [])
        self.patch(common, "dir_exists", lambda owner, path: True)
        self.patch(common, "validate_category_path", lambda value, code=None: str(value or ""))
        self.patch(ddbx, "acquire_lock", self.h.locks.acquire)
        self.patch(ddbx, "release_lock", self.h.locks.release)

    def save_event(self, content: str, if_match: str | None = '"e1"'):
        headers = {"If-Match": if_match} if if_match is not None else {}
        return {
            "headers": headers,
            "pathParameters": {"note_id": NOTE_ID},
            "body": json.dumps({"content": content, "title": "Title"}),
        }

    def delete_event(self, if_match: str | None = '"e1"'):
        headers = {"If-Match": if_match} if if_match is not None else {}
        return {"headers": headers, "pathParameters": {"note_id": NOTE_ID}}

    def move_event(self, target: str = TARGET):
        return {
            "headers": {},
            "pathParameters": {"note_id": NOTE_ID},
            "body": json.dumps({"category_path": target}),
        }

    def body_of(self, response):
        return json.loads(response["body"])

    def run_concurrent(self, first_fn, second_fn, hook):
        entered = threading.Event()
        release = threading.Event()

        def wrapped_hook(key, kwargs):
            hook(entered, release, key, kwargs)

        self.h.hook = wrapped_hook
        results: dict[str, tuple[dict[str, Any], dict[str, Any]]] = {}

        def run_first():
            results["first"] = self.invoke(*first_fn())

        def run_second():
            results["second"] = self.invoke(*second_fn())

        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            t1 = threading.Thread(target=run_first)
            t2 = threading.Thread(target=run_second)
            t1.start()
            self.assertTrue(entered.wait(3), "first request did not enter critical section")
            t2.start()
            time.sleep(0.15)
            self.assertTrue(t2.is_alive(), "second request should wait for note write lock")
            self.assertNotIn("second", results)
            release.set()
            t1.join(5)
            t2.join(5)
        self.assertFalse(t1.is_alive())
        self.assertFalse(t2.is_alive())
        return results["first"], results["second"]

    def object_body(self, key: str) -> str:
        obj = self.h.objects[key]
        _fm, body = common.document_from_bytes(obj["data"])
        return body


class SaveDeleteConcurrencyTest(ConcurrencyTestBase):
    def test_save_blocks_concurrent_delete_with_stale_etag(self):
        def hook(entered, release, key, kwargs):
            if key == self.h.key0 and kwargs.get("if_match") is not None and not entered.is_set():
                entered.set()
                release.wait(5)

        first, second = self.run_concurrent(
            lambda: (SAVE, self.save_event("new content", '"e1"')),
            lambda: (DELETE, self.delete_event('"e1"')),
            hook,
        )
        self.assertEqual(first[0]["statusCode"], 200)
        self.assertEqual(second[0]["statusCode"], 412)
        self.assertEqual(self.body_of(second[0])["error_message"], const.ERRORS["NOTE_CONFLICT"][1])
        self.assertEqual(self.h.row["state"], const.TARGET_ACTIVE)
        self.assertEqual(self.h.row["version"], 2)
        self.assertEqual(self.object_body(self.h.key0), "new content")
        self.assertNotIn(common.trash_key(OWNER, NOTE_ID), self.h.objects)

    def test_delete_blocks_concurrent_save_and_save_sees_trashed(self):
        trash_key = common.trash_key(OWNER, NOTE_ID)

        def hook(entered, release, key, kwargs):
            if key == trash_key and kwargs.get("if_none_match") and not entered.is_set():
                entered.set()
                release.wait(5)

        first, second = self.run_concurrent(
            lambda: (DELETE, self.delete_event('"e1"')),
            lambda: (SAVE, self.save_event("late save", '"e1"')),
            hook,
        )
        self.assertEqual(first[0]["statusCode"], 200)
        self.assertEqual(second[0]["statusCode"], 409)
        self.assertEqual(self.body_of(second[0])["error_message"], const.ERRORS["DELETE_CONFLICT"][1])
        self.assertEqual(self.h.row["state"], const.TARGET_TRASHED)
        self.assertNotIn(self.h.key0, self.h.objects)
        self.assertIn(trash_key, self.h.objects)
        self.assertNotIn("late save", self.object_body(trash_key))


class SaveMoveConcurrencyTest(ConcurrencyTestBase):
    def test_save_then_move_preserves_saved_content_and_version(self):
        new_key = common.note_key(OWNER, TARGET, "slug")

        def hook(entered, release, key, kwargs):
            if key == self.h.key0 and kwargs.get("if_match") is not None and not entered.is_set():
                entered.set()
                release.wait(5)

        first, second = self.run_concurrent(
            lambda: (SAVE, self.save_event("new content", '"e1"')),
            lambda: (MOVE, self.move_event(TARGET)),
            hook,
        )
        self.assertEqual(first[0]["statusCode"], 200)
        self.assertEqual(second[0]["statusCode"], 200)
        self.assertEqual(self.h.row["state"], const.TARGET_ACTIVE)
        self.assertEqual(self.h.row["category_path"], TARGET)
        self.assertEqual(self.h.row["key"], new_key)
        self.assertEqual(self.h.row["version"], 3)
        self.assertEqual(self.object_body(new_key), "new content")
        self.assertNotIn(self.h.key0, self.h.objects)

    def test_move_then_stale_save_returns_conflict_without_reverting(self):
        new_key = common.note_key(OWNER, TARGET, "slug")

        def hook(entered, release, key, kwargs):
            if key == new_key and kwargs.get("if_none_match") and not entered.is_set():
                entered.set()
                release.wait(5)

        first, second = self.run_concurrent(
            lambda: (MOVE, self.move_event(TARGET)),
            lambda: (SAVE, self.save_event("stale save", '"e1"')),
            hook,
        )
        self.assertEqual(first[0]["statusCode"], 200)
        self.assertEqual(second[0]["statusCode"], 412)
        self.assertEqual(self.body_of(second[0])["error_message"], const.ERRORS["NOTE_CONFLICT"][1])
        self.assertEqual(self.h.row["state"], const.TARGET_ACTIVE)
        self.assertEqual(self.h.row["category_path"], TARGET)
        self.assertEqual(self.h.row["key"], new_key)
        self.assertEqual(self.h.row["version"], 2)
        self.assertEqual(self.object_body(new_key), "old body")
        self.assertNotIn(self.h.key0, self.h.objects)


if __name__ == "__main__":
    unittest.main()
