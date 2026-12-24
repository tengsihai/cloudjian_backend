"""GET /trash 回收站列表回归测试。

验证回收站笔记 Frontmatter 并发读取、操作者名称复用当前用户、以及
has_children / 合成父目录逻辑不依赖串行 S3 读取。
"""

from __future__ import annotations

import contextlib
import importlib.util
import io
import json
import sys
import threading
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
from cloudjian_common import common, ddb_domains as ddbx  # noqa: E402

TRASH_MOD = None
OWNER_UUID = "{{SECRET_4z3m7q9k}}"


def _load_route():
    global TRASH_MOD
    if TRASH_MOD is None:
        path = ROOT / "src" / "cloudjian-get-trash_list" / "lambda_funtion.py"
        spec = importlib.util.spec_from_file_location("cj_trash_list_parallel", path)
        TRASH_MOD = importlib.util.module_from_spec(spec)
        sys.modules[spec.name] = TRASH_MOD
        spec.loader.exec_module(TRASH_MOD)
    return TRASH_MOD


def _doc(note_id: str, category: str, slug: str, deleted_by: str = OWNER_UUID) -> bytes:
    return (
        "---\n"
        f"note_id: {note_id}\n"
        f"original_category: {category}\n"
        f"original_slug: {slug}\n"
        "trashed_at: 1000\n"
        "purge_after: 2000\n"
        f"deleted_by: {deleted_by}\n"
        "---\n\nbody"
    ).encode("utf-8")


class TrashListParallelTest(unittest.TestCase):
    def setUp(self):
        self._patches: list[tuple[Any, str, Any]] = []
        self.objects: dict[str, bytes] = {}
        self.registry_calls: list[str] = []

    def tearDown(self):
        for obj, name, original in reversed(self._patches):
            setattr(obj, name, original)
        super().tearDown()

    def patch(self, obj: Any, name: str, value: Any) -> Any:
        self._patches.append((obj, name, getattr(obj, name)))
        setattr(obj, name, value)
        return value

    def _event(self) -> dict[str, Any]:
        return {
            "rawQueryString": "depth=3",
            "requestContext": {
                "requestId": "req-trash",
                "authorizer": {"jwt": {"claims": {"sub": OWNER_UUID, "token_use": "access"}}},
            },
            "headers": {},
        }

    def _setup_common(self, notes: list[tuple[str, str, str]], dirs: list[dict[str, Any]]):
        self.patch(
            common,
            "auth_guard",
            lambda event, **kwargs: {
                "user_uuid": OWNER_UUID,
                "role": "user",
                "username": "alice",
                "username_lower": "alice",
                "claims": {},
            },
        )
        self.patch(common, "now_ms", lambda: 1500)
        self.patch(common, "s3", lambda: object())
        self.patch(common, "list_all", lambda prefix: [{"key": f"users/{OWNER_UUID}/trash/{note_id}.md"} for note_id, _, _ in notes])
        self.patch(
            common,
            "registry_row",
            lambda uid: self.registry_calls.append(uid) or {"username": "external"},
        )
        self.patch(ddbx, "query_trashed_dirs", lambda owner, generation=None: dirs)

        barrier = threading.Barrier(max(1, len(notes)), timeout=2)
        lock = threading.Lock()
        active = 0
        max_active = 0

        def get_object(key, missing_ok=False):
            nonlocal active, max_active
            with lock:
                active += 1
                max_active = max(max_active, active)
            try:
                barrier.wait()
                if key not in self.objects:
                    return None
                return {"body": self.objects[key]}
            finally:
                with lock:
                    active -= 1

        self.patch(common, "get_object", get_object)
        return lambda: max_active

    def test_reads_notes_concurrently_and_reuses_caller_name(self):
        notes = [("N1", "Work", "a"), ("N2", "Work/Sub", "b")]
        for note_id, category, slug in notes:
            self.objects[f"users/{OWNER_UUID}/trash/{note_id}.md"] = _doc(note_id, category, slug)
        dirs = [{"path": "Work", "trashed_at": 900, "deleted_by": OWNER_UUID, "purge_after": 1900}]
        max_active = self._setup_common(notes, dirs)
        module = _load_route()

        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            response = module.handler(self._event(), None)

        self.assertEqual(response["statusCode"], 200)
        payload = json.loads(response["body"])["body"]
        items = {item["path"]: item for item in payload["items"]}
        self.assertEqual(payload["total"], 2)
        self.assertEqual(max_active(), 2)
        self.assertEqual(self.registry_calls, [])
        self.assertEqual(items["Work"]["operator_name"], "alice")
        self.assertTrue(items["Work"]["has_children"])
        self.assertTrue(items["Work/Sub"]["has_children"])
        self.assertEqual(items["Work/Sub/b"]["operator_name"], "alice")

    def test_corrupt_note_is_counted_and_external_operator_looked_up(self):
        notes = [("N1", "Work", "a"), ("N2", "Work", "b")]
        self.objects[f"users/{OWNER_UUID}/trash/N1.md"] = _doc("N1", "Work", "a", deleted_by="OTHER")
        self.objects[f"users/{OWNER_UUID}/trash/N2.md"] = b"---\nnote_id: N2\n---\nmissing path"
        self._setup_common(notes, [])
        module = _load_route()

        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            response = module.handler(self._event(), None)

        self.assertEqual(response["statusCode"], 200)
        payload = json.loads(response["body"])["body"]
        self.assertEqual(payload["total"], 1)
        self.assertEqual(self.registry_calls, ["OTHER"])
        self.assertEqual(payload["items"][0]["operator_name"], "external")


if __name__ == "__main__":
    unittest.main()
