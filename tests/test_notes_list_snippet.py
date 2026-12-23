"""GET /notes include=snippet 回归测试。

摘要必须按索引行里的 `key` 直接读 S3 正文，不能逐条回查 DynamoDB：
`include=snippet` 一页 50 条时，逐条 get_note 会产生 100 次 GetItem，
在 Provisioned 低容量表上直接打满读容量并触发 500。
"""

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
from cloudjian_common import common, ddb  # noqa: E402


def _load_route(name: str, relative: str):
    path = ROOT / "src" / relative / "lambda_funtion.py"
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


NOTES_MOD = _load_route("cj_notes_list_snippet", "cloudjian-get-notes_list")
OWNER_UUID = "01JCG4A9P3R5S7W9W1Y3Z5B7C1"


def invoke(event):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        response = NOTES_MOD.handler(event, None)
    return response, json.loads(response["body"])


class NotesListSnippetTest(unittest.TestCase):
    def setUp(self):
        super().setUp()
        self._patches: list[tuple[Any, str, Any]] = []
        self.objects: dict[str, bytes] = {
            "users/u/notes/a.md": "---\ntitle: A\n---\n\n# 标题\n\n正文 **加粗** 内容".encode("utf-8"),
            "users/u/notes/b.md": b"\xff\xfe\x00bad",
        }
        self.rows = [
            self._row("N1", "users/u/notes/a.md"),
            self._row("N2", "users/u/notes/b.md"),
            self._row("N3", "users/u/notes/missing.md"),
        ]

        def get_note_item(*_args, **_kwargs):
            raise AssertionError("include=snippet 不应逐条回查 DynamoDB 笔记项")

        def query_notes(owner, category, limit, start, gen):
            return list(self.rows), None

        def get_object(key, missing_ok=False):
            if key not in self.objects:
                if missing_ok:
                    return None
                raise AssertionError(f"unexpected key: {key}")
            return {"body": self.objects[key]}

        self.patch(ddb, "get_note_item", get_note_item)
        self.patch(ddb, "query_notes", query_notes)
        self.patch(common, "get_object", get_object)
        self.patch(common, "active_index_generation", lambda owner: "0")
        self.patch(common, "list_outgoing_shares", lambda owner: [])
        self.patch(common, "attach_log", lambda event, **fields: None)
        self.patch(
            common,
            "auth_guard",
            lambda event, **kwargs: {
                "user_uuid": OWNER_UUID,
                "role": "user",
                "username": "u",
                "username_lower": "u",
                "claims": {},
            },
        )

    def tearDown(self):
        for obj, name, original in reversed(self._patches):
            setattr(obj, name, original)
        super().tearDown()

    def patch(self, obj, name: str, value: Any):
        self._patches.append((obj, name, getattr(obj, name)))
        setattr(obj, name, value)
        return value

    @staticmethod
    def _row(note_id: str, key: str) -> dict[str, Any]:
        return {
            "note_id": note_id,
            "owner_uuid": OWNER_UUID,
            "title": note_id,
            "slug": note_id.lower(),
            "category_path": "",
            "tags": [],
            "state": "active",
            "version": 1,
            "created_at": 1,
            "updated_at": 2,
            "key": key,
        }

    def _event(self) -> dict[str, Any]:
        return {
            "rawQueryString": "all=true&include=snippet&sort=updated&sort_dir=desc&page_size=50",
            "requestContext": {
                "requestId": "req-1",
                "authorizer": {"jwt": {"claims": {"sub": OWNER_UUID, "token_use": "access"}}},
            },
            "headers": {},
        }

    def test_snippet_reads_s3_by_index_key_without_dynamodb_lookup(self):
        response, body = invoke(self._event())
        self.assertEqual(response["statusCode"], 200)
        snippets = {item["note_id"]: item["snippet"] for item in body["body"]["items"]}
        self.assertEqual(snippets["N1"], "标题 正文 加粗 内容")
        # 损坏正文与缺失对象只影响该条摘要，不拖垮整页
        self.assertEqual(snippets["N2"], "")
        self.assertEqual(snippets["N3"], "")

    def test_snippet_truncates_to_160_chars(self):
        self.objects["users/u/notes/a.md"] = ("字" * 400).encode("utf-8")
        _response, body = invoke(self._event())
        snippet = body["body"]["items"][0]["snippet"]
        self.assertEqual(len(snippet), 160)


if __name__ == "__main__":
    unittest.main()
