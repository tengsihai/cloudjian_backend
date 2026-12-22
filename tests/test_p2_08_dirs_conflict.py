"""P2-08 PATCH /dirs 条件写与并发冲突回归测试。

覆盖：
- 写回 dir_meta 时携带读取到的 ETag（updated_at）做条件写；
- 冲突返回 412 DIR_CONFLICT 并带最新 ETag；客户端 If-Match 不匹配同样 412；
- 成功响应带新 ETag，updated_at 严格递增；
- 两个并发修改同一笔记本时只有一个成功，另一个 412，不丢更新。
"""

from __future__ import annotations

import contextlib
import copy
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
from cloudjian_common import common, const  # noqa: E402


def _load_route(name: str, relative: str):
    path = ROOT / "src" / relative / "lambda_funtion.py"
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


DIRS_MOD = _load_route("cj_p2_08_dirs_update", "cloudjian-patch-dirs_update")
OWNER_UUID = "01JCG4A9P3R5S7W9W1Y3Z5B7C1"


def invoke(event):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        response = DIRS_MOD.handler(event, None)
    lines = [json.loads(line) for line in buf.getvalue().splitlines() if line.strip()]
    return response, lines[-1] if lines else {}


def body_of(response):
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


class DirConditionalWriteTest(PatchCase):
    def setUp(self):
        super().setUp()
        self.now = 5000
        self.writes: list[dict[str, Any]] = []
        self.meta = {
            "path": "工作",
            "name": "工作",
            "icon": "📘",
            "description": "旧描述",
            "created_at": 1000,
            "updated_at": 2000,
        }
        self.patch(common, "auth_guard", lambda event, **kw: {"user_uuid": OWNER_UUID})
        self.patch(common, "rebuild_conflict", lambda owner: None)
        self.patch(common, "dir_job_conflict", lambda owner, path: None)
        self.patch(common, "now_ms", lambda: self.now)

        @contextlib.contextmanager
        def guard(owner, wait_sec=2.0):
            yield "online"

        self.patch(common, "rebuild_write_guard", guard)

    def event(self, body: dict[str, Any], if_match: str | None = None):
        headers = {"content-type": "application/json"}
        if if_match is not None:
            headers["If-Match"] = if_match
        return {"headers": headers, "body": json.dumps(body)}

    def test_success_passes_read_etag_and_returns_new_etag(self):
        def dir_meta(owner, path):
            return copy.deepcopy(self.meta), str(self.meta["updated_at"])

        def write_dir_meta(owner, path, meta, if_match=None, **kwargs):
            self.writes.append({"if_match": if_match, "meta": copy.deepcopy(meta)})
            self.meta = copy.deepcopy(meta)
            return str(meta["updated_at"])

        self.patch(common, "dir_meta", dir_meta)
        self.patch(common, "write_dir_meta", write_dir_meta)
        response, log = invoke(self.event({"path": "工作", "description": "新描述"}))
        self.assertEqual(response["statusCode"], 200)
        self.assertEqual(response["headers"]["ETag"], '"5000"')
        self.assertEqual(self.writes[0]["if_match"], "2000")
        self.assertEqual(self.writes[0]["meta"]["updated_at"], 5000)
        self.assertEqual(self.writes[0]["meta"]["description"], "新描述")
        self.assertEqual(log["dir_etag"], 5000)

    def test_updated_at_strictly_increases_when_clock_not_advancing(self):
        self.meta["updated_at"] = 5000

        def dir_meta(owner, path):
            return copy.deepcopy(self.meta), str(self.meta["updated_at"])

        def write_dir_meta(owner, path, meta, if_match=None, **kwargs):
            self.writes.append(copy.deepcopy(meta))
            self.meta = copy.deepcopy(meta)

        self.patch(common, "dir_meta", dir_meta)
        self.patch(common, "write_dir_meta", write_dir_meta)
        response, _log = invoke(self.event({"path": "工作", "icon": "📗"}))
        self.assertEqual(response["statusCode"], 200)
        self.assertEqual(response["headers"]["ETag"], '"5001"')
        self.assertEqual(self.writes[0]["updated_at"], 5001)

    def test_conditional_write_conflict_returns_412_with_latest_etag(self):
        latest_meta = dict(self.meta, updated_at=7777, description="别人写的")
        reads = [
            (copy.deepcopy(self.meta), "2000"),
            (copy.deepcopy(latest_meta), "7777"),
        ]

        def dir_meta(owner, path):
            return reads.pop(0)

        def write_dir_meta(owner, path, meta, if_match=None, **kwargs):
            raise common.S3Conflict("dir meta conflict")

        self.patch(common, "dir_meta", dir_meta)
        self.patch(common, "write_dir_meta", write_dir_meta)
        response, _log = invoke(self.event({"path": "工作", "description": "我的描述"}))
        self.assertEqual(response["statusCode"], 412)
        self.assertEqual(response["headers"]["ETag"], '"7777"')
        self.assertEqual(body_of(response)["error_message"], const.ERRORS["DIR_CONFLICT"][1])

    def test_client_if_match_mismatch_returns_412_without_writing(self):
        self.patch(common, "dir_meta", lambda owner, path: (copy.deepcopy(self.meta), "2000"))
        self.patch(common, "write_dir_meta", lambda *a, **k: self.writes.append(k))
        response, _log = invoke(self.event({"path": "工作", "icon": "📗"}, if_match='"1999"'))
        self.assertEqual(response["statusCode"], 412)
        self.assertEqual(response["headers"]["ETag"], '"2000"')
        self.assertEqual(self.writes, [])

    def test_client_if_match_matching_succeeds(self):
        def dir_meta(owner, path):
            return copy.deepcopy(self.meta), str(self.meta["updated_at"])

        def write_dir_meta(owner, path, meta, if_match=None, **kwargs):
            self.writes.append(if_match)
            self.meta = copy.deepcopy(meta)

        self.patch(common, "dir_meta", dir_meta)
        self.patch(common, "write_dir_meta", write_dir_meta)
        response, _log = invoke(self.event({"path": "工作", "icon": "📗"}, if_match='"2000"'))
        self.assertEqual(response["statusCode"], 200)
        self.assertEqual(self.writes, ["2000"])

    def test_concurrent_edits_serialize_with_one_conflict(self):
        store = {"meta": copy.deepcopy(self.meta)}
        lock = threading.Lock()
        barrier = threading.Barrier(2)

        def dir_meta(owner, path):
            with lock:
                meta = copy.deepcopy(store["meta"])
            return meta, str(meta["updated_at"])

        def write_dir_meta(owner, path, meta, if_match=None, **kwargs):
            barrier.wait(timeout=3)
            with lock:
                current = store["meta"]["updated_at"]
                if if_match is None or str(current) != str(if_match):
                    raise common.S3Conflict("conflict")
                store["meta"] = copy.deepcopy(meta)

        self.patch(common, "dir_meta", dir_meta)
        self.patch(common, "write_dir_meta", write_dir_meta)

        results: list[dict[str, Any]] = []
        results_lock = threading.Lock()

        def run(icon: str):
            response, _log = invoke(self.event({"path": "工作", "icon": icon}))
            with results_lock:
                results.append(response)

        threads = [threading.Thread(target=run, args=(icon,)) for icon in ("📗", "📕")]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(5)
        statuses = sorted(r["statusCode"] for r in results)
        self.assertEqual(statuses, [200, 412])
        self.assertIn("description", store["meta"])
        # 成功请求的 ETag 与落库版本一致
        success = next(r for r in results if r["statusCode"] == 200)
        self.assertEqual(success["headers"]["ETag"], f'"{store["meta"]["updated_at"]}"')


class DirMetaHelperTest(PatchCase):
    def test_dir_meta_returns_zero_etag_and_write_uses_expected_updated_at(self):
        calls: list[dict[str, Any]] = []

        self.patch(
            common.ddbx,
            "get_dir_item",
            lambda owner, path: {"updated_at": 0, "path": path, "name": path, "state": "active"},
        )
        meta, etag = common.dir_meta(OWNER_UUID, "工作")
        self.assertEqual(etag, "0")
        self.assertEqual(meta["updated_at"], 0)

        def put_dir_meta(owner, meta, **kwargs):
            calls.append(kwargs)
            return True

        self.patch(common.ddbx, "put_dir_meta", put_dir_meta)
        common.write_dir_meta(OWNER_UUID, "工作", {"path": "工作", "updated_at": 1}, if_match="0")
        self.assertEqual(calls[0]["expected_updated_at"], 0)
        common.write_dir_meta(OWNER_UUID, "工作", {"path": "工作", "updated_at": 2}, if_match='"1"')
        self.assertEqual(calls[1]["expected_updated_at"], 1)


if __name__ == "__main__":
    unittest.main()
