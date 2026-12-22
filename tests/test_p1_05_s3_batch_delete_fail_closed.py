"""P1-05 S3 DeleteObjects 逐键失败失败关闭回归测试。

覆盖：
- common.delete_many 检查 DeleteObjects 响应 Errors，非空即抛 S3BatchDeleteError，
  异常消息不泄露完整对象 key；空 Errors / 无 Errors 才成功；
- 1000 键分批，任一批出现 Errors 即停止后续批次；
- delete_user 的 S3 阶段批删失败不累加 objects_deleted、不推进 cursor，
  运行级重试耗尽后 failed 且不进入 DDB / Cognito / 注册表清理；
- purge_* / delete_dir 的单篇版本批删失败时不删除正文、回收站、笔记表项等元数据；
- 索引重建先清 S3 search/ 再清 DDB，批删失败不先删 DDB 元数据；
- 搜索段合并两阶段 pending 标记：批删失败不写最终水位，下一轮只重试删除已并入
  base 的待删段，不重新回放旧段；
- 导出临时对象清理失败记录 export_cleanup_failed 软字段且仍完成导出。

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
MAINT_SRC = str(ROOT / "src" / "cloudjian-maintenance")
if MAINT_SRC not in sys.path:
    sys.path.insert(0, MAINT_SRC)

from cloudjian_common import common, const, ddb, ddb_domains  # noqa: E402


def _load_route(name: str, relative: str):
    path = ROOT / "src" / relative / "lambda_funtion.py"
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


JOBS_MOD = _load_route("cj_p1_05_jobs_run", "cloudjian-jobs_run")
MAINT_MOD = _load_route("cj_p1_05_maintenance", "cloudjian-maintenance")

OWNER_UUID = "01JCG4A9P3R5S7W9W1Y3Z5B7C1"
TARGET_UUID = "01JCG4A9P3R5S7W9W1Y3Z5B7C3"
NOTE_ID = "01JCG4A9P3R5S7W9W1Y3Z5B7C4"
JOB_ID = "01JCH6C1R5T7W9W1Y3A5B7C9D7"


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


class FakeS3:
    def __init__(self, responses: list[dict[str, Any]] | None = None, error: Exception | None = None):
        self.responses = list(responses or [])
        self.error = error
        self.calls: list[dict[str, Any]] = []

    def delete_objects(self, **kwargs):
        self.calls.append(copy.deepcopy(kwargs))
        if self.error is not None:
            raise self.error
        if self.responses:
            return self.responses.pop(0)
        return {}


class DeleteManyTest(PatchCase):
    def _fake_client(self, fake: FakeS3):
        self.patch(common, "s3", lambda: fake)
        self.patch(common, "bucket", lambda: "test-bucket")

    def test_errors_raise_key_safe_exception(self):
        fake = FakeS3(
            responses=[
                {
                    "Errors": [
                        {"Key": "users/secret-owner/notes/private.md", "Code": "AccessDenied", "Message": "denied"},
                        {"Key": "users/secret-owner/files/other", "Code": "InternalError"},
                        {"Key": "users/secret-owner/files/x", "Code": "AccessDenied"},
                    ]
                }
            ]
        )
        self._fake_client(fake)
        with self.assertRaises(common.S3BatchDeleteError) as ctx:
            common.delete_many(["users/secret-owner/notes/private.md"])
        exc = ctx.exception
        self.assertEqual(exc.failed_count, 3)
        self.assertEqual(exc.error_codes, ("AccessDenied", "InternalError"))
        self.assertNotIn("secret-owner", str(exc))
        self.assertIn("3", str(exc))
        self.assertEqual(len(fake.calls), 1)
        self.assertEqual(fake.calls[0]["Bucket"], "test-bucket")
        self.assertTrue(fake.calls[0]["Delete"]["Quiet"])
        self.assertEqual(fake.calls[0]["Delete"]["Objects"], [{"Key": "users/secret-owner/notes/private.md"}])

    def test_empty_or_missing_errors_success_and_dedupe(self):
        fake = FakeS3(responses=[{"Errors": []}, {}])
        self._fake_client(fake)
        common.delete_many(["a", "", "a", "b"])
        self.assertEqual(fake.calls[0]["Delete"]["Objects"], [{"Key": "a"}, {"Key": "b"}])
        common.delete_many([])
        self.assertEqual(len(fake.calls), 1)
        common.delete_many(["c"])
        self.assertEqual(len(fake.calls), 2)

    def test_chunks_of_1000_stop_after_first_error_batch(self):
        fake = FakeS3(
            responses=[
                {"Errors": []},
                {"Errors": [{"Key": "k1001", "Code": "AccessDenied"}]},
                {"Errors": []},
            ]
        )
        self._fake_client(fake)
        keys = [f"k{i}" for i in range(2500)]
        with self.assertRaises(common.S3BatchDeleteError):
            common.delete_many(keys)
        self.assertEqual(len(fake.calls), 2)
        self.assertEqual(len(fake.calls[0]["Delete"]["Objects"]), 1000)
        self.assertEqual(len(fake.calls[1]["Delete"]["Objects"]), 1000)

    def test_client_error_propagates(self):
        class FakeClientError(Exception):
            pass

        fake = FakeS3(error=FakeClientError("network"))
        self._fake_client(fake)
        with self.assertRaises(FakeClientError):
            common.delete_many(["a"])


class DeleteUserBatchDeleteFailClosedTest(PatchCase):
    def _base_job(self, attempts: int = 0):
        return {
            "job_id": JOB_ID,
            "owner_uuid": TARGET_UUID,
            "type": "delete_user",
            "status": const.JOB_STATUS_RUNNING,
            "attempts": attempts,
            "cursor": {
                "phase": "objects",
                "counts": {
                    "objects": 7,
                    "notes": 0,
                    "dirs": 0,
                    "shares": 0,
                    "jobs": 0,
                    "shares_revoked": 2,
                },
            },
            "result": {},
            "error": {},
        }

    def _setup(self, attempts: int = 0):
        job = self._base_job(attempts)
        state = {
            "job": job,
            "updates": [],
            "invokes": [],
            "released": [],
            "cleanup": [],
        }

        def update_job_fields(current, fields):
            state["updates"].append(copy.deepcopy(fields))
            updated = copy.deepcopy(current)
            updated.update(copy.deepcopy(fields))
            state["job"] = updated
            return updated

        def invoke(job_id, reason, owner):
            state["invokes"].append((job_id, reason, owner))

        def release_lock(owner, lock_value, job_id):
            state["released"].append((owner, lock_value, job_id))

        self.patch(common, "get_job", lambda owner, job_id: copy.deepcopy(state["job"]))
        self.patch(common, "update_job_fields", update_job_fields)
        self.patch(common, "invoke_job_worker", invoke)
        self.patch(common, "release_lock", release_lock)
        self.patch(common, "list_all", lambda prefix, **kw: [
            {"key": "users/u/notes/a.md"},
            {"key": "users/u/trash/b.md"},
            {"key": "exports/u/job/_zip/part"},
        ])
        self.patch(
            common,
            "delete_many",
            lambda keys: (_ for _ in ()).throw(
                common.S3BatchDeleteError([{"Key": keys[0], "Code": "AccessDenied"}])
            ),
        )
        for name in ("delete_registry_row", "delete"):
            self.patch(common, name, lambda *a, _n=name, **k: state["cleanup"].append(_n))
        self.patch(ddb, "delete_notes_for_owner_batch", lambda owner, limit: (state["cleanup"].append("notes"), 0)[1])
        self.patch(ddb_domains, "delete_dirs_for_owner_batch", lambda owner, limit: (state["cleanup"].append("dirs"), 0)[1])
        self.patch(ddb_domains, "delete_shares_for_user_batch", lambda owner, limit: (state["cleanup"].append("shares"), 0)[1])
        self.patch(ddb_domains, "delete_jobs_for_owner_batch", lambda owner, **kw: (state["cleanup"].append("jobs"), 0)[1])
        self.patch(ddb_domains, "delete_all_file_items", lambda owner: state["cleanup"].append("files"))
        self.patch(ddb_domains, "delete_profile_item", lambda owner: state["cleanup"].append("profile"))
        self.patch(ddb_domains, "delete_username_item", lambda username: state["cleanup"].append("username"))
        return state

    def test_objects_batch_error_retries_without_advancing_counts_or_cleanup(self):
        state = self._setup(attempts=0)
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            result = JOBS_MOD._handle({"job_id": JOB_ID, "reason": "continue", "user_uuid": TARGET_UUID}, None)
        self.assertEqual(result, {"ok": True})
        self.assertEqual(state["cleanup"], [])
        self.assertEqual(state["updates"], [{"attempts": 1}])
        self.assertEqual(state["invokes"], [(JOB_ID, "continue", TARGET_UUID)])
        self.assertEqual(state["released"], [])
        logs = [json.loads(line) for line in buf.getvalue().splitlines() if line.strip()]
        retry_log = next(line for line in logs if line.get("retrying"))
        self.assertEqual(retry_log["reason"], "S3BatchDeleteError")
        self.assertNotIn("users/u", buf.getvalue())

    def test_objects_batch_error_exhaustion_fails_without_ddb_or_cognito_cleanup(self):
        state = self._setup(attempts=2)
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            result = JOBS_MOD._handle({"job_id": JOB_ID, "reason": "continue", "user_uuid": TARGET_UUID}, None)
        self.assertEqual(result, {"ok": False})
        self.assertEqual(state["cleanup"], [])
        self.assertEqual(len(state["updates"]), 1)
        fields = state["updates"][0]
        self.assertEqual(fields["status"], const.JOB_STATUS_FAILED)
        self.assertEqual(fields["attempts"], 3)
        self.assertNotIn("cursor", fields)
        self.assertEqual(fields["error"]["code"], "JOB_FAILED")
        self.assertEqual(len(state["released"]), 1)
        self.assertEqual(state["invokes"], [])
        self.assertIn("S3BatchDeleteError", buf.getvalue())
        self.assertNotIn("users/u", buf.getvalue())


class PurgeAndRebuildFailClosedTest(PatchCase):
    def test_purge_versions_batch_error_stops_before_body_versions_and_metadata(self):
        calls: list[str] = []
        self.patch(common, "list_all", lambda prefix, **kw: [
            {"key": f"{prefix}01JCG4A9P3R5S7W9W1Y3Z5B7C9.md", "size": 12}
        ])
        self.patch(
            common,
            "delete_many",
            lambda keys: (_ for _ in ()).throw(
                common.S3BatchDeleteError([{"Key": keys[0], "Code": "AccessDenied"}])
            ),
        )
        for name in (
            "get_note_map",
            "get_object",
            "delete",
            "write_search_delete",
            "write_public_search_delete",
            "revoke_publink",
            "delete_note_map",
            "mark_index_deleted",
        ):
            self.patch(common, name, lambda *a, _n=name, **k: calls.append(_n))
        with self.assertRaises(common.S3BatchDeleteError):
            JOBS_MOD._purge_one_locked(OWNER_UUID, NOTE_ID, {"refs": {}})
        self.assertEqual(calls, [])

    def test_rebuild_reset_user_deletes_search_first_and_keeps_ddb_on_s3_error(self):
        calls: list[str] = []
        self.patch(common, "list_all", lambda prefix, **kw: [{"key": f"{prefix}base/00.parquet"}])
        self.patch(
            common,
            "delete_many",
            lambda keys: (_ for _ in ()).throw(
                common.S3BatchDeleteError([{"Key": keys[0], "Code": "AccessDenied"}])
            ),
        )
        self.patch(common, "clear_ddb_notes", lambda *args, **kwargs: calls.append("clear_ddb_notes"))
        self.patch(common, "write_refs", lambda *args, **kwargs: calls.append("write_refs"))
        self.patch(
            ddb_domains,
            "delete_trashed_dirs",
            lambda *args, **kwargs: calls.append("delete_trashed_dirs"),
        )
        with self.assertRaises(common.S3BatchDeleteError):
            JOBS_MOD._rebuild_reset_user(OWNER_UUID, "G1")
        self.assertEqual(calls, [])

    def test_reset_public_index_clears_pending_marker_and_batch_errors_stop(self):
        calls: list[str] = []
        self.patch(common, "public_index_active_generation", lambda: const.DEFAULT_INDEX_GENERATION)
        self.patch(common, "delete", lambda key, missing_ok=True: calls.append(f"delete:{key}"))
        self.patch(
            common,
            "list_all",
            lambda prefix, **kw: [{"key": f"{prefix}part.parquet"}] if prefix.endswith("segments/") else [],
        )
        self.patch(
            common,
            "delete_many",
            lambda keys: (_ for _ in ()).throw(
                common.S3BatchDeleteError([{"Key": keys[0], "Code": "AccessDenied"}])
            ),
        )
        with self.assertRaises(common.S3BatchDeleteError):
            JOBS_MOD._reset_public_index(const.DEFAULT_INDEX_GENERATION)
        self.assertIn(f"delete:{common.public_index_compaction_pending_key()}", calls)
        self.assertIn(f"delete:{common.public_index_compaction_key()}", calls)

    def test_export_cleanup_error_records_soft_field_and_still_finishes(self):
        self.patch(common, "head", lambda key: {"etag": "e"})
        self.patch(common, "put_json", lambda *a, **k: "e")
        self.patch(common, "list_all", lambda prefix, **kw: [{"key": "exports/u/job/_zip/x"}])
        self.patch(
            common,
            "delete_many",
            lambda keys: (_ for _ in ()).throw(
                common.S3BatchDeleteError([{"Key": keys[0], "Code": "AccessDenied"}])
            ),
        )
        token = common.begin_log_capture()
        processed, failed, done, result = JOBS_MOD._export_finalize(
            OWNER_UUID,
            {"plan_len": 1, "exported": 1, "bytes": 10},
            "exports/u/job/bundle.zip",
            "exports/u/job/_manifest.json",
            "exports/u/job/_zip/",
            {const.TAG_RETENTION_KEY: const.TAG_RETENTION_1D},
            JOBS_MOD._Budget(None),
        )
        soft = common.end_log_capture(token)
        self.assertEqual((processed, failed, done), (0, [], True))
        self.assertEqual(result["exported"], 1)
        self.assertEqual(soft.get("export_cleanup_failed"), "S3BatchDeleteError")


class CompactionPendingMarkerTest(PatchCase):
    def test_batch_delete_error_keeps_watermark_and_retry_only_deletes_applied_segments(self):
        self.patch(common, "public_index_active_generation", lambda: const.DEFAULT_INDEX_GENERATION)
        compaction_key = common.public_index_compaction_key()
        pending_key = common.public_index_compaction_pending_key()
        segments_prefix = common.public_index_segments_prefix()
        segment_keys = [f"{segments_prefix}{i:026d}.parquet" for i in range(1, 51)]
        state: dict[str, Any] = {
            "json": {},
            "segments": {key: {} for key in segment_keys},
            "base": {},
            "delete_calls": [],
            "write_parquet_calls": [],
            "read_segment_keys": [],
        }
        first_failure = True

        def get_json(key, missing_ok=False):
            value = state["json"].get(key)
            if value is None:
                if missing_ok:
                    return None, None
                raise common.S3NotFound(key)
            return copy.deepcopy(value), '"etag"'

        def put_json(key, value, **kwargs):
            state["json"][key] = copy.deepcopy(value)
            return '"etag"'

        def delete(key, missing_ok=True):
            state["json"].pop(key, None)

        def list_all(prefix, **kwargs):
            if prefix == segments_prefix:
                return [{"key": key} for key in sorted(state["segments"])]
            return []

        def delete_many(keys):
            keys = list(keys)
            state["delete_calls"].append(keys)
            if first_failure:
                # 模拟 DeleteObjects 部分成功 + 逐键失败
                for key in keys[25:]:
                    state["segments"].pop(key, None)
                raise common.S3BatchDeleteError([{"Key": keys[0], "Code": "AccessDenied"}])
            for key in keys:
                state["segments"].pop(key, None)

        def read_parquet(key, columns=None, missing_ok=False):
            if key in state["segments"]:
                state["read_segment_keys"].append(key)
                idx = segment_keys.index(key)
                return [{"term": f"term{idx}", "note_id": f"n{idx}", "field": "body", "op": "upsert", "tf": 1}]
            return state["base"].get(key, [])

        def write_parquet(key, rows, **kwargs):
            state["write_parquet_calls"].append(key)
            state["base"][key] = copy.deepcopy(rows)
            return '"etag"'

        self.patch(common, "get_json", get_json)
        self.patch(common, "put_json", put_json)
        self.patch(common, "delete", delete)
        self.patch(common, "list_all", list_all)
        self.patch(common, "delete_many", delete_many)
        self.patch(common, "read_parquet", read_parquet)
        self.patch(common, "write_parquet", write_parquet)

        with self.assertRaises(common.S3BatchDeleteError):
            MAINT_MOD._compact_index(
                common.public_index_base_key,
                segments_prefix,
                compaction_key,
                "public_index",
            )
        # 批删失败：最终水位未写入，pending 标记保留完整待删段列表
        self.assertNotIn(compaction_key, state["json"])
        self.assertIn(pending_key, state["json"])
        self.assertEqual(state["json"][pending_key]["segment_keys"], segment_keys)
        self.assertEqual(len(state["segments"]), 25)
        writes_before_retry = len(state["write_parquet_calls"])
        reads_before_retry = len(state["read_segment_keys"])

        first_failure = False
        cleaned = MAINT_MOD._compact_index(
            common.public_index_base_key,
            segments_prefix,
            compaction_key,
            "public_index",
        )
        # 下一轮只重试删除尚未删净的已应用旧段，不重新读段回放、不重写 base
        self.assertEqual(cleaned, 25)
        self.assertEqual(len(state["segments"]), 0)
        self.assertEqual(state["delete_calls"][1], segment_keys[:25])
        self.assertEqual(len(state["write_parquet_calls"]), writes_before_retry)
        self.assertEqual(len(state["read_segment_keys"]), reads_before_retry)
        self.assertIn(compaction_key, state["json"])
        self.assertNotIn("segment_keys", state["json"][compaction_key])
        self.assertEqual(state["json"][compaction_key]["generation"], 1)
        self.assertNotIn(pending_key, state["json"])


if __name__ == "__main__":
    unittest.main()
