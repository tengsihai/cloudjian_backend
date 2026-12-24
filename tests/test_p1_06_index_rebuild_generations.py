"""P1-06 索引重建 shadow generation / 指针切换 / 目标锁回归测试。

覆盖：
- 笔记行按 generation 写入不同 SK / GSI，在线更新条件包含 generation；
- 代际指针条件切换（历史无指针等价代际 0）、保留旧代际/previous_generation，rollback；
- 公开索引指针 building_generation 路由与条件切换、清理 building 标记；
- 清空/删除分页耗尽（超过历史 50 页上限）；
- 重建只清 shadow 代际，校验失败不切换 active 指针，断点恢复跳过已切换用户；
- 全量重建公开 shadow 构建与指针切换；单用户公开 staging 应用；
- 在线写路径携带 active/public generation，目标用户重建锁存在时返回 409 JOB_RUNNING。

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


JOBS_MOD = _load_route("cj_p1_06_jobs_run", "cloudjian-jobs_run")
SAVE_MOD = _load_route("cj_p1_06_notes_save", "cloudjian-put-notes_save")
DIR_CREATE_MOD = _load_route("cj_p1_06_dirs_create", "cloudjian-post-dirs_create")

OWNER_UUID = "01JCG4A9P3R5S7W9W1Y3Z5B7C1"
NOTE_ID = "01JCG4A9P3R5S7W9W1Y3Z5B7C4"
JOB_ID = "01JCH6C1R5T7W9W1Y3A5B7C9D7"
GENERATION = JOB_ID
NOTE_KEY = "users/test/notes/hello.md"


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


class _BatchWriter:
    def __init__(self, table: "RecordingTable"):
        self.table = table

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def delete_item(self, Key):
        self.table.batch_deletes.append(copy.deepcopy(Key))


class RecordingTable:
    def __init__(self, state: dict[str, Any] | None = None):
        self.state = copy.deepcopy(state) if state is not None else None
        self.puts: list[dict[str, Any]] = []
        self.updates: list[dict[str, Any]] = []
        self.gets: list[dict[str, Any]] = []
        self.deletes: list[dict[str, Any]] = []
        self.batch_deletes: list[dict[str, Any]] = []

    def get_item(self, **kwargs):
        self.gets.append(copy.deepcopy(kwargs))
        return {"Item": copy.deepcopy(self.state)} if isinstance(self.state, dict) else {}

    def put_item(self, **kwargs):
        self.puts.append(copy.deepcopy(kwargs))
        return {}

    def update_item(self, **kwargs):
        self.updates.append(copy.deepcopy(kwargs))
        return {}

    def delete_item(self, **kwargs):
        self.deletes.append(copy.deepcopy(kwargs))
        return {}

    def batch_writer(self):
        return _BatchWriter(self)


class PagedDeleteTable(RecordingTable):
    def __init__(self, pages: int = 60):
        super().__init__()
        self.pages = pages
        self.query_calls = 0

    def query(self, **kwargs):
        self.query_calls += 1
        start = int((kwargs.get("ExclusiveStartKey") or {}).get("i", 0))
        if start >= self.pages:
            return {"Items": []}
        item = {
            "pk": f"NOTE#{start:026d}",
            "sk": f"GEN#{GENERATION}",
            "note_id": f"{start:026d}",
            "owner_uuid": OWNER_UUID,
        }
        response: dict[str, Any] = {"Items": [item]}
        if start + 1 < self.pages:
            response["LastEvaluatedKey"] = {"i": start + 1}
        return response


def make_note_row(**overrides):
    row = {
        "note_id": NOTE_ID,
        "owner_uuid": OWNER_UUID,
        "title": "Hello",
        "slug": "hello",
        "category_path": "cat",
        "key": NOTE_KEY,
        "tags": ["tag"],
        "lang": "en",
        "state": const.TARGET_ACTIVE,
        "version": 3,
        "created_at": 10,
        "updated_at": 20,
        "size_bytes": 12,
        "content_sha256": "abc",
        "has_public_token": False,
        "active_share_count": 2,
    }
    row.update(overrides)
    return row


class GenerationPointerAndRowTest(PatchCase):
    def test_switch_generation_requires_expected_and_retains_old(self):
        table = RecordingTable(
            {
                "pk": f"INDEX#{OWNER_UUID}",
                "sk": "ACTIVE",
                "generation": "G1",
                "previous_generation": "G0X",
                "generations": ["0", "G0X", "G1"],
            }
        )
        self.patch(ddb, "_table", lambda: table)
        self.assertTrue(ddb.switch_index_generation(OWNER_UUID, "G2", "G1"))
        call = table.updates[-1]
        self.assertEqual(call["Key"], {"pk": f"INDEX#{OWNER_UUID}", "sk": "ACTIVE"})
        self.assertEqual(call["ConditionExpression"], "attribute_exists(pk) AND #g = :expected")
        self.assertEqual(call["ExpressionAttributeValues"][":expected"], "G1")
        self.assertEqual(call["ExpressionAttributeValues"][":new"], "G2")
        self.assertIn("G0X", call["ExpressionAttributeValues"][":gens"])
        self.assertIn("G1", call["ExpressionAttributeValues"][":gens"])
        self.assertIn("G2", call["ExpressionAttributeValues"][":gens"])
        self.assertIn("#prev = :expected", call["UpdateExpression"])

        # 历史用户没有指针项时，缺少指针等价于代际 0，允许以 expected=0 首次切换。
        table.state = None
        self.assertTrue(ddb.switch_index_generation(OWNER_UUID, "G3", "0"))
        call = table.updates[-1]
        self.assertEqual(
            call["ConditionExpression"],
            "attribute_not_exists(pk) OR attribute_not_exists(#g) OR #g = :expected",
        )
        self.assertEqual(call["ExpressionAttributeValues"][":expected"], "0")

    def test_get_index_generations_and_rollback_conditions(self):
        table = RecordingTable(
            {
                "pk": f"INDEX#{OWNER_UUID}",
                "sk": "ACTIVE",
                "generation": "G2",
                "previous_generation": "G1",
                "generations": ["0", "G1", "G2"],
            }
        )
        self.patch(ddb, "_table", lambda: table)
        self.assertEqual(ddb.get_index_generations(OWNER_UUID), ["0", "G1", "G2"])
        self.assertTrue(ddb.rollback_index_generation(OWNER_UUID, "G2", "G1"))
        call = table.updates[-1]
        self.assertEqual(call["ConditionExpression"], "#g = :expected")
        self.assertEqual(call["ExpressionAttributeValues"][":expected"], "G2")
        self.assertEqual(call["ExpressionAttributeValues"][":target"], "G1")

        updates_before = len(table.updates)
        self.assertFalse(ddb.rollback_index_generation(OWNER_UUID, "G2", "GX"))
        self.assertEqual(len(table.updates), updates_before)

    def test_public_index_write_generation_and_condition_switch(self):
        table = RecordingTable(
            {
                "pk": f"INDEX#{const.PUBLIC_INDEX_OWNER}",
                "sk": "ACTIVE",
                "generation": "P1",
                "building_generation": "P2",
                "generations": ["0", "P1"],
            }
        )
        self.patch(ddb, "_table", lambda: table)
        self.assertEqual(ddb.get_public_index_active_generation(), "P1")
        self.assertEqual(ddb.get_public_index_write_generation(), "P2")
        table.state["building_generation"] = None
        self.assertEqual(ddb.get_public_index_write_generation(), "P1")

        table.state["building_generation"] = "P2"
        self.assertTrue(ddb.switch_public_index_generation("P2", "P1"))
        call = table.updates[-1]
        self.assertEqual(call["ConditionExpression"], "#bld = :new AND #g = :expected")
        self.assertIn("REMOVE #bld", call["UpdateExpression"])
        self.assertEqual(call["ExpressionAttributeValues"][":new"], "P2")
        self.assertEqual(call["ExpressionAttributeValues"][":expected"], "P1")
        self.assertIn("P2", call["ExpressionAttributeValues"][":gens"])

        # 已切换且 building 已清除时幂等成功，不再写指针。
        table.state.update({"generation": "P2", "building_generation": None})
        updates_before = len(table.updates)
        self.assertTrue(ddb.switch_public_index_generation("P2", "P1"))
        self.assertEqual(len(table.updates), updates_before)

        table.state.update({"generation": "P1", "building_generation": "P2"})
        self.assertEqual(ddb.begin_public_index_build("P3"), "P1")
        call = table.updates[-1]
        self.assertIn("#bld = :job", call["UpdateExpression"])
        self.assertEqual(call["ExpressionAttributeValues"][":job"], "P3")
        self.assertTrue(ddb.cancel_public_index_build("P3"))
        call = table.updates[-1]
        self.assertEqual(call["ConditionExpression"], "#bld = :job")

    def test_note_rows_and_conditional_updates_carry_generation(self):
        table = RecordingTable()
        self.patch(ddb, "_table", lambda: table)
        row = make_note_row()

        item0 = ddb.note_item_from_row(row, "0")
        self.assertEqual(item0["sk"], "META")
        self.assertNotIn("generation", item0)
        self.assertEqual(item0["gsi_owner_pk"], f"USER#{OWNER_UUID}")
        itemg = ddb.note_item_from_row(row, GENERATION)
        self.assertEqual(itemg["sk"], f"GEN#{GENERATION}")
        self.assertEqual(itemg["generation"], GENERATION)
        self.assertEqual(itemg["gsi_owner_pk"], f"USER#{OWNER_UUID}#GEN#{GENERATION}")
        self.assertEqual(itemg["gsi_category_pk"], f"USER#{OWNER_UUID}#GEN#{GENERATION}#CAT#cat")

        self.assertTrue(
            ddb.update_note_item(
                row,
                expected_version=3,
                expected_state=const.TARGET_ACTIVE,
                expected_key=NOTE_KEY,
                generation=GENERATION,
            )
        )
        call = table.updates[-1]
        self.assertEqual(call["Key"], {"pk": f"NOTE#{NOTE_ID}", "sk": f"GEN#{GENERATION}"})
        self.assertIn("#c_gen = :c_gen", call["ConditionExpression"])
        self.assertEqual(call["ExpressionAttributeValues"][":c_gen"], GENERATION)
        self.assertEqual(call["ExpressionAttributeValues"][":c_version"], 3)
        self.assertEqual(call["ExpressionAttributeValues"][":c_state"], const.TARGET_ACTIVE)
        self.assertEqual(call["ExpressionAttributeValues"][":c_key"], NOTE_KEY)
        names = call["ExpressionAttributeNames"]
        set_fields = [field for alias, field in names.items() if alias.startswith("#s")]
        self.assertIn("generation", set_fields)
        self.assertNotIn("active_share_count", set_fields)

        self.assertTrue(
            ddb.update_note_item(
                row,
                expected_version=3,
                expected_state=const.TARGET_ACTIVE,
                expected_key=NOTE_KEY,
                generation="0",
            )
        )
        call = table.updates[-1]
        self.assertEqual(call["Key"], {"pk": f"NOTE#{NOTE_ID}", "sk": "META"})
        self.assertIn("attribute_not_exists(#c_gen) OR #c_gen = :c_gen", call["ConditionExpression"])
        self.assertEqual(call["ExpressionAttributeValues"][":c_gen"], "0")
        names = call["ExpressionAttributeNames"]
        self.assertNotIn("generation", [field for alias, field in names.items() if alias.startswith("#s")])

        table.puts.clear()
        self.assertTrue(ddb.create_note_item(row, GENERATION))
        first = table.puts[0]
        self.assertEqual(first["Item"]["sk"], f"GEN#{GENERATION}")
        self.assertEqual(first["ConditionExpression"], "attribute_not_exists(pk) AND attribute_not_exists(sk)")
        self.assertEqual(table.puts[1]["Item"]["sk"], "ROUTE")
        self.assertEqual(table.puts[1]["Item"]["owner_uuid"], OWNER_UUID)

        table.puts.clear()
        ddb.put_note_row(row, GENERATION)
        self.assertEqual(table.puts[0]["Item"]["sk"], f"GEN#{GENERATION}")
        self.assertEqual(table.puts[1]["Item"]["sk"], "ROUTE")

        self.assertTrue(ddb.add_note_share_count(NOTE_ID, 1, owner_uuid=OWNER_UUID, generation=GENERATION))
        call = table.updates[-1]
        self.assertEqual(call["Key"], {"pk": f"NOTE#{NOTE_ID}", "sk": f"GEN#{GENERATION}"})
        self.assertIn("#c_gen = :c_gen", call["ConditionExpression"])
        self.assertEqual(call["ExpressionAttributeValues"][":c_gen"], GENERATION)
        self.assertIn("ADD active_share_count", call["UpdateExpression"])

    def test_delete_owner_and_note_item_exhaust_pagination(self):
        table = PagedDeleteTable(60)
        self.patch(ddb, "_table", lambda: table)
        ddb.delete_notes_for_owner(OWNER_UUID, GENERATION)
        self.assertEqual(table.query_calls, 60)
        self.assertEqual(len(table.batch_deletes), 60)

        table2 = PagedDeleteTable(60)
        self.patch(ddb, "_table", lambda: table2)
        ddb.delete_note_item(NOTE_ID)
        self.assertEqual(table2.query_calls, 60)
        self.assertEqual(len(table2.batch_deletes), 60)


class RebuildWorkerGenerationTest(PatchCase):
    def test_reset_user_touches_only_shadow_generation(self):
        calls: list[Any] = []
        self.patch(
            common,
            "list_all",
            lambda prefix: calls.append(("list", prefix)) or [{"key": f"{prefix}seg.parquet"}],
        )
        self.patch(
            common,
            "delete_many",
            lambda keys: calls.append(("delete_many", list(keys))),
        )
        self.patch(
            common,
            "clear_ddb_notes",
            lambda owner, generation=None: calls.append(("clear", owner, generation)),
        )
        self.patch(
            common,
            "write_refs",
            lambda owner, doc, generation=None: calls.append(("refs", owner, generation)),
        )
        self.patch(
            ddb_domains,
            "delete_trashed_dirs",
            lambda owner, generation=None: calls.append(("trash", owner, generation)),
        )
        JOBS_MOD._rebuild_reset_user(OWNER_UUID, GENERATION, "user")

        list_prefixes = [entry[1] for entry in calls if entry[0] == "list"]
        expected_search = common.search_prefix(OWNER_UUID, GENERATION)
        expected_staging = common.public_index_staging_prefix(OWNER_UUID, GENERATION)
        self.assertIn(expected_search, list_prefixes)
        self.assertIn(expected_staging, list_prefixes)
        self.assertEqual(set(list_prefixes), {expected_search, expected_staging})
        self.assertIn(("clear", OWNER_UUID, GENERATION), calls)
        self.assertIn(("refs", OWNER_UUID, GENERATION), calls)
        self.assertIn(("trash", OWNER_UUID, GENERATION), calls)

    def test_validate_rebuild_user_checks_shadow_rows_and_count(self):
        item = ddb.note_item_from_row(make_note_row(), GENERATION)
        self.patch(ddb, "query_all_notes", lambda owner, generation: [copy.deepcopy(item)])
        self.assertEqual(JOBS_MOD._validate_rebuild_user(OWNER_UUID, GENERATION, 1), 1)
        self.patch(JOBS_MOD, "_rebuild_distinct_note_ids", lambda owner: {NOTE_ID, "OTHER"})
        with self.assertRaises(RuntimeError):
            JOBS_MOD._validate_rebuild_user(OWNER_UUID, GENERATION, 2)
        bad = copy.deepcopy(item)
        bad["generation"] = "OTHER"
        self.patch(ddb, "query_all_notes", lambda owner, generation: [bad])
        with self.assertRaises(RuntimeError):
            JOBS_MOD._validate_rebuild_user(OWNER_UUID, GENERATION, 1)

    def test_validate_rebuild_user_accepts_duplicate_note_ids(self):
        item1 = ddb.note_item_from_row(make_note_row(note_id="N1", key="k1.md"), GENERATION)
        item2 = ddb.note_item_from_row(make_note_row(note_id="N2", key="k2.md"), GENERATION)
        self.patch(ddb, "query_all_notes", lambda owner, generation: [copy.deepcopy(item1), copy.deepcopy(item2)])
        self.patch(JOBS_MOD, "_rebuild_note_keys", lambda owner: ["a.md", "b.md", "c.md"])
        self.patch(common, "get_object", lambda key, missing_ok=True: {"body": key.encode("utf-8")})
        self.patch(
            common,
            "document_from_bytes",
            lambda body: ({"note_id": {"a.md": "N1", "b.md": "N1", "c.md": "N2"}[body.decode("utf-8")]}, ""),
        )
        self.assertEqual(JOBS_MOD._validate_rebuild_user(OWNER_UUID, GENERATION, 3), 2)
        self.patch(ddb, "query_all_notes", lambda owner, generation: [copy.deepcopy(item1)])
        with self.assertRaises(RuntimeError):
            JOBS_MOD._validate_rebuild_user(OWNER_UUID, GENERATION, 3)

    def test_rebuild_scan_retries_ddb_throttle(self):
        err_cls = sys.modules["botocore.exceptions"].ClientError
        self.patch(JOBS_MOD, "DDB_THROTTLE_BASE_DELAY_SEC", 0)
        self.patch(JOBS_MOD, "DDB_THROTTLE_MAX_DELAY_SEC", 0)
        self.patch(common, "list_outgoing_shares", lambda owner: [])
        self.patch(common, "get_object", lambda key, missing_ok=True: {"body": b"hello"})
        self.patch(
            common,
            "document_from_bytes",
            lambda body: (
                {
                    "note_id": NOTE_ID,
                    "title": "Hello",
                    "slug": "hello",
                    "category": "cat",
                    "tags": [],
                    "lang": "en",
                    "version": 1,
                    "created_at": 1,
                    "updated_at": 2,
                },
                "hello",
            ),
        )
        calls: list[Any] = []

        def append(owner, row, generation=None):
            calls.append((owner, row["note_id"], generation))
            if len(calls) < 3:
                raise err_cls({"Error": {"Code": "ProvisionedThroughputExceededException"}}, "PutItem")

        self.patch(common, "append_index_row", append)
        scanned, _refs, _dirs, search_rows, _public, corrupt, _keys, consumed = JOBS_MOD._rebuild_scan_batch(
            OWNER_UUID, [NOTE_KEY], JOBS_MOD._Budget(None), GENERATION
        )
        self.assertEqual(len(calls), 3)
        self.assertEqual((scanned, corrupt, consumed), (1, 0, 1))
        self.assertTrue(search_rows)

        calls.clear()

        def conflict(owner, row, generation=None):
            calls.append(1)
            raise RuntimeError("note_route_conflict")

        self.patch(common, "append_index_row", conflict)
        with self.assertRaises(RuntimeError):
            JOBS_MOD._rebuild_scan_batch(OWNER_UUID, [NOTE_KEY], JOBS_MOD._Budget(None), GENERATION)
        self.assertEqual(len(calls), 1)

    def _base_worker_patches(self, state: dict[str, Any]):
        self.patch(common, "active_index_generation", lambda owner: state["active"])
        self.patch(
            common,
            "update_job_fields",
            lambda job, fields: {**dict(job), **dict(fields)},
        )
        self.patch(JOBS_MOD, "_rebuild_note_keys", lambda owner: ["k1.md"])
        self.patch(
            JOBS_MOD,
            "_rebuild_reset_user",
            lambda owner, generation, kind="user": state["calls"].append(("reset", owner, generation, kind)),
        )
        self.patch(
            JOBS_MOD,
            "_rebuild_scan_batch",
            lambda owner, keys, budget, generation: (
                state["calls"].append(("scan", owner, generation, list(keys))) or (1, {"asset": [NOTE_ID]}, {}, [{"term": "t"}], [{"term": "p"}], 0, [], 1)
            ),
        )
        self.patch(
            JOBS_MOD,
            "_rebuild_flush_batch",
            lambda owner, refs, dirs, search_rows, generation, public_rows=(), kind="all": state["calls"].append(
                ("flush", owner, generation, list(search_rows), list(public_rows), kind)
            ),
        )
        self.patch(
            JOBS_MOD,
            "_validate_rebuild_user",
            lambda owner, generation, expected: state["calls"].append(("validate", owner, generation, expected)) or 1,
        )
        self.patch(
            JOBS_MOD,
            "_rebuild_write_publish_owner",
            lambda owner, generation, *_args: state["calls"].append(("publish_owner", owner, generation)),
        )
        self.patch(
            JOBS_MOD,
            "_apply_user_public_staging",
            lambda owner, generation: state["calls"].append(("apply_staging", owner, generation)),
        )
        self.patch(
            common,
            "acquire_or_renew_lock",
            lambda owner, lock_key, job_id, job_fields=None, ttl_sec=None: state["calls"].append(
                ("acquire_target", owner, lock_key, job_id)
            )
            or None,
        )
        self.patch(
            common,
            "release_lock",
            lambda owner, lock_key, job_id=None: state["calls"].append(("release_target", owner, lock_key, job_id)),
        )

    def _job(self, scope: dict[str, Any], cursor: Any = None) -> dict[str, Any]:
        return {
            "job_id": JOB_ID,
            "type": "rebuild_index",
            "status": const.JOB_STATUS_RUNNING,
            "scope": scope,
            "cursor": cursor,
            "result": {"users_done": 0, "scanned": 0},
            "progress": 0,
            "total": 0,
        }

    def test_user_rebuild_builds_shadow_then_switches_pointer_and_applies_staging(self):
        state = {"active": "0", "calls": []}

        def switch(owner, new_generation, expected_generation):
            state["calls"].append(("switch", owner, new_generation, expected_generation))
            state["active"] = new_generation
            return True

        self._base_worker_patches(state)
        self.patch(common, "switch_index_generation", switch)

        job = self._job({"kind": "user", "user_uuid": OWNER_UUID})
        processed, failed, done, result = JOBS_MOD._job_rebuild_index(
            OWNER_UUID, job, None, JOBS_MOD._Budget(None)
        )
        self.assertEqual((processed, failed, done), (1, [], True))
        self.assertEqual(result["users_done"], 1)
        self.assertEqual(result["cursor"]["index"], 1)
        self.assertEqual(result["scanned"], 1)
        self.assertIn(("reset", OWNER_UUID, GENERATION, "user"), state["calls"])
        self.assertTrue(any(call[:3] == ("scan", OWNER_UUID, GENERATION) for call in state["calls"]))
        self.assertTrue(any(call[:3] == ("flush", OWNER_UUID, GENERATION) for call in state["calls"]))
        self.assertIn(("validate", OWNER_UUID, GENERATION, 1), state["calls"])
        self.assertIn(("publish_owner", OWNER_UUID, GENERATION), state["calls"])
        self.assertIn(("switch", OWNER_UUID, JOB_ID, "0"), state["calls"])
        self.assertIn(("apply_staging", OWNER_UUID, JOB_ID), state["calls"])
        self.assertIn(("release_target", OWNER_UUID, const.REBUILD_TARGET_LOCK, JOB_ID), state["calls"])

    def test_validation_failure_never_switches_and_releases_target_lock(self):
        state = {"active": "0", "calls": []}
        self._base_worker_patches(state)
        self.patch(
            JOBS_MOD,
            "_validate_rebuild_user",
            lambda owner, generation, expected: (_ for _ in ()).throw(RuntimeError("validation_failed")),
        )
        switch_calls: list[Any] = []
        self.patch(
            common,
            "switch_index_generation",
            lambda *args: switch_calls.append(args) or True,
        )
        job = self._job({"kind": "user", "user_uuid": OWNER_UUID})
        with self.assertRaises(RuntimeError):
            JOBS_MOD._job_rebuild_index(OWNER_UUID, job, None, JOBS_MOD._Budget(None))
        self.assertEqual(switch_calls, [])
        self.assertEqual(state["active"], "0")
        self.assertIn(("release_target", OWNER_UUID, const.REBUILD_TARGET_LOCK, JOB_ID), state["calls"])

    def test_resume_after_switch_skips_rebuild_and_cleans_staging_lock(self):
        state = {"active": JOB_ID, "calls": []}
        self._base_worker_patches(state)
        self.patch(
            JOBS_MOD,
            "_rebuild_reset_user",
            lambda *args, **kwargs: (_ for _ in ()).throw(AssertionError("must not reset switched generation")),
        )
        self.patch(
            JOBS_MOD,
            "_rebuild_note_keys",
            lambda *args, **kwargs: (_ for _ in ()).throw(AssertionError("must not rescan switched generation")),
        )
        self.patch(
            common,
            "switch_index_generation",
            lambda *args: (_ for _ in ()).throw(AssertionError("must not switch twice")),
        )
        job = self._job(
            {"kind": "user", "user_uuid": OWNER_UUID},
            {"users": [OWNER_UUID], "index": 0, "counted": True},
        )
        processed, failed, done, result = JOBS_MOD._job_rebuild_index(
            OWNER_UUID, job, job["cursor"], JOBS_MOD._Budget(None)
        )
        self.assertEqual((processed, failed, done), (0, [], True))
        self.assertEqual(result["cursor"]["index"], 1)
        self.assertIn(("apply_staging", OWNER_UUID, JOB_ID), state["calls"])
        self.assertIn(("release_target", OWNER_UUID, const.REBUILD_TARGET_LOCK, JOB_ID), state["calls"])

    def test_all_rebuild_switches_user_and_public_pointer(self):
        state = {"active": "U0", "calls": []}

        def switch_user(owner, new_generation, expected_generation):
            state["calls"].append(("switch_user", owner, new_generation, expected_generation))
            state["active"] = new_generation
            return True

        self._base_worker_patches(state)
        self.patch(common, "switch_index_generation", switch_user)
        self.patch(
            common,
            "index_generation_state",
            lambda owner: {"generation": "P0"} if owner == const.PUBLIC_INDEX_OWNER else None,
        )
        self.patch(
            JOBS_MOD,
            "_reset_public_index",
            lambda generation: state["calls"].append(("reset_public", generation)),
        )
        self.patch(
            common,
            "begin_public_index_build",
            lambda job_id: state["calls"].append(("begin_public_build", job_id)) or "P0",
        )
        self.patch(
            common,
            "switch_public_index_generation",
            lambda new_generation, expected_generation: state["calls"].append(
                ("switch_public", new_generation, expected_generation)
            )
            or True,
        )
        job = self._job({"kind": "all"}, {"users": [OWNER_UUID]})
        processed, failed, done, result = JOBS_MOD._job_rebuild_index(
            OWNER_UUID, job, job["cursor"], JOBS_MOD._Budget(None)
        )
        self.assertEqual((processed, failed, done), (1, [], True))
        self.assertTrue(result["cursor"]["public_switched"])
        self.assertIn(("reset_public", JOB_ID), state["calls"])
        self.assertIn(("begin_public_build", JOB_ID), state["calls"])
        self.assertIn(("switch_user", OWNER_UUID, JOB_ID, "U0"), state["calls"])
        self.assertIn(("switch_public", JOB_ID, "P0"), state["calls"])
        flush_call = next(call for call in state["calls"] if call[0] == "flush")
        self.assertEqual(flush_call[-1], "all")

    def test_apply_public_staging_writes_active_generation_and_deletes_staging(self):
        staged_keys = [
            "public_index/staging/u/job/b.parquet",
            "public_index/staging/u/job/a.parquet",
        ]
        self.patch(common, "list_all", lambda prefix: [{"key": key} for key in reversed(staged_keys)] if prefix.endswith("/") else [])
        self.patch(
            common,
            "read_parquet",
            lambda key, columns=None, missing_ok=False: [{"term": key.rsplit("/", 1)[-1]}],
        )
        self.patch(common, "public_index_active_generation", lambda: "P2")
        writes: list[Any] = []
        self.patch(
            common,
            "write_public_search_segment",
            lambda rows, generation=None, strict=False: writes.append((list(rows), generation, strict)),
        )
        deleted: list[Any] = []
        self.patch(common, "delete_many", lambda keys: deleted.append(list(keys)))
        JOBS_MOD._apply_user_public_staging(OWNER_UUID, JOB_ID)
        self.assertEqual(len(writes), 1)
        rows, generation, strict = writes[0]
        self.assertEqual([row["term"] for row in rows], ["a.parquet", "b.parquet"])
        self.assertEqual(generation, "P2")
        self.assertTrue(strict)
        self.assertEqual(deleted[-1], sorted(staged_keys))


    def test_rebuild_worker_waits_for_transient_online_write_lock(self):
        state = {"active": "0", "calls": []}
        self._base_worker_patches(state)
        responses = iter(["online-holder", None])
        self.patch(common, "acquire_or_renew_lock", lambda *args, **kwargs: next(responses))
        online_lock = {
            "lock": {"job": {"job_id": "online-holder", "type": const.ONLINE_WRITE_LOCK_TYPE}},
            "job": {"job_id": "online-holder", "type": const.ONLINE_WRITE_LOCK_TYPE},
        }
        self.patch(common, "find_lock", lambda *args: online_lock)
        self.patch(JOBS_MOD.time, "sleep", lambda seconds: state["calls"].append(("sleep", seconds)))
        self.patch(common, "switch_index_generation", lambda *args: True)
        job = self._job({"kind": "user", "user_uuid": OWNER_UUID})
        processed, failed, done, _result = JOBS_MOD._job_rebuild_index(
            OWNER_UUID, job, None, JOBS_MOD._Budget(None)
        )
        self.assertEqual((processed, failed, done), (1, [], True))
        self.assertIn(("sleep", 0.05), state["calls"])

    def test_rebuild_worker_rejects_other_rebuild_target_lock(self):
        state = {"active": "0", "calls": []}
        self._base_worker_patches(state)
        self.patch(common, "acquire_or_renew_lock", lambda *args, **kwargs: "other-job")
        worker_lock = {
            "lock": {"job": {"job_id": "other-job", "type": "rebuild_index"}},
            "job": {"job_id": "other-job", "type": "rebuild_index"},
        }
        self.patch(common, "find_lock", lambda *args: worker_lock)
        job = self._job({"kind": "user", "user_uuid": OWNER_UUID})
        with self.assertRaises(RuntimeError):
            JOBS_MOD._job_rebuild_index(OWNER_UUID, job, None, JOBS_MOD._Budget(None))


class OnlineWriteGenerationTest(PatchCase):
    def _save_event(self):
        return {
            "pathParameters": {"note_id": NOTE_ID},
            "headers": {"If-Match": '"note-0"', "content-type": "application/json"},
            "body": json.dumps({"content": "# New\n", "title": "New"}),
        }

    def _invoke(self, mod, event):
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            response = mod.handler(event, None)
        return response

    def test_save_carries_active_and_public_generation(self):
        pointer = {
            "owner_uuid": OWNER_UUID,
            "note_id": NOTE_ID,
            "state": const.TARGET_ACTIVE,
            "key": NOTE_KEY,
            "category_path": "",
            "slug": "hello",
        }
        frontmatter = {
            "note_id": NOTE_ID,
            "title": "Old",
            "slug": "hello",
            "category": "",
            "tags": ["tag"],
            "lang": "en",
            "public_token": "TOK",
            "version": 3,
            "created_at": 1,
            "updated_at": 2,
            "updated_by": OWNER_UUID,
        }
        calls: dict[str, list[dict[str, Any]]] = {
            "get_note_map": [],
            "get_note": [],
            "update_index_row": [],
            "write_search_update": [],
            "write_public_search_update": [],
            "sync_note_asset_refs": [],
        }
        self.patch(common, "auth_guard", lambda event, **kw: {"user_uuid": OWNER_UUID})
        self.patch(common, "find_note_owner", lambda caller, note_id: OWNER_UUID)
        self.patch(common, "note_job_conflict", lambda owner, note_id: None)
        self.patch(common, "active_index_generation", lambda owner: GENERATION)
        self.patch(common, "public_index_write_generation", lambda: "PGEN")
        self.patch(common, "now_ms", lambda: 1000)

        @contextlib.contextmanager
        def fake_lock(owner, note_id):
            yield "lock"

        self.patch(common, "note_write_lock", fake_lock)
        self.patch(
            common,
            "get_note_map",
            lambda owner, note_id, generation=None: calls["get_note_map"].append(
                {"owner": owner, "note_id": note_id, "generation": generation}
            )
            or copy.deepcopy(pointer),
        )
        self.patch(common, "require_note_access", lambda *args, **kwargs: None)
        self.patch(
            common,
            "get_note",
            lambda owner, note_id, missing_ok=True, generation=None: calls["get_note"].append(
                {"owner": owner, "note_id": note_id, "generation": generation}
            )
            or (copy.deepcopy(pointer), copy.deepcopy(frontmatter), "# Old\n", "# Old\n", '"note-0"'),
        )
        self.patch(common, "save_version_snapshot", lambda *args, **kwargs: (True, "ts"))
        self.patch(common, "render_document", lambda fm, body: f"---\n---\n{body}")
        self.patch(common, "put_bytes", lambda *args, **kwargs: '"note-1"')
        self.patch(common, "note_index_row", lambda *args, **kwargs: make_note_row())
        self.patch(
            common,
            "update_index_row",
            lambda owner, row, **kwargs: calls["update_index_row"].append(
                {"owner": owner, "row": row, **kwargs}
            )
            or True,
        )
        self.patch(
            common,
            "write_search_update",
            lambda *args, **kwargs: calls["write_search_update"].append(dict(kwargs)),
        )
        self.patch(
            common,
            "write_public_search_update",
            lambda *args, **kwargs: calls["write_public_search_update"].append(dict(kwargs)),
        )
        self.patch(common, "asset_placeholders", lambda content: ["ASSET1"])
        self.patch(
            common,
            "sync_note_asset_refs",
            lambda owner, note_id, content, generation=None: calls["sync_note_asset_refs"].append(
                {"owner": owner, "note_id": note_id, "generation": generation}
            ),
        )

        response = self._invoke(SAVE_MOD, self._save_event())
        self.assertEqual(response["statusCode"], 200)
        self.assertEqual(calls["get_note_map"][-1]["generation"], GENERATION)
        self.assertEqual(calls["get_note"][-1]["generation"], GENERATION)
        self.assertEqual(calls["update_index_row"][-1]["generation"], GENERATION)
        self.assertEqual(calls["write_search_update"][-1]["generation"], GENERATION)
        self.assertEqual(calls["write_public_search_update"][-1]["generation"], "PGEN")
        self.assertEqual(calls["sync_note_asset_refs"][-1]["generation"], GENERATION)

    def test_save_and_dir_create_reject_when_rebuild_target_lock_held(self):
        conflict = {"lock": {"job": {"job_id": JOB_ID, "type": "rebuild_index"}}, "job": {"job_id": JOB_ID, "type": "rebuild_index"}}
        writes: list[Any] = []
        self.patch(common, "auth_guard", lambda event, **kw: {"user_uuid": OWNER_UUID})
        self.patch(common, "find_note_owner", lambda caller, note_id: OWNER_UUID)
        self.patch(common, "note_job_conflict", lambda owner, note_id: conflict)
        self.patch(common, "put_bytes", lambda *args, **kwargs: writes.append("put_bytes") or '"e"')
        save_response = self._invoke(SAVE_MOD, self._save_event())
        self.assertEqual(save_response["statusCode"], 409)
        self.assertEqual(writes, [])

        self.patch(common, "rebuild_conflict", lambda owner: conflict)
        self.patch(common, "write_dir_meta", lambda *args, **kwargs: writes.append("write_dir_meta"))
        event = {
            "headers": {"content-type": "application/json"},
            "body": json.dumps({"path": "", "name": "dir"}),
        }
        dir_response = self._invoke(DIR_CREATE_MOD, event)
        self.assertEqual(dir_response["statusCode"], 409)
        self.assertEqual(writes, [])

    def test_dir_create_uses_rebuild_write_guard_after_fast_conflict_check(self):
        calls: list[Any] = []
        self.patch(common, "auth_guard", lambda event, **kw: {"user_uuid": OWNER_UUID})
        self.patch(common, "rebuild_conflict", lambda owner: None)

        @contextlib.contextmanager
        def busy_guard(owner, wait_sec=2.0):
            calls.append(("guard", owner))
            raise common.ApiError(409, "JOB_RUNNING")
            yield  # pragma: no cover

        self.patch(common, "rebuild_write_guard", busy_guard)
        self.patch(common, "put_bytes", lambda *args, **kwargs: calls.append("put_bytes"))
        event = {
            "headers": {"content-type": "application/json"},
            "body": json.dumps({"path": "", "name": "dir"}),
        }
        response = self._invoke(DIR_CREATE_MOD, event)
        self.assertEqual(response["statusCode"], 409)
        self.assertEqual(calls, [("guard", OWNER_UUID)])

    def test_note_write_lock_releases_rebuild_guard_when_note_lock_busy(self):
        events: list[str] = []

        @contextlib.contextmanager
        def fake_guard(owner, wait_sec=2.0):
            events.append("guard_enter")
            try:
                yield "holder"
            finally:
                events.append("guard_exit")

        self.patch(common, "rebuild_write_guard", fake_guard)
        self.patch(common, "acquire_note_lock", lambda owner, note_id: None)
        with self.assertRaises(common.ApiError) as ctx:
            with common.note_write_lock(OWNER_UUID, NOTE_ID):
                pass
        self.assertEqual(ctx.exception.status, 412)
        self.assertEqual(events, ["guard_enter", "guard_exit"])

    def test_rebuild_write_guard_acquires_and_releases_online_lock(self):
        calls: list[Any] = []
        self.patch(
            ddb_domains,
            "acquire_lock",
            lambda lock_key, job, ttl_sec: calls.append(
                ("acquire", lock_key, copy.deepcopy(job), ttl_sec)
            )
            or None,
        )
        self.patch(
            common,
            "release_lock",
            lambda owner, key, holder=None: calls.append(("release", owner, key, holder)),
        )
        with common.rebuild_write_guard(OWNER_UUID) as holder:
            self.assertTrue(holder.startswith("online:"))
        self.assertEqual(calls[0][0], "acquire")
        self.assertEqual(calls[0][1], f"{OWNER_UUID}:{const.REBUILD_TARGET_LOCK}")
        self.assertEqual(calls[0][2]["type"], const.ONLINE_WRITE_LOCK_TYPE)
        self.assertEqual(calls[0][3], const.ONLINE_WRITE_LOCK_TTL_SEC)
        self.assertEqual(calls[1], ("release", OWNER_UUID, const.REBUILD_TARGET_LOCK, holder))

    def test_rebuild_write_guard_rejects_worker_lock_and_soft_filters_online_lock(self):
        worker_lock = {
            "lock": {"job": {"job_id": JOB_ID, "type": "rebuild_index"}},
            "job": {"job_id": JOB_ID, "type": "rebuild_index"},
        }
        acquired: list[Any] = []
        released: list[Any] = []
        self.patch(
            ddb_domains,
            "acquire_lock",
            lambda *args, **kwargs: acquired.append(args) or worker_lock["lock"],
        )
        self.patch(common, "release_lock", lambda *args: released.append(args))
        with self.assertRaises(common.ApiError) as ctx:
            with common.rebuild_write_guard(OWNER_UUID):
                pass
        error = ctx.exception
        self.assertEqual((error.status, error.code), (409, "JOB_RUNNING"))
        self.assertEqual(error.headers.get("X-Job-Id"), JOB_ID)
        self.assertEqual(len(acquired), 1)
        self.assertEqual(released, [])

        online_lock = {
            "lock": {"job": {"job_id": "online:abc", "type": const.ONLINE_WRITE_LOCK_TYPE}},
            "job": {"job_id": "online:abc", "type": const.ONLINE_WRITE_LOCK_TYPE},
        }
        self.patch(common, "find_lock", lambda owner, key: online_lock)
        self.assertIsNone(common.rebuild_conflict(OWNER_UUID))
        self.patch(common, "find_lock", lambda owner, key: worker_lock)
        self.assertIs(common.rebuild_conflict(OWNER_UUID), worker_lock)

    def test_note_write_lock_holds_rebuild_write_guard(self):
        events: list[Any] = []

        @contextlib.contextmanager
        def fake_guard(owner, wait_sec=2.0):
            events.append(("guard_enter", owner))
            try:
                yield "holder"
            finally:
                events.append(("guard_exit", owner))

        self.patch(common, "rebuild_write_guard", fake_guard)
        self.patch(
            common,
            "acquire_note_lock",
            lambda owner, note_id: events.append(("note_enter", owner, note_id)) or "tok",
        )
        self.patch(
            common,
            "release_note_lock",
            lambda owner, note_id, tok: events.append(("note_exit", owner, note_id, tok)),
        )
        with common.note_write_lock(OWNER_UUID, NOTE_ID) as token:
            self.assertEqual(token, "tok")
            events.append(("body",))
        self.assertEqual(
            events,
            [
                ("guard_enter", OWNER_UUID),
                ("note_enter", OWNER_UUID, NOTE_ID),
                ("body",),
                ("note_exit", OWNER_UUID, NOTE_ID, "tok"),
                ("guard_exit", OWNER_UUID),
            ],
        )

    def test_note_job_conflict_checks_rebuild_target_first(self):
        rebuild_lock = {
            "lock": {"job": {"job_id": JOB_ID, "type": "rebuild_index"}},
            "job": {"job_id": JOB_ID, "type": "rebuild_index"},
        }
        calls: list[Any] = []
        self.patch(
            common,
            "find_lock",
            lambda owner, lock_key: calls.append((owner, lock_key)) or rebuild_lock,
        )
        found = common.note_job_conflict(OWNER_UUID, NOTE_ID)
        self.assertIs(found, rebuild_lock)
        self.assertEqual(calls[0], (OWNER_UUID, const.REBUILD_TARGET_LOCK))
        error = common.job_running_error(found)
        self.assertEqual(error.status, 409)
        self.assertEqual(error.code, "JOB_RUNNING")
        self.assertEqual(error.headers.get("X-Job-Id"), JOB_ID)


if __name__ == "__main__":
    unittest.main()
