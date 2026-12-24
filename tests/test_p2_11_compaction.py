"""P2-11 搜索压缩墓碑回归测试。

确保压缩不会丢弃 delete 墓碑，且默认阈值下存在未合并段即合并（段为 1d 生命周期）：
- 默认阈值（1）：只有 1 个段也会合并进 base，无段时不写任何对象；
- upsert→delete：删除旧 base posting；
- 纯 delete 分片：仍重写受影响的 base 分片；
- delete→upsert：以最后 upsert 为准；
- base 写失败：不写 pending、不删除 segment、不推进 compaction 元数据，可重试。
"""

from __future__ import annotations

import copy
import importlib.util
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
from cloudjian_common import common  # noqa: E402

sys.path.insert(0, str(ROOT / "src" / "cloudjian-maintenance"))
_SPEC = importlib.util.spec_from_file_location(
    "cj_p2_11_maintenance",
    ROOT / "src" / "cloudjian-maintenance" / "lambda_funtion.py",
)
MAINT = importlib.util.module_from_spec(_SPEC)
sys.modules["cj_p2_11_maintenance"] = MAINT
_SPEC.loader.exec_module(MAINT)


SEG_PREFIX = "segments/"
BASE_KEY = "base/00.parquet"
COMPACTION_KEY = "compaction.json"
PENDING_KEY = "compaction.pending.json"


def seg_name(n: int) -> str:
    return f"{SEG_PREFIX}01HZZZ000000000000000000{n:02d}.parquet"


class FakeIndexStore:
    def __init__(self):
        self.objects: dict[str, Any] = {}
        self.base_rows: dict[str, list[dict[str, Any]]] = {}
        self.fail_base_writes = False
        self.write_order: list[str] = []

    def add_segment(self, n: int, rows: list[dict[str, Any]]):
        self.objects[seg_name(n)] = copy.deepcopy(rows)

    def set_base(self, key: str, rows: list[dict[str, Any]]):
        self.base_rows[key] = copy.deepcopy(rows)

    def list_all(self, prefix):
        return [
            {"key": key, "size": 0}
            for key in sorted(self.objects)
            if key.startswith(prefix)
        ]

    def read_parquet(self, key, missing_ok=False):
        if key in self.base_rows:
            return copy.deepcopy(self.base_rows[key])
        value = self.objects.get(key)
        if value is None:
            if missing_ok:
                return []
            raise FileNotFoundError(key)
        return copy.deepcopy(value)

    def write_parquet(self, key, rows):
        self.write_order.append(key)
        if key == BASE_KEY and self.fail_base_writes:
            raise RuntimeError("base write failed")
        self.base_rows[key] = copy.deepcopy(rows)

    def get_json(self, key, missing_ok=False):
        value = self.objects.get(key)
        if value is None and not missing_ok:
            raise FileNotFoundError(key)
        return copy.deepcopy(value), None

    def put_json(self, key, value):
        self.write_order.append(key)
        self.objects[key] = copy.deepcopy(value)

    def delete(self, key):
        self.objects.pop(key, None)

    def delete_many(self, keys):
        for key in keys:
            self.objects.pop(key, None)


class CompactionTest(unittest.TestCase):
    def setUp(self):
        self._patches: list[tuple[Any, str, Any]] = []
        self.store = FakeIndexStore()
        self.patch(common, "search_shard", lambda term: 0)
        self.patch(common, "list_all", self.store.list_all)
        self.patch(common, "read_parquet", self.store.read_parquet)
        self.patch(common, "write_parquet", self.store.write_parquet)
        self.patch(common, "get_json", self.store.get_json)
        self.patch(common, "put_json", self.store.put_json)
        self.patch(common, "delete", self.store.delete)
        self.patch(common, "delete_many", self.store.delete_many)

    def tearDown(self):
        for obj, name, original in reversed(self._patches):
            setattr(obj, name, original)
        super().tearDown()

    def patch(self, obj, name, value):
        self._patches.append((obj, name, getattr(obj, name)))
        setattr(obj, name, value)

    def compact(self):
        return MAINT._compact_index(
            lambda shard: BASE_KEY,
            SEG_PREFIX,
            COMPACTION_KEY,
            "test",
        )

    def base_terms(self):
        return {(r["term"], r["note_id"]): r["tf"] for r in self.store.base_rows.get(BASE_KEY, [])}

    def test_default_threshold_compacts_single_segment(self):
        # 段为 1d 生命周期：即使只有 1 个段，daily_index_check 也必须合并进 base
        self.assertEqual(MAINT.SEARCH_COMPACT_THRESHOLD, 1)
        self.store.add_segment(1, [{"term": "alpha", "note_id": "n1", "field": "body", "tf": 1, "op": "upsert"}])
        cleaned = self.compact()
        self.assertEqual(cleaned, 1)
        self.assertEqual(self.base_terms(), {("alpha", "n1"): 1})
        self.assertFalse(any(k.startswith(SEG_PREFIX) for k in self.store.objects))
        self.assertIn(COMPACTION_KEY, self.store.objects)

    def test_no_segments_is_noop(self):
        self.assertEqual(self.compact(), 0)
        self.assertEqual(self.store.write_order, [])

    def test_upsert_then_delete_removes_stale_base_posting(self):
        self.store.set_base(BASE_KEY, [{"term": "alpha", "note_id": "n1", "field": "body", "tf": 2}])
        self.store.add_segment(1, [{"term": "alpha", "note_id": "n1", "field": "body", "tf": 3, "op": "upsert"}])
        self.store.add_segment(2, [{"term": "alpha", "note_id": "n1", "field": "body", "tf": 0, "op": "delete"}])
        cleaned = self.compact()
        self.assertEqual(cleaned, 2)
        self.assertEqual(self.base_terms(), {})
        self.assertFalse(any(k.startswith(SEG_PREFIX) for k in self.store.objects))
        meta, _ = self.store.get_json(COMPACTION_KEY, missing_ok=True)
        self.assertEqual(meta["note_count"], 0)
        self.assertEqual(meta["term_count"], 0)

    def test_pure_delete_segment_still_rewrites_base_shard(self):
        self.store.set_base(
            BASE_KEY,
            [
                {"term": "alpha", "note_id": "n1", "field": "body", "tf": 1},
                {"term": "beta", "note_id": "n1", "field": "body", "tf": 1},
            ],
        )
        self.store.add_segment(1, [{"term": "alpha", "note_id": "n1", "field": "body", "op": "delete"}])
        self.compact()
        self.assertEqual(self.base_terms(), {("beta", "n1"): 1})

    def test_delete_then_upsert_keeps_latest_upsert(self):
        self.store.set_base(BASE_KEY, [{"term": "alpha", "note_id": "n1", "field": "body", "tf": 1}])
        self.store.add_segment(1, [{"term": "alpha", "note_id": "n1", "field": "body", "op": "delete"}])
        self.store.add_segment(2, [{"term": "alpha", "note_id": "n1", "field": "body", "tf": 5, "op": "upsert"}])
        self.compact()
        self.assertEqual(self.base_terms(), {("alpha", "n1"): 5})

    def test_base_write_failure_preserves_segments_and_no_pending_or_meta(self):
        self.store.set_base(BASE_KEY, [{"term": "alpha", "note_id": "n1", "field": "body", "tf": 1}])
        self.store.add_segment(1, [{"term": "alpha", "note_id": "n1", "field": "body", "op": "delete"}])
        self.store.fail_base_writes = True
        with self.assertRaises(RuntimeError):
            self.compact()
        self.assertEqual(self.store.base_rows[BASE_KEY][0]["term"], "alpha")
        self.assertEqual(sorted(self.store.objects), [seg_name(1)])
        self.assertNotIn(PENDING_KEY, self.store.objects)
        self.assertNotIn(COMPACTION_KEY, self.store.objects)
        self.assertNotIn(PENDING_KEY, self.store.write_order)
        self.assertNotIn(COMPACTION_KEY, self.store.write_order)

        # 故障恢复后重试成功，墓碑仍生效
        self.store.fail_base_writes = False
        self.compact()
        self.assertEqual(self.base_terms(), {})
        self.assertEqual(self.store.objects, {COMPACTION_KEY: self.store.objects[COMPACTION_KEY]})

    def test_pending_recovery_does_not_replay_stale_segments(self):
        self.store.objects[PENDING_KEY] = {
            "schema_version": 1,
            "generation": 1,
            "segment_keys": [seg_name(1)],
        }
        self.store.add_segment(1, [{"term": "alpha", "note_id": "n1", "field": "body", "tf": 1, "op": "upsert"}])
        self.store.set_base(BASE_KEY, [])
        cleaned = self.compact()
        self.assertEqual(cleaned, 1)
        self.assertEqual(self.base_terms(), {})
        self.assertNotIn(PENDING_KEY, self.store.objects)
        self.assertEqual(self.store.objects[COMPACTION_KEY]["generation"], 1)


if __name__ == "__main__":
    unittest.main()
