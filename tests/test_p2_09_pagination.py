"""P2-09 分页穷尽回归测试。

确保关键列表/扫描路径耗尽所有分页标记，不再静默截断：
- common.list_versions 读全部分页版本对象（不按保留上限截断）；
- common.list_note_page 跨多页 Query 凑满目标偏移；
- common.list_common_prefixes 跨 ContinuationToken 读取全部前缀；
- ddb_domains.scan_all_shares 跨 LastEvaluatedKey 扫描全部共享；
- ddb.query_all_notes 跨 LastEvaluatedKey 读取全部笔记。
"""

from __future__ import annotations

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
from cloudjian_common import common, const, ddb, ddb_domains  # noqa: E402

OWNER_UUID = "01JCG4A9P3R5S7W9W1Y3Z5B7C1"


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


class ListVersionsPaginationTest(PatchCase):
    def test_reads_all_pages_beyond_retention_cap(self):
        total = const.MAX_VERSIONS + 120
        pages: list[dict[str, Any]] = []
        page_size = 50
        for offset in range(0, total, page_size):
            contents = [
                {
                    "Key": f"{common.versions_prefix(OWNER_UUID, 'note1')}{1000 + i:013d}.md",
                    "Size": 10,
                }
                for i in range(offset, min(offset + page_size, total))
            ]
            pages.append({"Contents": contents, "IsTruncated": offset + page_size < total})
        calls: list[dict[str, Any]] = []

        class FakeS3:
            def list_objects_v2(self, **kwargs):
                calls.append(kwargs)
                return pages[len(calls) - 1]

        self.patch(common, "bucket", lambda: "bucket")
        self.patch(common, "s3", lambda: FakeS3())
        rows = common.list_versions(OWNER_UUID, "note1")
        self.assertEqual(len(rows), total)
        self.assertEqual(len(calls), (total + page_size - 1) // page_size)
        self.assertEqual(rows[0]["ts"], f"{1000 + total - 1:013d}")
        self.assertEqual(rows[-1]["ts"], "0000000001000")

    def test_list_prefix_not_used_for_versions(self):
        # 防止回退到单页 list_prefix(limit=...) 实现
        self.patch(common, "bucket", lambda: "bucket")

        class FakeS3:
            def list_objects_v2(self, **kwargs):
                return {
                    "Contents": [
                        {"Key": f"{common.versions_prefix(OWNER_UUID, 'n')}{i:013d}.md", "Size": 1}
                        for i in range(5)
                    ],
                    "IsTruncated": False,
                }

        self.patch(common, "s3", lambda: FakeS3())
        self.assertEqual(len(common.list_versions(OWNER_UUID, "n")), 5)


class ListNotePagePaginationTest(PatchCase):
    def test_multi_page_query_reaches_page_offset(self):
        total = 130
        rows = [
            {
                "note_id": f"n{i:03d}",
                "state": const.TARGET_ACTIVE,
                "updated_at": total - i,
            }
            for i in range(total)
        ]
        calls: list[int] = []

        def query_notes(owner, category, limit, start, gen):
            index = int(start["i"]) if start else 0
            calls.append(index)
            # 每页最多返回 7 条，强制跨多页
            chunk = rows[index : index + min(7, limit)]
            next_index = index + len(chunk)
            next_key = {"i": next_index} if next_index < total else None
            return chunk, next_key

        self.patch(common, "active_index_generation", lambda owner: "0")
        self.patch(ddb, "query_notes", query_notes)
        page_rows, has_more, fetched = common.list_note_page(
            OWNER_UUID, "", True, "updated", None, page=5, page_size=20
        )
        self.assertEqual(len(page_rows), 20)
        self.assertTrue(has_more)
        self.assertEqual(page_rows[0]["note_id"], "n080")
        self.assertEqual(page_rows[-1]["note_id"], "n099")
        self.assertGreaterEqual(len(calls), 14)


class ListCommonPrefixesPaginationTest(PatchCase):
    def test_exhausts_continuation_tokens(self):
        pages = [
            {
                "CommonPrefixes": [{"Prefix": "users/a/assets/public/x/"}],
                "IsTruncated": True,
                "NextContinuationToken": "t1",
            },
            {
                "CommonPrefixes": [{"Prefix": "users/b/assets/public/y/"}],
                "IsTruncated": True,
                "NextContinuationToken": "t2",
            },
            {
                "CommonPrefixes": [{"Prefix": "users/c/assets/public/z/"}],
                "IsTruncated": False,
            },
        ]
        calls: list[dict[str, Any]] = []

        class FakeS3:
            def list_objects_v2(self, **kwargs):
                calls.append(kwargs)
                return pages[len(calls) - 1]

        self.patch(common, "bucket", lambda: "bucket")
        self.patch(common, "s3", lambda: FakeS3())
        result = common.list_common_prefixes("users/")
        self.assertEqual(
            result,
            [
                "users/a/assets/public/x/",
                "users/b/assets/public/y/",
                "users/c/assets/public/z/",
            ],
        )
        self.assertNotIn("ContinuationToken", calls[0])
        self.assertEqual(calls[1]["ContinuationToken"], "t1")
        self.assertEqual(calls[2]["ContinuationToken"], "t2")


class ScanAllSharesPaginationTest(PatchCase):
    def test_exhausts_last_evaluated_key(self):
        pages = [
            {"Items": [{"pk": "SHARE#1", "sk": "META", "share_id": "1", "owner_uuid": OWNER_UUID}], "LastEvaluatedKey": {"pk": "SHARE#1"}},
            {"Items": [{"pk": "SHARE#2", "sk": "META", "share_id": "2", "owner_uuid": OWNER_UUID}], "LastEvaluatedKey": {"pk": "SHARE#2"}},
            {"Items": [{"pk": "SHARE#3", "sk": "META", "share_id": "3", "owner_uuid": OWNER_UUID}]},
        ]
        calls: list[dict[str, Any]] = []

        class FakeTable:
            def scan(self, **kwargs):
                calls.append(kwargs)
                return pages[len(calls) - 1]

        self.patch(ddb_domains, "_table_for", lambda name: FakeTable())
        rows = ddb_domains.scan_all_shares()
        self.assertEqual([row["share_id"] for row in rows], ["1", "2", "3"])
        self.assertEqual(len(calls), 3)
        self.assertNotIn("ExclusiveStartKey", calls[0])
        self.assertEqual(calls[1]["ExclusiveStartKey"], {"pk": "SHARE#1"})
        self.assertEqual(calls[2]["ExclusiveStartKey"], {"pk": "SHARE#2"})


class QueryAllNotesPaginationTest(PatchCase):
    def test_exhausts_last_evaluated_key(self):
        pages = [
            ([{"note_id": "a", "state": const.TARGET_ACTIVE}], {"pk": "p1"}),
            ([{"note_id": "b", "state": const.TARGET_ACTIVE}], {"pk": "p2"}),
            ([{"note_id": "c", "state": const.TARGET_ACTIVE}], None),
        ]
        calls: list[Any] = []

        def query_notes(owner, category, limit, start, gen):
            calls.append(start)
            return pages[len(calls) - 1]

        self.patch(ddb, "get_active_generation", lambda owner: "0")
        self.patch(ddb, "query_notes", query_notes)
        rows = ddb.query_all_notes(OWNER_UUID)
        self.assertEqual([row["note_id"] for row in rows], ["a", "b", "c"])
        self.assertEqual(calls, [None, {"pk": "p1"}, {"pk": "p2"}])


if __name__ == "__main__":
    unittest.main()
