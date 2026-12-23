"""审计 P2/P3 Layer 辅助能力回归测试。

覆盖：
- presign_post 固定 Content-Type 并精确约束 content-length-range；
- 文件库每用户数量/总容量配额判定；
- refund_rate_limit 按扣减时间窗口原子退还计数；
- query_file_items_page 按 FILE# SK 倒序分页并返回 has_more。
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

        def __and__(self, other):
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


class PresignPostTest(PatchCase):
    def test_presign_post_exact_size_and_content_type(self):
        captured: dict[str, Any] = {}

        class FakeS3:
            def generate_presigned_post(self, **kwargs):
                captured.update(kwargs)
                return {"url": "https://bucket.s3/", "fields": {"key": kwargs["Key"], "policy": "p"}}

        self.patch(common, "s3", lambda: FakeS3())
        self.patch(common, "bucket", lambda: "bucket")
        result = common.presign_post("users/u/assets/public/n/a/s.png", "image/png", 12345, 300)
        self.assertEqual(captured["Bucket"], "bucket")
        self.assertEqual(captured["Key"], "users/u/assets/public/n/a/s.png")
        self.assertEqual(captured["Fields"], {"Content-Type": "image/png"})
        self.assertEqual(
            captured["Conditions"],
            [{"Content-Type": "image/png"}, ["content-length-range", 12345, 12345]],
        )
        self.assertEqual(captured["ExpiresIn"], 300)
        self.assertEqual(result, {"upload_url": "https://bucket.s3/", "fields": {"key": "users/u/assets/public/n/a/s.png", "policy": "p"}})

    def test_presign_post_rejects_non_positive_size(self):
        with self.assertRaises(ValueError):
            common.presign_post("k", "text/plain", 0, 300)


class FileQuotaTest(unittest.TestCase):
    def test_count_limit(self):
        items = [{"size": 1} for _ in range(const.MAX_FILE_COUNT_PER_USER)]
        self.assertFalse(common.file_quota_ok(items, 1))

    def test_total_bytes_limit(self):
        items = [{"size": const.MAX_FILE_TOTAL_BYTES_PER_USER}]
        self.assertFalse(common.file_quota_ok(items, 1))
        self.assertTrue(common.file_quota_ok([{"size": 10}], 20))


class CounterRefundTest(PatchCase):
    def test_refund_rate_limit_uses_original_window(self):
        calls: list[dict[str, Any]] = []

        def decrement(counter_key, ttl_sec, now_ms=None):
            calls.append({"key": counter_key, "ttl": ttl_sec, "now": now_ms})
            return 0

        self.patch(ddbx, "decrement_counter", decrement)
        common.refund_rate_limit("export_pdf_daily:u", 86400, now=1_700_000_123_000)
        expected_window = 1_700_000_123_000 // (86400 * 1000)
        self.assertEqual(
            calls,
            [{"key": f"export_pdf_daily:u:{expected_window}", "ttl": 86460, "now": 1_700_000_123_000}],
        )

    def test_decrement_counter_delegates_negative_amount(self):
        calls: list[dict[str, Any]] = []

        def increment(counter_key, ttl_sec, amount=1, now_ms=None):
            calls.append({"key": counter_key, "ttl": ttl_sec, "amount": amount, "now": now_ms})
            return 2

        self.patch(ddbx, "increment_counter", increment)
        self.assertEqual(ddbx.decrement_counter("k:1", 120, now_ms=1000), 2)
        self.assertEqual(calls, [{"key": "k:1", "ttl": 120, "amount": -1, "now": 1000}])


class _AndKey:
    def __init__(self, *a, **k):
        pass

    def eq(self, *a, **k):
        return self

    def begins_with(self, *a, **k):
        return self

    def __and__(self, other):
        return self


class FilePageQueryTest(PatchCase):
    def setUp(self):
        super().setUp()
        self.patch(ddbx, "Key", _AndKey)

    def _fake_table(self, total: int):
        rows = [
            {"pk": "USER#u", "sk": f"FILE#{index:026d}", "file_id": f"f{index}", "size": index}
            for index in range(total - 1, -1, -1)
        ]
        calls: list[dict[str, Any]] = []

        class FakeTable:
            def query(self, **kwargs):
                calls.append(kwargs)
                start = int((kwargs.get("ExclusiveStartKey") or {}).get("idx", 0))
                limit = int(kwargs.get("Limit") or total)
                page = rows[start : start + limit]
                response: dict[str, Any] = {"Items": page}
                if start + limit < total:
                    response["LastEvaluatedKey"] = {"idx": start + limit}
                return response

        return FakeTable(), calls

    def test_returns_requested_page_and_has_more(self):
        table, calls = self._fake_table(5)
        self.patch(ddbx, "_table_for", lambda name: table)
        items, has_more = ddbx.query_file_items_page("u", 2, 2)
        self.assertEqual([item["file_id"] for item in items], ["f2", "f1"])
        self.assertTrue(has_more)
        self.assertTrue(calls[0]["ScanIndexForward"] is False)
        self.assertEqual(calls[0]["Limit"], 5)

    def test_last_page_has_no_more(self):
        table, _calls = self._fake_table(5)
        self.patch(ddbx, "_table_for", lambda name: table)
        items, has_more = ddbx.query_file_items_page("u", 3, 2)
        self.assertEqual([item["file_id"] for item in items], ["f0"])
        self.assertFalse(has_more)


if __name__ == "__main__":
    unittest.main()
