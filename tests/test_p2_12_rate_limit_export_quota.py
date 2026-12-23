"""P2-12 共享限流与 PDF 导出配额回归测试。

覆盖：
- 匿名公开读取按 IP/按 token 的共享 DynamoDB 固定窗口限流，429 + Retry-After + 指标；
- 限流存储异常失败关闭（500 RATE_LIMIT_FAILED），不放行匿名流量；
- ddbx.increment_counter 原子计数项形状与 TTL，consume_rate_limit 分桶；
- PDF 导出用户并发、全局槽位、频率（10/10min）、日配额（50/天 UTC）拒绝与指标维度；
- 拒绝/创建失败/调用失败释放已占用的用户锁与全局槽位；
- PDF worker 无论跳过、失败都释放 reservation。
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
from cloudjian_common import common, const, ddb_domains as ddbx  # noqa: E402


def _load(name: str, relative: str):
    spec = importlib.util.spec_from_file_location(name, ROOT / "src" / relative / "lambda_funtion.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


PUBLIC = _load("cj_p2_12_public_get", "cloudjian-get-public_note_get")
EXPORTS = _load("cj_p2_12_exports_create", "cloudjian-post-exports_create")
if "render" not in sys.modules:
    _render = types.ModuleType("render")
    _render.build_html = lambda title, content, cdn: f"<html>{title}</html>"
    sys.modules["render"] = _render
PDF_WORKER = _load("cj_p2_12_export_worker", "cloudjian-export-pdf_run")

USER = "test-user"
OWNER = "01JCG4A9P3R5S7W9W1Y3Z5B7C1"
NOTE_ID = "01ARZ3NDEKTSV4RRFFQ69G5FAV"
JOB_ID = "01ARZ3NDEKTSV4RRFFQ69G5FAW"
TOKEN = "A" * 22
NOW = 1_700_000_000_000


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


class CounterHelperTest(PatchCase):
    def test_increment_counter_writes_rate_item_with_ttl(self):
        calls: list[dict[str, Any]] = []

        class FakeTable:
            def update_item(self, **kwargs):
                calls.append(kwargs)
                return {"Attributes": {"count": 7}}

        self.patch(ddbx, "_table_for", lambda name: FakeTable())
        value = ddbx.increment_counter("public_ip:abc:1", 120, now_ms=1_700_000_000_000)
        self.assertEqual(value, 7)
        call = calls[0]
        self.assertEqual(call["Key"], {"pk": "RATE#public_ip:abc:1", "sk": "META"})
        self.assertIn("ADD #count :amount", call["UpdateExpression"])
        self.assertEqual(call["ExpressionAttributeValues"][":amount"], 1)
        self.assertEqual(call["ExpressionAttributeValues"][":expires"], 1_700_000_000_000 + 120_000)
        self.assertEqual(call["ExpressionAttributeValues"][":ttl"], 1_700_000_000 + 120)
        self.assertEqual(call["ReturnValues"], "ALL_NEW")

    def test_increment_counter_without_attributes_returns_amount(self):
        class FakeTable:
            def update_item(self, **kwargs):
                return {}

        self.patch(ddbx, "_table_for", lambda name: FakeTable())
        self.assertEqual(ddbx.increment_counter("k", 60, amount=2, now_ms=1000), 2)

    def test_consume_rate_limit_buckets_by_window_and_threshold(self):
        calls: list[dict[str, Any]] = []

        def increment_counter(counter_key, ttl_sec, amount=1, now_ms=None):
            calls.append({"key": counter_key, "ttl": ttl_sec, "now": now_ms, "amount": amount})
            return 3

        self.patch(ddbx, "increment_counter", increment_counter)
        allowed, count = common.consume_rate_limit("bucket", 3, 60, now=132_500)
        self.assertTrue(allowed)
        self.assertEqual(count, 3)
        self.assertEqual(calls[0], {"key": "bucket:2", "ttl": 120, "now": 132_500, "amount": 1})

        self.patch(ddbx, "increment_counter", lambda *a, **k: 4)
        allowed, count = common.consume_rate_limit("bucket", 3, 60, now=132_500)
        self.assertFalse(allowed)
        self.assertEqual(count, 4)

    def test_retry_after_rounds_up_to_window_boundary(self):
        self.assertEqual(common.rate_limit_retry_after(60, now=132_500), 48)
        self.assertEqual(common.rate_limit_retry_after(60, now=120_000), 60)
        self.assertEqual(common.rate_limit_retry_after(60, now=179_999), 1)


class PublicRateLimitTest(PatchCase):
    def setUp(self):
        super().setUp()
        self.patch(common, "now_ms", lambda: NOW)
        self.patch(common, "client_ip", lambda event: "203.0.113.7")
        self.patch(common, "path_params", lambda event: {"public_token": TOKEN})
        self.patch(common, "account_readable", lambda owner_uuid, cache=None: True)

    def event(self):
        return {"headers": {}, "pathParameters": {"public_token": TOKEN}}

    def test_ip_limit_rejects_before_reading_link(self):
        calls: list[dict[str, Any]] = []

        def consume(bucket, limit, window_sec, now=None):
            calls.append({"bucket": bucket, "limit": limit, "window": window_sec, "now": now})
            return False, const.PUBLIC_RATE_IP_LIMIT + 1

        self.patch(common, "consume_rate_limit", consume)
        self.patch(common, "get_json", lambda *a, **k: (_ for _ in ()).throw(AssertionError("should not read link")))
        response, log = self.invoke(PUBLIC, self.event())
        self.assertEqual(response["statusCode"], 429)
        body = json.loads(response["body"])
        self.assertEqual(body["error_message"], const.ERRORS["PUBLIC_RATE_LIMITED"][1])
        expected_retry = str(common.rate_limit_retry_after(const.PUBLIC_RATE_WINDOW_SEC, NOW))
        self.assertEqual(response["headers"]["Retry-After"], expected_retry)
        self.assertEqual(log["error_code"], "PUBLIC_RATE_LIMITED")
        self.assertEqual(log["rate_limited"], "ip")
        self.assertEqual(log["rate_ip_count"], const.PUBLIC_RATE_IP_LIMIT + 1)
        self.assertEqual(log[const.ERROR_METRICS["PUBLIC_RATE_LIMITED"]], 1)
        self.assertEqual(
            calls,
            [
                {
                    "bucket": f"public_ip:{common.scope_hash('203.0.113.7')}",
                    "limit": const.PUBLIC_RATE_IP_LIMIT,
                    "window": const.PUBLIC_RATE_WINDOW_SEC,
                    "now": NOW,
                }
            ],
        )

    def test_token_limit_is_independent_of_ip_limit(self):
        calls: list[dict[str, Any]] = []

        def consume(bucket, limit, window_sec, now=None):
            calls.append((bucket, limit, window_sec))
            if bucket.startswith("public_ip:"):
                return True, 5
            return False, const.PUBLIC_RATE_TOKEN_LIMIT + 1

        self.patch(common, "consume_rate_limit", consume)
        self.patch(
            common,
            "get_json",
            lambda key, missing_ok=False: (
                {
                    "status": const.TARGET_ACTIVE,
                    "expires_at": None,
                    "owner_uuid": OWNER,
                    "note_id": NOTE_ID,
                    "token": TOKEN,
                },
                None,
            ),
        )
        self.patch(common, "get_note_map", lambda *a, **k: (_ for _ in ()).throw(AssertionError("should not read note")))
        response, log = self.invoke(PUBLIC, self.event())
        self.assertEqual(response["statusCode"], 429)
        self.assertEqual(log["rate_limited"], "token")
        self.assertEqual(
            calls,
            [
                (f"public_ip:{common.scope_hash('203.0.113.7')}", const.PUBLIC_RATE_IP_LIMIT, const.PUBLIC_RATE_WINDOW_SEC),
                (f"public_token:{common.scope_hash(TOKEN)}", const.PUBLIC_RATE_TOKEN_LIMIT, const.PUBLIC_RATE_WINDOW_SEC),
            ],
        )

    def test_success_logs_counts_and_returns_note(self):
        calls: list[str] = []

        def consume(bucket, limit, window_sec, now=None):
            calls.append(bucket)
            return True, 1

        self.patch(common, "consume_rate_limit", consume)
        self.patch(
            common,
            "get_json",
            lambda key, missing_ok=False: (
                {
                    "status": const.TARGET_ACTIVE,
                    "expires_at": None,
                    "owner_uuid": OWNER,
                    "note_id": NOTE_ID,
                    "token": TOKEN,
                },
                None,
            ),
        )
        self.patch(common, "get_note_map", lambda owner, note_id: {"state": const.TARGET_ACTIVE})
        self.patch(
            common,
            "get_note",
            lambda owner, note_id: (
                None,
                {"title": "公开标题", "public_token": TOKEN, "updated_at": 123},
                "",
                "",
                '"e"',
            ),
        )
        response, log = self.invoke(PUBLIC, self.event())
        self.assertEqual(response["statusCode"], 200)
        body = json.loads(response["body"])["body"]
        self.assertEqual(body["title"], "公开标题")
        self.assertEqual(log["rate_ip_count"], 1)
        self.assertEqual(log["rate_token_count"], 1)
        self.assertEqual(len(calls), 2)

    def test_different_ips_use_different_buckets(self):
        buckets: list[str] = []
        self.patch(common, "consume_rate_limit", lambda bucket, limit, window_sec, now=None: (buckets.append(bucket) or True, 1))
        self.patch(common, "get_json", lambda key, missing_ok=False: (None, None))
        self.invoke(PUBLIC, self.event())
        self.patch(common, "client_ip", lambda event: "198.51.100.9")
        self.invoke(PUBLIC, self.event())
        self.assertNotEqual(buckets[0], buckets[1])
        self.assertEqual(buckets[0], f"public_ip:{common.scope_hash('203.0.113.7')}")
        self.assertEqual(buckets[1], f"public_ip:{common.scope_hash('198.51.100.9')}")

    def test_rate_limit_store_failure_fails_closed(self):
        def consume(*a, **k):
            raise RuntimeError("ddb down")

        self.patch(common, "consume_rate_limit", consume)
        response, log = self.invoke(PUBLIC, self.event())
        self.assertEqual(response["statusCode"], 500)
        self.assertEqual(log["error_code"], const.LOG_CODE_RATE_LIMIT_FAILED)
        self.assertEqual(log["rate_limit_failed"], "RuntimeError")
        self.assertNotIn(const.ERROR_METRICS["PUBLIC_RATE_LIMITED"], log)


class PdfExportQuotaTest(PatchCase):
    def setUp(self):
        super().setUp()
        self.patch(common, "auth_guard", lambda event, **kw: {"user_uuid": USER})
        self.patch(common, "parse_json_body", lambda event: {"note_id": NOTE_ID, "format": "pdf"})
        self.patch(common, "find_note_owner", lambda user, note_id: USER)
        self.patch(common, "get_note_map", lambda owner, note_id: {"state": const.TARGET_ACTIVE})
        self.patch(
            common,
            "get_note",
            lambda owner, note_id: (None, {"title": "标题", "slug": "slug"}, "body", "", '"e"'),
        )
        self.patch(common, "now_ms", lambda: NOW)
        self.patch(common, "new_ulid", lambda: JOB_ID)
        self.releases: list[tuple[str, str, Any]] = []
        self.patch(
            common,
            "release_pdf_export_reservation",
            lambda owner, job_id, slot=None: self.releases.append((owner, job_id, slot)),
        )
        self.refunds: list[tuple[str, int, int]] = []
        self.patch(
            common,
            "refund_rate_limit",
            lambda bucket, window_sec, now=None: self.refunds.append((bucket, window_sec, now)),
        )

    def event(self):
        return {"headers": {}, "body": json.dumps({"note_id": NOTE_ID, "format": "pdf"})}

    def _assert_rejected(self, response, log, reason: str, retry_after: int):
        self.assertEqual(response["statusCode"], 429)
        body = json.loads(response["body"])
        self.assertEqual(body["error_message"], const.ERRORS["EXPORT_QUOTA_EXCEEDED"][1])
        self.assertEqual(response["headers"]["Retry-After"], str(retry_after))
        self.assertEqual(log["error_code"], "EXPORT_QUOTA_EXCEEDED")
        self.assertEqual(log["export_rejected_reason"], reason)
        self.assertEqual(log["reason"], reason)
        self.assertEqual(log[const.METRIC_EXPORT_PDF_REJECTED], 1)
        aws = log["_aws"]["CloudWatchMetrics"][0]
        self.assertEqual(aws["Dimensions"], [["reason"]])
        self.assertIn({"Name": const.METRIC_EXPORT_PDF_REJECTED, "Unit": "Count"}, aws["Metrics"])

    def test_user_concurrency_rejects_without_touching_slots_or_quota(self):
        self.patch(common, "acquire_lock", lambda *a, **k: "existing-job")
        self.patch(common, "acquire_pdf_export_slot", lambda job_id: (_ for _ in ()).throw(AssertionError("no slot")))
        self.patch(common, "consume_rate_limit", lambda *a, **k: (_ for _ in ()).throw(AssertionError("no quota")))
        response, log = self.invoke(EXPORTS, self.event())
        self._assert_rejected(response, log, "user_concurrency", 5)
        self.assertEqual(self.releases, [])

    def test_global_concurrency_releases_user_lock(self):
        lock_calls: list[tuple[Any, ...]] = []

        def acquire_lock(owner, key, job_id, fields=None, ttl_sec=None):
            lock_calls.append((owner, key, job_id, fields, ttl_sec))
            return None

        self.patch(common, "acquire_lock", acquire_lock)
        self.patch(common, "acquire_pdf_export_slot", lambda job_id: None)
        response, log = self.invoke(EXPORTS, self.event())
        self._assert_rejected(response, log, "global_concurrency", 5)
        self.assertEqual(
            lock_calls,
            [(USER, const.EXPORT_PDF_USER_LOCK, JOB_ID, {"type": "export_pdf"}, const.EXPORT_PDF_LOCK_TTL_SEC)],
        )
        self.assertEqual(self.releases, [(USER, JOB_ID, None)])

    def test_rate_limit_rejection_releases_slot_and_user_lock(self):
        self.patch(common, "acquire_lock", lambda *a, **k: None)
        self.patch(common, "acquire_pdf_export_slot", lambda job_id: 2)
        quota_calls: list[tuple[str, int, int]] = []

        def consume(bucket, limit, window_sec, now=None):
            quota_calls.append((bucket, limit, window_sec))
            return False, limit + 1

        self.patch(common, "consume_rate_limit", consume)
        response, log = self.invoke(EXPORTS, self.event())
        expected_retry = common.rate_limit_retry_after(const.EXPORT_PDF_RATE_WINDOW_SEC, NOW)
        self._assert_rejected(response, log, "rate_limit", expected_retry)
        self.assertEqual(
            quota_calls,
            [(f"export_pdf_rate:{USER}", const.EXPORT_PDF_RATE_LIMIT, const.EXPORT_PDF_RATE_WINDOW_SEC)],
        )
        self.assertEqual(self.releases, [(USER, JOB_ID, 2)])

    def test_daily_quota_rejection_uses_utc_day_window(self):
        self.patch(common, "acquire_lock", lambda *a, **k: None)
        self.patch(common, "acquire_pdf_export_slot", lambda job_id: 1)
        quota_calls: list[tuple[str, int, int]] = []

        def consume(bucket, limit, window_sec, now=None):
            quota_calls.append((bucket, limit, window_sec))
            if bucket.startswith("export_pdf_daily:"):
                return False, limit + 1
            return True, 1

        self.patch(common, "consume_rate_limit", consume)
        response, log = self.invoke(EXPORTS, self.event())
        expected_retry = common.rate_limit_retry_after(const.EXPORT_PDF_DAILY_WINDOW_SEC, NOW)
        self._assert_rejected(response, log, "daily_quota", expected_retry)
        self.assertEqual(
            quota_calls,
            [
                (f"export_pdf_rate:{USER}", const.EXPORT_PDF_RATE_LIMIT, const.EXPORT_PDF_RATE_WINDOW_SEC),
                (f"export_pdf_daily:{USER}", const.EXPORT_PDF_DAILY_LIMIT, const.EXPORT_PDF_DAILY_WINDOW_SEC),
            ],
        )
        self.assertEqual(self.releases, [(USER, JOB_ID, 1)])
        self.assertEqual(self.refunds, [])

    def test_quota_store_failure_releases_reservation_and_returns_500(self):
        self.patch(common, "acquire_lock", lambda *a, **k: None)
        self.patch(common, "acquire_pdf_export_slot", lambda job_id: 3)

        def consume(*a, **k):
            raise RuntimeError("quota table down")

        self.patch(common, "consume_rate_limit", consume)
        response, log = self.invoke(EXPORTS, self.event())
        self.assertEqual(response["statusCode"], 500)
        self.assertEqual(log["error_code"], "INTERNAL_ERROR")
        self.assertEqual(log["quota_store_failed"], "RuntimeError")
        self.assertEqual(self.releases, [(USER, JOB_ID, 3)])
        self.assertEqual(self.refunds, [])

    def test_success_reserves_slot_and_embeds_in_job_scope(self):
        lock_calls: list[tuple[Any, ...]] = []
        quota_calls: list[str] = []
        created: list[dict[str, Any]] = []
        invoked: list[tuple[str, str]] = []

        def acquire_lock(owner, key, job_id, fields=None, ttl_sec=None):
            lock_calls.append((owner, key, job_id, fields, ttl_sec))
            return None

        def consume(bucket, limit, window_sec, now=None):
            quota_calls.append(bucket)
            return True, 1

        def create_job(owner, job_type, scope, total, result=None, job_id=None):
            created.append(
                {
                    "owner": owner,
                    "type": job_type,
                    "scope": scope,
                    "total": total,
                    "result": result,
                    "job_id": job_id,
                }
            )
            return {"job_id": job_id, "type": job_type, "scope": scope}

        self.patch(common, "acquire_lock", acquire_lock)
        self.patch(common, "acquire_pdf_export_slot", lambda job_id: 2)
        self.patch(common, "consume_rate_limit", consume)
        self.patch(common, "create_job", create_job)
        self.patch(common, "invoke_pdf_worker", lambda job_id, owner: invoked.append((job_id, owner)))
        response, log = self.invoke(EXPORTS, self.event())
        self.assertEqual(response["statusCode"], 202)
        self.assertEqual(json.loads(response["body"])["body"], {"job_id": JOB_ID})
        self.assertEqual(
            lock_calls,
            [(USER, const.EXPORT_PDF_USER_LOCK, JOB_ID, {"type": "export_pdf"}, const.EXPORT_PDF_LOCK_TTL_SEC)],
        )
        self.assertEqual(
            quota_calls,
            [f"export_pdf_rate:{USER}", f"export_pdf_daily:{USER}"],
        )
        self.assertEqual(created[0]["type"], "export_pdf")
        self.assertEqual(created[0]["job_id"], JOB_ID)
        self.assertEqual(created[0]["scope"]["reservation"], {"slot": 2, "quota_now": NOW})
        self.assertEqual(created[0]["scope"]["note_id"], NOTE_ID)
        self.assertEqual(invoked, [(JOB_ID, USER)])
        self.assertEqual(log["export_slot"], 2)
        self.assertEqual(log["export_rate_count"], 1)
        self.assertEqual(log["export_daily_count"], 1)
        self.assertEqual(self.releases, [])

    def test_create_job_failure_releases_reservation(self):
        self.patch(common, "acquire_lock", lambda *a, **k: None)
        self.patch(common, "acquire_pdf_export_slot", lambda job_id: 1)
        self.patch(common, "consume_rate_limit", lambda *a, **k: (True, 1))
        self.patch(common, "create_job", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("conflict")))
        response, _log = self.invoke(EXPORTS, self.event())
        self.assertEqual(response["statusCode"], 500)
        self.assertEqual(self.releases, [(USER, JOB_ID, 1)])
        self.assertEqual(
            self.refunds,
            [
                (f"export_pdf_rate:{USER}", const.EXPORT_PDF_RATE_WINDOW_SEC, NOW),
                (f"export_pdf_daily:{USER}", const.EXPORT_PDF_DAILY_WINDOW_SEC, NOW),
            ],
        )

    def test_invoke_worker_failure_deletes_job_and_releases_reservation(self):
        deleted: list[tuple[str, str]] = []
        self.patch(common, "acquire_lock", lambda *a, **k: None)
        self.patch(common, "acquire_pdf_export_slot", lambda job_id: 1)
        self.patch(common, "consume_rate_limit", lambda *a, **k: (True, 1))
        self.patch(common, "create_job", lambda *a, **k: {"job_id": JOB_ID})
        self.patch(common, "invoke_pdf_worker", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("invoke failed")))
        self.patch(common, "delete_job", lambda owner, job_id: deleted.append((owner, job_id)))
        response, _log = self.invoke(EXPORTS, self.event())
        self.assertEqual(response["statusCode"], 500)
        self.assertEqual(deleted, [(USER, JOB_ID)])
        self.assertEqual(self.releases, [(USER, JOB_ID, 1)])
        self.assertEqual(
            self.refunds,
            [
                (f"export_pdf_rate:{USER}", const.EXPORT_PDF_RATE_WINDOW_SEC, NOW),
                (f"export_pdf_daily:{USER}", const.EXPORT_PDF_DAILY_WINDOW_SEC, NOW),
            ],
        )


class ExportSlotHelperTest(PatchCase):
    def test_acquire_pdf_export_slot_picks_first_free_slot(self):
        scopes: list[str] = []

        def acquire_global_lock(scope, holder, ttl_sec=None, job_fields=None):
            scopes.append(scope)
            return "busy" if scope.endswith(":1") else None

        self.patch(common, "acquire_global_lock", acquire_global_lock)
        slot = common.acquire_pdf_export_slot(JOB_ID)
        self.assertEqual(slot, 2)
        self.assertEqual(
            scopes,
            [
                f"{const.EXPORT_PDF_SLOT_PREFIX}1",
                f"{const.EXPORT_PDF_SLOT_PREFIX}2",
            ],
        )

    def test_acquire_pdf_export_slot_returns_none_when_all_busy(self):
        self.patch(common, "acquire_global_lock", lambda *a, **k: "busy")
        self.assertIsNone(common.acquire_pdf_export_slot(JOB_ID))

    def test_release_reservation_releases_slot_and_user_lock(self):
        global_releases: list[tuple[str, str]] = []
        lock_releases: list[tuple[str, str, str]] = []
        self.patch(common, "release_global_lock", lambda scope, holder: global_releases.append((scope, holder)))
        self.patch(common, "release_lock", lambda owner, key, job_id=None: lock_releases.append((owner, key, job_id)))
        common.release_pdf_export_reservation(USER, JOB_ID, 2)
        self.assertEqual(global_releases, [(f"{const.EXPORT_PDF_SLOT_PREFIX}2", JOB_ID)])
        self.assertEqual(lock_releases, [(USER, const.EXPORT_PDF_USER_LOCK, JOB_ID)])

    def test_release_reservation_soft_logs_failures(self):
        self.patch(common, "release_global_lock", lambda *a: (_ for _ in ()).throw(RuntimeError("x")))
        self.patch(common, "release_lock", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("y")))
        token = common.begin_log_capture()
        try:
            common.release_pdf_export_reservation(USER, JOB_ID, 1)
            soft = common.end_log_capture(token)
        finally:
            token = None
        self.assertEqual(soft.get("pdf_export_slot_release_failed"), "RuntimeError")
        self.assertEqual(soft.get("pdf_export_lock_release_failed"), "RuntimeError")


class PdfWorkerReleaseTest(PatchCase):
    def setUp(self):
        super().setUp()
        self.releases: list[tuple[str, str, Any]] = []
        self.patch(
            common,
            "release_pdf_export_reservation",
            lambda owner, job_id, slot=None: self.releases.append((owner, job_id, slot)),
        )
        self.patch(common, "is_ulid", lambda value: isinstance(value, str) and len(value) == 26)
        self.worker_refunds: list[tuple[str, int, int]] = []
        self.patch(
            common,
            "refund_rate_limit",
            lambda bucket, window_sec, now=None: self.worker_refunds.append((bucket, window_sec, now)),
        )

    def _job(self, status: str = const.JOB_STATUS_RUNNING, slot: Any = 2, quota_now: Any = NOW):
        reservation: dict[str, Any] = {"slot": slot}
        if quota_now is not None:
            reservation["quota_now"] = quota_now
        return {
            "job_id": JOB_ID,
            "type": "export_pdf",
            "owner_uuid": OWNER,
            "status": status,
            "scope": {
                "note_id": NOTE_ID,
                "key": f"exports/{OWNER}/{NOTE_ID}.pdf",
                "filename": "x.pdf",
                "title": "t",
                "reservation": reservation,
            },
        }

    def test_terminal_job_skips_but_releases_reservation(self):
        self.patch(common, "get_job", lambda owner, job_id: self._job(const.JOB_STATUS_DONE))
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            result = PDF_WORKER.logic({"job_id": JOB_ID, "user_uuid": OWNER})
        self.assertEqual(result, {"ok": True})
        self.assertEqual(self.releases, [(OWNER, JOB_ID, 2)])
        self.assertEqual(self.worker_refunds, [])
        log = json.loads(buf.getvalue().splitlines()[-1])
        self.assertEqual(log["status"], "skipped")

    def test_failure_releases_reservation_and_emits_s3_config_metric(self):
        self.patch(common, "get_job", lambda owner, job_id: self._job())
        self.patch(common, "get_note", lambda owner, note_id: (_ for _ in ()).throw(common.S3ConfigError("NoSuchBucket")))
        fail_calls: list[dict[str, Any]] = []
        self.patch(
            PDF_WORKER,
            "_fail",
            lambda *a, **k: fail_calls.append({"args": a, "kwargs": k}) or True,
        )
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            result = PDF_WORKER.logic({"job_id": JOB_ID, "user_uuid": OWNER})
        self.assertEqual(result, {"ok": False})
        self.assertEqual(self.releases, [(OWNER, JOB_ID, 2)])
        self.assertEqual(fail_calls[0]["args"][3], "s3_config_error")
        self.assertEqual(fail_calls[0]["kwargs"]["metrics"], {const.METRIC_S3_CONFIG_ERROR: 1})

    def test_exception_releases_reservation_and_marks_job_failed(self):
        self.patch(common, "get_job", lambda owner, job_id: self._job())
        self.patch(common, "get_note", lambda owner, note_id: (_ for _ in ()).throw(RuntimeError("boom")))
        updated: list[dict[str, Any]] = []
        self.patch(
            common,
            "update_job_fields",
            lambda job, fields: updated.append(fields) or {"job_id": JOB_ID},
        )
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            result = PDF_WORKER.logic({"job_id": JOB_ID, "user_uuid": OWNER})
        self.assertEqual(result, {"ok": False})
        self.assertEqual(self.releases, [(OWNER, JOB_ID, 2)])
        self.assertEqual(updated[0]["status"], const.JOB_STATUS_FAILED)
        self.assertEqual(
            self.worker_refunds,
            [
                (f"export_pdf_rate:{OWNER}", const.EXPORT_PDF_RATE_WINDOW_SEC, NOW),
                (f"export_pdf_daily:{OWNER}", const.EXPORT_PDF_DAILY_WINDOW_SEC, NOW),
            ],
        )
        log = json.loads(buf.getvalue().splitlines()[-1])
        self.assertEqual(log["status"], "failed")
        self.assertEqual(log["reason"], "RuntimeError")

    def test_failure_without_quota_reservation_does_not_refund(self):
        self.patch(common, "get_job", lambda owner, job_id: self._job(quota_now=None))
        self.patch(common, "get_note", lambda owner, note_id: (_ for _ in ()).throw(RuntimeError("boom")))
        self.patch(common, "update_job_fields", lambda job, fields: {"job_id": JOB_ID})
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            result = PDF_WORKER.logic({"job_id": JOB_ID, "user_uuid": OWNER})
        self.assertEqual(result, {"ok": False})
        self.assertEqual(self.worker_refunds, [])

    def test_failure_conflict_does_not_refund(self):
        self.patch(common, "get_job", lambda owner, job_id: self._job())
        self.patch(common, "get_note", lambda owner, note_id: (_ for _ in ()).throw(RuntimeError("boom")))
        self.patch(common, "update_job_fields", lambda job, fields: None)
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            result = PDF_WORKER.logic({"job_id": JOB_ID, "user_uuid": OWNER})
        self.assertEqual(result, {"ok": False})
        self.assertEqual(self.worker_refunds, [])


if __name__ == "__main__":
    unittest.main()
