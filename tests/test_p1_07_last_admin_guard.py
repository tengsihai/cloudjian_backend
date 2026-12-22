"""P1-07 管理员修改全局串行锁 / 最后管理员不变量回归测试。

覆盖：
- 全局 admin_change 锁忙时返回 409 JOB_RUNNING，不读/写注册表、不调用 Cognito；
- 两名管理员互相降级（交错场景）时只有持锁者执行，另一请求 409，最终仍保留管理员；
- 前一次降级完成后的再次请求在锁内以 ConsistentRead 全分页重读注册表，拒绝移除最后一名管理员；
- 全局锁覆盖扫描与更新全过程，成功/失败/释放失败都不破坏响应并记录软告警；
- scan_registry_rows 耗尽分页并强制 ConsistentRead。

运行：python -m unittest discover -s tests -v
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

from cloudjian_common import common, const, ddb_domains  # noqa: E402


def _load_route(name: str, relative: str):
    path = ROOT / "src" / relative / "lambda_funtion.py"
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


ADMIN_UPDATE_MOD = _load_route("cj_p1_07_admin_users_update", "cloudjian-patch-admin_users_update")

ADMIN_A = "01JCG4A9P3R5S7W9W1Y3Z5B7C2"
ADMIN_B = "01JCG4A9P3R5S7W9W1Y3Z5B7C3"
PLAIN_USER = "01JCG4A9P3R5S7W9W1Y3Z5B7C4"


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


def row(user_uuid: str, username: str, *, role: str = "user", status: str = const.USER_STATUS_ACTIVE) -> dict[str, Any]:
    return {
        "user_uuid": user_uuid,
        "username": username,
        "role": role,
        "status": status,
        "must_change_password": False,
        "password_changed_at": 1,
        "created_at": 1,
        "updated_at": 100,
    }


class FakeRegistry:
    def __init__(self, rows: dict[str, dict[str, Any]], order: list[str] | None = None):
        self.rows = {uuid: copy.deepcopy(value) for uuid, value in rows.items()}
        self.calls: list[dict[str, Any]] = []
        self.get_calls: list[str] = []
        self.list_calls: list[dict[str, Any]] = []
        self.order = order if order is not None else []

    def get(self, user_uuid: str):
        self.get_calls.append(user_uuid)
        value = self.rows.get(user_uuid)
        return copy.deepcopy(value) if value is not None else None

    def list_rows(self, consistent: bool = False):
        self.list_calls.append({"consistent": consistent})
        self.order.append("scan")
        return [copy.deepcopy(value) for value in self.rows.values()]

    def update(self, user_uuid: str, sets, removes=(), **conds):
        self.order.append("update")
        self.calls.append(
            {
                "user_uuid": user_uuid,
                "sets": copy.deepcopy(dict(sets)),
                "removes": tuple(removes),
                "conds": dict(conds),
            }
        )
        current = self.rows.get(user_uuid)
        if current is None:
            return False
        if conds.get("expected_updated_at") is not None and current.get("updated_at") != conds["expected_updated_at"]:
            return False
        if conds.get("forbid_deleting") and current.get("status") == const.USER_STATUS_DELETING:
            return False
        if conds.get("expected_status") is not None and current.get("status") != conds["expected_status"]:
            return False
        if conds.get("expected_role") is not None and current.get("role") != conds["expected_role"]:
            return False
        if conds.get("forbid_auth_pending") and (
            current.get("auth_pending") is not None or current.get("auth_pending_at") is not None
        ):
            return False
        if conds.get("expected_auth_pending") is not None and current.get("auth_pending") != conds["expected_auth_pending"]:
            return False
        if (
            conds.get("expected_auth_pending_at") is not None
            and current.get("auth_pending_at") != conds["expected_auth_pending_at"]
        ):
            return False
        for key, value in sets.items():
            if value is None:
                current.pop(key, None)
            else:
                current[key] = copy.deepcopy(value)
        for key in removes:
            current.pop(key, None)
        return True


class FakeCognito:
    def __init__(self):
        self.calls: list[tuple[str, str]] = []

    def admin_disable_user(self, **kwargs):
        self.calls.append(("disable", str(kwargs.get("Username"))))

    def admin_enable_user(self, **kwargs):
        self.calls.append(("enable", str(kwargs.get("Username"))))

    def admin_add_user_to_group(self, **kwargs):
        self.calls.append(("add_group", f"{kwargs.get('Username')}:{kwargs.get('GroupName')}"))

    def admin_remove_user_from_group(self, **kwargs):
        self.calls.append(("remove_group", f"{kwargs.get('Username')}:{kwargs.get('GroupName')}"))


class FakeGlobalLock:
    def __init__(self, order: list[str] | None = None):
        self.held: str | None = None
        self.acquire_calls: list[dict[str, Any]] = []
        self.release_calls: list[tuple[str, str]] = []
        self.release_error: Exception | None = None
        self.order = order if order is not None else []
        self.mutex = threading.Lock()
        self.hold_hook = None

    def acquire(self, scope, holder, ttl_sec=None, job_fields=None):
        self.acquire_calls.append(
            {"scope": scope, "holder": holder, "ttl_sec": ttl_sec, "job_fields": copy.deepcopy(dict(job_fields or {}))}
        )
        self.order.append("acquire")
        with self.mutex:
            if self.held is not None:
                return self.held
            self.held = str(holder)
        if self.hold_hook is not None:
            self.hold_hook(str(holder))
        return None

    def release(self, scope, holder):
        self.release_calls.append((scope, holder))
        self.order.append("release")
        if self.release_error is not None:
            raise self.release_error
        with self.mutex:
            if self.held == str(holder):
                self.held = None

    def renew(self, scope, holder, ttl_sec=None):
        self.order.append("renew")
        return self.held == str(holder)

    def find(self, scope):
        return {"lock": {"job": {"job_id": self.held}}} if self.held else None


def make_event(caller_uuid: str, target_uuid: str, body: dict[str, Any]) -> dict[str, Any]:
    return {
        "caller_uuid": caller_uuid,
        "pathParameters": {"sub": target_uuid},
        "headers": {"content-type": "application/json"},
        "body": json.dumps(body),
    }


def invoke(event: dict[str, Any]):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        response = ADMIN_UPDATE_MOD.handler(event, None)
    return response


def response_body(response: dict[str, Any]) -> dict[str, Any]:
    return json.loads(response["body"])


class LastAdminGuardTest(PatchCase):
    def setUp(self):
        super().setUp()
        self.clock_value = 500
        self.order: list[str] = []
        self.registry = FakeRegistry(
            {
                ADMIN_A: row(ADMIN_A, "admin-a", role="admin"),
                ADMIN_B: row(ADMIN_B, "admin-b", role="admin"),
                PLAIN_USER: row(PLAIN_USER, "user-c"),
            },
            order=self.order,
        )
        self.cognito = FakeCognito()
        self.lock = FakeGlobalLock(order=self.order)
        self.soft_logs: list[dict[str, Any]] = []
        self.audits: list[Any] = []
        self.ulid_counter = 0

        def next_ulid() -> str:
            self.ulid_counter += 1
            return f"01JCHOLDER{self.ulid_counter:015d}"

        def next_now() -> int:
            self.clock_value += 10
            return self.clock_value

        self.patch(common, "auth_guard", lambda event, require_admin=False, **kw: {"user_uuid": event["caller_uuid"]})
        self.patch(common, "registry_row", self.registry.get)
        self.patch(common, "read_registry", self.registry.list_rows)
        self.patch(common, "update_registry_fields", self.registry.update)
        self.patch(common, "now_ms", next_now)
        self.patch(common, "new_ulid", next_ulid)
        self.patch(common, "cognito", lambda: self.cognito)
        self.patch(common, "user_pool_id", lambda: "pool-1")
        self.patch(common, "log_audit", lambda *args: self.audits.append(args))
        self.patch(common, "record_soft_log", lambda **kwargs: self.soft_logs.append(kwargs))
        self.patch(common, "acquire_global_lock", self.lock.acquire)
        self.patch(common, "release_global_lock", self.lock.release)
        self.patch(common, "renew_global_lock", self.lock.renew)
        self.patch(common, "find_global_lock", self.lock.find)

    def test_busy_global_lock_returns_409_without_registry_or_cognito(self):
        self.lock.held = "01JBUSYHOLDER0000000000000"
        response = invoke(make_event(ADMIN_A, ADMIN_B, {"role": "user"}))
        self.assertEqual(response["statusCode"], 409)
        self.assertEqual(response_body(response)["error_message"], const.ERRORS["JOB_RUNNING"][1])
        self.assertEqual(response["headers"].get("X-Job-Id"), "01JBUSYHOLDER0000000000000")
        self.assertEqual(self.lock.acquire_calls[0]["scope"], const.ADMIN_CHANGE_LOCK)
        self.assertEqual(self.lock.acquire_calls[0]["ttl_sec"], const.ADMIN_CHANGE_LOCK_TTL_SEC)
        self.assertEqual(self.registry.calls, [])
        self.assertEqual(self.registry.list_calls, [])
        self.assertEqual(self.cognito.calls, [])
        self.assertEqual(self.lock.release_calls, [])

    def test_success_holds_lock_across_consistent_scan_and_update_then_releases(self):
        response = invoke(make_event(ADMIN_A, ADMIN_B, {"role": "user"}))
        self.assertEqual(response["statusCode"], 200)
        self.assertEqual(response_body(response)["body"]["role"], "user")
        self.assertEqual(self.registry.rows[ADMIN_B]["role"], "user")
        self.assertIsNone(self.registry.rows[ADMIN_B].get("auth_pending"))
        self.assertEqual(self.lock.acquire_calls[0]["job_fields"], {"type": "admin_change"})
        self.assertEqual(self.registry.list_calls[-1]["consistent"], True)
        self.assertEqual(self.order[0], "acquire")
        self.assertEqual(self.order[-1], "release")
        self.assertLess(self.order.index("scan"), self.order.index("update"))
        self.assertEqual(len(self.lock.release_calls), 1)
        self.assertEqual(self.lock.release_calls[0][0], const.ADMIN_CHANGE_LOCK)
        self.assertIsNone(self.lock.held)
        self.assertEqual(self.audits[-1][0], "admin.user.update")

    def test_interleaved_mutual_demotions_serialize_and_keep_one_admin(self):
        first_acquired = threading.Event()
        allow_first = threading.Event()
        self.patch(common, "new_ulid", lambda: threading.current_thread().name)

        def hook(holder: str):
            if holder == "admin-a-thread":
                first_acquired.set()
                allow_first.wait(3)

        self.lock.hold_hook = hook
        results: dict[str, Any] = {}

        def run_a():
            results["a"] = invoke(make_event(ADMIN_A, ADMIN_B, {"role": "user"}))

        thread = threading.Thread(target=run_a, name="admin-a-thread")
        thread.start()
        self.assertTrue(first_acquired.wait(3))
        response_b = invoke(make_event(ADMIN_B, ADMIN_A, {"role": "user"}))
        allow_first.set()
        thread.join(3)

        self.assertEqual(results["a"]["statusCode"], 200)
        self.assertEqual(response_b["statusCode"], 409)
        self.assertEqual(response_body(response_b)["error_message"], const.ERRORS["JOB_RUNNING"][1])
        active_admins = [
            uuid
            for uuid, value in self.registry.rows.items()
            if value.get("role") == "admin" and value.get("status") == const.USER_STATUS_ACTIVE
        ]
        self.assertEqual(active_admins, [ADMIN_A])
        self.assertEqual(self.registry.rows[ADMIN_B]["role"], "user")

    def test_second_request_rereads_registry_and_rejects_last_admin(self):
        first = invoke(make_event(ADMIN_A, ADMIN_B, {"role": "user"}))
        self.assertEqual(first["statusCode"], 200)
        updates_before = len(self.registry.calls)
        scans_before = len(self.registry.list_calls)

        # B 持有旧 token 已不再管理员，但即使鉴权层放行到 handler，锁内也必须重读一致注册表并拒绝。
        second = invoke(make_event(ADMIN_B, ADMIN_A, {"role": "user"}))
        self.assertEqual(second["statusCode"], 409)
        self.assertEqual(response_body(second)["error_message"], const.ERRORS["USER_LAST_ADMIN"][1])
        self.assertEqual(len(self.registry.calls), updates_before)
        self.assertEqual(len(self.registry.list_calls), scans_before + 1)
        self.assertEqual(self.registry.list_calls[-1]["consistent"], True)
        self.assertEqual(self.registry.rows[ADMIN_A]["role"], "admin")
        self.assertIsNone(self.lock.held)
        self.assertEqual(len(self.lock.release_calls), 2)

    def test_single_active_admin_disable_is_rejected(self):
        self.registry.rows[ADMIN_B]["status"] = const.USER_STATUS_DISABLED
        response = invoke(make_event(PLAIN_USER, ADMIN_A, {"status": "disabled"}))
        self.assertEqual(response["statusCode"], 409)
        self.assertEqual(response_body(response)["error_message"], const.ERRORS["USER_LAST_ADMIN"][1])
        self.assertEqual(self.registry.rows[ADMIN_A]["status"], const.USER_STATUS_ACTIVE)
        self.assertEqual(self.registry.calls, [])
        self.assertEqual(self.cognito.calls, [])
        self.assertIsNone(self.lock.held)

    def test_release_failure_soft_logs_and_keeps_success_response(self):
        self.lock.release_error = RuntimeError("ddb down")
        response = invoke(make_event(ADMIN_A, ADMIN_B, {"role": "user"}))
        self.assertEqual(response["statusCode"], 200)
        self.assertEqual(self.registry.rows[ADMIN_B]["role"], "user")
        self.assertTrue(any(log.get("admin_change_unlock_failed") == "RuntimeError" for log in self.soft_logs))

    def test_error_path_releases_global_lock(self):
        response = invoke(make_event(ADMIN_A, "01JUNKNOWN0000000000000000", {"role": "user"}))
        self.assertEqual(response["statusCode"], 404)
        self.assertEqual(len(self.lock.acquire_calls), 1)
        self.assertEqual(len(self.lock.release_calls), 1)
        self.assertIsNone(self.lock.held)

        response = invoke(make_event(ADMIN_A, ADMIN_A, {"role": "user"}))
        self.assertEqual(response["statusCode"], 409)
        self.assertEqual(len(self.lock.acquire_calls), 2)
        self.assertEqual(len(self.lock.release_calls), 2)
        self.assertIsNone(self.lock.held)


class RegistryPaginationTest(PatchCase):
    def test_scan_registry_rows_exhausts_pagination_with_consistent_read(self):
        class ScanTable:
            def __init__(self):
                self.calls: list[dict[str, Any]] = []

            def scan(self, **kwargs):
                self.calls.append(copy.deepcopy(kwargs))
                start = int((kwargs.get("ExclusiveStartKey") or {}).get("i", 0))
                if start >= 60:
                    return {"Items": []}
                response: dict[str, Any] = {
                    "Items": [{"pk": f"USER#{start}", "sk": "REGISTRY", "user_uuid": f"u{start}"}]
                }
                if start + 1 < 60:
                    response["LastEvaluatedKey"] = {"i": start + 1}
                return response

        table = ScanTable()
        self.patch(ddb_domains, "_table_for", lambda env_name: table)
        rows = ddb_domains.scan_registry_rows(consistent=True)
        self.assertEqual(len(rows), 60)
        self.assertEqual(len(table.calls), 60)
        self.assertTrue(all(call.get("ConsistentRead") is True for call in table.calls))


if __name__ == "__main__":
    unittest.main()
