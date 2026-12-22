"""P1-03 授权状态失败关闭测试。

覆盖改密、管理员重置密码、管理员修改用户在 Cognito / DynamoDB 各故障点的行为：
失败必须保持拒绝访问、不得恢复旧会话，并输出 AuthStateFailed 高优先级指标。

运行：python -m unittest discover -s tests -v
不依赖 boto3 / AWS 凭证：用内存注册表模拟条件写，用假 Cognito 注入故障。
"""

from __future__ import annotations

import copy
import contextlib
import importlib.util
import io
import json
import sys
import types
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

# ---- stub boto3 / botocore so layer imports cleanly ----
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


PASSWORD_MOD = _load_route("cj_p1_03_password", "cloudjian-post-profile_password")
RESET_MOD = _load_route("cj_p1_03_reset", "cloudjian-post-admin_users_reset")
UPDATE_MOD = _load_route("cj_p1_03_update", "cloudjian-patch-admin_users_update")

ADMIN_UUID = "01JCG4A9P3R5S7W9W1Y3Z5B7C1"
USER_UUID = "01JCG4A9P3R5S7W9W1Y3Z5B7C2"
OLD_IAT = 1795741000  # seconds
OLD_IAT_MS = OLD_IAT * 1000
NEW_IAT = 1795741400  # seconds, after any staged barrier in tests
OLD_CHANGED = 1795740000000
INITIAL_UPDATED = 1795740100000


class CognitoError(Exception):
    def __init__(self, code: str):
        self.response = {"Error": {"Code": code}}
        super().__init__(code)


class FakeCognito:
    def __init__(self):
        self.calls: list[tuple[str, dict]] = []
        self.fail: dict[str, object] = {}

    def _call(self, name: str, **kwargs):
        self.calls.append((name, kwargs))
        failure = self.fail.get(name)
        if isinstance(failure, list):
            if failure:
                exc = failure.pop(0)
                if exc is not None:
                    raise exc
        elif failure is not None:
            raise failure

    def change_password(self, **kwargs):
        self._call("change_password", **kwargs)

    def admin_set_user_password(self, **kwargs):
        self._call("admin_set_user_password", **kwargs)

    def admin_user_global_sign_out(self, **kwargs):
        self._call("admin_user_global_sign_out", **kwargs)

    def admin_disable_user(self, **kwargs):
        self._call("admin_disable_user", **kwargs)

    def admin_enable_user(self, **kwargs):
        self._call("admin_enable_user", **kwargs)

    def admin_add_user_to_group(self, **kwargs):
        self._call("admin_add_user_to_group", **kwargs)

    def admin_remove_user_from_group(self, **kwargs):
        self._call("admin_remove_user_from_group", **kwargs)

    def names(self) -> list[str]:
        return [name for name, _ in self.calls]


class FakeRegistry:
    """内存注册表：按 update_registry_fields 的条件参数模拟条件写。"""

    def __init__(self, rows: dict[str, dict]):
        self.rows = {uuid: copy.deepcopy(row) for uuid, row in rows.items()}
        self.calls: list[dict] = []
        self.fail_calls: dict[int, str] = {}

    def get(self, user_uuid: str):
        row = self.rows.get(user_uuid)
        return copy.deepcopy(row) if row is not None else None

    def list_rows(self, consistent: bool = False):
        return [copy.deepcopy(row) for row in self.rows.values()]

    def update(self, user_uuid: str, sets, removes=(), **conds):
        index = len(self.calls) + 1
        self.calls.append(
            {
                "user_uuid": user_uuid,
                "sets": copy.deepcopy(dict(sets)),
                "removes": tuple(removes),
                "conds": dict(conds),
            }
        )
        mode = self.fail_calls.get(index)
        if mode == "raise":
            raise RuntimeError("ddb down")
        if mode == "false":
            return False
        row = self.rows.get(user_uuid)
        if row is None:
            return False
        expected_updated = conds.get("expected_updated_at")
        if expected_updated is not None and row.get("updated_at") != expected_updated:
            return False
        if conds.get("forbid_deleting") and row.get("status") == const.USER_STATUS_DELETING:
            return False
        if conds.get("expected_status") is not None and row.get("status") != conds["expected_status"]:
            return False
        if conds.get("expected_role") is not None and row.get("role") != conds["expected_role"]:
            return False
        if conds.get("forbid_auth_pending") and (
            row.get("auth_pending") is not None or row.get("auth_pending_at") is not None
        ):
            return False
        if (
            conds.get("expected_auth_pending") is not None
            and row.get("auth_pending") != conds["expected_auth_pending"]
        ):
            return False
        if (
            conds.get("expected_auth_pending_at") is not None
            and row.get("auth_pending_at") != conds["expected_auth_pending_at"]
        ):
            return False
        for key, value in sets.items():
            if value is None:
                row.pop(key, None)
            else:
                row[key] = copy.deepcopy(value)
        for key in removes:
            row.pop(key, None)
        return True


class Clock:
    def __init__(self, start: int = 1795741200000):
        self.value = start

    def next(self) -> int:
        self.value += 100
        return self.value


def user_row(
    user_uuid: str,
    username: str,
    *,
    role: str = "user",
    status: str = const.USER_STATUS_ACTIVE,
    must_change: bool = False,
    changed: int | None = OLD_CHANGED,
    updated: int = INITIAL_UPDATED,
) -> dict:
    return {
        "user_uuid": user_uuid,
        "username": username,
        "role": role,
        "status": status,
        "must_change_password": must_change,
        "password_changed_at": changed,
        "created_at": 1,
        "updated_at": updated,
        "last_login_at": OLD_IAT_MS,
        "last_login_ip": "1.2.3.4",
    }


def make_event(
    sub: str,
    *,
    iat: int = OLD_IAT,
    body: dict | None = None,
    path_sub: str | None = None,
    token: str = "access-token",
) -> dict:
    event = {
        "headers": {"authorization": f"Bearer {token}", "content-type": "application/json"},
        "body": json.dumps(body or {}),
        "requestContext": {
            "http": {"sourceIp": "1.2.3.4"},
            "authorizer": {
                "jwt": {
                    "claims": {
                        "token_use": "access",
                        "sub": sub,
                        "iat": iat,
                    }
                }
            },
        },
    }
    if path_sub is not None:
        event["pathParameters"] = {"sub": path_sub}
    return event


def invoke(mod, event):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        response = mod.handler(event, None)
    lines = [json.loads(line) for line in buf.getvalue().splitlines() if line.strip()]
    access = next(line for line in reversed(lines) if line.get("route_key"))
    return response, access


def response_body(response) -> dict:
    return json.loads(response["body"])


class AuthStateFailClosedTest(unittest.TestCase):
    def setUp(self):
        self.cognito = FakeCognito()
        self.clock = Clock()
        self.registry = FakeRegistry(
            {
                ADMIN_UUID: user_row(ADMIN_UUID, "admin", role="admin"),
                USER_UUID: user_row(USER_UUID, "alice"),
            }
        )
        self._orig = (
            common.registry_row,
            common.read_registry,
            common.update_registry_fields,
            common.now_ms,
            common.cognito,
            common.user_pool_id,
            common.acquire_global_lock,
            common.release_global_lock,
            common.find_global_lock,
        )
        common.registry_row = self.registry.get
        common.read_registry = self.registry.list_rows
        common.update_registry_fields = self.registry.update
        common.now_ms = self.clock.next
        common.cognito = lambda: self.cognito
        common.user_pool_id = lambda: "pool-1"
        common.acquire_global_lock = lambda *args, **kwargs: None
        common.release_global_lock = lambda *args, **kwargs: None
        common.find_global_lock = lambda *args, **kwargs: None

    def tearDown(self):
        (
            common.registry_row,
            common.read_registry,
            common.update_registry_fields,
            common.now_ms,
            common.cognito,
            common.user_pool_id,
            common.acquire_global_lock,
            common.release_global_lock,
            common.find_global_lock,
        ) = self._orig

    # ---- helpers ----
    def assert_metric(self, log: dict, reason: str):
        self.assertEqual(log.get("AuthStateFailed"), 1, log)
        self.assertEqual(log.get("reason"), reason, log)
        cw = (log.get("_aws") or {}).get("CloudWatchMetrics") or []
        self.assertTrue(cw, log)
        self.assertEqual(cw[0]["Namespace"], "cloudjian")
        self.assertIn("AuthStateFailed", [m["Name"] for m in cw[0]["Metrics"]])
        self.assertIn(log.get("level"), ("ERROR", "WARN"))

    def assert_no_metric(self, log: dict):
        self.assertNotIn("AuthStateFailed", log)
        self.assertNotIn("_aws", log)

    def assert_guard_denied(self, user_uuid: str, *, error_code: str, iat: int = OLD_IAT):
        with self.assertRaises(common.ApiError) as ctx:
            common.auth_guard(make_event(user_uuid, iat=iat))
        self.assertEqual(ctx.exception.code, error_code)

    def assert_guard_allowed(self, user_uuid: str, *, iat: int = NEW_IAT):
        caller = common.auth_guard(make_event(user_uuid, iat=iat))
        self.assertEqual(caller["user_uuid"], user_uuid)

    # ---- layer conditions ----
    def test_registry_update_conditions(self):
        class Table:
            def __init__(self, fail=False):
                self.calls = []
                self.fail = fail

            def update_item(self, **kwargs):
                self.calls.append(kwargs)
                if self.fail:
                    raise ClientError({"Error": {"Code": "ConditionalCheckFailedException"}})
                return {}

        table = Table()
        orig_table_for = ddb_domains._table_for
        ddb_domains._table_for = lambda _env: table
        try:
            ok = ddb_domains.update_registry_fields(
                USER_UUID,
                {"auth_pending": const.AUTH_PENDING_PASSWORD_CHANGE},
                ("auth_pending_at",),
                expected_updated_at=123,
                forbid_deleting=True,
                expected_status=const.USER_STATUS_ACTIVE,
                forbid_auth_pending=True,
            )
            self.assertTrue(ok)
            call = table.calls[-1]
            cond = call["ConditionExpression"]
            self.assertIn("#c_updated = :c_updated", cond)
            self.assertIn("#c_status <> :c_deleting", cond)
            self.assertIn("#c_status = :c_status", cond)
            self.assertIn("attribute_not_exists(#c_pending)", cond)
            self.assertIn("attribute_not_exists(#c_pending_at)", cond)
            self.assertEqual(call["ExpressionAttributeNames"]["#c_pending"], "auth_pending")
            self.assertEqual(call["ExpressionAttributeValues"][":c_status"], "active")
            self.assertEqual(call["ExpressionAttributeValues"][":c_updated"], 123)

            ok = ddb_domains.update_registry_fields(
                USER_UUID,
                {},
                ("auth_pending", "auth_pending_at"),
                expected_updated_at=123,
                expected_role="user",
                expected_auth_pending=const.AUTH_PENDING_USER_UPDATE,
                expected_auth_pending_at=456,
            )
            self.assertTrue(ok)
            cond = table.calls[-1]["ConditionExpression"]
            self.assertIn("#c_role = :c_role", cond)
            self.assertIn("#c_pending = :c_pending", cond)
            self.assertIn("#c_pending_at = :c_pending_at", cond)
            vals = table.calls[-1]["ExpressionAttributeValues"]
            self.assertEqual(vals[":c_pending"], "user_update")
            self.assertEqual(vals[":c_pending_at"], 456)

            ddb_domains._table_for = lambda _env: Table(fail=True)
            self.assertFalse(ddb_domains.update_registry_fields(USER_UUID, {"updated_at": 1}))
        finally:
            ddb_domains._table_for = orig_table_for

    # ---- auth_guard pending ----
    def test_auth_guard_rejects_pending_even_on_password_route(self):
        self.registry.rows[USER_UUID]["auth_pending"] = const.AUTH_PENDING_PASSWORD_RESET
        self.registry.rows[USER_UUID]["auth_pending_at"] = 1795741200000
        with self.assertRaises(common.ApiError) as ctx:
            common.auth_guard(
                make_event(USER_UUID, iat=NEW_IAT),
                allow_password_change_pending=True,
            )
        self.assertEqual((ctx.exception.status, ctx.exception.code), (401, "AUTH_TOKEN_STALE"))

    def test_auth_guard_disabled_wins_over_pending(self):
        self.registry.rows[USER_UUID]["status"] = const.USER_STATUS_DISABLED
        self.registry.rows[USER_UUID]["auth_pending"] = const.AUTH_PENDING_USER_UPDATE
        with self.assertRaises(common.ApiError) as ctx:
            common.auth_guard(make_event(USER_UUID, iat=NEW_IAT))
        self.assertEqual((ctx.exception.status, ctx.exception.code), (403, "ACCOUNT_DISABLED"))

    def test_auth_guard_force_password_change_unaffected_without_pending(self):
        self.registry.rows[USER_UUID]["must_change_password"] = True
        with self.assertRaises(common.ApiError) as ctx:
            common.auth_guard(make_event(USER_UUID, iat=NEW_IAT))
        self.assertEqual(ctx.exception.code, "PASSWORD_CHANGE_REQUIRED")
        common.auth_guard(make_event(USER_UUID, iat=NEW_IAT), allow_password_change_pending=True)

    # ---- self password change ----
    def _password_event(self):
        return make_event(
            USER_UUID,
            body={"previous_password": "OldPass1", "proposed_password": "NewPass1"},
        )

    def test_password_stage_ddb_exception_aborts_before_cognito(self):
        self.registry.fail_calls = {1: "raise"}
        response, log = invoke(PASSWORD_MOD, self._password_event())
        self.assertEqual(response["statusCode"], 500)
        self.assertEqual(response_body(response)["error_message"], const.ERRORS["INTERNAL_ERROR"][1])
        self.assertEqual(self.cognito.calls, [])
        row = self.registry.rows[USER_UUID]
        self.assertNotIn("auth_pending", row)
        self.assertEqual(row["password_changed_at"], OLD_CHANGED)
        self.assert_metric(log, "registry_stage_failed")

    def test_password_wrong_previous_compensates_and_restores_session(self):
        self.cognito.fail["change_password"] = CognitoError("NotAuthorizedException")
        response, log = invoke(PASSWORD_MOD, self._password_event())
        self.assertEqual(response["statusCode"], 400)
        self.assertEqual(response_body(response)["error_message"], const.ERRORS["PREVIOUS_PASSWORD_WRONG"][1])
        row = self.registry.rows[USER_UUID]
        self.assertEqual(row["password_changed_at"], OLD_CHANGED)
        self.assertNotIn("auth_pending", row)
        self.assertNotIn("auth_pending_at", row)
        self.assertFalse(row["must_change_password"])
        self.assertEqual([c["sets"].get("auth_pending") for c in self.registry.calls][0], const.AUTH_PENDING_PASSWORD_CHANGE)
        self.assertIsNone(self.registry.calls[1]["sets"].get("auth_pending"))
        self.assert_guard_allowed(USER_UUID, iat=OLD_IAT)
        self.assert_no_metric(log)

    def test_password_ambiguous_cognito_failure_keeps_pending_barrier(self):
        self.cognito.fail["change_password"] = CognitoError("InternalErrorException")
        response, log = invoke(PASSWORD_MOD, self._password_event())
        self.assertEqual(response["statusCode"], 500)
        row = self.registry.rows[USER_UUID]
        stage_now = self.registry.calls[0]["sets"]["password_changed_at"]
        self.assertGreater(stage_now, OLD_CHANGED)
        self.assertEqual(row["password_changed_at"], stage_now)
        self.assertEqual(row["auth_pending"], const.AUTH_PENDING_PASSWORD_CHANGE)
        self.assertEqual(row["auth_pending_at"], stage_now)
        self.assertFalse(row["must_change_password"])
        self.assertEqual(len(self.registry.calls), 1)  # 没有补偿/完成写
        self.assert_guard_denied(USER_UUID, error_code="AUTH_TOKEN_STALE", iat=OLD_IAT)
        self.assert_guard_denied(USER_UUID, error_code="AUTH_TOKEN_STALE", iat=NEW_IAT)
        self.assert_metric(log, "cognito_ambiguous_failure")

    def test_password_signout_failure_keeps_pending(self):
        self.cognito.fail["admin_user_global_sign_out"] = CognitoError("InternalErrorException")
        response, log = invoke(PASSWORD_MOD, self._password_event())
        self.assertEqual(response["statusCode"], 500)
        row = self.registry.rows[USER_UUID]
        self.assertGreater(row["password_changed_at"], OLD_CHANGED)
        self.assertEqual(row["auth_pending"], const.AUTH_PENDING_PASSWORD_CHANGE)
        self.assertFalse(row["must_change_password"])
        self.assertEqual(len(self.registry.calls), 1)
        self.assert_guard_denied(USER_UUID, error_code="AUTH_TOKEN_STALE", iat=OLD_IAT)
        self.assert_metric(log, "signout_failed")

    def test_password_finalize_ddb_exception_never_restores_old_state(self):
        self.registry.fail_calls = {2: "raise"}
        response, log = invoke(PASSWORD_MOD, self._password_event())
        self.assertEqual(response["statusCode"], 500)
        self.assertEqual(response_body(response)["error_message"], const.ERRORS["INTERNAL_ERROR"][1])
        row = self.registry.rows[USER_UUID]
        stage_now = self.registry.calls[0]["sets"]["password_changed_at"]
        self.assertEqual(row["password_changed_at"], stage_now)
        self.assertEqual(row["auth_pending"], const.AUTH_PENDING_PASSWORD_CHANGE)
        self.assertEqual(row["auth_pending_at"], stage_now)
        self.assertFalse(row["must_change_password"])
        self.assertEqual(len(self.registry.calls), 2)
        self.assertEqual(set(self.registry.calls[1]["sets"]), {"must_change_password", "updated_at"})
        self.assertNotIn("password_changed_at", self.registry.calls[1]["sets"])
        self.assert_guard_denied(USER_UUID, error_code="AUTH_TOKEN_STALE", iat=OLD_IAT)
        self.assert_metric(log, "registry_finalize_failed")

    def test_password_finalize_condition_miss_returns_stale(self):
        self.registry.fail_calls = {2: "false"}
        response, log = invoke(PASSWORD_MOD, self._password_event())
        self.assertEqual(response["statusCode"], 401)
        self.assertEqual(response_body(response)["error_message"], const.ERRORS["AUTH_TOKEN_STALE"][1])
        row = self.registry.rows[USER_UUID]
        self.assertGreater(row["password_changed_at"], OLD_CHANGED)
        self.assertEqual(row["auth_pending"], const.AUTH_PENDING_PASSWORD_CHANGE)
        self.assert_guard_denied(USER_UUID, error_code="AUTH_TOKEN_STALE", iat=OLD_IAT)
        self.assert_metric(log, "registry_finalize_failed")

    def test_password_compensation_failure_keeps_pending_and_alerts(self):
        self.cognito.fail["change_password"] = CognitoError("NotAuthorizedException")
        self.registry.fail_calls = {2: "raise"}
        response, log = invoke(PASSWORD_MOD, self._password_event())
        self.assertEqual(response["statusCode"], 500)
        self.assertEqual(response_body(response)["error_message"], const.ERRORS["INTERNAL_ERROR"][1])
        row = self.registry.rows[USER_UUID]
        self.assertGreater(row["password_changed_at"], OLD_CHANGED)
        self.assertEqual(row["auth_pending"], const.AUTH_PENDING_PASSWORD_CHANGE)
        self.assert_guard_denied(USER_UUID, error_code="AUTH_TOKEN_STALE", iat=OLD_IAT)
        self.assert_metric(log, "compensation_failed")

    def test_password_success_clears_pending_and_invalidates_old_token(self):
        response, log = invoke(PASSWORD_MOD, self._password_event())
        self.assertEqual(response["statusCode"], 200)
        body = response_body(response)["body"]
        row = self.registry.rows[USER_UUID]
        self.assertEqual(row["password_changed_at"], body["password_changed_at"])
        self.assertGreater(row["password_changed_at"], OLD_CHANGED)
        self.assertNotIn("auth_pending", row)
        self.assertNotIn("auth_pending_at", row)
        self.assertFalse(row["must_change_password"])
        self.assertEqual(self.cognito.names(), ["change_password", "admin_user_global_sign_out"])
        self.assertEqual(log.get("signout"), True)
        self.assert_no_metric(log)
        self.assert_guard_denied(USER_UUID, error_code="AUTH_TOKEN_STALE", iat=OLD_IAT)
        self.assert_guard_allowed(USER_UUID, iat=NEW_IAT)

    # ---- admin reset password ----
    def _reset_event(self, new_password: str | None = "TempPass9"):
        body = {} if new_password is None else {"new_password": new_password}
        return make_event(ADMIN_UUID, body=body, path_sub=USER_UUID)

    def test_reset_stage_ddb_exception_aborts_before_cognito(self):
        self.registry.fail_calls = {1: "raise"}
        response, log = invoke(RESET_MOD, self._reset_event())
        self.assertEqual(response["statusCode"], 500)
        self.assertEqual(self.cognito.calls, [])
        row = self.registry.rows[USER_UUID]
        self.assertEqual(row["password_changed_at"], OLD_CHANGED)
        self.assertFalse(row["must_change_password"])
        self.assertNotIn("auth_pending", row)
        self.assert_metric(log, "registry_stage_failed")

    def test_reset_cognito_definitive_failure_compensates(self):
        self.cognito.fail["admin_set_user_password"] = CognitoError("InvalidPasswordException")
        response, log = invoke(RESET_MOD, self._reset_event())
        self.assertEqual(response["statusCode"], 500)
        self.assertEqual(response_body(response)["error_message"], const.ERRORS["COGNITO_ERROR"][1])
        row = self.registry.rows[USER_UUID]
        self.assertEqual(row["password_changed_at"], OLD_CHANGED)
        self.assertFalse(row["must_change_password"])
        self.assertNotIn("auth_pending", row)
        self.assertNotIn("auth_pending_at", row)
        self.assertEqual(self.cognito.names(), ["admin_set_user_password"])
        self.assert_guard_allowed(USER_UUID, iat=OLD_IAT)
        self.assert_no_metric(log)

    def test_reset_ambiguous_cognito_failure_keeps_pending_barrier(self):
        self.cognito.fail["admin_set_user_password"] = CognitoError("InternalErrorException")
        response, log = invoke(RESET_MOD, self._reset_event())
        self.assertEqual(response["statusCode"], 500)
        row = self.registry.rows[USER_UUID]
        stage_now = self.registry.calls[0]["sets"]["password_changed_at"]
        self.assertEqual(row["password_changed_at"], stage_now)
        self.assertTrue(row["must_change_password"])
        self.assertEqual(row["auth_pending"], const.AUTH_PENDING_PASSWORD_RESET)
        self.assertEqual(len(self.registry.calls), 1)
        self.assert_guard_denied(USER_UUID, error_code="AUTH_TOKEN_STALE", iat=OLD_IAT)
        self.assert_guard_denied(USER_UUID, error_code="AUTH_TOKEN_STALE", iat=NEW_IAT)
        self.assert_metric(log, "cognito_ambiguous_failure")

    def test_reset_signout_failure_keeps_pending(self):
        self.cognito.fail["admin_user_global_sign_out"] = CognitoError("InternalErrorException")
        response, log = invoke(RESET_MOD, self._reset_event())
        self.assertEqual(response["statusCode"], 500)
        row = self.registry.rows[USER_UUID]
        self.assertGreater(row["password_changed_at"], OLD_CHANGED)
        self.assertTrue(row["must_change_password"])
        self.assertEqual(row["auth_pending"], const.AUTH_PENDING_PASSWORD_RESET)
        self.assertEqual(len(self.registry.calls), 1)
        self.assert_guard_denied(USER_UUID, error_code="AUTH_TOKEN_STALE", iat=OLD_IAT)
        self.assert_metric(log, "signout_failed")

    def test_reset_finalize_ddb_failure_keeps_pending(self):
        self.registry.fail_calls = {2: "raise"}
        response, log = invoke(RESET_MOD, self._reset_event())
        self.assertEqual(response["statusCode"], 500)
        self.assertEqual(response_body(response)["error_message"], const.ERRORS["INTERNAL_ERROR"][1])
        row = self.registry.rows[USER_UUID]
        self.assertGreater(row["password_changed_at"], OLD_CHANGED)
        self.assertTrue(row["must_change_password"])
        self.assertEqual(row["auth_pending"], const.AUTH_PENDING_PASSWORD_RESET)
        self.assert_guard_denied(USER_UUID, error_code="AUTH_TOKEN_STALE", iat=OLD_IAT)
        self.assert_metric(log, "registry_finalize_failed")

    def test_reset_finalize_conflict_keeps_pending_and_alerts(self):
        self.registry.fail_calls = {2: "false"}
        response, log = invoke(RESET_MOD, self._reset_event())
        self.assertEqual(response["statusCode"], 500)
        row = self.registry.rows[USER_UUID]
        self.assertEqual(row["auth_pending"], const.AUTH_PENDING_PASSWORD_RESET)
        self.assert_guard_denied(USER_UUID, error_code="AUTH_TOKEN_STALE", iat=OLD_IAT)
        self.assert_metric(log, "registry_finalize_failed")

    def test_reset_compensation_failure_keeps_pending_and_alerts(self):
        self.cognito.fail["admin_set_user_password"] = CognitoError("InvalidPasswordException")
        self.registry.fail_calls = {2: "raise"}
        response, log = invoke(RESET_MOD, self._reset_event())
        self.assertEqual(response["statusCode"], 500)
        self.assertEqual(response_body(response)["error_message"], const.ERRORS["INTERNAL_ERROR"][1])
        row = self.registry.rows[USER_UUID]
        self.assertEqual(row["auth_pending"], const.AUTH_PENDING_PASSWORD_RESET)
        self.assert_guard_denied(USER_UUID, error_code="AUTH_TOKEN_STALE", iat=OLD_IAT)
        self.assert_metric(log, "compensation_failed")

    def test_reset_success_clears_pending_and_forces_change(self):
        response, log = invoke(RESET_MOD, self._reset_event())
        self.assertEqual(response["statusCode"], 200)
        body = response_body(response)["body"]
        row = self.registry.rows[USER_UUID]
        self.assertEqual(row["password_changed_at"], body["password_changed_at"])
        self.assertGreater(row["password_changed_at"], OLD_CHANGED)
        self.assertTrue(row["must_change_password"])
        self.assertNotIn("auth_pending", row)
        self.assertEqual(self.cognito.names(), ["admin_set_user_password", "admin_user_global_sign_out"])
        self.assertEqual(log.get("signout"), True)
        self.assert_no_metric(log)
        self.assert_guard_denied(USER_UUID, error_code="AUTH_TOKEN_STALE", iat=OLD_IAT)
        with self.assertRaises(common.ApiError) as ctx:
            common.auth_guard(make_event(USER_UUID, iat=NEW_IAT))
        self.assertEqual(ctx.exception.code, "PASSWORD_CHANGE_REQUIRED")
        common.auth_guard(make_event(USER_UUID, iat=NEW_IAT), allow_password_change_pending=True)

    # ---- admin user update ----
    def _update_event(self, body: dict):
        return make_event(ADMIN_UUID, body=body, path_sub=USER_UUID)

    def test_update_disable_stage_ddb_exception_never_calls_cognito(self):
        self.registry.fail_calls = {1: "raise"}
        response, log = invoke(UPDATE_MOD, self._update_event({"status": "disabled"}))
        self.assertEqual(response["statusCode"], 500)
        self.assertEqual(self.cognito.calls, [])
        row = self.registry.rows[USER_UUID]
        self.assertEqual(row["status"], const.USER_STATUS_ACTIVE)
        self.assertNotIn("auth_pending", row)
        self.assert_guard_allowed(USER_UUID, iat=OLD_IAT)
        self.assert_metric(log, "registry_stage_failed")

    def test_update_disable_ambiguous_cognito_failure_keeps_denial(self):
        self.cognito.fail["admin_disable_user"] = CognitoError("InternalErrorException")
        response, log = invoke(UPDATE_MOD, self._update_event({"status": "disabled"}))
        self.assertEqual(response["statusCode"], 500)
        self.assertEqual(response_body(response)["error_message"], const.ERRORS["COGNITO_ERROR"][1])
        row = self.registry.rows[USER_UUID]
        self.assertEqual(row["status"], const.USER_STATUS_DISABLED)
        self.assertEqual(row["auth_pending"], const.AUTH_PENDING_USER_UPDATE)
        self.assertEqual(len(self.registry.calls), 1)
        self.assert_guard_denied(USER_UUID, error_code="ACCOUNT_DISABLED", iat=OLD_IAT)
        self.assert_metric(log, "cognito_ambiguous_failure")

    def test_update_disable_definitive_cognito_failure_compensates(self):
        self.cognito.fail["admin_disable_user"] = CognitoError("UserNotFoundException")
        response, log = invoke(UPDATE_MOD, self._update_event({"status": "disabled"}))
        self.assertEqual(response["statusCode"], 500)
        row = self.registry.rows[USER_UUID]
        self.assertEqual(row["status"], const.USER_STATUS_ACTIVE)
        self.assertEqual(row["role"], "user")
        self.assertNotIn("auth_pending", row)
        self.assertNotIn("disabled_at", row)
        self.assertNotIn("disabled_by", row)
        self.assertEqual(self.cognito.names(), ["admin_disable_user"])
        self.assert_guard_allowed(USER_UUID, iat=OLD_IAT)
        self.assert_no_metric(log)

    def test_update_disable_finalize_ddb_failure_remains_denied_and_alerts(self):
        self.registry.fail_calls = {2: "raise"}
        response, log = invoke(UPDATE_MOD, self._update_event({"status": "disabled"}))
        self.assertEqual(response["statusCode"], 500)
        self.assertEqual(response_body(response)["error_message"], const.ERRORS["INTERNAL_ERROR"][1])
        row = self.registry.rows[USER_UUID]
        self.assertEqual(row["status"], const.USER_STATUS_DISABLED)
        self.assertEqual(row["auth_pending"], const.AUTH_PENDING_USER_UPDATE)
        self.assertEqual(row["disabled_by"], ADMIN_UUID)
        self.assertEqual(self.cognito.names(), ["admin_disable_user"])
        self.assert_guard_denied(USER_UUID, error_code="ACCOUNT_DISABLED", iat=OLD_IAT)
        self.assert_metric(log, "registry_finalize_failed")

    def test_update_disable_finalize_conflict_remains_denied_and_alerts(self):
        self.registry.fail_calls = {2: "false"}
        response, log = invoke(UPDATE_MOD, self._update_event({"status": "disabled"}))
        self.assertEqual(response["statusCode"], 500)
        row = self.registry.rows[USER_UUID]
        self.assertEqual(row["status"], const.USER_STATUS_DISABLED)
        self.assertEqual(row["auth_pending"], const.AUTH_PENDING_USER_UPDATE)
        self.assert_guard_denied(USER_UUID, error_code="ACCOUNT_DISABLED", iat=OLD_IAT)
        self.assert_metric(log, "registry_finalize_failed")

    def test_update_retry_with_pending_replays_cognito_and_clears_pending(self):
        row = self.registry.rows[USER_UUID]
        row["status"] = const.USER_STATUS_DISABLED
        row["disabled_at"] = 1795741199000
        row["disabled_by"] = ADMIN_UUID
        row["auth_pending"] = const.AUTH_PENDING_USER_UPDATE
        row["auth_pending_at"] = 1795741199000
        row["updated_at"] = 1795741199000
        response, log = invoke(UPDATE_MOD, self._update_event({"status": "disabled"}))
        self.assertEqual(response["statusCode"], 200)
        self.assertIn("admin_disable_user", self.cognito.names())
        row = self.registry.rows[USER_UUID]
        self.assertEqual(row["status"], const.USER_STATUS_DISABLED)
        self.assertNotIn("auth_pending", row)
        self.assertNotIn("auth_pending_at", row)
        self.assert_guard_denied(USER_UUID, error_code="ACCOUNT_DISABLED", iat=OLD_IAT)
        self.assert_no_metric(log)

    def test_update_role_demotion_partial_cognito_failure_stays_denied(self):
        self.registry.rows[USER_UUID]["role"] = "admin"
        self.cognito.fail["admin_remove_user_from_group"] = CognitoError("InternalErrorException")
        response, log = invoke(UPDATE_MOD, self._update_event({"role": "user"}))
        self.assertEqual(response["statusCode"], 500)
        self.assertEqual(response_body(response)["error_message"], const.ERRORS["COGNITO_ERROR"][1])
        row = self.registry.rows[USER_UUID]
        self.assertEqual(row["role"], "user")  # 暂存阶段已写入目标角色
        self.assertEqual(row["auth_pending"], const.AUTH_PENDING_USER_UPDATE)
        self.assert_guard_denied(USER_UUID, error_code="AUTH_TOKEN_STALE", iat=OLD_IAT)
        self.assert_metric(log, "cognito_partial_failure")

    def test_update_role_demotion_finalize_failure_stays_denied(self):
        self.registry.rows[USER_UUID]["role"] = "admin"
        self.registry.fail_calls = {2: "raise"}
        response, log = invoke(UPDATE_MOD, self._update_event({"role": "user"}))
        self.assertEqual(response["statusCode"], 500)
        row = self.registry.rows[USER_UUID]
        self.assertEqual(row["role"], "user")
        self.assertEqual(row["auth_pending"], const.AUTH_PENDING_USER_UPDATE)
        self.assert_guard_denied(USER_UUID, error_code="AUTH_TOKEN_STALE", iat=OLD_IAT)
        self.assert_metric(log, "registry_finalize_failed")

    def test_update_role_promotion_finalize_failure_does_not_grant_admin(self):
        self.registry.fail_calls = {2: "raise"}
        response, log = invoke(UPDATE_MOD, self._update_event({"role": "admin"}))
        self.assertEqual(response["statusCode"], 500)
        row = self.registry.rows[USER_UUID]
        self.assertEqual(row["role"], "admin")  # 已暂存但 pending 未清除
        self.assertEqual(row["auth_pending"], const.AUTH_PENDING_USER_UPDATE)
        self.assert_guard_denied(USER_UUID, error_code="AUTH_TOKEN_STALE", iat=OLD_IAT)
        with self.assertRaises(common.ApiError) as ctx:
            common.auth_guard(make_event(USER_UUID, iat=NEW_IAT), require_admin=True)
        self.assertEqual(ctx.exception.code, "AUTH_TOKEN_STALE")
        self.assert_metric(log, "registry_finalize_failed")

    def test_update_disable_success_and_retry_idempotency(self):
        response, log = invoke(UPDATE_MOD, self._update_event({"status": "disabled"}))
        self.assertEqual(response["statusCode"], 200)
        body = response_body(response)["body"]
        self.assertEqual(body["status"], "disabled")
        row = self.registry.rows[USER_UUID]
        self.assertEqual(row["status"], const.USER_STATUS_DISABLED)
        self.assertEqual(row["disabled_by"], ADMIN_UUID)
        self.assertNotIn("auth_pending", row)
        self.assertEqual(self.cognito.names(), ["admin_disable_user"])
        self.assert_no_metric(log)
        self.assert_guard_denied(USER_UUID, error_code="ACCOUNT_DISABLED", iat=OLD_IAT)

        # 同请求重放：无变化且无 pending，不再调用 Cognito
        response2, log2 = invoke(UPDATE_MOD, self._update_event({"status": "disabled"}))
        self.assertEqual(response2["statusCode"], 200)
        self.assertEqual(self.cognito.names(), ["admin_disable_user"])
        self.assert_no_metric(log2)

    def test_update_enable_definitive_failure_restores_disabled_state(self):
        row = self.registry.rows[USER_UUID]
        row["status"] = const.USER_STATUS_DISABLED
        row["disabled_at"] = 1795741100000
        row["disabled_by"] = ADMIN_UUID
        self.cognito.fail["admin_enable_user"] = CognitoError("UserNotFoundException")
        response, log = invoke(UPDATE_MOD, self._update_event({"status": "active"}))
        self.assertEqual(response["statusCode"], 500)
        row = self.registry.rows[USER_UUID]
        self.assertEqual(row["status"], const.USER_STATUS_DISABLED)
        self.assertEqual(row["disabled_at"], 1795741100000)
        self.assertEqual(row["disabled_by"], ADMIN_UUID)
        self.assertNotIn("auth_pending", row)
        self.assert_guard_denied(USER_UUID, error_code="ACCOUNT_DISABLED", iat=OLD_IAT)
        self.assert_no_metric(log)

    def test_update_enable_finalize_failure_still_denied(self):
        row = self.registry.rows[USER_UUID]
        row["status"] = const.USER_STATUS_DISABLED
        row["disabled_at"] = 1795741100000
        row["disabled_by"] = ADMIN_UUID
        self.registry.fail_calls = {2: "raise"}
        response, log = invoke(UPDATE_MOD, self._update_event({"status": "active"}))
        self.assertEqual(response["statusCode"], 500)
        row = self.registry.rows[USER_UUID]
        self.assertEqual(row["status"], const.USER_STATUS_ACTIVE)
        self.assertEqual(row["auth_pending"], const.AUTH_PENDING_USER_UPDATE)
        self.assert_guard_denied(USER_UUID, error_code="AUTH_TOKEN_STALE", iat=OLD_IAT)
        self.assert_metric(log, "registry_finalize_failed")


if __name__ == "__main__":
    unittest.main()
