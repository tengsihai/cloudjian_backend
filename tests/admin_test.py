"""管理后台接口的本地冒烟测试（moto S3 + moto Cognito）。

运行：python -I tests/admin_test.py
"""

from __future__ import annotations

import importlib.util
import json
import os
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "layers/cloudjian-common/python"))
sys.path.insert(0, str(ROOT / "tests"))

os.environ.setdefault("AWS_ACCESS_KEY_ID", "testing")
os.environ.setdefault("AWS_SECRET_ACCESS_KEY", "testing")
os.environ.setdefault("AWS_DEFAULT_REGION", "ap-northeast-1")
os.environ.setdefault("AWS_REGION", "ap-northeast-1")
os.environ.setdefault("AWS_EC2_METADATA_DISABLED", "true")

from moto import mock_aws  # noqa: E402
import boto3  # noqa: E402

from cloudjian_common import common, const, ddb_domains as ddbx  # noqa: E402

ADMIN = "11111111-1111-4111-8111-111111111111"
BUCKET = "cloudjian-test-bucket"
os.environ["DATA_BUCKET"] = BUCKET
os.environ["CDN_DOMAIN"] = "cdn.example.com"
os.environ["API_ID"] = "api"
os.environ["LAMBDA_ALIAS"] = "live"
os.environ["NOTES_TABLE"] = "cloudjian-notes"
os.environ["DIRS_TABLE"] = "cloudjian-dirs"
os.environ["SHARES_TABLE"] = "cloudjian-shares"
os.environ["JOBS_TABLE"] = "cloudjian-jobs"
os.environ["USERS_TABLE"] = "cloudjian-users"


def load(name: str):
    path = ROOT / "src" / name / "lambda_funtion.py"
    spec = importlib.util.spec_from_file_location("m_" + name.replace("-", "_"), path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def event(sub: str, method: str = "GET", path: str = "/", params: dict | None = None, query: dict | None = None, body=None, headers: dict | None = None, iat: int | None = None):
    now = int(time.time()) if iat is None else iat
    raw_query = "&".join(f"{k}={v}" for k, v in (query or {}).items())
    return {
        "requestContext": {
            "requestId": "req-" + method,
            "http": {"method": method, "path": path},
            "authorizer": {"jwt": {"claims": {"sub": sub, "token_use": "access", "iat": str(now), "client_id": "client"}}},
        },
        "rawPath": path,
        "pathParameters": params or {},
        "rawQueryString": raw_query,
        "headers": headers or {},
        "body": json.dumps(body) if body is not None else None,
        "isBase64Encoded": False,
    }


def call(module, ev):
    result = module.handler(ev, None)
    payload = json.loads(result["body"]) if result.get("body") else {}
    payload["_headers"] = result.get("headers") or {}
    return result["statusCode"], payload


def check(condition, label):
    if not condition:
        raise AssertionError(label)
    print("ok:", label)


def main() -> None:
    with mock_aws():
        boto3.client("s3", region_name="ap-northeast-1").create_bucket(
            Bucket=BUCKET, CreateBucketConfiguration={"LocationConstraint": "ap-northeast-1"}
        )
        from ddb_tables import create_all_tables

        create_all_tables()
        os.environ["USER_POOL_ID"] = "pool"

        class FakeCognito:
            def __init__(self):
                self.created: list[str] = []
                self.disabled: set[str] = set()
                self.passwords: list[tuple[str, bool | None]] = []

            def admin_create_user(self, **kwargs):
                import uuid

                sub = str(uuid.uuid4())
                self.created.append(kwargs["Username"])
                return {"User": {"Username": kwargs["Username"], "Attributes": [{"Name": "sub", "Value": sub}]}}

            def admin_add_user_to_group(self, **kwargs):
                return {}

            def admin_remove_user_from_group(self, **kwargs):
                return {}

            def admin_disable_user(self, **kwargs):
                self.disabled.add(kwargs["Username"])
                return {}

            def admin_enable_user(self, **kwargs):
                self.disabled.discard(kwargs["Username"])
                return {}

            def admin_delete_user(self, **kwargs):
                return {}

            def admin_set_user_password(self, **kwargs):
                self.passwords.append((kwargs["Username"], kwargs.get("Permanent")))
                return {}

            def admin_user_global_sign_out(self, **kwargs):
                return {}

            def change_password(self, **kwargs):
                return {}

        fake_cognito = FakeCognito()
        common.cognito = lambda: fake_cognito

        now = common.now_ms()
        common.write_registry(
            [
                {
                    "user_uuid": ADMIN, "username": "admin", "username_lower": "admin", "email": None,
                    "role": "admin", "status": "active", "must_change_password": False,
                    "password_changed_at": None, "created_at": now, "updated_at": now, "last_login_at": None,
                    "disabled_at": None, "disabled_by": None, "delete_job_id": None, "deleted_at": None,
                }
            ]
        )
        common.write_team_config({"schema_version": 1, "default_note_visibility": "private", "force_private": False, "version": 1, "updated_at": now, "updated_by": ADMIN}, expected_version=None)

        users_create = load("cloudjian-post-admin_users_create")
        users_list = load("cloudjian-get-admin_users_list")
        users_update = load("cloudjian-patch-admin_users_update")
        users_reset = load("cloudjian-post-admin_users_reset")
        profile_password = load("cloudjian-post-profile_password")
        config_get = load("cloudjian-get-admin_config_get")
        config_update = load("cloudjian-put-admin_config_update")

        status, payload = call(
            users_create,
            event(ADMIN, "POST", body={"username": "newuser", "initial_password": "Passw0rd", "role": "user"}),
        )
        check(status == 201, "admin create user")
        new_uuid = payload["body"]["user_uuid"]
        check(common.registry_row(new_uuid)["status"] == "active", "registry row added")
        check(common.head(common.index_key(new_uuid)) is not None, "empty index seeded at create")
        check(common.read_index_rows(new_uuid) == {}, "empty index has zero rows")
        check(fake_cognito.passwords[-1] == ("newuser", True), "create sets permanent password")

        # 首登强制改密由注册表驱动：未改密前业务接口 428，改密接口放行
        status, payload = call(users_list, event(new_uuid, "GET"))
        check(status == 428, "pending password change blocked")

        status, payload = call(
            profile_password,
            event(
                new_uuid,
                "POST",
                path="/profile/password",
                body={"previous_password": "InitPass1", "proposed_password": "NewPass1x"},
                headers={"authorization": "Bearer token"},
            ),
        )
        check(status == 200, "first-login change password")
        check(common.registry_row(new_uuid)["must_change_password"] is False, "flag cleared after change")

        status, payload = call(users_list, event(new_uuid, "GET", iat=int(time.time()) + 60))
        check(status == 403, "non-admin forbidden")

        status, payload = call(users_list, event(ADMIN, "GET", query={"page": "1"}))
        check(status == 200 and payload["body"]["items"], "admin user list")

        status, payload = call(
            users_update,
            event(ADMIN, "PATCH", params={"sub": new_uuid, "user_uuid": new_uuid}, body={"status": "disabled"}),
        )
        check(status == 200 and payload["body"]["status"] == "disabled", "disable user")

        status, payload = call(users_reset, event(ADMIN, "POST", params={"sub": new_uuid, "user_uuid": new_uuid}, body={}))
        check(status == 200 and payload["body"]["new_password"], "reset user password")
        check(common.registry_row(new_uuid)["must_change_password"] is True, "must change password flag")
        check(fake_cognito.passwords[-1] == ("newuser", True), "reset writes permanent password")

        status, payload = call(users_update, event(ADMIN, "PATCH", params={"sub": ADMIN}, body={"status": "disabled"}))
        check(status == 409, "cannot modify self")

        status, payload = call(users_list, event(ADMIN, "GET", query={"status": "disabled"}))
        check(status == 200 and payload["body"]["items"][0]["user_uuid"] == new_uuid, "filter by status")

        status, payload = call(config_get, event(ADMIN, "GET"))
        check(status == 200 and payload["body"]["version"] == 1, "team config get")
        etag = payload["_headers"].get("ETag")
        status, payload = call(
            config_update,
            event(ADMIN, "PUT", body={"default_note_visibility": "public", "force_private": True}, headers={"if-match": etag}),
        )
        check(status == 200 and payload["body"]["version"] == 2 and payload["body"]["force_private"] is True, "team config update")
        status, payload = call(config_get, event(ADMIN, "GET"))
        check(payload["body"]["default_note_visibility"] == "public", "team config updated value")

        # 对象缺失时 PUT 首次创建（version=1），不再 404（文档 37 §3 步骤③）
        ddbx.delete_team_config_item()
        status, payload = call(
            config_update,
            event(ADMIN, "PUT", body={"default_note_visibility": "private", "force_private": False}),
        )
        check(status == 200 and payload["body"]["version"] == 1, "team config created when missing")
        status, payload = call(config_get, event(ADMIN, "GET"))
        check(status == 200 and payload["body"]["version"] == 1, "team config readable after create")

        status, payload = call(users_update, event(ADMIN, "PATCH", params={"sub": new_uuid}, body={"status": "active"}))
        check(status == 200, "re-enable user")
        status, payload = call(users_list, event(new_uuid, "GET", iat=int(time.time()) + 60))
        check(status == 428, "reset re-arms password change")

        # ---- 索引重建触发（admin only + 全局锁互斥）----
        rebuild = load("cloudjian-post-admin_index_rebuild")
        invoked: list[str] = []
        common.invoke_job_worker = lambda job_id, reason="start", owner_uuid=None: invoked.append(job_id)

        status, payload = call(rebuild, event(ADMIN, "POST", body={}))
        check(status == 202 and payload["body"].get("job_id"), "trigger index rebuild")
        check(invoked and invoked[-1] == payload["body"]["job_id"], "rebuild invoked async")
        status, payload = call(rebuild, event(ADMIN, "POST", body={}))
        check(status == 409, "rebuild lock mutual exclusion")

        status, payload = call(users_create, event(ADMIN, "POST", body={"username": "plain", "initial_password": "Passw0rd", "role": "user"}))
        check(status == 201, "create plain user")
        plain_uuid = payload["body"]["user_uuid"]
        rows = common.read_registry()
        for row in rows:
            if row.get("user_uuid") == plain_uuid:
                row["must_change_password"] = False
        common.write_registry(rows)
        status, payload = call(rebuild, event(plain_uuid, "POST", body={}))
        check(status == 403, "rebuild admin only")

        # user_uuid 校验：不存在的用户 404
        status, payload = call(rebuild, event(ADMIN, "POST", body={"user_uuid": "01M8BBBB000000000000000099"}))
        check(status == 404, "rebuild unknown user 404")

    print("all admin checks passed")


if __name__ == "__main__":
    main()
