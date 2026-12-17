#!/usr/bin/env python3
"""创建第一个管理员（bootstrap）。

系统没有自助注册，`POST /admin/users` 又需要 admin JWT，所以首个管理员必须
直接写 Cognito + 用户表（注册表、用户名唯一项与默认偏好）。本脚本只做这一件事，
可重复执行但不会覆盖已有 admin。

用法：
    python scripts/bootstrap_admin.py --username admin
    python scripts/bootstrap_admin.py --username admin --password '指定的临时密码'

密码不传则生成 16 位强随机密码；首次登录会在应用内强制改密（注册表
`must_change_password=true`），不再走 Cognito NEW_PASSWORD_REQUIRED 挑战。
"""

from __future__ import annotations

import argparse
import os
import secrets
import string
import sys
from pathlib import Path

import boto3
from botocore.exceptions import ClientError

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "layers" / "cloudjian-common" / "python"))

from cloudjian_common import common, const  # noqa: E402


def ssm_value(client, name: str) -> str:
    return client.get_parameter(Name=name)["Parameter"]["Value"]


def generate_password(length: int = 16) -> str:
    alphabet = string.ascii_letters + string.digits
    while True:
        value = "".join(secrets.choice(alphabet) for _ in range(length))
        if (
            any(c.islower() for c in value)
            and any(c.isupper() for c in value)
            and any(c.isdigit() for c in value)
        ):
            return value


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--username", default="admin")
    parser.add_argument("--password", default=None)
    args = parser.parse_args()

    region = os.environ.get("AWS_REGION", "ap-northeast-1")
    ssm = boto3.client("ssm", region_name=region)
    bucket = ssm_value(ssm, "/cloudjian/bucket")
    pool_id = ssm_value(ssm, "/cloudjian/user-pool-id")
    users_table = ssm_value(ssm, "/cloudjian/dynamodb-users-table")
    os.environ["DATA_BUCKET"] = bucket
    os.environ["USERS_TABLE"] = users_table
    os.environ["AWS_REGION"] = region

    rows = common.read_registry() or []
    if any(str(row.get("role")) == "admin" for row in rows):
        print("已存在 admin 行，拒绝重复 bootstrap。", file=sys.stderr)
        return 1

    password = args.password or generate_password()
    if not common.password_policy_ok(password):
        print("密码不符合策略：8–20 位，含大写、小写、数字。", file=sys.stderr)
        return 1

    cognito = boto3.client("cognito-idp", region_name=region)
    created_new = False
    try:
        created = cognito.admin_create_user(
            UserPoolId=pool_id,
            Username=args.username,
            TemporaryPassword=password,
            MessageAction="SUPPRESS",
            UserAttributes=[],
        )
        user = created["User"]
        created_new = True
    except ClientError as exc:
        code = str(exc.response.get("Error", {}).get("Code") or "")
        if code != "UsernameExistsException":
            raise
        user = cognito.admin_get_user(UserPoolId=pool_id, Username=args.username)

    # 新建时把临时密码改为永久密码：强制改密由注册表驱动，不依赖 Cognito 挑战。
    # 已存在的用户不动其密码，避免重复执行时覆盖管理员已改过的口令。
    if created_new:
        cognito.admin_set_user_password(
            UserPoolId=pool_id, Username=args.username, Password=password, Permanent=True
        )

    attrs = {item["Name"]: item["Value"] for item in user.get("Attributes", [])}
    user_uuid = attrs.get("sub")
    if not user_uuid:
        print("Cognito 用户缺少 sub，无法继续。", file=sys.stderr)
        return 1

    cognito.admin_add_user_to_group(
        UserPoolId=pool_id, Username=args.username, GroupName="admin"
    )

    now = common.now_ms()
    row = {
        "user_uuid": user_uuid,
        "username": args.username,
        "username_lower": args.username.lower(),
        "email": None,
        "role": "admin",
        "status": const.USER_STATUS_ACTIVE,
        "must_change_password": True,
        "password_changed_at": None,
        "created_at": now,
        "updated_at": now,
        "last_login_at": None,
        "disabled_at": None,
        "disabled_by": None,
        "delete_job_id": None,
        "deleted_at": None,
    }
    try:
        created = common.create_user_records(row)
    except Exception as exc:  # noqa: BLE001
        if created_new:
            try:
                cognito.admin_delete_user(UserPoolId=pool_id, Username=args.username)
            except Exception:  # noqa: BLE001
                pass
        print(f"写入用户记录失败：{exc}", file=sys.stderr)
        return 1
    if not created:
        if created_new:
            try:
                cognito.admin_delete_user(UserPoolId=pool_id, Username=args.username)
            except Exception:  # noqa: BLE001
                pass
        print("用户名已存在，无法创建 admin。", file=sys.stderr)
        return 1

    print("admin 已创建")
    print(f"username: {args.username}")
    print(f"password: {password}")
    print(f"user_uuid: {user_uuid}")
    print("首次登录会要求改密。")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
