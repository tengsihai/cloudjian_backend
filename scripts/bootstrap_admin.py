#!/usr/bin/env python3
"""创建第一个管理员（bootstrap）。

系统没有自助注册，`POST /admin/users` 又需要 admin JWT，所以首个管理员必须
直接写 Cognito + 用户表（注册表、用户名唯一项与默认偏好）。本脚本只做这一件事，
可重复执行但不会覆盖已有 admin。

用法：
    python scripts/bootstrap_admin.py --username admin
    python scripts/bootstrap_admin.py --username admin --password '指定的临时密码'
    python scripts/bootstrap_admin.py --username admin --credentials-file /secure/admin-credentials.txt
    python scripts/bootstrap_admin.py --username admin --show-credentials
    python scripts/bootstrap_admin.py --username admin --reset-password

接管既有 Cognito 用户时默认不重置其密码，凭据文件/终端输出会注明"密码为既有用户
原密码，本文件未包含"；只有显式传入 --reset-password 才会把密码重置为本次指定的
（或生成的）密码并写入凭据。

密码不传则生成 16 位强随机密码；首次登录会在应用内强制改密（注册表
`must_change_password=true`），不再走 Cognito NEW_PASSWORD_REQUIRED 挑战。
默认把 username/password/user_uuid 写入权限 0600 的临时文件且只在终端打印路径；
`--show-credentials` 仅在交互终端且输入 yes 确认后输出一次；避免凭据落入 CI/终端日志。
"""

from __future__ import annotations

import argparse
import os
import secrets
import string
import sys
import tempfile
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


def _confirm_show_credentials(stream_in=None, stream_out=None, input_fn=None) -> bool:
    """仅当 stdin/stdout 都是交互终端且用户明确输入 yes 时允许终端显示凭据。"""

    stdin = stream_in if stream_in is not None else sys.stdin
    stdout = stream_out if stream_out is not None else sys.stdout
    is_tty = callable(getattr(stdin, "isatty", None)) and callable(getattr(stdout, "isatty", None))
    if not (is_tty and stdin.isatty() and stdout.isatty()):
        return False
    prompt = "将在终端显示初始凭据（可能被终端日志记录），输入 yes 确认："
    try:
        answer = (input_fn or input)(prompt)
    except (EOFError, KeyboardInterrupt):
        return False
    return str(answer).strip().lower() == "yes"


def _open_credentials_file(path: str | None) -> tuple[int, str]:
    """创建权限 0600 的凭据文件；显式路径必须不存在，默认使用系统临时目录。"""

    if path:
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        resolved = path
    else:
        fd, resolved = tempfile.mkstemp(prefix="cloudjian-admin-", suffix=".txt")
    os.fchmod(fd, 0o600)
    return fd, resolved


def _write_credentials(
    fd: int,
    username: str,
    password: str,
    user_uuid: str,
    password_applied: bool = True,
) -> None:
    password_line = (
        f"password: {password}"
        if password_applied
        else "password: [既有用户原密码，本文件未包含；如需重置请使用 --reset-password]"
    )
    payload = f"username: {username}\n{password_line}\nuser_uuid: {user_uuid}\n".encode("utf-8")
    view = memoryview(payload)
    while view:
        written = os.write(fd, view)
        if written <= 0:
            raise OSError("无法写入凭据文件")
        view = view[written:]
    os.fsync(fd)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--username", default="admin")
    parser.add_argument("--password", default=None)
    parser.add_argument(
        "--reset-password",
        action="store_true",
        help="接管既有 Cognito 用户时显式把密码重置为本次指定/生成的密码",
    )
    output = parser.add_mutually_exclusive_group()
    output.add_argument(
        "--credentials-file",
        default=None,
        help="将初始凭据写入指定文件（权限 0600，文件必须不存在）",
    )
    output.add_argument(
        "--show-credentials",
        action="store_true",
        help="仅在交互终端且输入 yes 确认后显示一次初始凭据",
    )
    args = parser.parse_args()

    show_credentials = bool(args.show_credentials)
    if show_credentials and not _confirm_show_credentials():
        print(
            "已取消：--show-credentials 仅允许交互终端并输入 yes 确认，禁止在 CI/重定向日志中输出凭据。",
            file=sys.stderr,
        )
        return 2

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

    credential_fd: int | None = None
    credential_path: str | None = None
    credential_committed = False
    if not show_credentials:
        try:
            credential_fd, credential_path = _open_credentials_file(args.credentials_file)
        except OSError as exc:
            print(f"无法创建凭据文件：{exc}", file=sys.stderr)
            return 1

    try:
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
        # 已存在的用户默认不动其密码，避免重复执行时覆盖管理员已改过的口令；
        # 仅在显式 --reset-password 时重置。
        password_applied = False
        if created_new or args.reset_password:
            cognito.admin_set_user_password(
                UserPoolId=pool_id, Username=args.username, Password=password, Permanent=True
            )
            password_applied = True

        user_attrs = user.get("Attributes") or user.get("UserAttributes") or []
        attrs = {item["Name"]: item["Value"] for item in user_attrs}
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

        if show_credentials:
            if password_applied:
                print("admin 已创建" if created_new else "admin 已接管（已重置密码）")
                print(f"username: {args.username}")
                print(f"password: {password}")
            else:
                print("admin 已接管（既有 Cognito 用户，未重置密码）")
                print(f"username: {args.username}")
                print("password: [既有用户原密码，本文件未包含；如需重置请使用 --reset-password]")
            print(f"user_uuid: {user_uuid}")
            print("首次登录会要求改密。")
            return 0

        assert credential_fd is not None and credential_path is not None
        try:
            _write_credentials(credential_fd, args.username, password, user_uuid, password_applied=password_applied)
            os.close(credential_fd)
            credential_fd = None
        except OSError as exc:
            print(
                f"admin 已创建，但初始凭据写入失败：{exc}；请立即通过 Cognito 控制台重置密码。",
                file=sys.stderr,
            )
            return 1
        credential_committed = True
        if password_applied:
            print("admin 已创建" if created_new else "admin 已接管（已重置密码）")
        else:
            print("admin 已接管（既有 Cognito 用户，未重置密码）")
            print("凭据文件未包含既有用户原密码；如需重置请使用 --reset-password 后重新执行。")
        print(f"初始凭据已写入（0600）：{credential_path}")
        print("首次登录会要求改密；请立即登录改密并确认后删除该文件。")
        return 0
    finally:
        if credential_fd is not None:
            try:
                os.close(credential_fd)
            except OSError:
                pass
        if credential_path and not credential_committed:
            try:
                os.unlink(credential_path)
            except OSError:
                pass


if __name__ == "__main__":
    raise SystemExit(main())
