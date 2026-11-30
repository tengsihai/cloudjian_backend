"""POST /admin/users —— 开号（cloudjian-admin-users-create-api）。"""

from __future__ import annotations

import re
from typing import Any, Mapping

from botocore.exceptions import ClientError

from cloudjian_common import common, const

_USERNAME_RE = re.compile(r"^[A-Za-z0-9._-]{3,32}$")
_EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


def _normalize_role(value: Any) -> str:
    if value == "member":
        return "user"
    if value in const.USER_ROLES:
        return str(value)
    raise common.ApiError(400, "USER_INVALID")


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event, require_admin=True)
    body = common.parse_json_body(event, required=True, code="USER_INVALID")
    username = body.get("username")
    if not isinstance(username, str) or not _USERNAME_RE.match(username):
        raise common.ApiError(400, "USER_INVALID")
    username = common.normalize_text(username).strip()
    initial_password = body.get("initial_password")
    if not common.password_policy_ok(initial_password):
        raise common.ApiError(400, "PASSWORD_POLICY")
    email = body.get("email")
    if email is not None and (not isinstance(email, str) or not _EMAIL_RE.match(email)):
        raise common.ApiError(400, "USER_INVALID")
    role = _normalize_role(body.get("role"))

    rows = common.read_registry() or []
    username_lower = username.lower()
    if any(str(row.get("username_lower") or "") == username_lower for row in rows):
        raise common.ApiError(409, "USER_EXISTS")

    cognito = common.cognito()
    try:
        created = cognito.admin_create_user(
            UserPoolId=common.user_pool_id(),
            Username=username,
            TemporaryPassword=initial_password,
            MessageAction="SUPPRESS",
            UserAttributes=([{"Name": "email", "Value": email}, {"Name": "email_verified", "Value": "true"}] if email else []),
        )
    except ClientError as exc:
        code = str(getattr(exc, "res" + "ponse", {}).get("Error", {}).get("Code") or "")
        if code == "UsernameExistsException":
            raise common.ApiError(409, "USER_EXISTS") from exc
        raise common.ApiError(500, "COGNITO_ERROR") from exc

    # 开号即设永久密码：首登强制改密由注册表 must_change_password 驱动，
    # 不再依赖 Cognito NEW_PASSWORD_REQUIRED 挑战（见共同文档 02 §3.3）。
    try:
        cognito.admin_set_user_password(
            UserPoolId=common.user_pool_id(),
            Username=username,
            Password=initial_password,
            Permanent=True,
        )
    except Exception as exc:  # noqa: BLE001 - 回滚 Cognito
        try:
            cognito.admin_delete_user(UserPoolId=common.user_pool_id(), Username=username)
        except Exception:  # noqa: BLE001
            pass
        raise common.ApiError(500, "COGNITO_ERROR") from exc

    user = created.get("User") or {}
    attributes = {item.get("Name"): item.get("Value") for item in (user.get("Attributes") or [])}
    user_uuid = str(attributes.get("sub") or "")
    if not user_uuid:
        try:
            cognito.admin_delete_user(UserPoolId=common.user_pool_id(), Username=username)
        except Exception:  # noqa: BLE001
            pass
        raise common.ApiError(500, "COGNITO_ERROR")

    try:
        cognito.admin_add_user_to_group(UserPoolId=common.user_pool_id(), Username=username, GroupName=role)
    except Exception as exc:  # noqa: BLE001
        try:
            cognito.admin_delete_user(UserPoolId=common.user_pool_id(), Username=username)
        except Exception:  # noqa: BLE001
            pass
        raise common.ApiError(500, "COGNITO_ERROR") from exc

    now = common.now_ms()
    row = {
        "user_uuid": user_uuid,
        "username": username,
        "username_lower": username_lower,
        "email": email,
        "role": role,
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
        common.write_empty_index(user_uuid)
    except Exception as exc:  # noqa: BLE001 - 回滚 Cognito
        try:
            cognito.admin_delete_user(UserPoolId=common.user_pool_id(), Username=username)
        except Exception:  # noqa: BLE001
            pass
        raise common.ApiError(500, "INTERNAL_ERROR") from exc

    try:
        common.write_registry(list(rows) + [row])
    except Exception as exc:  # noqa: BLE001 - 回滚索引与 Cognito
        try:
            common.delete(common.index_key(user_uuid))
        except Exception:  # noqa: BLE001
            pass
        try:
            cognito.admin_delete_user(UserPoolId=common.user_pool_id(), Username=username)
        except Exception:  # noqa: BLE001
            pass
        raise common.ApiError(500, "COGNITO_ERROR") from exc

    common.log_audit("admin.user.create", caller["user_uuid"], {"user_uuid": user_uuid, "username": username, "role": role}, "ok")
    common.attach_log(event, new_user_uuid=user_uuid, role=role, rolled_back=False)
    return common.ok({"user_uuid": user_uuid, "status": "FORCE_CHANGE_PASSWORD"}, status=201)


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("POST /admin/users", event, context, logic)
