"""POST /admin/users/{sub}/reset —— 重置用户密码（cloudjian-admin-users-reset-api）。"""

from __future__ import annotations

import secrets
import string
from typing import Any, Mapping

from cloudjian_common import common, const


def _generate_password() -> str:
    alphabet = string.ascii_letters + string.digits
    while True:
        body = "".join(secrets.choice(alphabet) for _ in range(12))
        candidate = f"Cj{body}9a"
        if common.password_policy_ok(candidate):
            return candidate


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event, require_admin=True)
    params = common.path_params(event)
    target_uuid = params.get("sub") or params.get("user_uuid") or ""
    if not isinstance(target_uuid, str) or not target_uuid:
        raise common.ApiError(400, "USER_PARAM_INVALID")
    body = common.parse_json_body(event)
    new_password = body.get("new_password")
    generated = new_password is None
    if generated:
        new_password = _generate_password()
    elif not common.password_policy_ok(new_password):
        raise common.ApiError(400, "PASSWORD_POLICY")

    rows = common.read_registry() or []
    target = next((row for row in rows if row.get("user_uuid") == target_uuid), None)
    if target is None or target.get("status") == const.USER_STATUS_DELETING:
        raise common.ApiError(404, "USER_NOT_FOUND")

    username = str(target.get("username") or "")
    cognito = common.cognito()
    try:
        cognito.admin_set_user_password(
            UserPoolId=common.user_pool_id(),
            Username=username,
            Password=str(new_password),
            Permanent=False,
        )
        cognito.admin_user_global_sign_out(UserPoolId=common.user_pool_id(), Username=username)
    except Exception as exc:  # noqa: BLE001
        raise common.ApiError(500, "COGNITO_ERROR") from exc

    now = common.now_ms()
    updated = dict(target)
    updated["password_changed_at"] = now
    updated["must_change_password"] = True
    updated["updated_at"] = now
    common.write_registry([updated if row.get("user_uuid") == target_uuid else row for row in rows])

    common.log_audit("admin.user.reset", caller["user_uuid"], {"user_uuid": target_uuid, "password_changed_at": now}, "ok")
    common.attach_log(event, target_uuid=target_uuid, generated_password=generated, signout=True)
    return common.ok(
        {
            "user_uuid": target_uuid,
            "password_changed_at": now,
            "new_password": new_password if generated else None,
        }
    )


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("POST /admin/users/{sub}/reset", event, context, logic)
