"""PATCH /admin/users/{sub} —— 修改用户（cloudjian-admin-users-update-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, const


def _role(value: Any) -> str:
    if value == "member":
        return "user"
    if value in const.USER_ROLES:
        return str(value)
    raise common.ApiError(400, "USER_PARAM_INVALID")


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event, require_admin=True)
    params = common.path_params(event)
    target_uuid = params.get("sub") or params.get("user_uuid") or ""
    if not isinstance(target_uuid, str) or not target_uuid:
        raise common.ApiError(400, "USER_PARAM_INVALID")
    body = common.parse_json_body(event)
    has_status = "status" in body
    has_role = "role" in body
    if not has_status and not has_role:
        raise common.ApiError(400, "USER_PARAM_INVALID")
    new_status = body.get("status") if has_status else None
    if has_status and new_status not in ("active", "disabled"):
        raise common.ApiError(400, "USER_PARAM_INVALID")
    new_role = _role(body.get("role")) if has_role else None

    rows = common.read_registry() or []
    target = next((row for row in rows if row.get("user_uuid") == target_uuid), None)
    if target is None or target.get("status") == const.USER_STATUS_DELETING:
        raise common.ApiError(404, "USER_NOT_FOUND")
    old_status = str(target.get("status") or const.USER_STATUS_ACTIVE)
    old_role = str(target.get("role") or "user")
    if target_uuid == caller["user_uuid"] and new_status == "disabled":
        raise common.ApiError(400, "USER_PARAM_INVALID")

    demoting = (new_role == "user" and old_role == "admin") or (new_status == "disabled" and old_role == "admin")
    if demoting:
        active_admins = [
            row
            for row in rows
            if row.get("role") == "admin" and row.get("status") == const.USER_STATUS_ACTIVE
        ]
        if len(active_admins) <= 1:
            raise common.ApiError(409, "USER_LAST_ADMIN")

    username = str(target.get("username") or "")
    cognito = common.cognito()
    try:
        if new_status == "disabled" and old_status != "disabled":
            cognito.admin_disable_user(UserPoolId=common.user_pool_id(), Username=username)
        elif new_status == "active" and old_status == "disabled":
            cognito.admin_enable_user(UserPoolId=common.user_pool_id(), Username=username)
        if new_role and new_role != old_role:
            cognito.admin_add_user_to_group(UserPoolId=common.user_pool_id(), Username=username, GroupName=new_role)
            cognito.admin_remove_user_from_group(UserPoolId=common.user_pool_id(), Username=username, GroupName=old_role)
    except Exception as exc:  # noqa: BLE001
        raise common.ApiError(500, "COGNITO_ERROR") from exc

    now = common.now_ms()
    updated = dict(target)
    if new_status is not None:
        updated["status"] = new_status
        if new_status == "disabled":
            updated["disabled_at"] = now
            updated["disabled_by"] = caller["user_uuid"]
        else:
            updated["disabled_at"] = None
            updated["disabled_by"] = None
    if new_role is not None:
        updated["role"] = new_role
    updated["updated_at"] = now
    common.write_registry([updated if row.get("user_uuid") == target_uuid else row for row in rows])

    common.log_audit(
        "admin.user.update",
        caller["user_uuid"],
        {"user_uuid": target_uuid, "status_from": old_status, "status_to": updated.get("status"), "role_from": old_role, "role_to": updated.get("role")},
        "ok",
    )
    common.attach_log(event, target_uuid=target_uuid, status_from=old_status, status_to=updated.get("status"), role_from=old_role, role_to=updated.get("role"))
    return common.ok(
        {
            "user_uuid": target_uuid,
            "username": updated.get("username"),
            "role": updated.get("role"),
            "status": updated.get("status"),
            "updated_at": now,
        }
    )


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("PATCH /admin/users/{sub}", event, context, logic)
