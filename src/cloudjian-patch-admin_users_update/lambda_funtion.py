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

    for _ in range(3):
        target = common.registry_row(target_uuid)
        if target is None or target.get("status") == const.USER_STATUS_DELETING:
            raise common.ApiError(404, "USER_NOT_FOUND")
        old_status = str(target.get("status") or const.USER_STATUS_ACTIVE)
        old_role = str(target.get("role") or "user")
        if target_uuid == caller["user_uuid"]:
            raise common.ApiError(409, "USER_LAST_ADMIN")

        demoting = (new_role == "user" and old_role == "admin") or (new_status == "disabled" and old_role == "admin")
        if demoting:
            active_admins = [
                row
                for row in (common.read_registry() or [])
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
        sets: dict[str, Any] = {"updated_at": now}
        removes: list[str] = []
        if new_status is not None:
            sets["status"] = new_status
            if new_status == "disabled":
                sets["disabled_at"] = now
                sets["disabled_by"] = caller["user_uuid"]
            else:
                removes.extend(["disabled_at", "disabled_by"])
        if new_role is not None:
            sets["role"] = new_role
        expected_updated_at = target.get("updated_at")
        if common.update_registry_fields(
            target_uuid,
            sets,
            removes,
            expected_updated_at=int(expected_updated_at) if expected_updated_at is not None else None,
            forbid_deleting=True,
        ):
            break
        # 条件写失败：目标被并发修改，重读后按最新状态重算（Cognito 侧操作幂等）
    else:
        raise common.ApiError(500, "INTERNAL_ERROR")

    updated_status = new_status if new_status is not None else old_status
    updated_role = new_role if new_role is not None else old_role

    common.log_audit(
        "admin.user.update",
        caller["user_uuid"],
        {"user_uuid": target_uuid, "status_from": old_status, "status_to": updated_status, "role_from": old_role, "role_to": updated_role},
        "ok",
    )
    common.attach_log(event, target_uuid=target_uuid, status_from=old_status, status_to=updated_status, role_from=old_role, role_to=updated_role)
    return common.ok(
        {
            "user_uuid": target_uuid,
            "username": target.get("username"),
            "role": updated_role,
            "status": updated_status,
            "updated_at": now,
        }
    )


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("PATCH /admin/users/{sub}", event, context, logic)
