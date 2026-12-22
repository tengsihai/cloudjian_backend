"""PATCH /admin/users/{sub} —— 修改用户（cloudjian-admin-users-update-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, const

_DEFINITIVE_COGNITO_ERRORS = {
    "UserNotFoundException",
    "ResourceNotFoundException",
    "InvalidParameterException",
    "NotAuthorizedException",
    "AccessDeniedException",
}


def _role(value: Any) -> str:
    if value == "member":
        return "user"
    if value in const.USER_ROLES:
        return str(value)
    raise common.ApiError(400, "USER_PARAM_INVALID")


def _cognito_error_code(exc: Exception) -> str:
    error = getattr(exc, "res" + "ponse", {}) or {}
    return str((error.get("Error") or {}).get("Code") or "")


def _alert(event: Mapping[str, Any], reason: str) -> None:
    common.attach_metric(event, {const.METRIC_AUTH_STATE_FAILED: 1})
    common.attach_log(event, reason=reason)


def _snapshot_pending(sets: dict[str, Any], removes: list[str], snapshot: Mapping[str, Any]) -> None:
    old_pending = snapshot.get("auth_pending")
    if old_pending:
        sets["auth_pending"] = old_pending
        old_at = snapshot.get("auth_pending_at")
        if old_at is not None:
            sets["auth_pending_at"] = old_at
        else:
            removes.append("auth_pending_at")
    else:
        removes.extend(["auth_pending", "auth_pending_at"])


def _restore_snapshot(sets: dict[str, Any], removes: list[str], snapshot: Mapping[str, Any]) -> None:
    sets["status"] = snapshot.get("status") or const.USER_STATUS_ACTIVE
    sets["role"] = snapshot.get("role") or "user"
    for field_name in ("disabled_at", "disabled_by"):
        value = snapshot.get(field_name)
        if value is None:
            removes.append(field_name)
        else:
            sets[field_name] = value
    _snapshot_pending(sets, removes, snapshot)


def _compensate(
    target_uuid: str,
    snapshot: Mapping[str, Any],
    stage_now: int,
) -> bool:
    """仅在尚未发生任何 Cognito 变更且明确失败时，按暂存栅栏恢复暂存前快照。"""
    sets: dict[str, Any] = {"updated_at": common.now_ms()}
    removes: list[str] = []
    _restore_snapshot(sets, removes, snapshot)
    try:
        return common.update_registry_fields(
            target_uuid,
            sets,
            removes,
            expected_updated_at=stage_now,
            forbid_deleting=True,
            expected_auth_pending=const.AUTH_PENDING_USER_UPDATE,
            expected_auth_pending_at=stage_now,
        )
    except Exception:  # noqa: BLE001 - 补偿失败按失败关闭处理
        return False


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

    lock_holder = common.new_ulid()
    busy = common.acquire_global_lock(
        const.ADMIN_CHANGE_LOCK,
        lock_holder,
        const.ADMIN_CHANGE_LOCK_TTL_SEC,
        {"type": "admin_change"},
    )
    if busy:
        raise common.job_running_error({"job": {"job_id": busy, "type": "admin_change"}})
    try:
        return _update_locked(event, caller, target_uuid, has_status, has_role, new_status, new_role)
    finally:
        try:
            common.release_global_lock(const.ADMIN_CHANGE_LOCK, lock_holder)
        except Exception as exc:  # noqa: BLE001 - 释放失败由 TTL 过期兜底，不覆盖处理结果
            common.record_soft_log(admin_change_unlock_failed=type(exc).__name__)


def _update_locked(
    event: Mapping[str, Any],
    caller: Mapping[str, Any],
    target_uuid: str,
    has_status: bool,
    has_role: bool,
    new_status: str | None,
    new_role: str | None,
) -> common.Response:
    cognito = common.cognito()
    user_pool_id = common.user_pool_id()

    updated_at: int | None = None
    updated_status = ""
    updated_role = ""
    old_status = ""
    old_role = ""
    target: dict[str, Any] | None = None

    for _ in range(3):
        current = common.registry_row(target_uuid)
        if current is None or current.get("status") == const.USER_STATUS_DELETING:
            raise common.ApiError(404, "USER_NOT_FOUND")
        target = current
        old_status = str(current.get("status") or const.USER_STATUS_ACTIVE)
        old_role = str(current.get("role") or "user")
        old_pending = current.get("auth_pending")
        if target_uuid == caller["user_uuid"]:
            raise common.ApiError(409, "USER_LAST_ADMIN")

        desired_status = new_status if has_status else old_status
        desired_role = new_role if has_role else old_role

        losing_active_admin = old_status == const.USER_STATUS_ACTIVE and old_role == "admin" and (
            desired_status == const.USER_STATUS_DISABLED or desired_role == "user"
        )
        if losing_active_admin:
            active_admins = [
                row
                for row in (common.read_registry(consistent=True) or [])
                if row.get("role") == "admin" and row.get("status") == const.USER_STATUS_ACTIVE
            ]
            if len(active_admins) <= 1:
                raise common.ApiError(409, "USER_LAST_ADMIN")

        changed = desired_status != old_status or desired_role != old_role
        retrying = old_pending == const.AUTH_PENDING_USER_UPDATE
        expected_updated_at = current.get("updated_at")

        if not changed and not retrying:
            if old_pending:
                # 其他授权状态转换进行中：幂等无变化请求不触碰注册表，避免破坏其栅栏。
                updated_at = int(expected_updated_at) if expected_updated_at is not None else common.now_ms()
                updated_status = desired_status
                updated_role = desired_role
                break
            now = common.now_ms()
            try:
                touched = common.update_registry_fields(
                    target_uuid,
                    {"updated_at": now},
                    expected_updated_at=int(expected_updated_at) if expected_updated_at is not None else None,
                    forbid_deleting=True,
                )
            except Exception as exc:  # noqa: BLE001
                _alert(event, "registry_stage_failed")
                raise common.ApiError(500, "INTERNAL_ERROR") from exc
            if not touched:
                continue
            updated_at = now
            updated_status = desired_status
            updated_role = desired_role
            break

        snapshot = dict(current)
        stage_now = common.now_ms()
        stage_sets: dict[str, Any] = {
            "auth_pending": const.AUTH_PENDING_USER_UPDATE,
            "auth_pending_at": stage_now,
            "updated_at": stage_now,
        }
        stage_removes: list[str] = []
        if has_status:
            stage_sets["status"] = new_status
            if new_status == const.USER_STATUS_DISABLED:
                stage_sets["disabled_at"] = stage_now
                stage_sets["disabled_by"] = caller["user_uuid"]
            else:
                stage_removes.extend(["disabled_at", "disabled_by"])
        if has_role:
            stage_sets["role"] = new_role
        try:
            staged = common.update_registry_fields(
                target_uuid,
                stage_sets,
                stage_removes,
                expected_updated_at=int(expected_updated_at) if expected_updated_at is not None else None,
                forbid_deleting=True,
            )
        except Exception as exc:  # noqa: BLE001
            _alert(event, "registry_stage_failed")
            raise common.ApiError(500, "INTERNAL_ERROR") from exc
        if not staged:
            continue

        # Cognito 同步：重试 user_update 时幂等重放目标状态与角色组。
        force_sync = retrying
        status_sync = desired_status != old_status or force_sync
        role_sync = desired_role != old_role or force_sync
        username = str(current.get("username") or "")
        cognito_started = False
        try:
            if status_sync:
                if desired_status == const.USER_STATUS_DISABLED:
                    cognito.admin_disable_user(UserPoolId=user_pool_id, Username=username)
                    cognito_started = True
                elif desired_status == const.USER_STATUS_ACTIVE:
                    cognito.admin_enable_user(UserPoolId=user_pool_id, Username=username)
                    cognito_started = True
            if role_sync:
                if desired_role == "admin":
                    cognito.admin_add_user_to_group(UserPoolId=user_pool_id, Username=username, GroupName="admin")
                    cognito_started = True
                    cognito.admin_remove_user_from_group(UserPoolId=user_pool_id, Username=username, GroupName="user")
                else:
                    cognito.admin_add_user_to_group(UserPoolId=user_pool_id, Username=username, GroupName="user")
                    cognito_started = True
                    cognito.admin_remove_user_from_group(UserPoolId=user_pool_id, Username=username, GroupName="admin")
        except Exception as exc:  # noqa: BLE001
            code = _cognito_error_code(exc)
            if code in _DEFINITIVE_COGNITO_ERRORS and not cognito_started:
                if _compensate(target_uuid, snapshot, stage_now):
                    raise common.ApiError(500, "COGNITO_ERROR") from exc
                _alert(event, "compensation_failed")
                raise common.ApiError(500, "INTERNAL_ERROR") from exc
            _alert(event, "cognito_partial_failure" if cognito_started else "cognito_ambiguous_failure")
            raise common.ApiError(500, "COGNITO_ERROR") from exc

        final_now = common.now_ms()
        try:
            finalized = common.update_registry_fields(
                target_uuid,
                {"updated_at": final_now},
                ("auth_pending", "auth_pending_at"),
                expected_updated_at=stage_now,
                forbid_deleting=True,
                expected_auth_pending=const.AUTH_PENDING_USER_UPDATE,
                expected_auth_pending_at=stage_now,
            )
        except Exception as exc:  # noqa: BLE001
            # 暂存的目标授权字段与 pending 保留：继续拒绝访问并告警。
            _alert(event, "registry_finalize_failed")
            raise common.ApiError(500, "INTERNAL_ERROR") from exc
        if not finalized:
            _alert(event, "registry_finalize_failed")
            try:
                latest = common.registry_row(target_uuid)
            except Exception:  # noqa: BLE001
                latest = None
            if latest is None or latest.get("status") == const.USER_STATUS_DELETING:
                raise common.ApiError(404, "USER_NOT_FOUND")
            raise common.ApiError(500, "INTERNAL_ERROR")
        updated_at = final_now
        updated_status = desired_status
        updated_role = desired_role
        break
    else:
        _alert(event, "registry_stage_failed")
        raise common.ApiError(500, "INTERNAL_ERROR")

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
            "username": target.get("username") if target else None,
            "role": updated_role,
            "status": updated_status,
            "updated_at": updated_at,
        }
    )


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("PATCH /admin/users/{sub}", event, context, logic)
