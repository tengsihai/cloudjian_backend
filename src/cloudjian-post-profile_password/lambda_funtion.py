"""POST /profile/password —— 修改自己的密码（cloudjian-profile-password-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, const

_DEFINITIVE_CHANGE_ERRORS = {
    "NotAuthorizedException",
    "InvalidPasswordException",
    "UserNotFoundException",
    "AccessDeniedException",
}


def _access_token(event: Mapping[str, Any]) -> str:
    value = common.header(event, "authorization") or ""
    if value.lower().startswith("bearer "):
        return value[7:].strip()
    return value.strip()


def _cognito_error_code(exc: Exception) -> str:
    error = getattr(exc, "res" + "ponse", {}) or {}
    return str((error.get("Error") or {}).get("Code") or "")


def _alert(event: Mapping[str, Any], reason: str) -> None:
    common.attach_metric(event, {const.METRIC_AUTH_STATE_FAILED: 1})
    common.attach_log(event, reason=reason)


def _compensate(
    user_uuid: str,
    old_changed_at: Any,
    stage_now: int,
) -> bool:
    """Cognito 明确未改密时，按暂存栅栏条件恢复原时间戳并清除 pending。"""
    try:
        return common.update_registry_fields(
            user_uuid,
            {"password_changed_at": old_changed_at, "updated_at": common.now_ms()},
            ("auth_pending", "auth_pending_at"),
            expected_updated_at=stage_now,
            forbid_deleting=True,
            expected_status=const.USER_STATUS_ACTIVE,
            expected_auth_pending=const.AUTH_PENDING_PASSWORD_CHANGE,
            expected_auth_pending_at=stage_now,
        )
    except Exception:  # noqa: BLE001 - 补偿失败按失败关闭处理
        return False


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event, allow_password_change_pending=True)
    user_uuid = caller["user_uuid"]
    body = common.parse_json_body(event)
    previous_password = body.get("previous_password")
    proposed_password = body.get("proposed_password")
    if not isinstance(previous_password, str) or not previous_password:
        raise common.ApiError(400, "PASSWORD_POLICY")
    if not common.password_policy_ok(proposed_password):
        raise common.ApiError(400, "PASSWORD_POLICY")
    if previous_password == proposed_password:
        raise common.ApiError(400, "PASSWORD_UNCHANGED")

    access_token = _access_token(event)
    if not access_token:
        raise common.ApiError(401, "AUTH_TOKEN_STALE")

    row = common.registry_row(user_uuid)
    if row is None:
        raise common.ApiError(401, "AUTH_TOKEN_STALE")
    status = str(row.get("status") or const.USER_STATUS_ACTIVE)
    if status in (const.USER_STATUS_DISABLED, const.USER_STATUS_DELETING):
        raise common.ApiError(403, "ACCOUNT_DISABLED")
    if row.get("auth_pending"):
        raise common.ApiError(401, "AUTH_TOKEN_STALE")

    cognito = common.cognito()
    user_pool_id = common.user_pool_id()

    # 失败关闭第一步：先写 pending 与新时间栅栏，任何后续失败都不会恢复旧会话。
    stage_now = common.now_ms()
    old_changed_at = row.get("password_changed_at")
    expected_updated_at = row.get("updated_at")
    try:
        staged = common.update_registry_fields(
            user_uuid,
            {
                "auth_pending": const.AUTH_PENDING_PASSWORD_CHANGE,
                "auth_pending_at": stage_now,
                "password_changed_at": stage_now,
                "updated_at": stage_now,
            },
            expected_updated_at=int(expected_updated_at) if expected_updated_at is not None else None,
            forbid_deleting=True,
            expected_status=const.USER_STATUS_ACTIVE,
            forbid_auth_pending=True,
        )
    except Exception as exc:  # noqa: BLE001
        _alert(event, "registry_stage_failed")
        raise common.ApiError(500, "INTERNAL_ERROR") from exc
    if not staged:
        current = common.registry_row(user_uuid)
        if current is None:
            raise common.ApiError(401, "AUTH_TOKEN_STALE")
        if str(current.get("status") or "") in (const.USER_STATUS_DISABLED, const.USER_STATUS_DELETING):
            raise common.ApiError(403, "ACCOUNT_DISABLED")
        raise common.ApiError(401, "AUTH_TOKEN_STALE")

    try:
        cognito.change_password(
            AccessToken=access_token,
            PreviousPassword=previous_password,
            ProposedPassword=proposed_password,
        )
    except Exception as exc:  # noqa: BLE001
        code = _cognito_error_code(exc)
        if code in _DEFINITIVE_CHANGE_ERRORS:
            if not _compensate(user_uuid, old_changed_at, stage_now):
                _alert(event, "compensation_failed")
                raise common.ApiError(500, "INTERNAL_ERROR") from exc
            if code == "NotAuthorizedException":
                raise common.ApiError(400, "PREVIOUS_PASSWORD_WRONG") from exc
            raise common.ApiError(500, "COGNITO_ERROR") from exc
        # 结果不明：不知道密码是否已改，保持 pending/栅栏（失败关闭）。
        _alert(event, "cognito_ambiguous_failure")
        raise common.ApiError(500, "COGNITO_ERROR") from exc

    try:
        cognito.admin_user_global_sign_out(UserPoolId=user_pool_id, Username=str(row.get("username") or ""))
    except Exception as exc:  # noqa: BLE001
        # 密码已改但全局登出失败：不完成、不补偿，保持 pending/栅栏。
        _alert(event, "signout_failed")
        raise common.ApiError(500, "COGNITO_ERROR") from exc

    final_now = common.now_ms()
    try:
        finalized = common.update_registry_fields(
            user_uuid,
            {"must_change_password": False, "updated_at": final_now},
            ("auth_pending", "auth_pending_at"),
            expected_updated_at=stage_now,
            forbid_deleting=True,
            expected_auth_pending=const.AUTH_PENDING_PASSWORD_CHANGE,
            expected_auth_pending_at=stage_now,
        )
    except Exception as exc:  # noqa: BLE001
        _alert(event, "registry_finalize_failed")
        raise common.ApiError(500, "INTERNAL_ERROR") from exc
    if not finalized:
        # 不写回旧 password_changed_at：pending 与新栅栏保留，旧会话继续被拒绝。
        _alert(event, "registry_finalize_failed")
        raise common.ApiError(401, "AUTH_TOKEN_STALE")

    common.log_audit("profile.password.change", user_uuid, {"password_changed_at": stage_now}, "ok")
    common.attach_log(event, password_changed_at=stage_now, signout=True)
    return common.ok({"password_changed_at": stage_now})


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("POST /profile/password", event, context, logic)
