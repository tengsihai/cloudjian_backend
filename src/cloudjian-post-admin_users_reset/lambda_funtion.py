"""POST /admin/users/{sub}/reset —— 重置用户密码（cloudjian-admin-users-reset-api）。"""

from __future__ import annotations

import secrets
import string
from typing import Any, Mapping

from cloudjian_common import common, const

_DEFINITIVE_COGNITO_ERRORS = {
    "InvalidPasswordException",
    "InvalidParameterException",
    "UserNotFoundException",
    "NotAuthorizedException",
    "AccessDeniedException",
    "ResourceNotFoundException",
}


def _generate_password() -> str:
    alphabet = string.ascii_letters + string.digits
    while True:
        body = "".join(secrets.choice(alphabet) for _ in range(12))
        candidate = f"Cj{body}9a"
        if common.password_policy_ok(candidate):
            return candidate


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


def _compensate(
    target_uuid: str,
    snapshot: Mapping[str, Any],
    stage_now: int,
) -> bool:
    """Cognito 明确未设密时，恢复暂存前授权字段（含原 pending 标记）。"""
    sets: dict[str, Any] = {
        "password_changed_at": snapshot.get("password_changed_at"),
        "must_change_password": bool(snapshot.get("must_change_password")),
        "updated_at": common.now_ms(),
    }
    removes: list[str] = []
    _snapshot_pending(sets, removes, snapshot)
    try:
        return common.update_registry_fields(
            target_uuid,
            sets,
            removes,
            expected_updated_at=stage_now,
            forbid_deleting=True,
            expected_auth_pending=const.AUTH_PENDING_PASSWORD_RESET,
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
    new_password = body.get("new_password")
    generated = new_password is None
    if generated:
        new_password = _generate_password()
    elif not common.password_policy_ok(new_password):
        raise common.ApiError(400, "PASSWORD_POLICY")

    cognito = common.cognito()
    user_pool_id = common.user_pool_id()

    # 失败关闭第一步：先写 pending + 新时间栅栏 + must_change_password=true，再改 Cognito。
    target: dict[str, Any] | None = None
    snapshot: dict[str, Any] | None = None
    stage_now = 0
    for _ in range(2):
        current = common.registry_row(target_uuid)
        if current is None or current.get("status") == const.USER_STATUS_DELETING:
            raise common.ApiError(404, "USER_NOT_FOUND")
        target = current
        snapshot = dict(current)
        now = common.now_ms()
        expected_updated_at = current.get("updated_at")
        try:
            staged = common.update_registry_fields(
                target_uuid,
                {
                    "auth_pending": const.AUTH_PENDING_PASSWORD_RESET,
                    "auth_pending_at": now,
                    "password_changed_at": now,
                    "must_change_password": True,
                    "updated_at": now,
                },
                expected_updated_at=int(expected_updated_at) if expected_updated_at is not None else None,
                forbid_deleting=True,
            )
        except Exception as exc:  # noqa: BLE001
            _alert(event, "registry_stage_failed")
            raise common.ApiError(500, "INTERNAL_ERROR") from exc
        if staged:
            stage_now = now
            break
    else:
        _alert(event, "registry_stage_failed")
        raise common.ApiError(500, "INTERNAL_ERROR")

    assert target is not None and snapshot is not None
    username = str(target.get("username") or "")
    try:
        cognito.admin_set_user_password(
            UserPoolId=user_pool_id,
            Username=username,
            Password=str(new_password),
            Permanent=True,
        )
    except Exception as exc:  # noqa: BLE001
        code = _cognito_error_code(exc)
        if code in _DEFINITIVE_COGNITO_ERRORS:
            if not _compensate(target_uuid, snapshot, stage_now):
                _alert(event, "compensation_failed")
                raise common.ApiError(500, "INTERNAL_ERROR") from exc
            raise common.ApiError(500, "COGNITO_ERROR") from exc
        # 结果不明：不知道永久密码是否已写入，保持 pending/栅栏（失败关闭）。
        _alert(event, "cognito_ambiguous_failure")
        raise common.ApiError(500, "COGNITO_ERROR") from exc

    try:
        cognito.admin_user_global_sign_out(UserPoolId=user_pool_id, Username=username)
    except Exception as exc:  # noqa: BLE001
        # 密码已改但全局登出失败：不完成、不补偿，保持 pending/栅栏。
        _alert(event, "signout_failed")
        raise common.ApiError(500, "COGNITO_ERROR") from exc

    final_now = common.now_ms()
    try:
        finalized = common.update_registry_fields(
            target_uuid,
            {
                "password_changed_at": stage_now,
                "must_change_password": True,
                "updated_at": final_now,
            },
            ("auth_pending", "auth_pending_at"),
            expected_updated_at=stage_now,
            forbid_deleting=True,
            expected_auth_pending=const.AUTH_PENDING_PASSWORD_RESET,
            expected_auth_pending_at=stage_now,
        )
    except Exception as exc:  # noqa: BLE001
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

    common.log_audit("admin.user.reset", caller["user_uuid"], {"user_uuid": target_uuid, "password_changed_at": stage_now}, "ok")
    common.attach_log(event, target_uuid=target_uuid, generated_password=generated, signout=True)
    return common.ok(
        {
            "user_uuid": target_uuid,
            "password_changed_at": stage_now,
            "new_password": new_password if generated else None,
        }
    )


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("POST /admin/users/{sub}/reset", event, context, logic)
