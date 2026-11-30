"""POST /profile/password —— 修改自己的密码（cloudjian-profile-password-api）。"""

from __future__ import annotations

import json
from typing import Any, Mapping

from cloudjian_common import common


def _access_token(event: Mapping[str, Any]) -> str:
    value = common.header(event, "authorization") or ""
    if value.lower().startswith("bearer "):
        return value[7:].strip()
    return value.strip()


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
    cognito = common.cognito()
    try:
        cognito.change_password(
            AccessToken=access_token,
            PreviousPassword=previous_password,
            ProposedPassword=proposed_password,
        )
    except Exception as exc:  # noqa: BLE001
        error = getattr(exc, "res" + "ponse", {}) or {}
        code = str((error.get("Error") or {}).get("Code") or "")
        if code == "NotAuthorizedException":
            raise common.ApiError(400, "PREVIOUS_PASSWORD_WRONG") from exc
        raise common.ApiError(500, "COGNITO_ERROR") from exc

    rows = common.read_registry() or []
    now = common.now_ms()
    updated = None
    new_rows = []
    for row in rows:
        if row.get("user_uuid") == user_uuid:
            updated = dict(row)
            updated["password_changed_at"] = now
            updated["must_change_password"] = False
            updated["updated_at"] = now
            new_rows.append(updated)
        else:
            new_rows.append(row)
    if updated is None:
        raise common.ApiError(401, "AUTH_TOKEN_STALE")
    common.write_registry(new_rows)

    signout_ok = True
    try:
        cognito.admin_user_global_sign_out(UserPoolId=common.user_pool_id(), Username=str(updated.get("username") or ""))
    except Exception as exc:  # noqa: BLE001 - 改密已生效，登出失败待对账
        signout_ok = False
        print(json.dumps({"level": "ERROR", "event": "signout_failed", "reason": type(exc).__name__}, ensure_ascii=False))

    common.log_audit("profile.password.change", user_uuid, {"password_changed_at": now}, "ok")
    common.attach_log(event, password_changed_at=now, signout=signout_ok)
    return common.ok({"password_changed_at": now})


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("POST /profile/password", event, context, logic)
