"""DELETE /shares/{share_id} —— 撤销共享（cloudjian-shares-revoke-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, const


def _find_owner_of_share(share_id: str) -> str | None:
    for prefix in common.list_common_prefixes(const.USERS):
        owner = prefix[len(const.USERS) :].rstrip("/")
        if not owner or owner.startswith("_"):
            continue
        if common.head(common.share_key(owner, share_id)) is not None:
            return owner
    return None


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event)
    user_uuid = caller["user_uuid"]
    share_id = common.path_params(event).get("share_id") or ""
    if not common.is_ulid(share_id):
        raise common.ApiError(400, "SHARE_ID_INVALID")
    share_id = share_id.upper()

    record, _etag = common.get_json(common.share_key(user_uuid, share_id), missing_ok=True)
    if not isinstance(record, dict):
        owner = _find_owner_of_share(share_id)
        if owner and owner != user_uuid:
            raise common.ApiError(403, "SHARE_FORBIDDEN")
        raise common.ApiError(404, "SHARE_NOT_FOUND")
    if record.get("owner_uuid") != user_uuid:
        raise common.ApiError(403, "SHARE_FORBIDDEN")

    if record.get("status") == "revoked":
        return common.Response(status=204)

    now = common.now_ms()
    updated = dict(record)
    updated["status"] = "revoked"
    updated["revoked_at"] = now
    updated["revoked_by"] = user_uuid
    updated["updated_at"] = now
    common.put_json(common.share_key(user_uuid, share_id), updated)

    inbox_clean = True
    try:
        common.refresh_share_index(user_uuid)
    except Exception:  # noqa: BLE001 - 读路径会复核对象状态
        inbox_clean = False
    try:
        common.mark_inbox_revoked(share_id, now)
    except Exception:  # noqa: BLE001
        inbox_clean = False

    target = {
        "share_id": share_id,
        "target_type": record.get("target_type"),
        "target_note_id": record.get("target_note_id"),
        "target_dir": record.get("target_dir"),
    }
    common.log_audit("share.revoke.owner", user_uuid, {**target, "counterparty": record.get("grantee_uuid")}, "ok")
    common.log_audit("share.revoke.grantee", str(record.get("grantee_uuid") or ""), {**target, "counterparty": user_uuid}, "ok")

    common.attach_log(event, share_id=share_id, already_revoked=False, inbox_clean=inbox_clean)
    return common.Response(status=204)


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("DELETE /shares/{share_id}", event, context, logic)
