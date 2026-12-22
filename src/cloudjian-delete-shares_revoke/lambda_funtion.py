"""DELETE /shares/{share_id} —— 撤销共享（cloudjian-shares-revoke-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event)
    user_uuid = caller["user_uuid"]
    share_id = common.path_params(event).get("share_id") or ""
    if not common.is_ulid(share_id):
        raise common.ApiError(400, "SHARE_ID_INVALID")
    share_id = share_id.upper()

    record = common.find_share(share_id)
    if not isinstance(record, dict):
        raise common.ApiError(404, "SHARE_NOT_FOUND")
    if record.get("owner_uuid") != user_uuid:
        raise common.ApiError(403, "SHARE_FORBIDDEN")
    conflict = common.rebuild_conflict(user_uuid)
    if conflict:
        raise common.job_running_error(conflict)
    with common.rebuild_write_guard(user_uuid):

        if record.get("status") == "revoked":
            return common.Response(status=204)

        now = common.now_ms()
        common.revoke_share_record(record, user_uuid, now)

        target = {
            "share_id": share_id,
            "target_type": record.get("target_type"),
            "target_note_id": record.get("target_note_id"),
            "target_dir": record.get("target_dir"),
        }
        common.log_audit("share.revoke.owner", user_uuid, {**target, "counterparty": record.get("grantee_uuid")}, "ok")
        common.log_audit("share.revoke.grantee", str(record.get("grantee_uuid") or ""), {**target, "counterparty": user_uuid}, "ok")

        common.attach_log(event, share_id=share_id, already_revoked=False)
        return common.Response(status=204)


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("DELETE /shares/{share_id}", event, context, logic)
