"""DELETE /notes/{note_id}/versions/{ts} —— 删除版本（cloudjian-versions-delete-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, const


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event)
    user_uuid = caller["user_uuid"]
    params = common.path_params(event)
    raw_note_id = params.get("note_id") or ""
    ts = params.get("ts") or ""
    if not common.is_ulid(raw_note_id) or not common.is_ts(ts):
        raise common.ApiError(400, "NOTE_PATH_INVALID")
    note_id = raw_note_id.upper()

    owner_uuid = common.find_note_owner(user_uuid, note_id)
    if not owner_uuid:
        raise common.ApiError(404, "NOTE_NOT_FOUND")
    if owner_uuid != user_uuid:
        raise common.ApiError(403, "VERSION_DELETE_FORBIDDEN")
    conflict = common.rebuild_conflict(owner_uuid)
    if conflict:
        raise common.job_running_error(conflict)
    with common.rebuild_write_guard(owner_uuid):
        pointer = common.get_note_map(owner_uuid, note_id, generation=common.active_index_generation(owner_uuid))
        if not pointer or pointer.get("state") != const.TARGET_ACTIVE:
            raise common.ApiError(404, "NOTE_NOT_FOUND")

        key = common.version_key(owner_uuid, note_id, ts)
        if common.head(key) is None:
            raise common.ApiError(404, "VERSION_NOT_FOUND")
        common.delete(key)
        common.attach_log(event, ts=int(ts))
        return common.Response(status=204)


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("DELETE /notes/{note_id}/versions/{ts}", event, context, logic)
