"""GET /notes/{note_id}/versions/{ts} —— 读取版本内容（cloudjian-versions-get-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, const


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event)
    caller_uuid = caller["user_uuid"]
    params = common.path_params(event)
    raw_note_id = params.get("note_id") or ""
    ts = params.get("ts") or ""
    if not common.is_ulid(raw_note_id) or not common.is_ts(ts):
        raise common.ApiError(400, "NOTE_PATH_INVALID")
    note_id = raw_note_id.upper()

    owner_uuid = common.find_note_owner(caller_uuid, note_id)
    if not owner_uuid:
        raise common.ApiError(404, "NOTE_NOT_FOUND")
    pointer = common.get_note_map(owner_uuid, note_id)
    if not pointer or pointer.get("state") != const.TARGET_ACTIVE:
        raise common.ApiError(404, "NOTE_NOT_FOUND")
    common.require_note_access(
        caller_uuid,
        owner_uuid,
        note_id,
        str(pointer.get("category_path") or ""),
        need="read",
        forbidden_code="SHARE_FORBIDDEN",
    )

    obj = common.get_object(common.version_key(owner_uuid, note_id, ts), missing_ok=True)
    if obj is None:
        raise common.ApiError(404, "VERSION_NOT_FOUND")
    _frontmatter, body = common.document_from_bytes(obj["body"])
    common.attach_log(event, ts=int(ts), content_len=len(body))
    return common.ok({"ts": int(ts), "content": body})


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("GET /notes/{note_id}/versions/{ts}", event, context, logic)
