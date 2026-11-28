"""GET /notes/{note_id}/versions —— 版本列表（cloudjian-versions-list-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, const


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event)
    caller_uuid = caller["user_uuid"]
    raw_note_id = common.path_params(event).get("note_id") or ""
    if not common.is_ulid(raw_note_id):
        raise common.ApiError(400, "NOTE_PATH_INVALID")
    note_id = raw_note_id.upper()
    page, page_size = common.parse_paging(common.parse_query(event))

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

    versions = common.list_versions(owner_uuid, note_id)
    total = len(versions)
    start = (page - 1) * page_size
    items = [{"ts": int(row["ts"]), "size": row["size"], "created_at": row["created_at"]} for row in versions[start : start + page_size]]
    common.attach_log(event, items=len(items), total_versions=total, page=page, page_size=page_size)
    return common.ok({"items": items, "page": page, "page_size": page_size, "has_more": total > page * page_size})


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("GET /notes/{note_id}/versions", event, context, logic)
