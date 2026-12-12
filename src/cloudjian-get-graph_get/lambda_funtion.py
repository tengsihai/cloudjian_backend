"""GET /graph —— 当前用户的双链图谱数据（cloudjian-graph-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, const, ddb


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event)
    user_uuid = caller["user_uuid"]
    notes: list[dict[str, Any]] = []
    for row in ddb.query_all_notes(user_uuid):
        if str(row.get("state") or "") != const.TARGET_ACTIVE:
            continue
        note_id = str(row.get("note_id") or "")
        if not note_id:
            continue
        links = row.get("links")
        if links is None:
            note = common.get_note(user_uuid, note_id)
            links = common.parse_wiki_links(note[2]) if note else []
        notes.append(
            {
                "note_id": note_id,
                "title": str(row.get("title") or ""),
                "slug": str(row.get("slug") or ""),
                "category_path": str(row.get("category_path") or ""),
                "updated_at": int(row.get("updated_at") or 0),
                "links": [str(target) for target in (links or [])],
            }
        )
    notes.sort(key=lambda item: item["note_id"])
    common.attach_log(event, notes=len(notes))
    return common.ok({"notes": notes})


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("GET /graph", event, context, logic)
