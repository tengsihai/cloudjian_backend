"""GET /assets/{asset_id}/url —— 单张换签（cloudjian-assets-url-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, const


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event)
    user_uuid = caller["user_uuid"]
    raw_asset_id = common.path_params(event).get("asset_id") or ""
    if not common.is_ulid(raw_asset_id):
        raise common.ApiError(400, "ASSET_PARAM_INVALID")
    asset_id = raw_asset_id.upper()
    query = common.parse_query(event, code="ASSET_PARAM_INVALID")
    raw_note_id = query.get("note_id")
    if not common.is_ulid(raw_note_id):
        raise common.ApiError(400, "ASSET_NOTE_REQUIRED")
    note_id = str(raw_note_id).upper()

    owner_uuid = common.find_note_owner(user_uuid, note_id)
    if not owner_uuid:
        raise common.ApiError(403, "ASSET_FORBIDDEN")
    pointer = common.get_note_map(owner_uuid, note_id)
    if not pointer or pointer.get("state") != const.TARGET_ACTIVE:
        raise common.ApiError(404, "ASSET_NOT_FOUND")
    common.require_note_access(
        user_uuid,
        owner_uuid,
        note_id,
        str(pointer.get("category_path") or ""),
        need="read",
        forbidden_code="ASSET_FORBIDDEN",
    )

    meta, _etag = common.asset_meta(owner_uuid, asset_id)
    if not meta or meta.get("state") != "active" or meta.get("owner_uuid") != owner_uuid:
        raise common.ApiError(404, "ASSET_NOT_FOUND")
    if note_id not in common.ref_note_ids(owner_uuid, asset_id):
        raise common.ApiError(403, "ASSET_FORBIDDEN")

    now = common.now_ms()
    if meta.get("visibility") == "public":
        url = common.asset_public_url(owner_uuid, meta)
        if not url:
            url = common.asset_url_for_meta(owner_uuid, meta)
        expires_at = now + 365 * const.MS_PER_DAY
    else:
        url = common.asset_url_for_meta(owner_uuid, meta)
        expires_at = now + const.ASSET_PRESIGN_SEC * 1000
    common.attach_log(event, asset_id_tail=asset_id[-5:], signed=meta.get("visibility") != "public")
    return common.ok({"url": url, "expires_at": expires_at})


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("GET /assets/{asset_id}/url", event, context, logic)
