"""POST /assets/urls —— 批量换签（cloudjian-assets-batch-url-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, const


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event)
    user_uuid = caller["user_uuid"]
    body = common.parse_json_body(event)
    raw_note_id = body.get("note_id")
    if not common.is_ulid(raw_note_id):
        raise common.ApiError(400, "ASSET_NOTE_REQUIRED")
    note_id = str(raw_note_id).upper()
    asset_ids_raw = body.get("asset_ids")
    if not isinstance(asset_ids_raw, list) or not asset_ids_raw:
        raise common.ApiError(400, "ASSET_BATCH_TOO_LARGE")
    if len(asset_ids_raw) > const.MAX_ASSET_BATCH:
        raise common.ApiError(400, "ASSET_BATCH_TOO_LARGE")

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

    refs_doc = common.read_refs(owner_uuid)
    all_refs = refs_doc.get("refs") or {}
    now = common.now_ms()
    items: list[dict[str, Any]] = []
    failed: list[dict[str, str]] = []
    seen: set[str] = set()
    for raw_asset_id in asset_ids_raw:
        if not common.is_ulid(raw_asset_id):
            failed.append({"asset_id": str(raw_asset_id), "code": "ASSET_NOT_FOUND"})
            continue
        asset_id = str(raw_asset_id).upper()
        if asset_id in seen:
            continue
        seen.add(asset_id)
        if note_id not in (all_refs.get(asset_id) or []):
            failed.append({"asset_id": asset_id, "code": "ASSET_FORBIDDEN"})
            continue
        meta, _etag = common.asset_meta(owner_uuid, asset_id)
        if not meta or meta.get("state") != "active":
            failed.append({"asset_id": asset_id, "code": "ASSET_NOT_FOUND"})
            continue
        if meta.get("visibility") == "public":
            url = common.asset_public_url(owner_uuid, meta) or common.asset_url_for_meta(owner_uuid, meta)
            expires_at = now + 365 * const.MS_PER_DAY
        else:
            url = common.asset_url_for_meta(owner_uuid, meta)
            expires_at = now + const.ASSET_PRESIGN_SEC * 1000
        items.append({"asset_id": asset_id, "url": url, "expires_at": expires_at})

    if not items:
        if failed and all(item["code"] == "ASSET_NOT_FOUND" for item in failed):
            raise common.ApiError(404, "ASSET_NOT_FOUND")
        raise common.ApiError(403, "ASSET_FORBIDDEN")

    common.attach_log(event, requested=len(seen), signed=len(items), failed=len(failed))
    return common.ok({"items": items, "failed": failed})


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("POST /assets/urls", event, context, logic)
