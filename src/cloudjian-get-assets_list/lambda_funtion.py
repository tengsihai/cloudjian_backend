"""GET /assets —— 图片列表（cloudjian-assets-list-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, const


def _scan_metas(owner_uuid: str) -> dict[str, dict[str, Any]]:
    result: dict[str, dict[str, Any]] = {}
    prefix = common.user_key(owner_uuid, const.ASSETS_BY_ASSET)
    for item in common.list_all(prefix):
        if not item["key"].endswith("/_meta.json"):
            continue
        value, _etag = common.get_json(item["key"], missing_ok=True)
        if isinstance(value, dict) and value.get("asset_id"):
            result[str(value["asset_id"])] = value
    return result


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event)
    user_uuid = caller["user_uuid"]
    query = common.parse_query(event, code="ASSET_PARAM_INVALID")
    raw_note_id = query.get("note_id")
    note_id: str | None = None
    owner_uuid = user_uuid
    if raw_note_id not in (None, ""):
        if not common.is_ulid(raw_note_id):
            raise common.ApiError(400, "ASSET_PARAM_INVALID")
        note_id = str(raw_note_id).upper()
        found = common.find_note_owner(user_uuid, note_id)
        if not found:
            raise common.ApiError(404, "ASSET_NOT_FOUND")
        owner_uuid = found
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
    page, page_size = common.parse_paging(query, code="ASSET_PARAM_INVALID")

    refs_doc = common.read_refs(owner_uuid)
    all_refs = refs_doc.get("refs") or {}
    metas: dict[str, dict[str, Any]] = {}
    if note_id:
        asset_ids = [asset_id for asset_id, notes in all_refs.items() if note_id in (notes or [])]
    else:
        asset_ids = list(all_refs.keys())
    if not asset_ids:
        metas = _scan_metas(owner_uuid)
        asset_ids = [
            asset_id
            for asset_id, meta in metas.items()
            if meta.get("state") == "active" and (note_id is None or meta.get("note_id") == note_id)
        ]
        if note_id and not asset_ids:
            raise common.ApiError(404, "ASSET_NOT_FOUND")

    rows = common.read_index_rows(owner_uuid, missing_ok=True)
    candidates: list[dict[str, Any]] = []
    for asset_id in asset_ids:
        meta = metas.get(asset_id)
        if meta is None:
            meta, _etag = common.asset_meta(owner_uuid, asset_id)
        if not meta or meta.get("state") != "active":
            continue
        note_refs = [str(value) for value in (all_refs.get(asset_id) or [])]
        public_refs = 0
        for ref_note_id in note_refs:
            row = rows.get(ref_note_id)
            if row and row.get("state") == const.TARGET_ACTIVE and row.get("visibility") == "public":
                public_refs += 1
        if meta.get("visibility") == "public":
            url = common.asset_public_url(owner_uuid, meta)
            if not url:
                url = common.asset_url_for_meta(owner_uuid, meta)
        else:
            url = common.asset_url_for_meta(owner_uuid, meta)
        candidates.append(
            {
                "asset_id": asset_id,
                "filename": meta.get("filename"),
                "size": int(meta.get("size") or 0),
                "created_at": int(meta.get("created_at") or 0),
                "visibility": meta.get("visibility"),
                "ref_count": len(note_refs),
                "public_ref_count": public_refs,
                "url": url,
                "_sort": int(meta.get("created_at") or 0),
            }
        )

    candidates.sort(key=lambda item: (-int(item["_sort"]), str(item["asset_id"])))
    total = len(candidates)
    start = (page - 1) * page_size
    items = candidates[start : start + page_size]
    for item in items:
        item.pop("_sort", None)
    common.attach_log(event, note_scoped=note_id is not None, items=len(items), total=total)
    return common.ok({"items": items, "page": page, "page_size": page_size, "has_more": total > page * page_size})


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("GET /assets", event, context, logic)
