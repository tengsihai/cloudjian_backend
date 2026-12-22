"""DELETE /assets/{asset_id} —— 删除图片（cloudjian-assets-delete-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, const


def _find_meta_owner(asset_id: str) -> str | None:
    for prefix in common.list_common_prefixes(const.USERS):
        owner = prefix[len(const.USERS) :].rstrip("/")
        if not owner or owner.startswith("_"):
            continue
        if common.head(common.asset_meta_key(owner, asset_id)) is not None:
            return owner
    return None


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event)
    user_uuid = caller["user_uuid"]
    raw_asset_id = common.path_params(event).get("asset_id") or ""
    if not common.is_ulid(raw_asset_id):
        raise common.ApiError(400, "ASSET_PARAM_INVALID")
    asset_id = raw_asset_id.upper()

    meta, _etag = common.asset_meta(user_uuid, asset_id)
    owner_uuid = user_uuid
    if meta is None:
        found = _find_meta_owner(asset_id)
        if found and found != user_uuid:
            raise common.ApiError(403, "ASSET_FORBIDDEN", "没有该图片的删除权限")
        raise common.ApiError(404, "ASSET_NOT_FOUND")
    if meta.get("owner_uuid") != user_uuid:
        raise common.ApiError(403, "ASSET_FORBIDDEN", "没有该图片的删除权限")
    conflict = common.rebuild_conflict(owner_uuid)
    if conflict:
        raise common.job_running_error(conflict)
    with common.rebuild_write_guard(owner_uuid):
        generation = common.active_index_generation(owner_uuid)

        refs_doc = common.read_refs(owner_uuid, generation)
        refs = refs_doc.get("refs") or {}
        ref_count = len([value for value in (refs.get(asset_id) or []) if value])
        if ref_count > 0:
            raise common.ApiError(409, "ASSET_IN_USE")

        storage_key = str(meta.get("storage_key") or "")
        refs_cleaned = True
        try:
            if storage_key:
                common.delete(storage_key)
            common.delete(common.asset_meta_key(owner_uuid, asset_id))
        except Exception as exc:  # noqa: BLE001
            raise common.ApiError(500, "INTERNAL_ERROR") from exc
        try:
            refs.pop(asset_id, None)
            refs_doc["refs"] = refs
            refs_doc["updated_at"] = common.now_ms()
            common.write_refs(owner_uuid, refs_doc, generation)
        except Exception:  # noqa: BLE001 - 可重建索引，失败只记待对账
            refs_cleaned = False

        common.attach_log(event, asset_id_tail=asset_id[-5:], size=int(meta.get("size") or 0), refs_cleaned=refs_cleaned)
        return common.Response(status=204)


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("DELETE /assets/{asset_id}", event, context, logic)
