"""POST /assets/register —— 登记图片（cloudjian-assets-register-api）。"""

from __future__ import annotations

import posixpath
from typing import Any, Mapping

from cloudjian_common import common, const


def _public_body(asset_id: str, preview_url: str, expires_at: int) -> dict[str, Any]:
    # 公开图片的 url 直接给 CDN 地址，正文、公开页与导出都引用同一地址。
    return {
        "asset_id": asset_id,
        "url": preview_url,
        "preview_url": preview_url,
        "expires_at": expires_at,
    }


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event)
    user_uuid = caller["user_uuid"]
    body = common.parse_json_body(event)
    raw_note_id = body.get("note_id")
    raw_asset_id = body.get("asset_id")
    if not common.is_ulid(raw_note_id) or not common.is_ulid(raw_asset_id):
        raise common.ApiError(400, "ASSET_PARAM_INVALID")
    note_id = str(raw_note_id).upper()
    asset_id = str(raw_asset_id).upper()
    key = body.get("key")
    etag = body.get("etag")
    size = body.get("size")
    content_type = body.get("content_type")
    if not isinstance(key, str) or not isinstance(etag, str):
        raise common.ApiError(400, "ASSET_KEY_MISMATCH")
    if isinstance(size, bool) or not isinstance(size, int) or size < 0:
        raise common.ApiError(400, "ASSET_PARAM_INVALID")
    if size > const.MAX_ASSET_BYTES:
        raise common.ApiError(400, "ASSET_TOO_LARGE")
    if content_type not in const.ASSET_TYPES:
        raise common.ApiError(400, "ASSET_TYPE_UNSUPPORTED")

    owner_uuid = common.find_note_owner(user_uuid, note_id)
    if not owner_uuid:
        raise common.ApiError(404, "NOTE_NOT_FOUND")
    conflict = common.rebuild_conflict(owner_uuid)
    if conflict:
        raise common.job_running_error(conflict)
    with common.rebuild_write_guard(owner_uuid):
        generation = common.active_index_generation(owner_uuid)
        pointer = common.get_note_map(owner_uuid, note_id, generation=generation)
        if not pointer or pointer.get("state") != const.TARGET_ACTIVE:
            raise common.ApiError(404, "NOTE_NOT_FOUND")
        common.require_note_access(
            user_uuid,
            owner_uuid,
            note_id,
            str(pointer.get("category_path") or ""),
            need="edit",
            forbidden_code="ASSET_NOTE_FORBIDDEN",
        )

        filename = common.safe_filename(posixpath.basename(key))
        if not common.asset_key_matches(owner_uuid, note_id, asset_id, filename, key):
            raise common.ApiError(400, "ASSET_KEY_MISMATCH")

        head = common.head(key)
        if head is None:
            raise common.ApiError(400, "ASSET_NOT_UPLOADED")
        if int(head.get("content_length") or 0) > const.MAX_ASSET_BYTES:
            raise common.ApiError(400, "ASSET_TOO_LARGE")
        if int(head.get("content_length") or 0) != size:
            raise common.ApiError(400, "ASSET_KEY_MISMATCH")
        if str(head.get("etag") or "").strip('"') != etag.strip('"'):
            raise common.ApiError(400, "ASSET_KEY_MISMATCH")
        if str(head.get("content_type") or "").split(";")[0].strip() != str(content_type):
            raise common.ApiError(400, "ASSET_KEY_MISMATCH")

        now = common.now_ms()
        meta_key = common.asset_meta_key(owner_uuid, asset_id)
        existing, _etag = common.asset_meta(owner_uuid, asset_id)
        if existing is not None:
            same = (
                existing.get("note_id") == note_id
                and existing.get("storage_key") == key
                and str(existing.get("etag") or "").strip('"') == etag.strip('"')
                and int(existing.get("size") or 0) == size
                and existing.get("content_type") == content_type
            )
            if not same:
                raise common.ApiError(409, "ASSET_ALREADY_REGISTERED")
            preview = common.asset_url_for_meta(owner_uuid, existing)
            return common.ok(_public_body(asset_id, preview, now + const.ASSET_PRESIGN_SEC * 1000), status=200)

        meta = {
            "schema_version": const.SCHEMA_VERSION,
            "asset_id": asset_id,
            "owner_uuid": owner_uuid,
            "note_id": note_id,
            "registered_by": user_uuid,
            "filename": filename,
            "size": size,
            "content_type": content_type,
            "etag": etag.strip('"'),
            "storage_key": key,
            "state": "active",
            "created_at": now,
            "updated_at": now,
        }
        common.put_json(meta_key, meta, if_none_match=True)
        try:
            note_ids = common.add_note_asset_ref(
                owner_uuid,
                note_id,
                asset_id,
                max_note_assets=const.MAX_ASSET_PER_NOTE,
                generation=generation,
            )
        except common.ApiError:
            try:
                common.delete(meta_key)
            except Exception:  # noqa: BLE001 - 回滚失败不覆盖原始错误
                pass
            raise
        except Exception as exc:  # noqa: BLE001 - 回滚 meta
            try:
                common.delete(meta_key)
            except Exception:  # noqa: BLE001 - 回滚失败不覆盖原始错误
                pass
            raise common.ApiError(500, "INTERNAL_ERROR") from exc

        preview = common.asset_url_for_meta(owner_uuid, meta)
        common.attach_log(event, asset_id_tail=asset_id[-5:], size=size, content_type=content_type, ref_count=len(note_ids))
        return common.ok(_public_body(asset_id, preview, now + const.ASSET_PRESIGN_SEC * 1000), status=201)


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("POST /assets/register", event, context, logic)
