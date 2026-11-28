"""POST /assets/presign —— 上传预签名（cloudjian-assets-presign-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, const


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event)
    user_uuid = caller["user_uuid"]
    body = common.parse_json_body(event)
    raw_note_id = body.get("note_id")
    if not common.is_ulid(raw_note_id):
        raise common.ApiError(400, "ASSET_PARAM_INVALID")
    note_id = str(raw_note_id).upper()
    filename = body.get("filename")
    if not isinstance(filename, str) or not filename or len(filename) > const.MAX_FILENAME_LEN or "/" in filename or "\\" in filename:
        raise common.ApiError(400, "ASSET_PARAM_INVALID")
    filename = common.safe_filename(filename)
    content_type = body.get("content_type")
    if content_type not in const.ASSET_TYPES:
        raise common.ApiError(400, "ASSET_TYPE_UNSUPPORTED")
    size = body.get("size")
    if isinstance(size, bool) or not isinstance(size, int) or size < 1:
        raise common.ApiError(400, "ASSET_PARAM_INVALID")
    if size > const.MAX_ASSET_BYTES:
        raise common.ApiError(400, "ASSET_TOO_LARGE")

    owner_uuid = common.find_note_owner(user_uuid, note_id)
    if not owner_uuid:
        raise common.ApiError(404, "NOTE_NOT_FOUND")
    pointer = common.get_note_map(owner_uuid, note_id)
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
    note = common.get_note(owner_uuid, note_id)
    if note is None:
        raise common.ApiError(404, "NOTE_NOT_FOUND")
    _p, frontmatter, _body, _text, _etag = note
    visibility = "public" if frontmatter.get("visibility") == "public" else "private"

    asset_id = common.new_ulid()
    key = common.asset_object_key(owner_uuid, visibility, note_id, asset_id, filename)
    try:
        upload_url = common.presign_put(key, str(content_type), const.ASSET_PRESIGN_SEC)
    except Exception as exc:  # noqa: BLE001
        raise common.ApiError(500, "INTERNAL_ERROR") from exc

    common.attach_log(event, content_type=content_type, size=size, visibility=visibility)
    return common.ok(
        {
            "asset_id": asset_id,
            "key": key,
            "upload_url": upload_url,
            "method": "PUT",
            "headers": {"Content-Type": content_type},
            "expires_in": const.ASSET_PRESIGN_SEC,
            "expires_at": common.now_ms() + const.ASSET_PRESIGN_SEC * 1000,
            "asset_visibility": visibility,
            "visibility": visibility,
        }
    )


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("POST /assets/presign", event, context, logic)
