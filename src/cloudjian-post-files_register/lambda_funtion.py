"""POST /files/register —— 登记已上传文件（cloudjian-files-register-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, const, ddb_domains as ddbx


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event)
    user_uuid = caller["user_uuid"]
    body = common.parse_json_body(event)

    raw_file_id = body.get("file_id")
    if not common.is_ulid(raw_file_id):
        raise common.ApiError(400, "FILE_PARAM_INVALID")
    file_id = str(raw_file_id).upper()
    filename = body.get("filename")
    if not isinstance(filename, str) or not filename.strip():
        raise common.ApiError(400, "FILE_PARAM_INVALID")
    filename = common.safe_filename(filename)
    key = body.get("key")
    if not isinstance(key, str) or key != common.file_key(user_uuid, file_id, filename):
        raise common.ApiError(400, "FILE_KEY_MISMATCH")
    content_type = body.get("content_type")
    if not isinstance(content_type, str) or not content_type.strip():
        content_type = "application/octet-stream"
    content_type = content_type.split(";")[0].strip()[:200]
    if "/" not in content_type or any(ch in content_type for ch in "\r\n"):
        content_type = "application/octet-stream"
    size = body.get("size")
    if isinstance(size, bool) or not isinstance(size, int) or size < 1:
        raise common.ApiError(400, "FILE_PARAM_INVALID")
    if size > const.MAX_FILE_BYTES:
        raise common.ApiError(413, "FILE_TOO_LARGE")

    existing = ddbx.get_file_item(file_id)
    if existing is not None:
        if existing.get("owner_uuid") != user_uuid:
            raise common.ApiError(409, "FILE_ALREADY_REGISTERED")
        if existing.get("storage_key") == key and int(existing.get("size") or 0) == size:
            return common.ok(common.file_view(existing))
        raise common.ApiError(409, "FILE_ALREADY_REGISTERED")

    head = common.head(key)
    if head is None:
        raise common.ApiError(400, "FILE_NOT_UPLOADED")
    if int(head.get("content_length") or 0) > const.MAX_FILE_BYTES:
        raise common.ApiError(413, "FILE_TOO_LARGE")
    if int(head.get("content_length") or 0) != size:
        raise common.ApiError(400, "FILE_KEY_MISMATCH")
    actual_type = str(head.get("content_type") or "").split(";")[0].strip()
    if actual_type and actual_type != content_type:
        raise common.ApiError(400, "FILE_KEY_MISMATCH")

    meta = {
        "file_id": file_id,
        "owner_uuid": user_uuid,
        "filename": filename,
        "size": size,
        "content_type": content_type,
        "storage_key": key,
        "created_at": common.now_ms(),
    }
    with common.rebuild_write_guard(user_uuid):
        existing = ddbx.get_file_item(file_id)
        if existing is not None:
            if existing.get("owner_uuid") != user_uuid:
                raise common.ApiError(409, "FILE_ALREADY_REGISTERED")
            if existing.get("storage_key") == key and int(existing.get("size") or 0) == size:
                return common.ok(common.file_view(existing))
            raise common.ApiError(409, "FILE_ALREADY_REGISTERED")
        if not common.file_quota_ok(ddbx.query_file_items(user_uuid), size):
            raise common.ApiError(400, "FILE_QUOTA_EXCEEDED")
        ddbx.put_file_item(user_uuid, meta)
    common.attach_log(event, file_id_tail=file_id[-5:], size=size, content_type=content_type)
    return common.ok(common.file_view(meta), status=201)


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("POST /files/register", event, context, logic)
