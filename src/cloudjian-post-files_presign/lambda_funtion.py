"""POST /files/presign —— 用户文件上传预签名（cloudjian-files-presign-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, const, ddb_domains as ddbx


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event)
    user_uuid = caller["user_uuid"]
    body = common.parse_json_body(event)

    filename = body.get("filename")
    if not isinstance(filename, str) or not filename.strip():
        raise common.ApiError(400, "FILE_PARAM_INVALID")
    filename = common.safe_filename(filename)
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

    if not common.file_quota_ok(ddbx.query_file_items(user_uuid), size):
        raise common.ApiError(400, "FILE_QUOTA_EXCEEDED")

    file_id = common.new_ulid()
    key = common.file_key(user_uuid, file_id, filename)
    try:
        presigned = common.presign_post(key, content_type, size, const.FILE_PRESIGN_SEC)
    except Exception as exc:  # noqa: BLE001
        raise common.ApiError(500, "INTERNAL_ERROR") from exc
    now = common.now_ms()
    common.attach_log(event, file_id_tail=file_id[-5:], size=size, content_type=content_type)
    return common.ok(
        {
            "file_id": file_id,
            "key": key,
            "upload_url": presigned["upload_url"],
            "method": "POST",
            "fields": presigned["fields"],
            "expires_in": const.FILE_PRESIGN_SEC,
            "expires_at": now + const.FILE_PRESIGN_SEC * 1000,
        }
    )


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("POST /files/presign", event, context, logic)
