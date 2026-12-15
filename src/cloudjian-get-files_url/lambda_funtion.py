"""GET /files/{file_id}/url —— 文件下载地址（cloudjian-files-url-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, const, ddb_domains as ddbx


def logic(event: Mapping[str, Any]) -> common.Response:
    common.auth_guard(event)
    raw_file_id = common.path_params(event).get("file_id") or ""
    if not common.is_ulid(raw_file_id):
        raise common.ApiError(400, "FILE_PARAM_INVALID")
    file_id = raw_file_id.upper()
    meta = ddbx.get_file_item(file_id)
    if not meta:
        raise common.ApiError(404, "FILE_NOT_FOUND")

    query = common.parse_query(event, code="FILE_PARAM_INVALID")
    want_inline = str(query.get("inline") or "").lower() in {"1", "true"}
    content_type = str(meta.get("content_type") or "").lower()
    is_media = content_type.startswith("video/") or content_type.startswith("audio/")
    inline = want_inline and is_media
    expires_sec = const.FILE_MEDIA_PRESIGN_SEC if inline else const.FILE_PRESIGN_SEC
    url = common.presign_get(
        str(meta.get("storage_key") or ""),
        expires_sec,
        str(meta.get("filename") or "file"),
        inline=inline,
    )
    common.attach_log(event, file_id_tail=file_id[-5:], inline=inline)
    return common.ok(
        {
            **common.file_view(meta),
            "url": url,
            "expires_at": common.now_ms() + expires_sec * 1000,
        }
    )


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("GET /files/{file_id}/url", event, context, logic)
