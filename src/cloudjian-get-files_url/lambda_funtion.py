"""GET /files/{file_id}/url —— 文件下载地址（cloudjian-files-url-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, const, ddb, ddb_domains as ddbx


def _row_file_refs(owner_uuid: str, row: Mapping[str, Any]) -> list[str]:
    files = row.get("files")
    if isinstance(files, list):
        return [str(file_id).upper() for file_id in files]
    # 旧索引行没有 files 字段时才回退读正文解析；新写入/重建行都带 files。
    note_id = str(row.get("note_id") or "")
    note = common.get_note(owner_uuid, note_id) if note_id else None
    return common.parse_file_refs(note[2]) if note else []


def _public_link_active(owner_uuid: str, note_id: str) -> bool:
    """笔记的公开分享链接仍有效（status=active、带 expires_at 且未过期）。

    优先按 publinks/_by_note 反查 token，避免为授权读整篇笔记正文；仅反查索引尚未回填时
    回退旧路径。
    """
    token = ""
    pointer = common.read_publish_by_note_index(note_id)
    if isinstance(pointer, dict):
        if str(pointer.get("owner_uuid") or "") not in ("", owner_uuid):
            return False
        token = str(pointer.get("token") or "")
    if not token:
        if common.publish_by_note_index_ready():
            return False
        note = common.get_note(owner_uuid, note_id)
        if note is None:
            return False
        token = str(note[1].get("public_token") or "")
        if not token:
            return False
    publink, _ = common.get_json(common.publish_key(token), missing_ok=True)
    if not isinstance(publink, dict):
        return False
    if publink.get("status") != const.TARGET_ACTIVE or "expires_at" not in publink:
        return False
    if str(publink.get("owner_uuid") or "") != owner_uuid or str(publink.get("note_id") or "") != note_id:
        return False
    expires_at = publink.get("expires_at")
    return expires_at is None or int(expires_at) > common.now_ms()


def _can_read_file(caller_uuid: str, owner_uuid: str, file_id: str) -> bool:
    """仅 owner，或 owner 的 active 笔记引用了该文件且对调用者有效共享 / 公开。"""
    if not owner_uuid:
        return False
    if caller_uuid == owner_uuid:
        return True
    if not common.account_readable(owner_uuid):
        return False
    has_share = any(
        record.get("owner_uuid") == owner_uuid and record.get("status") == const.TARGET_ACTIVE
        for record in common.find_incoming_shares(caller_uuid)
    )
    for row in ddb.query_all_notes(owner_uuid):
        if str(row.get("state") or "") != const.TARGET_ACTIVE:
            continue
        if file_id not in _row_file_refs(owner_uuid, row):
            continue
        note_id = str(row.get("note_id") or "")
        if not note_id:
            continue
        if has_share:
            detail = common.share_access_detail(
                caller_uuid,
                owner_uuid,
                note_id,
                str(row.get("category_path") or ""),
            )
            if detail.get("level") in ("read", "edit"):
                return True
        if bool(row.get("has_public_token")) and _public_link_active(owner_uuid, note_id):
            return True
    return False


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event)
    caller_uuid = caller["user_uuid"]
    raw_file_id = common.path_params(event).get("file_id") or ""
    if not common.is_ulid(raw_file_id):
        raise common.ApiError(400, "FILE_PARAM_INVALID")
    file_id = raw_file_id.upper()
    meta = ddbx.get_file_item(file_id)
    if not meta:
        raise common.ApiError(404, "FILE_NOT_FOUND")
    owner_uuid = str(meta.get("owner_uuid") or "")
    if not _can_read_file(caller_uuid, owner_uuid, file_id):
        # 无权访问与不存在同口径，避免泄露他人 file_id 对应的元数据。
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
