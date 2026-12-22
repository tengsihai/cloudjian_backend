"""POST /notes/{note_id}/public-link —— 创建、更新或撤销只读分享链接（cloudjian-notes-public-link-api）。

请求体二选一：
- {"expires_in": "24h" | "7d" | "30d" | "never"}：创建或更新链接有效期，已有链接复用 token；
- {"revoke": true}：立即撤销链接，旧 /p/{token} 随即 404。

链接只给匿名访问者预览单篇笔记，不提供编辑与下载；有效期由 publink 记录上的
expires_at 控制（null 表示永不过期），公开读取与搜索都按它复核。
"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, const

_DURATION_DAYS = {"24h": 1, "7d": 7, "30d": 30}


def _expires_at(expires_in: str) -> int | None:
    days = _DURATION_DAYS.get(expires_in)
    return None if days is None else common.now_ms() + days * const.MS_PER_DAY


def _write_owner_index(owner_uuid: str, token: str | None, note_id: str, active: bool) -> None:
    now = common.now_ms()
    owner_doc, _etag = common.get_json(common.publish_owner_key(owner_uuid), missing_ok=True)
    if not isinstance(owner_doc, dict):
        owner_doc = {"schema_version": const.SCHEMA_VERSION, "owner_uuid": owner_uuid, "updated_at": now, "tokens": []}
    tokens = [item for item in (owner_doc.get("tokens") or []) if item.get("token") != token]
    if token:
        tokens.append({"token": token, "note_id": note_id, "status": const.TARGET_ACTIVE if active else "revoked"})
    owner_doc["tokens"] = tokens
    owner_doc["updated_at"] = now
    common.put_json(common.publish_owner_key(owner_uuid), owner_doc)


def _write_publink(owner_uuid: str, note_id: str, token: str, expires_at: int | None) -> None:
    now = common.now_ms()
    existing, _etag = common.get_json(common.publish_key(token), missing_ok=True)
    created_at = int(existing.get("created_at") or now) if isinstance(existing, dict) else now
    record = {
        "schema_version": const.SCHEMA_VERSION,
        "link_version": 2,
        "token": token,
        "note_id": note_id,
        "owner_uuid": owner_uuid,
        "status": const.TARGET_ACTIVE,
        "created_at": created_at,
        "updated_at": now,
        "revoked_at": None,
        "expires_at": expires_at,
    }
    common.put_json(common.publish_key(token), record)
    _write_owner_index(owner_uuid, token, note_id, True)


def _update_index(owner_uuid: str, note_id: str, pointer: Mapping[str, Any], frontmatter: Mapping[str, Any], body: str) -> bool:
    existing = common.get_note_row(owner_uuid, note_id) or {}
    row = common.note_index_row(
        owner_uuid,
        pointer,
        frontmatter,
        int(existing.get("size_bytes") or len(body.encode("utf-8"))),
        has_public_token=bool(frontmatter.get("public_token")),
        links=existing.get("links"),
        files=existing.get("files"),
    )
    expected_version = int(existing.get("version") or frontmatter.get("version") or 1)
    return common.update_index_row(owner_uuid, row, expected_version=expected_version)


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event)
    user_uuid = caller["user_uuid"]
    raw_note_id = common.path_params(event).get("note_id") or ""
    if not common.is_ulid(raw_note_id):
        raise common.ApiError(400, "NOTE_PATH_INVALID")
    note_id = raw_note_id.upper()
    body = common.parse_json_body(event)
    revoke = bool(body.get("revoke"))
    expires_in = body.get("expires_in")
    if not revoke and expires_in not in ("24h", "7d", "30d", "never"):
        raise common.ApiError(400, "NOTE_PATH_INVALID")

    owner_uuid = common.find_note_owner(user_uuid, note_id)
    if not owner_uuid:
        raise common.ApiError(404, "NOTE_NOT_FOUND")
    if owner_uuid != user_uuid:
        raise common.ApiError(403, "NOTE_FORBIDDEN")
    pointer = common.get_note_map(owner_uuid, note_id)
    if not pointer or pointer.get("state") != const.TARGET_ACTIVE:
        raise common.ApiError(404, "NOTE_NOT_FOUND")
    note = common.get_note(owner_uuid, note_id)
    if note is None:
        raise common.ApiError(404, "NOTE_NOT_FOUND")
    _pointer, frontmatter, body_text, _text, etag = note
    key = str(pointer.get("key") or "")

    new_fm = dict(frontmatter)
    if revoke:
        token = frontmatter.get("public_token")
        if not token:
            # 已无有效链接：重复撤销无副作用，不写正文/索引/搜索。
            common.attach_log(event, note_id=note_id, action="revoke")
            return common.ok({"token": None, "expires_at": None})
        common.revoke_publink(owner_uuid, str(token))
        _write_owner_index(owner_uuid, str(token), note_id, False)
        new_fm["public_token"] = None
        new_fm["updated_at"] = common.now_ms()
        new_fm["updated_by"] = user_uuid
        document = common.render_document(new_fm, body_text)
        try:
            new_etag = common.put_bytes(
                key,
                document.encode("utf-8"),
                const.MARKDOWN_CONTENT_TYPE,
                if_match=etag,
                cache_control="private, no-store",
            )
        except common.S3Conflict as exc:
            latest = common.head(key)
            raise common.ApiError(412, "NOTE_CONFLICT", headers={"ETag": (latest or {}).get("etag")}) from exc
        if not _update_index(owner_uuid, note_id, pointer, new_fm, body_text):
            raise common.ApiError(412, "NOTE_CONFLICT", headers={"ETag": new_etag})
        common.write_public_search_delete(
            note_id,
            str(frontmatter.get("title") or ""),
            list(frontmatter.get("tags") or []),
            body_text,
        )
        common.attach_log(event, note_id=note_id, action="revoke", etag=new_etag)
        return common.ok({"token": None, "expires_at": None})

    # 只复用仍有效的链接；无 expires_at 的链接作废，重新分享生成新 token。
    current_token = frontmatter.get("public_token")
    token = None
    if current_token:
        current, _record_etag = common.get_json(common.publish_key(str(current_token)), missing_ok=True)
        if isinstance(current, dict) and current.get("status") == const.TARGET_ACTIVE and "expires_at" in current:
            current_expires = current.get("expires_at")
            if current_expires is None or int(current_expires) > common.now_ms():
                token = str(current_token)
    token = token or common.new_public_token()
    expires_at = _expires_at(str(expires_in))
    _write_publink(owner_uuid, note_id, token, expires_at)
    new_fm["public_token"] = token
    new_fm["updated_at"] = common.now_ms()
    new_fm["updated_by"] = user_uuid
    document = common.render_document(new_fm, body_text)
    try:
        new_etag = common.put_bytes(
            key,
            document.encode("utf-8"),
            const.MARKDOWN_CONTENT_TYPE,
            if_match=etag,
            cache_control="private, no-store",
        )
    except common.S3Conflict as exc:
        latest = common.head(key)
        raise common.ApiError(412, "NOTE_CONFLICT", headers={"ETag": (latest or {}).get("etag")}) from exc
    if not _update_index(owner_uuid, note_id, pointer, new_fm, body_text):
        raise common.ApiError(412, "NOTE_CONFLICT", headers={"ETag": new_etag})
    common.write_public_search_upsert(
        note_id,
        str(new_fm.get("title") or ""),
        list(new_fm.get("tags") or []),
        body_text,
    )
    common.attach_log(event, note_id=note_id, action="share", expires_at=expires_at, etag=new_etag)
    return common.ok({"token": token, "expires_at": expires_at})


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("POST /notes/{note_id}/public-link", event, context, logic)
