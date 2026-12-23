"""GET /public/notes/{public_token} —— 匿名读取公开笔记（cloudjian-public-note-get-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, const, ddb_domains as ddbx


def _consume_limit(event: Mapping[str, Any], bucket: str, limit: int, now: int, label: str) -> tuple[bool, int]:
    """共享 DynamoDB 原子计数限流；存储不可用时失败关闭（500），不放行匿名流量。"""

    try:
        allowed, count = common.consume_rate_limit(
            bucket,
            limit,
            const.PUBLIC_RATE_WINDOW_SEC,
            now=now,
        )
    except Exception as exc:  # noqa: BLE001 - 限流存储异常按失败关闭
        common.attach_log(event, rate_limit_failed=type(exc).__name__)
        raise common.ApiError(500, "INTERNAL_ERROR", log_code=const.LOG_CODE_RATE_LIMIT_FAILED) from exc
    common.attach_log(event, **{f"rate_{label}_count": count})
    return allowed, count


def _rate_limited_response(event: Mapping[str, Any], now: int, label: str, count: int) -> common.Response:
    common.attach_log(event, rate_limited=label)
    return common.err(
        429,
        "PUBLIC_RATE_LIMITED",
        headers={"Retry-After": str(common.rate_limit_retry_after(const.PUBLIC_RATE_WINDOW_SEC, now))},
    )


def logic(event: Mapping[str, Any]) -> common.Response:
    now = common.now_ms()
    ip = common.client_ip(event) or "unknown"
    allowed, ip_count = _consume_limit(
        event,
        f"public_ip:{common.scope_hash(ip)}",
        const.PUBLIC_RATE_IP_LIMIT,
        now,
        "ip",
    )
    if not allowed:
        return _rate_limited_response(event, now, "ip", ip_count)

    token = common.path_params(event).get("public_token") or ""
    if not common.is_public_token(token):
        raise common.ApiError(404, "PUBLIC_NOTE_NOT_FOUND")

    publink, _ = common.get_json(common.publish_key(token), missing_ok=True)
    # link_version=2 起链接带 expires_at；没有该字段的链接视为失效。
    if (
        not isinstance(publink, dict)
        or publink.get("status") != const.TARGET_ACTIVE
        or "expires_at" not in publink
    ):
        raise common.ApiError(404, "PUBLIC_NOTE_NOT_FOUND")
    expires_at = publink.get("expires_at")
    if expires_at is not None and int(expires_at) <= common.now_ms():
        raise common.ApiError(404, "PUBLIC_NOTE_NOT_FOUND")
    owner_uuid = str(publink.get("owner_uuid") or "")
    note_id = str(publink.get("note_id") or "")
    if not owner_uuid or not note_id:
        raise common.ApiError(404, "PUBLIC_NOTE_NOT_FOUND")

    allowed, token_count = _consume_limit(
        event,
        f"public_token:{common.scope_hash(token)}",
        const.PUBLIC_RATE_TOKEN_LIMIT,
        now,
        "token",
    )
    if not allowed:
        return _rate_limited_response(event, now, "token", token_count)

    if not common.account_readable(owner_uuid):
        raise common.ApiError(404, "PUBLIC_NOTE_NOT_FOUND")

    pointer = common.get_note_map(owner_uuid, note_id)
    if not pointer or pointer.get("state") != const.TARGET_ACTIVE:
        raise common.ApiError(404, "PUBLIC_NOTE_NOT_FOUND")
    note = common.get_note(owner_uuid, note_id)
    if note is None:
        raise common.ApiError(404, "PUBLIC_NOTE_NOT_FOUND")
    _pointer, frontmatter, body, _text, _etag = note
    if frontmatter.get("public_token") != token:
        raise common.ApiError(404, "PUBLIC_NOTE_NOT_FOUND")

    images: list[dict[str, str]] = []
    url_by_asset: dict[str, str] = {}
    for asset_id in dict.fromkeys(common.asset_placeholders(body)):
        meta, _etag = common.asset_meta(owner_uuid, asset_id)
        if not meta:
            continue
        url = common.asset_public_url(owner_uuid, meta)
        if not url:
            continue
        url_by_asset[asset_id] = url
        images.append({"asset_id": asset_id, "url": url})

    media_urls: dict[str, str] = {}
    for file_id in common.media_file_ids(body):
        meta = ddbx.get_file_item(file_id)
        if not meta or str(meta.get("owner_uuid") or "") != owner_uuid:
            continue
        content_type = str(meta.get("content_type") or "").lower()
        if not (content_type.startswith("video/") or content_type.startswith("audio/")):
            continue
        storage_key = str(meta.get("storage_key") or "")
        if not storage_key:
            continue
        media_urls[file_id] = common.presign_get(
            storage_key,
            const.FILE_MEDIA_PRESIGN_SEC,
            str(meta.get("filename") or "media"),
            inline=True,
        )

    content = common.replace_asset_placeholders(body, lambda asset_id: url_by_asset.get(asset_id))
    content = common.replace_media_file_srcs(content, media_urls)
    common.attach_log(
        event,
        token_len=len(token),
        images=len(images),
        media=len(media_urls),
    )
    return common.ok(
        {
            "title": frontmatter.get("title"),
            "content": content,
            "updated_at": frontmatter.get("updated_at"),
            "expires_at": expires_at,
            "images": images,
        },
        headers={"Cache-Control": const.PUBLIC_SHORT_CACHE["Cache-Control"]},
    )


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("GET /public/notes/{public_token}", event, context, logic)
