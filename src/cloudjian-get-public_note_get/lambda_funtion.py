"""GET /public/notes/{public_token} —— 匿名读取公开笔记（cloudjian-public-note-get-api）。"""

from __future__ import annotations

import time
from typing import Any, Mapping

from cloudjian_common import common, const

_RATE_WINDOW_SEC = 60
_RATE_LIMIT = 120
_rate_bucket: list[float] = []


def _rate_limited() -> bool:
    now = time.time()
    cutoff = now - _RATE_WINDOW_SEC
    while _rate_bucket and _rate_bucket[0] < cutoff:
        _rate_bucket.pop(0)
    if len(_rate_bucket) >= _RATE_LIMIT:
        return True
    _rate_bucket.append(now)
    return False


def logic(event: Mapping[str, Any]) -> common.Response:
    if _rate_limited():
        return common.err(429, "PUBLIC_RATE_LIMITED")

    token = common.path_params(event).get("public_token") or ""
    if not common.is_public_token(token):
        raise common.ApiError(404, "PUBLIC_NOTE_NOT_FOUND")

    publink, _ = common.get_json(common.publish_key(token), missing_ok=True)
    # link_version=2 起链接带 expires_at；旧版链接没有该字段，上线后立即失效。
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

    content = common.replace_asset_placeholders(body, lambda asset_id: url_by_asset.get(asset_id))
    common.attach_log(event, token_len=len(token), images=len(images))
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
