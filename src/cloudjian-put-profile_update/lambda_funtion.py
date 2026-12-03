"""PUT /profile —— 修改个人设置（cloudjian-profile-update-api）。"""

from __future__ import annotations

import re
from typing import Any, Mapping
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from cloudjian_common import common, const

_UI_LANG_ALIASES = {"zh-CN": "zh-CN", "en": "en", "en-US": "en", "ja": "ja", "ja-JP": "ja"}


def _validate_field(name: str, value: Any) -> Any:
    if name == "ui_lang":
        if value not in _UI_LANG_ALIASES:
            raise common.ApiError(400, "PROFILE_FIELD_INVALID")
        return _UI_LANG_ALIASES[value]
    if name == "nickname":
        if value is None:
            return None
        if not isinstance(value, str):
            raise common.ApiError(400, "PROFILE_FIELD_INVALID")
        nickname = value.strip()
        if not nickname:
            return None
        if len(nickname) > const.MAX_NICKNAME_LEN or common.has_control(nickname):
            raise common.ApiError(400, "PROFILE_FIELD_INVALID")
        return nickname
    if name == "tz":
        if not isinstance(value, str) or not value:
            raise common.ApiError(400, "PROFILE_FIELD_INVALID")
        try:
            ZoneInfo(value)
        except (ZoneInfoNotFoundError, ValueError) as exc:
            raise common.ApiError(400, "PROFILE_FIELD_INVALID") from exc
        return value
    if name == "theme":
        if value not in const.THEMES:
            raise common.ApiError(400, "PROFILE_FIELD_INVALID")
        return value
    if name == "editor_mode":
        if value not in const.EDITOR_MODES:
            raise common.ApiError(400, "PROFILE_FIELD_INVALID")
        return value
    if name == "list_sort":
        if value not in const.LIST_SORTS:
            raise common.ApiError(400, "PROFILE_FIELD_INVALID")
        return value
    if name == "page_size":
        if isinstance(value, bool) or value not in const.PAGE_SIZES:
            raise common.ApiError(400, "PROFILE_FIELD_INVALID")
        return int(value)
    if name == "avatar":
        if value is None:
            return None
        if not isinstance(value, str) or len(value) > 32 * 1024:
            raise common.ApiError(400, "PROFILE_FIELD_INVALID")
        if not re.match(r"^data:image/(png|jpeg|webp);base64,[A-Za-z0-9+/=]+$", value):
            raise common.ApiError(400, "PROFILE_FIELD_INVALID")
        return value
    raise common.ApiError(400, "PROFILE_FIELD_INVALID")


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event)
    user_uuid = caller["user_uuid"]
    body = common.parse_json_body(event)
    allowed = ("ui_lang", "nickname", "tz", "theme", "editor_mode", "list_sort", "page_size", "avatar")
    updates: dict[str, Any] = {}
    for name in allowed:
        if name in body:
            updates[name] = _validate_field(name, body.get(name))
    if not updates:
        raise common.ApiError(400, "PROFILE_FIELD_INVALID")

    profile, etag = common.get_profile(user_uuid)
    if profile is None:
        profile = dict(common.profile_defaults())
        profile["version"] = 0
        etag = None
    if_match = common.header(event, "If-Match")
    if if_match and etag and if_match.strip() != str(etag).strip():
        raise common.ApiError(412, "PROFILE_CONFLICT")

    updated = dict(profile)
    updated.update(updates)
    updated["schema_version"] = const.SCHEMA_VERSION
    updated["version"] = int(profile.get("version") or 0) + 1
    updated["updated_at"] = common.now_ms()
    try:
        new_etag = common.write_profile(
            user_uuid,
            updated,
            if_match=etag,
            if_none_match=etag is None,
            expected_version=int(profile.get("version") or 0) if etag is not None else None,
        )
    except common.S3Conflict as exc:
        raise common.ApiError(412, "PROFILE_CONFLICT") from exc

    common.attach_log(
        event,
        version_from=int(profile.get("version") or 0),
        version_to=int(updated["version"]),
        fields=sorted(updates.keys()),
    )
    return common.ok(
        {
            "ui_lang": updated.get("ui_lang"),
            "nickname": updated.get("nickname"),
            "tz": updated.get("tz"),
            "theme": updated.get("theme"),
            "editor_mode": updated.get("editor_mode"),
            "list_sort": updated.get("list_sort"),
            "page_size": updated.get("page_size"),
            "avatar": updated.get("avatar"),
            "version": updated.get("version"),
        },
        headers={"ETag": new_etag},
    )


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("PUT /profile", event, context, logic)
