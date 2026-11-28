"""GET /profile —— 读取个人设置（cloudjian-profile-get-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event)
    profile, etag = common.get_profile(caller["user_uuid"])
    if profile is None:
        raise common.ApiError(404, "PROFILE_NOT_FOUND")
    common.attach_log(event, version=profile.get("version"))
    return common.ok(
        {
            "ui_lang": profile.get("ui_lang"),
            "tz": profile.get("tz"),
            "theme": profile.get("theme"),
            "editor_mode": profile.get("editor_mode"),
            "list_sort": profile.get("list_sort"),
            "page_size": profile.get("page_size"),
            "version": profile.get("version"),
        },
        headers={"ETag": etag},
    )


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("GET /profile", event, context, logic)
