"""GET /profile —— 读取个人设置（cloudjian-profile-get-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event)
    profile, etag = common.get_profile(caller["user_uuid"])
    if profile is None:
        defaults = common.profile_defaults()
        defaults["version"] = 0
        common.attach_log(event, version=0, defaulted=True)
        return common.ok(
            {
                "ui_lang": defaults["ui_lang"],
                "nickname": defaults.get("nickname"),
                "tz": defaults["tz"],
                "theme": defaults["theme"],
                "editor_mode": defaults["editor_mode"],
                "list_sort": defaults["list_sort"],
                "page_size": defaults["page_size"],
                "avatar": defaults.get("avatar"),
                "version": 0,
            }
        )
    common.attach_log(event, version=profile.get("version"))
    return common.ok(
        {
            "ui_lang": profile.get("ui_lang"),
            "nickname": profile.get("nickname"),
            "tz": profile.get("tz"),
            "theme": profile.get("theme"),
            "editor_mode": profile.get("editor_mode"),
            "list_sort": profile.get("list_sort"),
            "page_size": profile.get("page_size"),
            "avatar": profile.get("avatar"),
            "version": profile.get("version"),
        },
        headers={"ETag": etag},
    )


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("GET /profile", event, context, logic)
