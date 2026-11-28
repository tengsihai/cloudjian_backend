"""GET /admin/team-config —— 读取团队配置（cloudjian-admin-config-get-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common


def logic(event: Mapping[str, Any]) -> common.Response:
    common.auth_guard(event, require_admin=True)
    config, etag = common.get_team_config()
    if config is None:
        raise common.ApiError(404, "TEAM_CONFIG_NOT_FOUND")
    common.attach_log(event, version=config.get("version"))
    return common.ok(
        {
            "default_note_visibility": config.get("default_note_visibility"),
            "force_private": bool(config.get("force_private")),
            "version": config.get("version"),
        },
        headers={"ETag": etag},
    )


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("GET /admin/team-config", event, context, logic)
