"""PUT /admin/team-config —— 修改团队配置（cloudjian-admin-config-update-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, const


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event, require_admin=True)
    body = common.parse_json_body(event)
    visibility = body.get("default_note_visibility")
    force_private = body.get("force_private")
    if visibility not in const.VISIBILITIES or not isinstance(force_private, bool):
        raise common.ApiError(400, "TEAM_CONFIG_FIELD_INVALID")
    if_match = common.header(event, "If-Match")

    config, etag = common.get_team_config()
    if config is None:
        raise common.ApiError(404, "TEAM_CONFIG_NOT_FOUND")
    if if_match and etag and if_match.strip() != str(etag).strip():
        raise common.ApiError(409, "TEAM_CONFIG_CONFLICT")

    now = common.now_ms()
    new_config = {
        "schema_version": const.SCHEMA_VERSION,
        "default_note_visibility": visibility,
        "force_private": force_private,
        "version": int(config.get("version") or 0) + 1,
        "updated_at": now,
        "updated_by": caller["user_uuid"],
    }
    try:
        new_etag = common.put_json(common.team_config_key(), new_config, if_match=etag)
    except common.S3Conflict as exc:
        raise common.ApiError(409, "TEAM_CONFIG_CONFLICT") from exc

    common.log_audit(
        "admin.team_config.update",
        caller["user_uuid"],
        {
            "version_from": config.get("version"),
            "version_to": new_config["version"],
            "visibility_from": config.get("default_note_visibility"),
            "visibility_to": visibility,
            "force_private_from": bool(config.get("force_private")),
            "force_private_to": force_private,
        },
        "ok",
    )
    common.attach_log(event, version_from=config.get("version"), version_to=new_config["version"], force_private=force_private, default_visibility=visibility)
    return common.ok(
        {
            "default_note_visibility": visibility,
            "force_private": force_private,
            "version": new_config["version"],
        },
        headers={"ETag": new_etag},
    )


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("PUT /admin/team-config", event, context, logic)
