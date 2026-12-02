"""PUT /admin/team-config —— 修改团队配置（cloudjian-admin-config-update-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, const


def _check_if_match(config: dict[str, Any] | None, etag: str | None, if_match: str | None) -> None:
    """对象已存在且带了 If-Match 才比对；首次创建（对象缺失）无从比对，跳过。"""
    if config is not None and if_match and etag and if_match.strip() != str(etag).strip():
        raise common.ApiError(409, "TEAM_CONFIG_CONFLICT")


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event, require_admin=True)
    body = common.parse_json_body(event)
    visibility = body.get("default_note_visibility")
    force_private = body.get("force_private")
    if visibility not in const.VISIBILITIES or not isinstance(force_private, bool):
        raise common.ApiError(400, "TEAM_CONFIG_FIELD_INVALID")
    if_match = common.header(event, "If-Match")

    config, etag = common.get_team_config()
    _check_if_match(config, etag, if_match)

    now = common.now_ms()
    # 缺失即首次创建（version=1）；条件写失败重读后重试一次，仍失败即 409
    for attempt in (1, 2):
        version_from = int(config.get("version") or 0) if config else None
        new_config = {
            "schema_version": const.SCHEMA_VERSION,
            "default_note_visibility": visibility,
            "force_private": force_private,
            "version": (version_from or 0) + 1,
            "updated_at": now,
            "updated_by": caller["user_uuid"],
        }
        try:
            if config is None:
                # 首次创建：IfNoneMatch 防并发双建（两个管理员同时首次 PUT，后到者 409）
                new_etag = common.write_team_config(
                    new_config, if_none_match=True, expected_version=None
                )
            else:
                new_etag = common.write_team_config(
                    new_config, if_match=etag, expected_version=version_from
                )
            break
        except common.S3Conflict as exc:
            if attempt == 2:
                raise common.ApiError(409, "TEAM_CONFIG_CONFLICT") from exc
            config, etag = common.get_team_config()
            _check_if_match(config, etag, if_match)

    common.log_audit(
        "admin.team_config.update",
        caller["user_uuid"],
        {
            "version_from": version_from,
            "version_to": new_config["version"],
            "visibility_from": config.get("default_note_visibility") if config else None,
            "visibility_to": visibility,
            "force_private_from": bool(config.get("force_private")) if config else None,
            "force_private_to": force_private,
        },
        "ok",
    )
    common.attach_log(event, version_from=version_from, version_to=new_config["version"], force_private=force_private, default_visibility=visibility)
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
