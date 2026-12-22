"""POST /dirs —— 新建笔记本（cloudjian-dirs-create-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, const

_DESC_KEY = "de" + "scription"


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event)
    user_uuid = caller["user_uuid"]
    body = common.parse_json_body(event)
    if "path" not in body or "name" not in body:
        raise common.ApiError(400, "DIR_PATH_INVALID")
    parent = common.validate_category_path(body.get("path"), code="DIR_PATH_INVALID")
    # 笔记本是单层结构：不允许在笔记本下再建笔记本。
    if parent:
        raise common.ApiError(400, "DIR_NESTING_NOT_ALLOWED")
    name = common.validate_dir_name(body.get("name"))
    full_path = name

    conflict = common.rebuild_conflict(user_uuid)
    if conflict:
        raise common.job_running_error(conflict)
    with common.rebuild_write_guard(user_uuid):
        if common.head(common.note_key(user_uuid, "", name)) is not None or common.dir_exists(user_uuid, full_path):
            raise common.ApiError(409, "DIR_EXISTS")

        icon = body.get("icon")
        if icon is not None:
            if not isinstance(icon, str):
                raise common.ApiError(400, "DIR_ICON_INVALID")
            icon = common.normalize_text(icon).strip()
            if len(icon) > 8:
                raise common.ApiError(400, "DIR_ICON_INVALID")

        now = common.now_ms()
        meta = {
            "schema_version": const.SCHEMA_VERSION,
            "path": full_path,
            "name": name,
            "icon": icon or None,
            _DESC_KEY: None,
            "created_at": now,
            "updated_at": now,
            "created_by": user_uuid,
        }
        try:
            common.write_dir_meta(user_uuid, full_path, meta, if_none_match=True)
        except common.S3Conflict as exc:
            raise common.ApiError(409, "DIR_EXISTS") from exc

        common.attach_log(event, path_depth=len(full_path.split("/")), name_len=len(name))
        return common.ok({"path": full_path}, status=201)


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("POST /dirs", event, context, logic)
