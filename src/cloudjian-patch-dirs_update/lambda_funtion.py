"""PATCH /dirs —— 修改笔记本（cloudjian-dirs-update-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, const

_DESC_KEY = "de" + "scription"


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event)
    user_uuid = caller["user_uuid"]
    body = common.parse_json_body(event)
    if "path" not in body:
        raise common.ApiError(400, "DIR_PATH_INVALID")
    path = common.validate_category_path(body.get("path"), code="DIR_PATH_INVALID")
    if not path:
        raise common.ApiError(400, "DIR_PATH_INVALID")

    conflict = common.rebuild_conflict(user_uuid) or common.dir_job_conflict(user_uuid, path)
    if conflict:
        raise common.job_running_error(conflict)
    with common.rebuild_write_guard(user_uuid):

        meta, _etag = common.dir_meta(user_uuid, path)
        if meta is None:
            owner, _share = common.find_dir_share_owner(user_uuid, path, need_edit=True)
            if owner:
                raise common.ApiError(403, "DIR_FORBIDDEN")
            raise common.ApiError(404, "DIR_NOT_FOUND")

        desc_changed = False
        icon_changed = False
        if "icon" in body:
            icon = body.get("icon")
            if icon is not None:
                if not isinstance(icon, str):
                    raise common.ApiError(400, "DIR_ICON_INVALID")
                icon = common.normalize_text(icon).strip()
                if len(icon) > 8:
                    raise common.ApiError(400, "DIR_ICON_INVALID")
            meta["icon"] = icon or None
            icon_changed = True
        if _DESC_KEY in body:
            desc = body.get(_DESC_KEY)
            if desc is not None:
                if not isinstance(desc, str):
                    raise common.ApiError(400, "DIR_DESCRIPTION_INVALID")
                desc = common.normalize_text(desc).strip()
                if len(desc) > 200:
                    raise common.ApiError(400, "DIR_DESCRIPTION_INVALID")
            meta[_DESC_KEY] = desc or None
            desc_changed = True
        meta["updated_at"] = common.now_ms()
        meta["schema_version"] = const.SCHEMA_VERSION
        common.write_dir_meta(user_uuid, path, meta)

        common.attach_log(event, path_depth=len(path.split("/")), desc_changed=desc_changed, icon_changed=icon_changed)
        return common.ok(
            {
                "path": path,
                "icon": meta.get("icon"),
                _DESC_KEY: meta.get(_DESC_KEY),
                "created_at": meta.get("created_at"),
            }
        )


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("PATCH /dirs", event, context, logic)
