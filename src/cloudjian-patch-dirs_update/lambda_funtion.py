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

        meta, etag = common.dir_meta(user_uuid, path)
        if meta is None:
            owner, _share = common.find_dir_share_owner(user_uuid, path, need_edit=True)
            if owner:
                raise common.ApiError(403, "DIR_FORBIDDEN")
            raise common.ApiError(404, "DIR_NOT_FOUND")

        # 客户端可选携带 If-Match；未携带时仍以本次读取到的 updated_at 做服务端条件写。
        client_if_match = common.header(event, "If-Match")
        if client_if_match is not None and client_if_match.strip():
            if not etag or client_if_match.strip().strip('"') != etag:
                raise common.ApiError(
                    412,
                    "DIR_CONFLICT",
                    headers={"ETag": f'"{etag or 0}"'},
                )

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
        previous_updated_at = int(meta.get("updated_at") or 0)
        new_updated_at = max(common.now_ms(), previous_updated_at + 1)
        meta["updated_at"] = new_updated_at
        meta["schema_version"] = const.SCHEMA_VERSION
        try:
            common.write_dir_meta(user_uuid, path, meta, if_match=etag)
        except common.S3Conflict as exc:
            latest, latest_etag = common.dir_meta(user_uuid, path)
            if latest is None:
                raise common.ApiError(404, "DIR_NOT_FOUND") from exc
            raise common.ApiError(
                412,
                "DIR_CONFLICT",
                headers={"ETag": f'"{latest_etag}"' if latest_etag is not None else None},
            ) from exc

        common.attach_log(
            event,
            path_depth=len(path.split("/")),
            desc_changed=desc_changed,
            icon_changed=icon_changed,
            dir_etag=new_updated_at,
        )
        return common.ok(
            {
                "path": path,
                "icon": meta.get("icon"),
                _DESC_KEY: meta.get(_DESC_KEY),
                "created_at": meta.get("created_at"),
            },
            headers={"ETag": f'"{new_updated_at}"'},
        )


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("PATCH /dirs", event, context, logic)
