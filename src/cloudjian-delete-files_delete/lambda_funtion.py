"""DELETE /files/{file_id} —— 删除文件（cloudjian-files-delete-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, ddb_domains as ddbx


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event)
    user_uuid = caller["user_uuid"]
    raw_file_id = common.path_params(event).get("file_id") or ""
    if not common.is_ulid(raw_file_id):
        raise common.ApiError(400, "FILE_PARAM_INVALID")
    file_id = raw_file_id.upper()
    meta = ddbx.get_file_item(file_id)
    if not meta or meta.get("owner_uuid") != user_uuid:
        raise common.ApiError(404, "FILE_NOT_FOUND")

    common.delete(str(meta.get("storage_key") or ""))
    ddbx.delete_file_item(user_uuid, file_id)
    common.attach_log(event, file_id_tail=file_id[-5:])
    return common.Response(status=204)


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("DELETE /files/{file_id}", event, context, logic)
