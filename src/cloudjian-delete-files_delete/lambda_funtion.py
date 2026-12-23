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
    storage_key = ""
    with common.rebuild_write_guard(user_uuid):
        meta = ddbx.get_file_item(file_id)
        if not meta or meta.get("owner_uuid") != user_uuid:
            raise common.ApiError(404, "FILE_NOT_FOUND")
        storage_key = str(meta.get("storage_key") or "")
        # 先删 DDB 元数据再删 S3 对象：S3 失败只会留下可由对账清理的孤儿对象，
        # 不会留下指向已删对象的悬空元数据。
        ddbx.delete_file_item(user_uuid, file_id)
    if storage_key:
        try:
            common.delete(storage_key)
        except Exception as exc:  # noqa: BLE001 - 元数据已删，对象清理由对账兜底
            common.record_soft_log(file_object_delete_failed=type(exc).__name__)
    common.attach_log(event, file_id_tail=file_id[-5:])
    return common.Response(status=204)


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("DELETE /files/{file_id}", event, context, logic)
