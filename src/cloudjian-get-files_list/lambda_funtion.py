"""GET /files —— 用户文件库列表（cloudjian-files-list-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, ddb_domains as ddbx


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event)
    user_uuid = caller["user_uuid"]
    items = [common.file_view(item) for item in ddbx.query_file_items(user_uuid)]
    items.sort(key=lambda item: (-item["created_at"], item["file_id"]))
    common.attach_log(event, items=len(items))
    return common.ok({"items": items})


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("GET /files", event, context, logic)
