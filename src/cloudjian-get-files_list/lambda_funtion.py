"""GET /files —— 用户文件库列表（cloudjian-files-list-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, ddb_domains as ddbx


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event)
    user_uuid = caller["user_uuid"]
    query = common.parse_query(event, code="FILE_PARAM_INVALID")
    page, page_size = common.parse_paging(query, code="FILE_PARAM_INVALID")
    raw_items, has_more = ddbx.query_file_items_page(user_uuid, page, page_size)
    items = [common.file_view(item) for item in raw_items]
    common.attach_log(event, items=len(items), page=page, page_size=page_size, has_more=has_more)
    return common.ok({"items": items, "page": page, "page_size": page_size, "has_more": has_more})


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("GET /files", event, context, logic)
