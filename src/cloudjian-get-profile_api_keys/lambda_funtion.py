"""GET /profile/api-keys —— 列出自己的 API Key（cloudjian-profile-api-keys-list-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, ddb_domains as ddbx


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event)
    user_uuid = caller["user_uuid"]

    records = ddbx.list_api_keys(user_uuid)
    items = [common.api_key_view(record) for record in records]
    common.attach_log(event, items=len(items))
    return common.ok({"items": items})


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("GET /profile/api-keys", event, context, logic)
