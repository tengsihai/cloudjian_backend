"""POST /profile/api-keys —— 创建 API Key（cloudjian-profile-api-keys-create-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, ddb_domains as ddbx


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event)
    user_uuid = caller["user_uuid"]

    body = common.parse_json_body(event, required=True, code="API_KEY_FIELD_INVALID")
    name = common.validate_api_key_name(body.get("name"))
    scopes = common.validate_api_key_scopes(body.get("scopes"))
    expires_in = common.validate_api_key_expires_in(body.get("expires_in"))

    now = common.now_ms()
    expires_at = common.api_key_expires_at(expires_in, now)
    for attempt in range(2):
        material = common.new_api_key_material()
        record = {
            "key_id": material["key_id"],
            "owner_uuid": user_uuid,
            "name": name,
            "prefix": material["prefix"],
            "secret_hash": material["secret_hash"],
            "scopes": scopes,
            "created_at": now,
            "expires_at": expires_at,
            "last_used_at": None,
            "updated_at": now,
        }
        result = ddbx.create_api_key(record)
        if result == "ok":
            view = common.api_key_view(record)
            view["key"] = material["key"]
            common.attach_log(event, key_id=material["key_id"], scopes=len(scopes), expires_at=expires_at)
            return common.ok(view, status=201)
        if result == "limit":
            raise common.ApiError(409, "API_KEY_LIMIT_EXCEEDED")
        # key_id 极罕见碰撞：换一个 key_id 重试一次，仍冲突按内部错误处理。
        if attempt == 1:
            raise common.ApiError(500, "INTERNAL_ERROR")
    raise common.ApiError(500, "INTERNAL_ERROR")


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("POST /profile/api-keys", event, context, logic)
