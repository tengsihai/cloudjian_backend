"""PATCH /profile/api-keys/{key_id} —— 修改 / 续期 API Key（cloudjian-profile-api-keys-update-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, ddb_domains as ddbx


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event)
    user_uuid = caller["user_uuid"]

    key_id = common.path_params(event).get("key_id") or ""
    if not common.is_api_key_id(key_id):
        raise common.ApiError(400, "API_KEY_FIELD_INVALID")
    body = common.parse_json_body(event, required=True, code="API_KEY_FIELD_INVALID")

    updates: dict[str, Any] = {}
    if "name" in body:
        updates["name"] = common.validate_api_key_name(body.get("name"))
    if "expires_in" in body:
        expires_in = common.validate_api_key_expires_in(body.get("expires_in"))
        record = ddbx.get_api_key(key_id)
        if not record or str(record.get("owner_uuid") or "") != user_uuid:
            raise common.ApiError(404, "API_KEY_NOT_FOUND")
        updates["expires_at"] = common.api_key_expires_at(
            expires_in, common.now_ms(), record.get("expires_at")
        )
    if not updates:
        raise common.ApiError(400, "API_KEY_FIELD_INVALID")

    updates["updated_at"] = common.now_ms()
    updated = ddbx.update_api_key(user_uuid, key_id, updates)
    if updated is None:
        raise common.ApiError(404, "API_KEY_NOT_FOUND")

    common.attach_log(
        event,
        key_id=key_id,
        renamed="name" in updates,
        renewed="expires_at" in updates,
        expires_at=updated.get("expires_at"),
    )
    return common.ok(common.api_key_view(updated))


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("PATCH /profile/api-keys/{key_id}", event, context, logic)
