"""DELETE /profile/api-keys/{key_id} —— 撤销 API Key（cloudjian-profile-api-keys-delete-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, ddb_domains as ddbx


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event)
    user_uuid = caller["user_uuid"]

    key_id = common.path_params(event).get("key_id") or ""
    if not common.is_api_key_id(key_id):
        raise common.ApiError(400, "API_KEY_FIELD_INVALID")

    record = ddbx.get_api_key(key_id)
    if not record or str(record.get("owner_uuid") or "") != user_uuid:
        raise common.ApiError(404, "API_KEY_NOT_FOUND")
    deleted = ddbx.delete_api_key(user_uuid, key_id, int(record.get("created_at") or 0))
    if not deleted:
        raise common.ApiError(404, "API_KEY_NOT_FOUND")

    common.attach_log(event, key_id=key_id)
    return common.ok({"key_id": key_id, "revoked": True})


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("DELETE /profile/api-keys/{key_id}", event, context, logic)
