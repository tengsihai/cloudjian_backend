"""POST /shares —— 创建共享（cloudjian-shares-create-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, const


def _existing_share(owner_uuid: str, grantee_uuid: str, target_type: str, target_note_id: str | None, target_dir: str | None) -> str | None:
    return common.find_existing_share(owner_uuid, grantee_uuid, target_type, target_note_id, target_dir)


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event)
    user_uuid = caller["user_uuid"]
    body = common.parse_json_body(event)
    target_type = body.get("target_type")
    if target_type not in const.SHARE_TARGET_TYPES:
        raise common.ApiError(400, "SHARE_TARGET_INVALID")
    level = body.get("level")
    if level not in const.SHARE_LEVELS:
        raise common.ApiError(400, "SHARE_TARGET_INVALID")
    grantee_uuid = body.get("grantee")
    if not isinstance(grantee_uuid, str) or not grantee_uuid:
        raise common.ApiError(400, "USER_NOT_FOUND")
    if grantee_uuid == user_uuid:
        raise common.ApiError(400, "SHARE_SELF")

    target_note_id: str | None = None
    target_dir: str | None = None
    if target_type == "note":
        raw_note_id = body.get("target_note_id")
        if not common.is_ulid(raw_note_id):
            raise common.ApiError(400, "SHARE_TARGET_INVALID")
        target_note_id = str(raw_note_id).upper()
        pointer = common.get_note_map(user_uuid, target_note_id)
        if not pointer or pointer.get("state") != const.TARGET_ACTIVE:
            raise common.ApiError(404, "NOTE_NOT_FOUND")
    else:
        if "target_dir" not in body:
            raise common.ApiError(400, "SHARE_TARGET_INVALID")
        target_dir = common.validate_category_path(body.get("target_dir"), code="SHARE_TARGET_INVALID")
        if not target_dir or not common.dir_exists(user_uuid, target_dir):
            raise common.ApiError(404, "DIR_NOT_FOUND")

    if target_type == "dir" and target_dir:
        conflict = common.dir_job_conflict(user_uuid, target_dir)
        if conflict:
            raise common.job_running_error(conflict)
    elif target_type == "note" and target_note_id:
        pointer = common.get_note_map(user_uuid, target_note_id) or {}
        conflict = common.dir_job_conflict(user_uuid, str(pointer.get("category_path") or ""))
        if conflict:
            raise common.job_running_error(conflict)

    grantee_row = common.registry_row(grantee_uuid)
    if not grantee_row:
        raise common.ApiError(400, "USER_NOT_FOUND")
    if grantee_row.get("status") != const.USER_STATUS_ACTIVE:
        raise common.ApiError(400, "USER_DISABLED")

    existing = _existing_share(user_uuid, grantee_uuid, target_type, target_note_id, target_dir)
    if existing:
        return common.ok({"share_id": existing}, status=200)

    now = common.now_ms()
    share_id = common.new_ulid()
    record = {
        "schema_version": const.SCHEMA_VERSION,
        "share_id": share_id,
        "owner_uuid": user_uuid,
        "owner_name": caller.get("username"),
        "grantee_uuid": grantee_uuid,
        "grantee_name": grantee_row.get("username"),
        "target_type": target_type,
        "target_note_id": target_note_id,
        "target_dir": target_dir,
        "level": level,
        "status": const.TARGET_ACTIVE,
        "created_at": now,
        "updated_at": now,
        "revoked_at": None,
        "revoked_by": None,
    }
    common.write_share_record(record, if_none_match=True)

    inbox_row = {
        "share_id": share_id,
        "owner_uuid": user_uuid,
        "owner_name": caller.get("username"),
        "grantee_uuid": grantee_uuid,
        "grantee_name": grantee_row.get("username"),
        "target_type": target_type,
        "target_note_id": target_note_id,
        "target_dir": target_dir,
        "level": level,
        "status": const.TARGET_ACTIVE,
        "created_at": now,
        "updated_at": now,
        "revoked_at": None,
    }
    if common.storage_mode() != const.STORAGE_MODE_DDB:
        common.refresh_share_index(user_uuid)
        try:
            common.upsert_share_inbox(inbox_row)
        except Exception as exc:  # noqa: BLE001 - 收件箱失败回滚共享对象与索引
            common.delete_doc(common.share_key(user_uuid, share_id))
            try:
                common.refresh_share_index(user_uuid)
            except Exception:  # noqa: BLE001
                pass
            raise common.ApiError(500, "INTERNAL_ERROR") from exc

    common.log_audit(
        "share.create",
        user_uuid,
        {"share_id": share_id, "grantee_uuid": grantee_uuid, "target_type": target_type, "target_note_id": target_note_id, "target_dir": target_dir, "level": level},
        "ok",
    )
    common.attach_log(event, target_type=target_type, level=level, share_id=share_id)
    return common.ok({"share_id": share_id}, status=201)


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("POST /shares", event, context, logic)
