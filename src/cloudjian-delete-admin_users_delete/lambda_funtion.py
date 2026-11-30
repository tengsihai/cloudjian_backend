"""DELETE /admin/users/{sub} —— 删除普通用户（cloudjian-admin-users-delete-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, const


def _revoke_all_shares(target_uuid: str) -> int:
    now = common.now_ms()
    revoked = 0
    # 该用户发出的共享
    for item in common.list_all(common.shares_prefix(target_uuid)):
        if not (item["key"].endswith(".msgpack") or item["key"].endswith(".json")):
            continue
        record, _etag = common.get_doc(item["key"], missing_ok=True)
        if not isinstance(record, dict) or record.get("status") != const.TARGET_ACTIVE:
            continue
        record["status"] = "revoked"
        record["revoked_at"] = now
        record["revoked_by"] = target_uuid
        record["updated_at"] = now
        try:
            common.put_doc(item["key"], record)
            common.mark_inbox_revoked(str(record.get("share_id") or ""), now)
            revoked += 1
        except Exception:  # noqa: BLE001
            continue
    try:
        common.refresh_share_index(target_uuid)
    except Exception:  # noqa: BLE001
        pass

    # 该用户收到的共享
    for row in common.find_incoming_shares(target_uuid):
        if row.get("status") != const.TARGET_ACTIVE:
            continue
        owner = str(row.get("owner_uuid") or "")
        share_id = str(row.get("share_id") or "")
        record, _etag = common.get_doc(common.share_key(owner, share_id), missing_ok=True) if owner and share_id else (None, None)
        if isinstance(record, dict) and record.get("status") == const.TARGET_ACTIVE:
            record["status"] = "revoked"
            record["revoked_at"] = now
            record["revoked_by"] = target_uuid
            record["updated_at"] = now
            try:
                common.put_doc(common.share_key(owner, share_id), record)
                common.refresh_share_index(owner)
                revoked += 1
            except Exception:  # noqa: BLE001
                continue
    return revoked


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event, require_admin=True)
    params = common.path_params(event)
    target_uuid = params.get("sub") or params.get("user_uuid") or ""
    if not isinstance(target_uuid, str) or not target_uuid:
        raise common.ApiError(400, "USER_PARAM_INVALID")
    body = common.parse_json_body(event, required=True, code="USER_PARAM_INVALID")
    confirm = body.get("confirm")
    if not isinstance(confirm, str) or not confirm:
        raise common.ApiError(400, "USER_CONFIRM_MISMATCH")

    rows = common.read_registry() or []
    target = next((row for row in rows if row.get("user_uuid") == target_uuid), None)
    if target is None:
        raise common.ApiError(404, "USER_NOT_FOUND")
    if confirm != target.get("username"):
        raise common.ApiError(400, "USER_CONFIRM_MISMATCH", "确认词与用户名不一致")
    if target_uuid == caller["user_uuid"]:
        raise common.ApiError(403, "USER_FORBIDDEN", "不能删除自己")
    if target.get("role") != "user":
        raise common.ApiError(403, "USER_FORBIDDEN", "不能删除管理员账号")
    if target.get("status") == const.USER_STATUS_DELETING:
        raise common.ApiError(409, "JOB_RUNNING", "该用户的删除任务进行中，请稍后再试")

    index_rows = common.read_index_rows(target_uuid, missing_ok=True)
    total = len(index_rows)
    job = common.create_job(target_uuid, "delete_user", {"kind": "user", "user_uuid": target_uuid}, total, result={"deleted": 0, "failed": 0})
    job_id = str(job["job_id"])
    lock_value = common.lock_key("delete_user", target_uuid)
    busy = common.acquire_lock(target_uuid, lock_value, job_id)
    if busy:
        common.delete_job(target_uuid, job_id)
        raise common.ApiError(409, "JOB_RUNNING", "该用户的删除任务进行中，请稍后再试")

    now = common.now_ms()
    updated = dict(target)
    updated["status"] = const.USER_STATUS_DELETING
    updated["deleted_at"] = now
    updated["delete_job_id"] = job_id
    updated["updated_at"] = now
    try:
        common.write_registry([updated if row.get("user_uuid") == target_uuid else row for row in rows])
    except Exception as exc:  # noqa: BLE001
        common.delete_job(target_uuid, job_id)
        common.release_lock(target_uuid, lock_value, job_id)
        raise common.ApiError(500, "COGNITO_ERROR") from exc

    shares_revoked = _revoke_all_shares(target_uuid)
    try:
        common.invoke_job_worker(job_id, "start", target_uuid)
    except Exception as exc:  # noqa: BLE001 - 回滚状态与 job
        updated["status"] = const.USER_STATUS_ACTIVE
        updated["deleted_at"] = None
        updated["delete_job_id"] = None
        updated["updated_at"] = common.now_ms()
        try:
            common.write_registry([updated if row.get("user_uuid") == target_uuid else row for row in rows])
        except Exception:  # noqa: BLE001
            pass
        common.delete_job(target_uuid, job_id)
        common.release_lock(target_uuid, lock_value, job_id)
        raise common.ApiError(500, "COGNITO_ERROR") from exc

    common.log_audit("admin.user.delete", caller["user_uuid"], {"user_uuid": target_uuid, "username": target.get("username"), "shares_revoked": shares_revoked}, "accepted")
    common.attach_log(event, target_uuid=target_uuid, shares_revoked=shares_revoked, job_id=job_id)
    return common.ok({"job_id": job_id, "user_uuid": target_uuid}, status=202)


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("DELETE /admin/users/{sub}", event, context, logic)
