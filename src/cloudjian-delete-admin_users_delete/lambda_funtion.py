"""DELETE /admin/users/{sub} —— 删除普通用户（cloudjian-admin-users-delete-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, const


def _revoke_all_shares(target_uuid: str) -> int:
    now = common.now_ms()
    revoked = 0
    for record in common.list_outgoing_shares(target_uuid):
        if record.get("status") != const.TARGET_ACTIVE:
            continue
        try:
            if common.revoke_share_record(record, target_uuid, now):
                revoked += 1
        except Exception:  # noqa: BLE001
            continue
    for record in common.list_incoming_shares(target_uuid):
        if record.get("status") != const.TARGET_ACTIVE:
            continue
        try:
            if common.revoke_share_record(record, target_uuid, now):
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

    target = common.registry_row(target_uuid)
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
    original_status = str(target.get("status") or const.USER_STATUS_ACTIVE)
    fields = {
        "status": const.USER_STATUS_DELETING,
        "deleted_at": now,
        "delete_job_id": job_id,
        "updated_at": now,
    }
    try:
        marked = False
        for _ in range(3):
            current = common.registry_row(target_uuid)
            if current is None:
                raise common.ApiError(404, "USER_NOT_FOUND")
            if current.get("status") == const.USER_STATUS_DELETING:
                raise common.ApiError(409, "JOB_RUNNING", "该用户的删除任务进行中，请稍后再试")
            if current.get("role") != "user":
                raise common.ApiError(403, "USER_FORBIDDEN", "不能删除管理员账号")
            if confirm != current.get("username"):
                raise common.ApiError(400, "USER_CONFIRM_MISMATCH", "确认词与用户名不一致")
            expected_updated_at = current.get("updated_at")
            fields["updated_at"] = common.now_ms()
            if common.update_registry_fields(
                target_uuid,
                fields,
                expected_updated_at=int(expected_updated_at) if expected_updated_at is not None else None,
                forbid_deleting=True,
            ):
                marked = True
                break
        if not marked:
            raise common.ApiError(500, "COGNITO_ERROR")
    except Exception as exc:  # noqa: BLE001
        common.delete_job(target_uuid, job_id)
        common.release_lock(target_uuid, lock_value, job_id)
        if isinstance(exc, common.ApiError):
            raise
        raise common.ApiError(500, "COGNITO_ERROR") from exc
    marked_updated_at = fields["updated_at"]

    shares_revoked = _revoke_all_shares(target_uuid)
    try:
        common.invoke_job_worker(job_id, "start", target_uuid)
    except Exception as exc:  # noqa: BLE001 - 回滚状态与 job
        try:
            common.update_registry_fields(
                target_uuid,
                {"status": original_status, "updated_at": common.now_ms()},
                ["deleted_at", "delete_job_id"],
                expected_updated_at=marked_updated_at,
            )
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
