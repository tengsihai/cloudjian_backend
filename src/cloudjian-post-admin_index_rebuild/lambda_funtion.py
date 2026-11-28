"""POST /admin/index-rebuild —— 重建索引（cloudjian-admin-index-rebuild-api）。

触发接口只做三件事：校验 + 建 job + 拿锁，然后以 Event 调用任务函数，返回 202。
扫描与重建全部由 `cloudjian-jobs-run-api` 的 `rebuild_index` 分支完成。
"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event, require_admin=True)
    user_uuid = caller["user_uuid"]
    body = common.parse_json_body(event)
    target = body.get("user_uuid")
    if target is not None:
        if not isinstance(target, str) or not target.strip():
            raise common.ApiError(400, "USER_PARAM_INVALID")
        target = target.strip()
        if common.registry_row(target) is None:
            raise common.ApiError(404, "USER_NOT_FOUND")

    if common.find_lock(user_uuid, common.lock_key("rebuild_index")):
        raise common.ApiError(409, "JOB_RUNNING")

    scope = {"kind": "user" if target else "all", "user_uuid": target}
    job = common.create_job(
        user_uuid,
        "rebuild_index",
        scope,
        total=0,
        result={"users_done": 0, "scanned": 0},
    )
    job_id = str(job["job_id"])
    lock_value = common.lock_key("rebuild_index")
    busy = common.acquire_lock(user_uuid, lock_value, job_id)
    if busy:
        common.delete_job(user_uuid, job_id)
        raise common.ApiError(409, "JOB_RUNNING")
    try:
        common.invoke_job_worker(job_id, "start", user_uuid)
    except Exception as exc:  # noqa: BLE001
        common.delete_job(user_uuid, job_id)
        common.release_lock(user_uuid, lock_value, job_id)
        raise common.ApiError(500, "INTERNAL_ERROR") from exc

    common.attach_log(event, kind=scope["kind"], users=1 if target else None, job_id=job_id)
    return common.ok({"job_id": job_id}, status=202)


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("POST /admin/index-rebuild", event, context, logic)
