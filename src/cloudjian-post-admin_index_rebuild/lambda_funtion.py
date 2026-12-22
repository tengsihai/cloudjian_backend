"""POST /admin/index-rebuild —— 重建索引（cloudjian-admin-index-rebuild-api）。

触发接口只做三件事：校验 + 建 job + 拿锁，然后以 Event 调用任务函数，返回 202。
扫描与重建全部由 `cloudjian-jobs-run-api` 的 `rebuild_index` 分支完成。
锁顺序：全局重建锁 → 管理员锁 → 单用户目标用户重建锁；任一失败回滚已建 job 与已获取锁。
"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, const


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

    admin_lock_value = common.lock_key("rebuild_index")
    if common.find_lock(user_uuid, admin_lock_value) or common.find_global_lock(const.REBUILD_GLOBAL_LOCK):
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
    lock_meta = {"type": "rebuild_index", "scope": scope}

    busy_global = common.acquire_global_lock(
        const.REBUILD_GLOBAL_LOCK,
        job_id,
        job_fields=lock_meta,
    )
    if busy_global:
        common.delete_job(user_uuid, job_id)
        raise common.ApiError(409, "JOB_RUNNING")

    busy_admin = common.acquire_lock(user_uuid, admin_lock_value, job_id, job_fields=lock_meta)
    if busy_admin:
        common.delete_job(user_uuid, job_id)
        try:
            common.release_global_lock(const.REBUILD_GLOBAL_LOCK, job_id)
        except Exception:  # noqa: BLE001 - 回滚失败由 TTL 兜底
            pass
        raise common.ApiError(409, "JOB_RUNNING")

    target_locked = False
    if target:
        busy_target = common.acquire_lock(
            target,
            const.REBUILD_TARGET_LOCK,
            job_id,
            job_fields=lock_meta,
            ttl_sec=const.REBUILD_TARGET_LOCK_TTL_SEC,
        )
        if busy_target:
            common.delete_job(user_uuid, job_id)
            try:
                common.release_lock(user_uuid, admin_lock_value, job_id)
                common.release_global_lock(const.REBUILD_GLOBAL_LOCK, job_id)
            except Exception:  # noqa: BLE001 - 回滚失败由 TTL 兜底
                pass
            raise common.ApiError(409, "JOB_RUNNING")
        target_locked = True

    try:
        common.invoke_job_worker(job_id, "start", user_uuid)
    except Exception as exc:  # noqa: BLE001
        common.delete_job(user_uuid, job_id)
        for release in (
            (lambda: common.release_lock(target, const.REBUILD_TARGET_LOCK, job_id)) if target_locked else None,
            lambda: common.release_lock(user_uuid, admin_lock_value, job_id),
            lambda: common.release_global_lock(const.REBUILD_GLOBAL_LOCK, job_id),
        ):
            if release is None:
                continue
            try:
                release()
            except Exception:  # noqa: BLE001 - 回滚尽力而为，TTL 兜底
                pass
        raise common.ApiError(500, "INTERNAL_ERROR") from exc

    common.attach_log(event, kind=scope["kind"], users=1 if target else None, job_id=job_id)
    return common.ok({"job_id": job_id}, status=202)


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("POST /admin/index-rebuild", event, context, logic)
