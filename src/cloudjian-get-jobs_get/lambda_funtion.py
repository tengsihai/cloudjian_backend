"""GET /jobs/{job_id} —— 任务进度（cloudjian-jobs-get-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event)
    user_uuid = caller["user_uuid"]
    job_id = common.path_params(event).get("job_id") or ""
    if not common.is_ulid(job_id):
        raise common.ApiError(400, "JOB_ID_INVALID")
    job_id = job_id.upper()
    job = common.get_job(user_uuid, job_id)
    if job is None:
        raise common.ApiError(404, "JOB_NOT_FOUND")
    if caller.get("role") != "admin" and str(job.get("owner_uuid") or "") != user_uuid:
        raise common.ApiError(403, "JOB_FORBIDDEN")
    if int(job.get("expires_at") or 0) and int(job.get("expires_at") or 0) < common.now_ms():
        raise common.ApiError(410, "JOB_EXPIRED")
    common.attach_log(event, job_id=job_id, job_type=job.get("type"), job_status=job.get("status"), progress=int(job.get("progress") or 0))
    return common.ok(
        {
            "job_id": job_id,
            "type": job.get("type"),
            "status": job.get("status"),
            "progress": int(job.get("progress") or 0),
            "total": int(job.get("total") or 0),
            "cursor": job.get("cursor"),
            "error": job.get("error"),
            "result": job.get("result"),
        }
    )


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("GET /jobs/{job_id}", event, context, logic)
