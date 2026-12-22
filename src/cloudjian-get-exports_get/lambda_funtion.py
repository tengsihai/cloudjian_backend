"""GET /exports/{job_id} —— 导出进度（cloudjian-exports-get-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, const


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event)
    user_uuid = caller["user_uuid"]
    job_id = common.path_params(event).get("job_id") or ""
    if not common.is_ulid(job_id):
        raise common.ApiError(400, "EXPORT_PARAM_INVALID")
    job_id = job_id.upper()
    job = common.get_job(user_uuid, job_id)
    if job is None or job.get("type") not in ("export_dir", "export_pdf"):
        raise common.ApiError(404, "EXPORT_NOT_FOUND")
    if str(job.get("owner_uuid") or "") != user_uuid:
        raise common.ApiError(403, "EXPORT_FORBIDDEN", "无权查看该导出任务")
    if int(job.get("expires_at") or 0) and int(job.get("expires_at") or 0) < common.now_ms():
        raise common.ApiError(410, "EXPORT_EXPIRED")

    status = str(job.get("status") or "running")
    download_url = None
    expires_at = None
    if status == "done":
        if job.get("type") == "export_pdf":
            result = job.get("result") or {}
            key = str(result.get("key") or "")
            filename = str(result.get("filename") or "CloudJian-export.pdf")
            if key and common.head(key) is not None:
                download_url = common.presign_get(key, const.EXPORT_PRESIGN_SEC, filename)
                expires_at = common.now_ms() + const.EXPORT_PRESIGN_SEC * 1000
        else:
            key = common.export_bundle_key(user_uuid, job_id)
            if common.head(key) is not None:
                download_url = common.presign_get(key, const.EXPORT_PRESIGN_SEC, "CloudJian-export.zip")
                expires_at = common.now_ms() + const.EXPORT_PRESIGN_SEC * 1000
    common.attach_log(event, job_id=job_id, job_status=status, progress=int(job.get("progress") or 0), signed=download_url is not None)
    return common.ok(
        {
            "job_id": job_id,
            "status": status,
            "progress": int(job.get("progress") or 0),
            "total": int(job.get("total") or 0),
            "download_url": download_url,
            "expires_at": expires_at,
            "error": job.get("error") if status in ("failed", "partial") else None,
        }
    )


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("GET /exports/{job_id}", event, context, logic)
