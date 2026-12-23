"""Event：生成单篇笔记 PDF（cloudjian-export-pdf-run-api）。

由 POST /exports（note_id + format=pdf）以 Event 调用；读笔记、转 HTML、写临时对象，
再同步调用 cloudjian-pdf-render-api 出 PDF，最后把结果写回 cloudjian-jobs。
"""

from __future__ import annotations

import os
import time
from typing import Any, Mapping

from cloudjian_common import common, const

import render


def _elapsed_ms(started: float) -> int:
    return max(0, int((time.perf_counter() - started) * 1000))


def _log(
    level: str,
    *,
    status: str,
    context: Any = None,
    user_uuid: str = "",
    job_id: str = "",
    note_id: str = "",
    size_bytes: int = 0,
    ms: int = 0,
    error_code: str | None = None,
    reason: str | None = None,
) -> None:
    extra: dict[str, Any] = {"size_bytes": int(size_bytes)}
    if note_id:
        extra["note_id"] = note_id
    if reason:
        extra["reason"] = reason
    common.log_event(
        "job:export_pdf",
        status=status,
        context=context,
        level=level,
        error_code=error_code,
        elapsed_ms=ms,
        user_uuid=user_uuid or None,
        job_id=job_id or None,
        extra=extra,
    )


def _refund_pdf_quotas(owner_uuid: str, job: Mapping[str, Any]) -> None:
    """任务落 failed 后按创建时记录的窗口退还频率/日配额；冲突（未落终态）不退还。"""

    scope = job.get("scope") if isinstance(job.get("scope"), Mapping) else {}
    reservation = scope.get("reservation") if isinstance(scope.get("reservation"), Mapping) else {}
    quota_now = reservation.get("quota_now")
    if isinstance(quota_now, bool) or not isinstance(quota_now, int):
        return
    for bucket, window_sec in (
        (f"export_pdf_rate:{owner_uuid}", const.EXPORT_PDF_RATE_WINDOW_SEC),
        (f"export_pdf_daily:{owner_uuid}", const.EXPORT_PDF_DAILY_WINDOW_SEC),
    ):
        try:
            common.refund_rate_limit(bucket, window_sec, now=quota_now)
        except Exception as exc:  # noqa: BLE001 - 退还失败由窗口 TTL 自然过期
            common.record_soft_log(export_quota_refund_failed=type(exc).__name__)


def _fail(
    owner_uuid: str,
    job: Mapping[str, Any],
    code: str,
    reason: str,
    started: float,
    *,
    context: Any = None,
    note_id: str = "",
    size_bytes: int = 0,
    metrics: Mapping[str, Any] | None = None,
) -> bool:
    _, message = const.ERRORS.get(code, (500, "导出失败"))
    job_id = str(job.get("job_id") or "")
    updated = common.update_job_fields(
        job,
        {
            "status": const.JOB_STATUS_FAILED,
            "error": {"code": code, "message": message, "failed_keys": []},
        },
    )
    if updated is None:
        _log(
            "WARN",
            status="conflict",
            context=context,
            user_uuid=owner_uuid,
            job_id=job_id,
            note_id=note_id,
            size_bytes=size_bytes,
            ms=_elapsed_ms(started),
            error_code=const.LOG_CODE_JOB_CONFLICT,
            reason="job_conflict",
        )
        return False
    _refund_pdf_quotas(owner_uuid, job)
    failed_metrics = dict(metrics or {})
    failed_metrics[const.METRIC_EXPORT_PDF_FAILED] = 1
    common.log_event(
        "job:export_pdf",
        status="failed",
        context=context,
        level="ERROR",
        error_code=code,
        elapsed_ms=_elapsed_ms(started),
        user_uuid=owner_uuid or None,
        job_id=job_id or None,
        extra={"size_bytes": int(size_bytes), **({"note_id": note_id} if note_id else {}), "reason": reason},
        metrics=failed_metrics,
    )
    return True


def _resolve_assets(owner_uuid: str, body: str) -> str:
    def resolver(asset_id: str) -> str | None:
        meta, _etag = common.asset_meta(owner_uuid, asset_id)
        if not meta:
            return None
        return common.asset_public_url(owner_uuid, meta) or None

    return common.replace_asset_placeholders(body, resolver)


def logic(event: Mapping[str, Any], context: Any = None) -> dict[str, Any]:
    started = time.perf_counter()
    job_id = str(event.get("job_id") or "")
    owner_uuid = str(event.get("user_uuid") or "")
    if not common.is_ulid(job_id) or not owner_uuid:
        _log(
            "ERROR",
            status="failed",
            context=context,
            user_uuid=owner_uuid,
            job_id=job_id,
            ms=_elapsed_ms(started),
            error_code=const.LOG_CODE_EXPORT_JOB_FAILED,
            reason="bad_event",
        )
        return {"ok": False}

    job = common.get_job(owner_uuid, job_id)
    if not job or job.get("type") != "export_pdf" or str(job.get("owner_uuid") or "") != owner_uuid:
        _log(
            "ERROR",
            status="failed",
            context=context,
            user_uuid=owner_uuid,
            job_id=job_id,
            ms=_elapsed_ms(started),
            error_code=const.LOG_CODE_EXPORT_JOB_FAILED,
            reason="job_missing",
        )
        return {"ok": False}
    scope = job.get("scope") or {}
    reservation = scope.get("reservation") if isinstance(scope.get("reservation"), Mapping) else {}
    slot = reservation.get("slot") if isinstance(reservation, Mapping) else None
    try:
        return _run_job(owner_uuid, job_id, job, scope, context, started)
    finally:
        # 无论成功、失败、冲突或跳过，终态后释放全局槽位与用户并发锁（幂等）
        common.release_pdf_export_reservation(owner_uuid, job_id, int(slot) if slot is not None else None)


def _run_job(
    owner_uuid: str,
    job_id: str,
    job: Mapping[str, Any],
    scope: Mapping[str, Any],
    context: Any,
    started: float,
) -> dict[str, Any]:
    note_id = str(scope.get("note_id") or "")
    if job.get("status") in (const.JOB_STATUS_DONE, const.JOB_STATUS_FAILED):
        _log(
            "INFO",
            status="skipped",
            context=context,
            user_uuid=owner_uuid,
            job_id=job_id,
            note_id=note_id,
            ms=_elapsed_ms(started),
            error_code=None,
            reason="already_terminal",
        )
        return {"ok": True}

    pdf_key = str(scope.get("key") or "")
    filename = str(scope.get("filename") or "CloudJian-export.pdf")
    title = str(scope.get("title") or "")
    if not common.is_ulid(note_id) or not pdf_key:
        _fail(owner_uuid, job, "EXPORT_JOB_FAILED", "bad_scope", started, context=context, note_id=note_id)
        return {"ok": False}

    try:
        note = common.get_note(owner_uuid, note_id)
        if note is None:
            _fail(owner_uuid, job, "NOTE_NOT_FOUND", "note_missing", started, context=context, note_id=note_id)
            return {"ok": False}
        _pointer, frontmatter, body, _text, _etag = note
        if not title:
            title = str(frontmatter.get("title") or frontmatter.get("slug") or note_id)

        content = _resolve_assets(owner_uuid, body)
        html_doc = render.build_html(title, content, os.environ.get(const.ENV_CDN_DOMAIN, ""))
        html_key = common.export_html_key(owner_uuid, job_id)
        common.put_bytes(
            html_key,
            html_doc.encode("utf-8"),
            "text/html; charset=utf-8",
            tags={const.TAG_RETENTION_KEY: const.TAG_RETENTION_1D},
            cache_control="private, no-store",
        )

        result = common.invoke_pdf_renderer(
            {"owner_uuid": owner_uuid, "html_key": html_key, "pdf_key": pdf_key, "title": title}
        )
        size = int(result.get("bytes") or 0)

        updated = common.update_job_fields(
            job,
            {
                "status": const.JOB_STATUS_DONE,
                "progress": 1,
                "total": 1,
                "result": {"key": pdf_key, "filename": filename, "bytes": size},
            },
        )
        if updated is None:
            _log(
                "WARN",
                status="conflict",
                context=context,
                user_uuid=owner_uuid,
                job_id=job_id,
                note_id=note_id,
                size_bytes=size,
                ms=_elapsed_ms(started),
                error_code=const.LOG_CODE_JOB_CONFLICT,
                reason="job_conflict",
            )
            return {"ok": False}
        _log(
            "INFO",
            status="done",
            context=context,
            user_uuid=owner_uuid,
            job_id=job_id,
            note_id=note_id,
            size_bytes=size,
            ms=_elapsed_ms(started),
            error_code=None,
        )
        return {"ok": True, "bytes": size}
    except Exception as exc:  # noqa: BLE001 - 任务函数统一落 failed
        is_config_error = isinstance(exc, common.S3ConfigError)
        _fail(
            owner_uuid,
            job,
            "EXPORT_JOB_FAILED",
            "s3_config_error" if is_config_error else type(exc).__name__,
            started,
            context=context,
            note_id=note_id,
            metrics={const.METRIC_S3_CONFIG_ERROR: 1} if is_config_error else None,
        )
        return {"ok": False}


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return logic(event, context)
