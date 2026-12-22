"""Event：生成单篇笔记 PDF（cloudjian-export-pdf-run-api）。

由 POST /exports（note_id + format=pdf）以 Event 调用；读笔记、转 HTML、写临时对象，
再同步调用 cloudjian-pdf-render-api 出 PDF，最后把结果写回 cloudjian-jobs。
"""

from __future__ import annotations

import json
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
    job_id: str = "",
    note_id: str = "",
    bytes_: int = 0,
    ms: int = 0,
    error_code: str | None = None,
    reason: str | None = None,
) -> None:
    payload: dict[str, Any] = {
        "level": level,
        "route_key": "job:export_pdf",
        "status": status,
        "error_code": error_code,
    }
    if job_id:
        payload["job_id"] = job_id
    if note_id:
        payload["note_id"] = note_id
    payload["bytes"] = int(bytes_)
    payload["ms"] = int(ms)
    if reason:
        payload["reason"] = reason
    print(json.dumps(payload, ensure_ascii=False))


def _fail(
    owner_uuid: str,
    job: Mapping[str, Any],
    code: str,
    reason: str,
    started: float,
    *,
    note_id: str = "",
    bytes_: int = 0,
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
            job_id=job_id,
            note_id=note_id,
            bytes_=bytes_,
            ms=_elapsed_ms(started),
            error_code=code,
            reason="job_conflict",
        )
        return False
    _log(
        "ERROR",
        status="failed",
        job_id=job_id,
        note_id=note_id,
        bytes_=bytes_,
        ms=_elapsed_ms(started),
        error_code=code,
        reason=reason,
    )
    return True


def _resolve_assets(owner_uuid: str, body: str) -> str:
    def resolver(asset_id: str) -> str | None:
        meta, _etag = common.asset_meta(owner_uuid, asset_id)
        if not meta:
            return None
        return common.asset_public_url(owner_uuid, meta) or None

    return common.replace_asset_placeholders(body, resolver)


def logic(event: Mapping[str, Any], _context: Any = None) -> dict[str, Any]:
    started = time.perf_counter()
    job_id = str(event.get("job_id") or "")
    owner_uuid = str(event.get("user_uuid") or "")
    if not common.is_ulid(job_id) or not owner_uuid:
        _log("ERROR", status="failed", job_id=job_id, ms=_elapsed_ms(started), error_code="EXPORT_JOB_FAILED", reason="bad_event")
        return {"ok": False}

    job = common.get_job(owner_uuid, job_id)
    if not job or job.get("type") != "export_pdf" or str(job.get("owner_uuid") or "") != owner_uuid:
        _log("ERROR", status="failed", job_id=job_id, ms=_elapsed_ms(started), error_code="EXPORT_JOB_FAILED", reason="job_missing")
        return {"ok": False}
    if job.get("status") in (const.JOB_STATUS_DONE, const.JOB_STATUS_FAILED):
        return {"ok": True}

    scope = job.get("scope") or {}
    note_id = str(scope.get("note_id") or "")
    pdf_key = str(scope.get("key") or "")
    filename = str(scope.get("filename") or "CloudJian-export.pdf")
    title = str(scope.get("title") or "")
    if not common.is_ulid(note_id) or not pdf_key:
        _fail(owner_uuid, job, "EXPORT_JOB_FAILED", "bad_scope", started, note_id=note_id)
        return {"ok": False}

    try:
        note = common.get_note(owner_uuid, note_id)
        if note is None:
            _fail(owner_uuid, job, "NOTE_NOT_FOUND", "note_missing", started, note_id=note_id)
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
                job_id=job_id,
                note_id=note_id,
                bytes_=size,
                ms=_elapsed_ms(started),
                error_code="EXPORT_JOB_FAILED",
                reason="job_conflict",
            )
            return {"ok": False}
        _log("INFO", status="done", job_id=job_id, note_id=note_id, bytes_=size, ms=_elapsed_ms(started), error_code=None)
        return {"ok": True, "bytes": size}
    except Exception as exc:  # noqa: BLE001 - 任务函数统一落 failed
        _fail(owner_uuid, job, "EXPORT_JOB_FAILED", type(exc).__name__, started, note_id=note_id)
        return {"ok": False}


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return logic(event, context)
