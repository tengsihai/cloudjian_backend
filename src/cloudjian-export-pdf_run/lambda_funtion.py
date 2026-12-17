"""Event：生成单篇笔记 PDF（cloudjian-export-pdf-run-api）。

由 POST /exports（note_id + format=pdf）以 Event 调用；读笔记、转 HTML、写临时对象，
再同步调用 cloudjian-pdf-render-api 出 PDF，最后把结果写回 cloudjian-jobs。
"""

from __future__ import annotations

import json
import os
from typing import Any, Mapping

from cloudjian_common import common, const

import render


def _log(level: str, **fields: Any) -> None:
    payload = {"level": level, "route_key": "job:export_pdf", **fields}
    print(json.dumps(payload, ensure_ascii=False))


def _fail(owner_uuid: str, job: Mapping[str, Any], code: str, reason: str) -> bool:
    updated = common.update_job_fields(
        job,
        {
            "status": const.JOB_STATUS_FAILED,
            "error": {"code": code, "message": "导出失败", "failed_keys": []},
        },
    )
    if updated is None:
        _log("WARN", job_id=job.get("job_id"), reason="job_conflict", code=code)
        return False
    _log("ERROR", job_id=job.get("job_id"), reason=reason, code=code)
    return True


def _resolve_assets(owner_uuid: str, body: str) -> str:
    def resolver(asset_id: str) -> str | None:
        meta, _etag = common.asset_meta(owner_uuid, asset_id)
        if not meta:
            return None
        return common.asset_public_url(owner_uuid, meta) or None

    return common.replace_asset_placeholders(body, resolver)


def logic(event: Mapping[str, Any], _context: Any = None) -> dict[str, Any]:
    job_id = str(event.get("job_id") or "")
    owner_uuid = str(event.get("user_uuid") or "")
    if not common.is_ulid(job_id) or not owner_uuid:
        _log("ERROR", reason="bad_event")
        return {"ok": False}

    job = common.get_job(owner_uuid, job_id)
    if not job or job.get("type") != "export_pdf" or str(job.get("owner_uuid") or "") != owner_uuid:
        _log("ERROR", job_id=job_id, reason="job_missing")
        return {"ok": False}
    if job.get("status") in (const.JOB_STATUS_DONE, const.JOB_STATUS_FAILED):
        return {"ok": True}

    scope = job.get("scope") or {}
    note_id = str(scope.get("note_id") or "")
    pdf_key = str(scope.get("key") or "")
    filename = str(scope.get("filename") or "CloudJian-export.pdf")
    title = str(scope.get("title") or "")
    if not common.is_ulid(note_id) or not pdf_key:
        _fail(owner_uuid, job, "EXPORT_JOB_FAILED", "bad_scope")
        return {"ok": False}

    try:
        note = common.get_note(owner_uuid, note_id)
        if note is None:
            _fail(owner_uuid, job, "NOTE_NOT_FOUND", "note_missing")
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

        result = common.invoke_pdf_renderer({"html_key": html_key, "pdf_key": pdf_key, "title": title})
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
            _log("WARN", job_id=job_id, reason="job_conflict")
            return {"ok": False}
        _log("INFO", job_id=job_id, note_id=note_id, bytes=size)
        return {"ok": True, "bytes": size}
    except Exception as exc:  # noqa: BLE001 - 任务函数统一落 failed
        _fail(owner_uuid, job, "EXPORT_JOB_FAILED", type(exc).__name__)
        return {"ok": False}


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return logic(event, context)
