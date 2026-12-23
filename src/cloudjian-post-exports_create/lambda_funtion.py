"""POST /exports —— 创建导出（cloudjian-exports-create-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, const

MAX_SELECTION_NOTES = 200


def _under(path: str, root: str) -> bool:
    return path == root or path.startswith(root + "/")


def _reject_pdf_quota(event: Mapping[str, Any], reason: str, retry_after: int) -> None:
    """PDF 导出配额/并发拒绝：429 + Retry-After，并记录带 reason 维度的拒绝指标。"""

    common.attach_log(event, export_rejected_reason=reason, retry_after=retry_after)
    common.attach_metric(
        event,
        {const.METRIC_EXPORT_PDF_REJECTED: 1},
        dimensions={"reason": reason},
    )
    raise common.ApiError(
        429,
        "EXPORT_QUOTA_EXCEEDED",
        headers={"Retry-After": str(max(1, int(retry_after)))},
    )


def _refund_pdf_quotas(user_uuid: str, quota_now: int) -> None:
    """任务创建/投递/执行失败时按扣减时间窗口退还 PDF 频率与日配额。"""

    for bucket, window_sec in (
        (f"export_pdf_rate:{user_uuid}", const.EXPORT_PDF_RATE_WINDOW_SEC),
        (f"export_pdf_daily:{user_uuid}", const.EXPORT_PDF_DAILY_WINDOW_SEC),
    ):
        try:
            common.refund_rate_limit(bucket, window_sec, now=quota_now)
        except Exception as exc:  # noqa: BLE001 - 退还失败由窗口 TTL 自然过期
            common.record_soft_log(export_quota_refund_failed=type(exc).__name__)


def _reserve_pdf_export(event: Mapping[str, Any], user_uuid: str) -> tuple[str, int, int, int, int]:
    """占用用户并发锁、全局槽位并扣减限流/日配额；返回 (job_id, slot, rate_count, daily_count, quota_now)。"""

    job_id = common.new_ulid()
    busy = common.acquire_lock(
        user_uuid,
        const.EXPORT_PDF_USER_LOCK,
        job_id,
        {"type": "export_pdf"},
        ttl_sec=const.EXPORT_PDF_LOCK_TTL_SEC,
    )
    if busy:
        _reject_pdf_quota(event, "user_concurrency", 5)
    slot = common.acquire_pdf_export_slot(job_id)
    if slot is None:
        common.release_pdf_export_reservation(user_uuid, job_id)
        _reject_pdf_quota(event, "global_concurrency", 5)
    now = common.now_ms()
    try:
        allowed, rate_count = common.consume_rate_limit(
            f"export_pdf_rate:{user_uuid}",
            const.EXPORT_PDF_RATE_LIMIT,
            const.EXPORT_PDF_RATE_WINDOW_SEC,
            now=now,
        )
    except Exception as exc:  # noqa: BLE001 - 配额存储不可用失败关闭
        common.release_pdf_export_reservation(user_uuid, job_id, slot)
        common.attach_log(event, quota_store_failed=type(exc).__name__)
        raise common.ApiError(500, "INTERNAL_ERROR") from exc
    if not allowed:
        common.release_pdf_export_reservation(user_uuid, job_id, slot)
        _reject_pdf_quota(
            event,
            "rate_limit",
            common.rate_limit_retry_after(const.EXPORT_PDF_RATE_WINDOW_SEC, now),
        )
    try:
        allowed, daily_count = common.consume_rate_limit(
            f"export_pdf_daily:{user_uuid}",
            const.EXPORT_PDF_DAILY_LIMIT,
            const.EXPORT_PDF_DAILY_WINDOW_SEC,
            now=now,
        )
    except Exception as exc:  # noqa: BLE001
        common.release_pdf_export_reservation(user_uuid, job_id, slot)
        common.attach_log(event, quota_store_failed=type(exc).__name__)
        raise common.ApiError(500, "INTERNAL_ERROR") from exc
    if not allowed:
        common.release_pdf_export_reservation(user_uuid, job_id, slot)
        _reject_pdf_quota(
            event,
            "daily_quota",
            common.rate_limit_retry_after(const.EXPORT_PDF_DAILY_WINDOW_SEC, now),
        )
    return job_id, slot, rate_count, daily_count, now


def _collect_dir_notes(user_uuid: str, category_path: str, recursive: bool) -> list[dict[str, Any]]:
    rows = common.read_index_rows(user_uuid, missing_ok=True)
    result = []
    for row in rows.values():
        if row.get("state") != const.TARGET_ACTIVE:
            continue
        category = str(row.get("category_path") or "")
        if recursive:
            matched = _under(category, category_path)
        else:
            matched = category == category_path
        if matched:
            result.append(row)
    result.sort(key=lambda row: (str(row.get("category_path") or ""), str(row.get("slug") or "")))
    return result


def _asset_prefix(depth: int) -> str:
    return "../" * depth


def _prepare_note(owner_uuid: str, note_id: str, zip_mode: bool) -> tuple[str, list[tuple[str, str]]]:
    note = common.get_note(owner_uuid, note_id)
    if note is None:
        raise common.ApiError(404, "NOTE_NOT_FOUND")
    _pointer, frontmatter, body, _text, _etag = note
    category = str(frontmatter.get("category") or "")
    depth = len(category.split("/")) if category else 0
    files: list[tuple[str, str]] = []

    def resolver(asset_id: str) -> str | None:
        meta, _etag = common.asset_meta(owner_uuid, asset_id)
        if not meta:
            return None
        if zip_mode:
            filename = common.safe_filename(str(meta.get("filename") or "file"))
            rel = f"{meta.get('note_id')}/{asset_id}/{filename}"
            files.append((f"public/{rel}", str(meta.get("storage_key") or "")))
            return f"{_asset_prefix(depth)}public/{rel}"
        return common.asset_public_url(owner_uuid, meta) or common.asset_url_for_meta(owner_uuid, meta)

    content = common.replace_asset_placeholders(body, resolver)
    # 导出只给正文，不带 YAML Frontmatter（note_id、公开 token 等元数据不外泄）。
    return content, files


def _selected_note_ids(user_uuid: str, values: Any) -> list[str]:
    """校验多选导出：逐个确认存在、属于当前用户且未删除，去重后返回。"""
    if not isinstance(values, list) or not values:
        raise common.ApiError(400, "EXPORT_SCOPE_INVALID")
    note_ids: list[str] = []
    for value in values:
        if not common.is_ulid(value):
            raise common.ApiError(400, "EXPORT_SCOPE_INVALID")
        note_id = str(value).upper()
        if note_id not in note_ids:
            note_ids.append(note_id)
    if len(note_ids) > MAX_SELECTION_NOTES:
        raise common.ApiError(400, "EXPORT_SCOPE_INVALID")
    for note_id in note_ids:
        owner_uuid = common.find_note_owner(user_uuid, note_id)
        if owner_uuid is None:
            raise common.ApiError(404, "NOTE_NOT_FOUND")
        if owner_uuid != user_uuid:
            raise common.ApiError(403, "EXPORT_FORBIDDEN")
        pointer = common.get_note_map(owner_uuid, note_id)
        if not pointer or pointer.get("state") != const.TARGET_ACTIVE:
            raise common.ApiError(404, "NOTE_NOT_FOUND")
    return note_ids


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event)
    user_uuid = caller["user_uuid"]
    body = common.parse_json_body(event)
    has_note = "note_id" in body and body.get("note_id") not in (None, "")
    raw_note_ids = body.get("note_ids")
    has_notes = isinstance(raw_note_ids, list) and len(raw_note_ids) > 0
    has_dir = "category_path" in body and body.get("category_path") not in (None, "")
    if int(has_note) + int(has_notes) + int(has_dir) > 1:
        raise common.ApiError(400, "EXPORT_SCOPE_AMBIGUOUS")
    if not has_note and not has_notes and not has_dir:
        raise common.ApiError(400, "EXPORT_SCOPE_INVALID")

    format_value = body.get("format") or "md"
    if format_value not in ("md", "pdf"):
        raise common.ApiError(400, "EXPORT_FORMAT_INVALID")
    if format_value == "pdf" and not has_note:
        raise common.ApiError(400, "EXPORT_FORMAT_INVALID")

    if has_note:
        raw_note_id = body.get("note_id")
        if not common.is_ulid(raw_note_id):
            raise common.ApiError(400, "EXPORT_SCOPE_INVALID")
        note_id = str(raw_note_id).upper()
        owner_uuid = common.find_note_owner(user_uuid, note_id)
        if owner_uuid is None:
            raise common.ApiError(404, "NOTE_NOT_FOUND")
        if owner_uuid != user_uuid:
            raise common.ApiError(403, "EXPORT_FORBIDDEN")
        pointer = common.get_note_map(owner_uuid, note_id)
        if not pointer or pointer.get("state") != const.TARGET_ACTIVE:
            raise common.ApiError(404, "NOTE_NOT_FOUND")
        note = common.get_note(owner_uuid, note_id)
        if note is None:
            raise common.ApiError(404, "NOTE_NOT_FOUND")
        _p, frontmatter, _body, _text, _etag = note
        if format_value == "pdf":
            title = str(frontmatter.get("title") or frontmatter.get("slug") or note_id)
            ts = common.ts13(common.now_ms())
            key = common.export_pdf_key(user_uuid, note_id, ts)
            filename = f"{common.safe_filename(title)}.pdf"
            job_id, slot, rate_count, daily_count, quota_now = _reserve_pdf_export(event, user_uuid)
            scope = {
                "kind": "note",
                "note_id": note_id,
                "key": key,
                "filename": filename,
                "title": title,
                "reservation": {"slot": slot, "quota_now": quota_now},
            }
            try:
                common.create_job(
                    user_uuid,
                    "export_pdf",
                    scope,
                    1,
                    result={},
                    job_id=job_id,
                )
            except Exception as exc:  # noqa: BLE001
                common.release_pdf_export_reservation(user_uuid, job_id, slot)
                _refund_pdf_quotas(user_uuid, quota_now)
                raise common.ApiError(500, "EXPORT_JOB_FAILED") from exc
            try:
                common.invoke_pdf_worker(job_id, user_uuid)
            except Exception as exc:  # noqa: BLE001
                try:
                    common.delete_job(user_uuid, job_id)
                except Exception as cleanup_exc:  # noqa: BLE001 - 任务记录由 TTL 兜底，仍须释放并退配额
                    common.record_soft_log(export_delete_job_failed=type(cleanup_exc).__name__)
                common.release_pdf_export_reservation(user_uuid, job_id, slot)
                _refund_pdf_quotas(user_uuid, quota_now)
                raise common.ApiError(500, "EXPORT_JOB_FAILED") from exc
            common.attach_log(
                event,
                scope="note",
                mode="async",
                format="pdf",
                notes=1,
                job_id=job_id,
                export_slot=slot,
                export_rate_count=rate_count,
                export_daily_count=daily_count,
            )
            return common.ok({"job_id": job_id}, status=202)
        document, _files = _prepare_note(owner_uuid, note_id, zip_mode=False)
        ts = common.ts13(common.now_ms())
        key = common.export_single_key(user_uuid, note_id, ts)
        try:
            common.put_bytes(
                key,
                document.encode("utf-8"),
                const.MARKDOWN_CONTENT_TYPE,
                tags={const.TAG_RETENTION_KEY: const.TAG_RETENTION_1D},
                cache_control="private, no-store",
            )
            download_url = common.presign_get(key, const.EXPORT_PRESIGN_SEC, f"{frontmatter.get('slug') or note_id}.md")
        except Exception as exc:  # noqa: BLE001
            raise common.ApiError(500, "EXPORT_JOB_FAILED") from exc
        common.attach_log(event, scope="note", mode="sync", notes=1, size_bytes=len(document))
        return common.ok(
            {
                "download_url": download_url,
                "expires_at": common.now_ms() + const.EXPORT_PRESIGN_SEC * 1000,
                "notes": 1,
                "bytes": len(document),
                "filename": f"{frontmatter.get('slug') or note_id}.md",
            }
        )

    if has_notes:
        note_ids = _selected_note_ids(user_uuid, raw_note_ids)
        job = common.create_job(
            user_uuid,
            "export_dir",
            {"kind": "notes", "paths": [], "recursive": False, "note_ids": note_ids},
            len(note_ids),
            result={"exported": 0, "failed": 0},
        )
        job_id = str(job["job_id"])
        try:
            common.invoke_job_worker(job_id, "start", user_uuid)
        except Exception as exc:  # noqa: BLE001
            common.delete_job(user_uuid, job_id)
            raise common.ApiError(500, "EXPORT_JOB_FAILED") from exc
        common.attach_log(event, scope="notes", mode="async", notes=len(note_ids), job_id=job_id)
        return common.ok({"job_id": job_id}, status=202)

    category_path = common.validate_category_path(body.get("category_path"), code="EXPORT_SCOPE_INVALID")
    recursive = body.get("recursive")
    if not isinstance(recursive, bool):
        raise common.ApiError(400, "EXPORT_SCOPE_INVALID")
    if not common.dir_exists(user_uuid, category_path):
        owner, _share = common.find_dir_share_owner(user_uuid, category_path, need_edit=False)
        if owner:
            raise common.ApiError(403, "EXPORT_FORBIDDEN")
        raise common.ApiError(404, "DIR_NOT_FOUND")

    notes = _collect_dir_notes(user_uuid, category_path, recursive)
    if not notes:
        raise common.ApiError(404, "DIR_NOT_FOUND")
    total_bytes = sum(int(row.get("size_bytes") or 0) for row in notes)
    lock_value = common.lock_key("export_dir", category_path)
    if common.find_lock(user_uuid, lock_value):
        raise common.ApiError(409, "JOB_RUNNING")
    job = common.create_job(
        user_uuid,
        "export_dir",
        {"kind": "dir", "paths": [category_path], "recursive": recursive, "note_ids": [str(row.get("note_id")) for row in notes]},
        len(notes),
        result={"exported": 0, "failed": 0},
    )
    job_id = str(job["job_id"])
    busy = common.acquire_lock(user_uuid, lock_value, job_id)
    if busy:
        common.delete_job(user_uuid, job_id)
        raise common.ApiError(409, "JOB_RUNNING")
    try:
        common.invoke_job_worker(job_id, "start", user_uuid)
    except Exception as exc:  # noqa: BLE001
        common.delete_job(user_uuid, job_id)
        common.release_lock(user_uuid, lock_value, job_id)
        raise common.ApiError(500, "EXPORT_JOB_FAILED") from exc
    common.attach_log(event, scope="dir", recursive=recursive, mode="async", notes=len(notes), size_bytes=total_bytes, job_id=job_id)
    return common.ok({"job_id": job_id}, status=202)


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("POST /exports", event, context, logic)
