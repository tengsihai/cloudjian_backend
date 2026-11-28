"""POST /exports —— 创建导出（cloudjian-exports-create-api）。"""

from __future__ import annotations

import io
import zipfile
from typing import Any, Mapping

from cloudjian_common import common, const

_SYNC_MAX_NOTES = 200
_SYNC_MAX_BYTES = 20 * 1024 * 1024


def _under(path: str, root: str) -> bool:
    return path == root or path.startswith(root + "/")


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
        if meta.get("visibility") == "public":
            return common.asset_public_url(owner_uuid, meta)
        return common.asset_url_for_meta(owner_uuid, meta)

    content = common.replace_asset_placeholders(body, resolver)
    document = common.render_document(frontmatter, content)
    return document, files


def _build_zip(owner_uuid: str, notes: list[dict[str, Any]], root_path: str) -> tuple[bytes, int]:
    buffer = io.BytesIO()
    total_bytes = 0
    added: set[str] = set()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
        for row in notes:
            note_id = str(row.get("note_id") or "")
            category = str(row.get("category_path") or "")
            slug = str(row.get("slug") or note_id)
            try:
                document, files = _prepare_note(owner_uuid, note_id, zip_mode=True)
            except Exception:  # noqa: BLE001
                continue
            if root_path:
                relative = category[len(root_path) + 1 :] if category.startswith(root_path + "/") else category
            else:
                relative = category
            archive_path = f"{relative}/{slug}.md" if relative else f"{slug}.md"
            archive.writestr(archive_path, document)
            total_bytes += len(document)
            for zip_name, storage_key in files:
                if zip_name in added or not storage_key:
                    continue
                obj = common.get_object(storage_key, missing_ok=True)
                if obj is None:
                    continue
                archive.writestr(zip_name, obj["body"])
                total_bytes += len(obj["body"])
                added.add(zip_name)
    return buffer.getvalue(), total_bytes


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event)
    user_uuid = caller["user_uuid"]
    body = common.parse_json_body(event)
    has_note = "note_id" in body and body.get("note_id") not in (None, "")
    has_dir = "category_path" in body and body.get("category_path") not in (None, "")
    if has_note and has_dir:
        raise common.ApiError(400, "EXPORT_SCOPE_AMBIGUOUS")
    if not has_note and not has_dir:
        raise common.ApiError(400, "EXPORT_SCOPE_INVALID")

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
        common.attach_log(event, scope="note", mode="sync", notes=1, bytes=len(document))
        return common.ok(
            {
                "download_url": download_url,
                "expires_at": common.now_ms() + const.EXPORT_PRESIGN_SEC * 1000,
                "notes": 1,
                "bytes": len(document),
                "filename": f"{frontmatter.get('slug') or note_id}.md",
            }
        )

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
    if len(notes) <= _SYNC_MAX_NOTES and total_bytes <= _SYNC_MAX_BYTES:
        try:
            bundle, actual_bytes = _build_zip(user_uuid, notes, category_path)
            job_id = common.new_ulid()
            key = common.export_bundle_key(user_uuid, job_id)
            common.put_bytes(
                key,
                bundle,
                "application/zip",
                tags={const.TAG_RETENTION_KEY: const.TAG_RETENTION_1D},
                cache_control="private, no-store",
            )
            download_url = common.presign_get(key, const.EXPORT_ZIP_PRESIGN_SEC, "CloudJian-export.zip")
        except Exception as exc:  # noqa: BLE001
            raise common.ApiError(500, "EXPORT_JOB_FAILED") from exc
        common.attach_log(event, scope="dir", recursive=recursive, mode="sync", notes=len(notes), bytes=actual_bytes)
        return common.ok(
            {
                "download_url": download_url,
                "expires_at": common.now_ms() + const.EXPORT_ZIP_PRESIGN_SEC * 1000,
                "notes": len(notes),
                "bytes": actual_bytes,
                "filename": "CloudJian-export.zip",
            }
        )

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
    common.attach_log(event, scope="dir", recursive=recursive, mode="async", notes=len(notes), bytes=total_bytes)
    return common.ok({"job_id": job_id}, status=202)


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("POST /exports", event, context, logic)
