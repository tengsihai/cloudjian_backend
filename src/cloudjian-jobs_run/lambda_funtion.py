"""异步任务执行（cloudjian-jobs-run-api，无 HTTP 路由）。

事件：{"job_id": "...", "reason": "start|continue", "user_uuid": "..."}
每次处理约 100 个对象；未完成时以 Event 方式调用自身继续。
"""

from __future__ import annotations

import json
import struct
import time
import zlib
from typing import Any, Mapping, Sequence
from urllib.parse import quote

from cloudjian_common import common, const, ddb, ddb_domains as ddbx

BATCH = const.JOB_BATCH_SIZE
MAX_FAILED_KEYS = 200
MAX_ATTEMPTS = 2
TIMEOUT_RESERVE_MS = 30_000
ZIP_PART_SIZE = 8 * 1024 * 1024
ZIP_MAX_UINT32 = 0xFFFFFFFF
ZIP_MAX_ENTRIES = 0xFFFF
_DESC_KEY = "de" + "scription"


class _JobConflict(Exception):
    """任务快照已被其他事件推进或任务已终结，本次事件不再写入。"""


class _Budget:
    """Lambda 剩余时间预算：预留 30 秒，到期后在批内/批间主动让出续跑。"""

    def __init__(self, context: Any) -> None:
        self.yielded = False
        self.deadline: float | None = None
        getter = getattr(context, "get_remaining_time_in_millis", None)
        if callable(getter):
            try:
                remaining_ms = int(getter())
            except Exception:  # noqa: BLE001
                remaining_ms = None
            if remaining_ms is not None:
                self.deadline = time.monotonic() + max(0, remaining_ms - TIMEOUT_RESERVE_MS) / 1000.0

    def expired(self) -> bool:
        if self.deadline is not None and time.monotonic() >= self.deadline:
            self.yielded = True
            return True
        return False


def _attempts(cursor: Any) -> dict[str, int]:
    if isinstance(cursor, dict) and isinstance(cursor.get("attempts"), dict):
        return {str(k): int(v) for k, v in cursor["attempts"].items()}
    return {}


def _pending(items: list[str], attempts: dict[str, int]) -> list[str]:
    return [item for item in items if attempts.get(item, 0) < MAX_ATTEMPTS]


def _mark(attempts: dict[str, int], items: list[str]) -> None:
    for item in items:
        attempts[item] = attempts.get(item, 0) + 1


# ---------------------------------------------------------------------------
# 公共小工具
# ---------------------------------------------------------------------------


def _under(path: str, root: str) -> bool:
    return path == root or path.startswith(root + "/")


def _list_note_keys(user_uuid: str, category_path: str = "", recursive: bool = True) -> list[str]:
    prefix = common.notes_prefix(user_uuid, category_path)
    keys: list[str] = []
    for item in common.list_all(prefix):
        key = item["key"]
        if not key.endswith(".md"):
            continue
        keys.append(key)
    return sorted(keys)


def _list_dir_meta_keys(user_uuid: str, category_path: str = "") -> list[str]:
    """返回 DDB 中该目录及其子目录的路径（含目录自身）。"""
    paths: list[str] = []
    if category_path and common.dir_exists(user_uuid, category_path):
        paths.append(category_path)
    for meta in common.list_dir_metas(user_uuid, category_path):
        path = str(meta.get("path") or "")
        if path:
            paths.append(path)
            paths.extend(_list_dir_meta_keys(user_uuid, path))
    return sorted(set(paths))


def _read_note_by_key(user_uuid: str, key: str) -> tuple[dict[str, Any], str, str, str | None] | None:
    obj = common.get_object(key, missing_ok=True)
    if obj is None:
        return None
    frontmatter, body = common.document_from_bytes(obj["body"])
    return frontmatter, body, obj["body"].decode("utf-8"), obj.get("etag")


def _write_note(user_uuid: str, key: str, frontmatter: Mapping[str, Any], body: str, if_match: str | None = None, if_none_match: bool = False) -> str | None:
    document = common.render_document(frontmatter, body)
    return common.put_bytes(
        key,
        document.encode("utf-8"),
        const.MARKDOWN_CONTENT_TYPE,
        if_match=if_match,
        if_none_match=if_none_match,
        cache_control="private, no-store",
    )


def _update_index(user_uuid: str, note_id: str, frontmatter: Mapping[str, Any], pointer: Mapping[str, Any], state: str, trashed_at: int | None = None, size_bytes: int | None = None) -> None:
    """条件更新笔记行；行缺失时条件新建。版本冲突重试一次，仍失败抛错进失败清单。"""
    for _attempt in range(2):
        existing = common.get_note_row(user_uuid, note_id) or {}
        row = common.note_index_row(
            user_uuid,
            pointer,
            frontmatter,
            int(size_bytes if size_bytes is not None else existing.get("size_bytes") or 0),
            state=state,
            trashed_at=trashed_at,
            has_public_token=bool(frontmatter.get("public_token")),
            links=existing.get("links"),
            files=existing.get("files"),
        )
        if existing:
            ok = common.update_index_row(user_uuid, row, expected_version=int(existing.get("version") or 1))
        else:
            ok = common.create_index_row(user_uuid, row)
        if ok:
            return
    raise RuntimeError("index_conflict")


def _move_assets_to_trash(user_uuid: str, note_id: str, body: str) -> int:
    refs_doc = common.read_refs(user_uuid)
    refs = refs_doc.get("refs") or {}
    moved = 0
    changed = False
    for asset_id in dict.fromkeys(common.asset_placeholders(body)):
        meta, _etag = common.asset_meta(user_uuid, asset_id)
        if not meta or meta.get("state") != "active":
            continue
        if common.ref_note_ids(user_uuid, asset_id, refs_doc) != [note_id]:
            continue
        storage_key = str(meta.get("storage_key") or "")
        if not storage_key or storage_key.startswith(common.user_key(user_uuid, const.ASSETS_TRASH)):
            continue
        filename = common.safe_filename(str(meta.get("filename") or "file"))
        target = common.asset_trash_key(user_uuid, note_id, asset_id, filename)
        common.copy_object(storage_key, target, tags={const.TAG_RETENTION_KEY: const.TAG_RETENTION_30D})
        updated = dict(meta)
        updated["storage_key"] = target
        updated["state"] = "trashed"
        updated["updated_at"] = common.now_ms()
        common.put_json(common.asset_meta_key(user_uuid, asset_id), updated)
        common.delete(storage_key)
        refs.pop(asset_id, None)
        changed = True
        moved += 1
    if changed:
        refs_doc["refs"] = refs
        refs_doc["updated_at"] = common.now_ms()
        common.write_refs(user_uuid, refs_doc)
    return moved


def _restore_assets_for_note(user_uuid: str, note_id: str, body: str) -> int:
    # 图片一律存公开区。
    refs_doc = common.read_refs(user_uuid)
    refs = refs_doc.get("refs") or {}
    restored = 0
    changed = False
    for asset_id in dict.fromkeys(common.asset_placeholders(body)):
        meta, _etag = common.asset_meta(user_uuid, asset_id)
        if not meta or meta.get("state") != "trashed" or meta.get("note_id") != note_id:
            continue
        filename = common.safe_filename(str(meta.get("filename") or "file"))
        target = common.asset_object_key(user_uuid, note_id, asset_id, filename)
        storage_key = str(meta.get("storage_key") or "")
        if storage_key != target:
            common.copy_object(storage_key, target)
            common.delete(storage_key)
        updated = dict(meta)
        updated["storage_key"] = target
        updated["state"] = "active"
        updated["updated_at"] = common.now_ms()
        common.put_json(common.asset_meta_key(user_uuid, asset_id), updated)
        note_ids = [str(v) for v in (refs.get(asset_id) or [])]
        if note_id not in note_ids:
            note_ids.append(note_id)
        refs[asset_id] = note_ids
        changed = True
        restored += 1
    if changed:
        refs_doc["refs"] = refs
        refs_doc["updated_at"] = common.now_ms()
        common.write_refs(user_uuid, refs_doc)
    return restored


def _ensure_dir(user_uuid: str, category_path: str, created_by: str) -> None:
    common.ensure_ancestor_dirs(user_uuid, category_path, created_by)


# ---------------------------------------------------------------------------
# 各任务类型
# ---------------------------------------------------------------------------


def _job_move_dir(owner: str, job: Mapping[str, Any], cursor: Any, budget: _Budget) -> tuple[int, list[str], bool, dict[str, Any]]:
    scope = job.get("scope") or {}
    source = str(scope.get("source_path") or "")
    target = str(scope.get("target_path") or "")
    attempts = _attempts(cursor)
    processed = 0
    failed: list[str] = []

    all_note_keys = _list_note_keys(owner, source)
    pending_notes = _pending(all_note_keys, attempts)
    if pending_notes:
        batch = pending_notes[:BATCH]
        done_keys: list[str] = []
        for key in batch:
            if budget.expired():
                break
            try:
                loaded = _read_note_by_key(owner, key)
                if loaded is not None:
                    frontmatter, body, _text, _etag = loaded
                    note_id = str(frontmatter.get("note_id") or "")
                    old_category = str(frontmatter.get("category") or "")
                    relative = old_category[len(source) :].strip("/") if old_category.startswith(source) else ""
                    new_category = f"{target}/{relative}" if relative else target
                    slug = str(frontmatter.get("slug") or "")
                    new_key = common.note_key(owner, new_category, slug)
                    new_frontmatter = dict(frontmatter)
                    new_frontmatter["category"] = new_category
                    new_frontmatter["schema_version"] = const.SCHEMA_VERSION
                    _write_note(owner, new_key, new_frontmatter, body, if_none_match=True)
                    pointer = common.get_note_map(owner, note_id) or {}
                    new_pointer = dict(pointer)
                    new_pointer.update({"key": new_key, "category_path": new_category, "state": const.TARGET_ACTIVE, "updated_at": common.now_ms()})
                    common.put_note_map(owner, note_id, new_pointer)
                    _update_index(owner, note_id, new_frontmatter, new_pointer, const.TARGET_ACTIVE, size_bytes=len(body.encode("utf-8")))
                    common.delete(key)
            except Exception:  # noqa: BLE001
                failed.append(key)
            processed += 1
            done_keys.append(key)
        _mark(attempts, done_keys)
        remaining_notes = _list_note_keys(owner, source)
        if _pending(remaining_notes, attempts):
            return processed, failed, False, {"cursor": {"attempts": attempts, "phase": "notes"}}
        if remaining_notes:
            return processed, failed, True, {"cursor": {"attempts": attempts, "phase": "notes"}}
        if budget.expired():
            return processed, failed, False, {"cursor": {"attempts": attempts, "phase": "notes"}}

    all_metas = _list_dir_meta_keys(owner, source)
    pending_metas = _pending(all_metas, attempts)
    if pending_metas:
        batch = pending_metas[:BATCH]
        done_paths: list[str] = []
        for old_path in batch:
            if budget.expired():
                break
            try:
                value, _etag = common.dir_meta(owner, old_path)
                if value is not None:
                    relative = old_path[len(source) :].strip("/") if old_path.startswith(source) else ""
                    new_path = f"{target}/{relative}" if relative else target
                    meta = dict(value)
                    meta["path"] = new_path
                    meta["name"] = new_path.rsplit("/", 1)[-1]
                    meta["updated_at"] = common.now_ms()
                    meta["schema_version"] = const.SCHEMA_VERSION
                    common.write_dir_meta(owner, new_path, meta, if_none_match=True)
                    common.delete_dir_meta(owner, old_path)
            except Exception:  # noqa: BLE001
                failed.append(old_path)
            processed += 1
            done_paths.append(old_path)
        _mark(attempts, done_paths)
        remaining_metas = _list_dir_meta_keys(owner, source)
        if _pending(remaining_metas, attempts):
            return processed, failed, False, {"cursor": {"attempts": attempts, "phase": "dirs"}}
        if remaining_metas:
            return processed, failed, True, {"cursor": {"attempts": attempts, "phase": "dirs"}}
        if budget.expired():
            return processed, failed, False, {"cursor": {"attempts": attempts, "phase": "dirs"}}
    elif all_metas:
        return processed, failed, True, {"cursor": {"attempts": attempts, "phase": "dirs"}}

    if budget.expired():
        return processed, failed, False, {"cursor": {"attempts": attempts, "phase": "dirs"}}
    _ensure_dir(owner, target, owner)
    return processed, failed, True, {"cursor": {"attempts": attempts}}


def _trash_one_note(owner: str, key: str) -> None:
    loaded = _read_note_by_key(owner, key)
    if loaded is None:
        return
    frontmatter, body, text, _etag = loaded
    note_id = str(frontmatter.get("note_id") or "")
    if not note_id:
        return
    now = common.now_ms()
    trashed = dict(frontmatter)
    trashed["trashed_at"] = now
    trashed["purge_after"] = now + const.TRASH_RETENTION_MS
    trashed["deleted_by"] = owner
    trashed["original_category"] = str(frontmatter.get("category") or "")
    trashed["original_slug"] = str(frontmatter.get("slug") or "")
    common.put_bytes(
        common.trash_key(owner, note_id),
        common.render_document(trashed, body).encode("utf-8"),
        const.MARKDOWN_CONTENT_TYPE,
        if_none_match=True,
        tags={const.TAG_RETENTION_KEY: const.TAG_RETENTION_30D},
        cache_control="private, no-store",
    )
    pointer = common.get_note_map(owner, note_id) or {}
    new_pointer = dict(pointer)
    new_pointer["state"] = const.TARGET_TRASHED
    new_pointer["updated_at"] = now
    common.put_note_map(owner, note_id, new_pointer)
    _move_assets_to_trash(owner, note_id, body)
    _update_index(owner, note_id, frontmatter, new_pointer, const.TARGET_TRASHED, trashed_at=now, size_bytes=len(text.encode("utf-8")))
    common.write_search_delete(
        owner,
        note_id,
        str(frontmatter.get("title") or ""),
        list(frontmatter.get("tags") or []),
        body,
    )
    if frontmatter.get("public_token"):
        common.write_public_search_delete(
            note_id,
            str(frontmatter.get("title") or ""),
            list(frontmatter.get("tags") or []),
            body,
        )
    common.delete(key)


def _job_trash_dir(owner: str, job: Mapping[str, Any], cursor: Any, budget: _Budget) -> tuple[int, list[str], bool, dict[str, Any]]:
    scope = job.get("scope") or {}
    path = str((scope.get("paths") or [""])[0] or "")
    attempts = _attempts(cursor)
    processed = 0
    failed: list[str] = []

    all_keys = _list_note_keys(owner, path)
    pending = _pending(all_keys, attempts)
    if pending:
        batch = pending[:BATCH]
        done_keys: list[str] = []
        for key in batch:
            if budget.expired():
                break
            try:
                _trash_one_note(owner, key)
            except Exception:  # noqa: BLE001
                failed.append(key)
            processed += 1
            done_keys.append(key)
        _mark(attempts, done_keys)
        remaining_notes = _list_note_keys(owner, path)
        if _pending(remaining_notes, attempts):
            return processed, failed, False, {"cursor": {"attempts": attempts, "phase": "notes"}}
        if remaining_notes:
            return processed, failed, True, {"cursor": {"attempts": attempts, "phase": "notes"}}
        if budget.expired():
            return processed, failed, False, {"cursor": {"attempts": attempts, "phase": "notes"}}

    metas = _list_dir_meta_keys(owner, path)
    pending_metas = _pending(metas, attempts)
    if pending_metas:
        batch = pending_metas[:BATCH]
        now = common.now_ms()
        purge_after = now + const.TRASH_RETENTION_MS
        done_paths: list[str] = []
        for dir_path in batch:
            if budget.expired():
                break
            try:
                meta, _etag = common.dir_meta(owner, dir_path)
                if meta is not None:
                    meta["deleted_by"] = owner
                    common.write_dir_meta(
                        owner,
                        dir_path,
                        meta,
                        state=const.TARGET_TRASHED,
                        trashed_at=now,
                        purge_after=purge_after,
                    )
            except Exception:  # noqa: BLE001
                failed.append(dir_path)
            processed += 1
            done_paths.append(dir_path)
        _mark(attempts, done_paths)
        remaining_metas = _list_dir_meta_keys(owner, path)
        if _pending(remaining_metas, attempts):
            return processed, failed, False, {"cursor": {"attempts": attempts, "phase": "dirs"}}
    return processed, failed, True, {"cursor": {"attempts": attempts, "phase": "dirs"}}


def _delete_dir_note_ids(owner: str, path: str) -> list[str]:
    rows = common.read_index_rows(owner, missing_ok=True)
    return [
        note_id
        for note_id, row in rows.items()
        if row.get("state") == const.TARGET_ACTIVE and _under(str(row.get("category_path") or ""), path)
    ]


def _job_delete_dir(owner: str, job: Mapping[str, Any], cursor: Any, budget: _Budget) -> tuple[int, list[str], bool, dict[str, Any]]:
    """永久删除笔记本：笔记不进回收站，直接清理正文、版本、图片与共享。"""
    scope = job.get("scope") or {}
    path = str((scope.get("paths") or [""])[0] or "")
    attempts = _attempts(cursor)
    note_ids = _delete_dir_note_ids(owner, path)
    pending = _pending(note_ids, attempts)
    processed = 0
    failed: list[str] = []
    freed = 0
    if pending:
        batch = pending[:BATCH]
        refs_doc = common.read_refs(owner)
        done_ids: list[str] = []
        for note_id in batch:
            if budget.expired():
                break
            try:
                freed += _purge_one(owner, note_id, refs_doc)
            except Exception:  # noqa: BLE001
                failed.append(note_id)
            processed += 1
            done_ids.append(note_id)
        if done_ids:
            common.write_refs(owner, refs_doc)
        _mark(attempts, done_ids)
        if _pending(note_ids, attempts):
            return processed, failed, False, {"cursor": {"attempts": attempts}}
    result = dict(job.get("result") or {})
    result["deleted"] = int(result.get("deleted") or 0) + processed - len(failed)
    result["freed_bytes"] = int(result.get("freed_bytes") or 0) + freed
    result["cursor"] = {"attempts": attempts}
    if not failed:
        if budget.expired():
            return processed, failed, False, result
        for dir_path in _list_dir_meta_keys(owner, path):
            common.delete_dir_meta(owner, dir_path)
        result["shares_revoked"] = _revoke_shares_for_purge(owner, job)
    return processed, failed, True, result


def _restore_dir_occupied(owner: str, path: str) -> bool:
    parent = path.rsplit("/", 1)[0] if "/" in path else ""
    leaf = path.rsplit("/", 1)[-1]
    if common.dir_exists(owner, path):
        return True
    return common.head(common.note_key(owner, parent, leaf)) is not None


def _unique_restore_base(owner: str, base: str) -> str:
    if not _restore_dir_occupied(owner, base):
        return base
    parent = base.rsplit("/", 1)[0] if "/" in base else ""
    leaf = base.rsplit("/", 1)[-1]
    for attempt in range(1, const.MAX_SLUG_RETRIES + 1):
        name = f"{leaf[: const.MAX_SEGMENT_LEN - len(str(attempt)) - 1]}-{attempt}"
        candidate = f"{parent}/{name}" if parent else name
        if not _restore_dir_occupied(owner, candidate):
            return candidate
    raise common.ApiError(409, "DIR_EXISTS")


def _job_restore_dir(owner: str, job: Mapping[str, Any], cursor: Any, budget: _Budget) -> tuple[int, list[str], bool, dict[str, Any]]:
    scope = job.get("scope") or {}
    kind = str(scope.get("kind") or "note")
    target_override = scope.get("target_path")
    target_override = str(target_override) if target_override else None
    attempts = _attempts(cursor)
    processed = 0
    failed: list[str] = []

    def _restore_one(note_id: str, base_path: str | None, dest_base: str | None = None) -> None:
        obj = common.get_object(common.trash_key(owner, note_id), missing_ok=True)
        if obj is None:
            return
        frontmatter, body = common.document_from_bytes(obj["body"])
        original_category = str(frontmatter.get("original_category") or frontmatter.get("category") or "")
        if dest_base is None:
            category = original_category
        else:
            root = base_path or ""
            relative = original_category[len(root) :].strip("/") if root and _under(original_category, root) else ""
            category = f"{dest_base}/{relative}" if relative else dest_base
        _ensure_dir(owner, category, owner)
        title = str(frontmatter.get("title") or const.DEFAULT_SLUG)
        slug = common.ensure_unique_name(owner, category, common.slugify(title), False)
        restored_fm = dict(frontmatter)
        for field in ("trashed_at", "purge_after", "original_category", "original_slug"):
            restored_fm.pop(field, None)
        restored_fm["category"] = category
        restored_fm["slug"] = slug
        restored_fm["schema_version"] = const.SCHEMA_VERSION
        key = common.note_key(owner, category, slug)
        _write_note(owner, key, restored_fm, body, if_none_match=True)
        common.put_note_map(
            owner,
            note_id,
            {
                "schema_version": const.SCHEMA_VERSION,
                "note_id": note_id,
                "key": key,
                "category_path": category,
                "slug": slug,
                "state": const.TARGET_ACTIVE,
                "updated_at": common.now_ms(),
            },
        )
        _restore_assets_for_note(owner, note_id, body)
        _update_index(owner, note_id, restored_fm, {"note_id": note_id, "slug": slug, "category_path": category}, const.TARGET_ACTIVE, size_bytes=len(body.encode("utf-8")))
        common.write_search_upsert(
            owner,
            note_id,
            str(restored_fm.get("title") or ""),
            list(restored_fm.get("tags") or []),
            body,
        )
        if restored_fm.get("public_token"):
            common.write_public_search_upsert(
                note_id,
                str(restored_fm.get("title") or ""),
                list(restored_fm.get("tags") or []),
                body,
            )
        common.delete(common.trash_key(owner, note_id))

    if kind == "note":
        note_ids = [str(v) for v in (scope.get("note_ids") or [])]
        pending = _pending(note_ids, attempts)
        batch = pending[:BATCH]
        done_ids: list[str] = []
        for note_id in batch:
            if budget.expired():
                break
            try:
                _restore_one(note_id, None)
            except Exception:  # noqa: BLE001
                failed.append(note_id)
            processed += 1
            done_ids.append(note_id)
        _mark(attempts, done_ids)
        done = not _pending(note_ids, attempts)
        return processed, failed, done, {"cursor": {"attempts": attempts, "phase": "note"}}

    path = str((scope.get("paths") or [""])[0] or "")
    trashed_dirs = [
        value
        for value in sorted(ddbx.query_trashed_dirs(owner), key=lambda item: str(item.get("path") or ""))
        if str(value.get("path") or "") and _under(str(value.get("path") or ""), path)
    ]
    restore_base = str(cursor.get("restore_base") or "") if isinstance(cursor, dict) else ""
    if not restore_base:
        desired_base = target_override if target_override is not None else path
        has_root_dir = any(str(value.get("path") or "") == path for value in trashed_dirs)
        restore_base = _unique_restore_base(owner, desired_base) if has_root_dir else desired_base

    trash_notes: list[str] = []
    for item in common.list_all(common.user_key(owner, const.TRASH)):
        if not item["key"].endswith(".md"):
            continue
        obj = common.get_object(item["key"], missing_ok=True)
        if obj is None:
            continue
        frontmatter, _body = common.document_from_bytes(obj["body"])
        original = str(frontmatter.get("original_category") or "")
        if _under(original, path):
            trash_notes.append(str(frontmatter.get("note_id") or item["key"].rsplit("/", 1)[-1][:-3]))
    pending = _pending(trash_notes, attempts)
    if pending:
        batch = pending[:BATCH]
        done_ids = []
        for note_id in batch:
            if budget.expired():
                break
            try:
                _restore_one(note_id, path, restore_base)
            except Exception:  # noqa: BLE001
                failed.append(note_id)
            processed += 1
            done_ids.append(note_id)
        _mark(attempts, done_ids)
        remaining = [note_id for note_id in trash_notes if common.head(common.trash_key(owner, note_id)) is not None]
        if _pending(remaining, attempts):
            return processed, failed, False, {"cursor": {"attempts": attempts, "phase": "notes", "restore_base": restore_base}}
        if budget.expired():
            return processed, failed, False, {"cursor": {"attempts": attempts, "phase": "notes", "restore_base": restore_base}}
    elif trash_notes:
        return processed, failed, True, {"cursor": {"attempts": attempts, "phase": "notes", "restore_base": restore_base}}

    pending_dirs = _pending([str(value.get("path") or "") for value in trashed_dirs], attempts)
    if pending_dirs:
        batch_paths = pending_dirs[:BATCH]
        by_path = {str(value.get("path") or ""): value for value in trashed_dirs}
        done_dirs: list[str] = []
        for original in batch_paths:
            if budget.expired():
                break
            value = by_path.get(original)
            if value is None:
                continue
            relative = original[len(path) :].strip("/") if path and _under(original, path) else ""
            new_path = f"{restore_base}/{relative}" if relative else restore_base
            done_dirs.append(original)
            try:
                _ensure_dir(owner, new_path, owner)
                restored = dict(value)
                restored["path"] = new_path
                restored["name"] = new_path.rsplit("/", 1)[-1]
                restored["updated_at"] = common.now_ms()
                restored["schema_version"] = const.SCHEMA_VERSION
                common.write_dir_meta(owner, new_path, restored, state=const.TARGET_ACTIVE)
                if original != new_path:
                    common.delete_dir_meta(owner, original)
            except Exception:  # noqa: BLE001
                failed.append(original)
                continue
            processed += 1
        _mark(attempts, done_dirs)
        remaining_dirs = [
            str(value.get("path") or "")
            for value in ddbx.query_trashed_dirs(owner)
            if str(value.get("path") or "") and _under(str(value.get("path") or ""), path)
        ]
        if _pending(remaining_dirs, attempts):
            return processed, failed, False, {"cursor": {"attempts": attempts, "phase": "dirs", "restore_base": restore_base}}
        if remaining_dirs:
            return processed, failed, True, {"cursor": {"attempts": attempts, "phase": "dirs", "restore_base": restore_base}}
    return processed, failed, True, {"cursor": {"attempts": attempts, "phase": "dirs", "restore_base": restore_base}}



def _purge_note_ids(owner: str, job: Mapping[str, Any]) -> list[str]:
    scope = job.get("scope") or {}
    kind = str(scope.get("kind") or "notes")
    if kind == "notes":
        return [str(value) for value in (scope.get("note_ids") or [])]
    paths = [str(value) for value in (scope.get("paths") or []) if value]
    result: list[str] = []
    for item in common.list_all(common.user_key(owner, const.TRASH)):
        if not item["key"].endswith(".md"):
            continue
        obj = common.get_object(item["key"], missing_ok=True)
        if obj is None:
            continue
        frontmatter, _body = common.document_from_bytes(obj["body"])
        category = str(frontmatter.get("original_category") or "")
        if kind == "all" or any(_under(category, path) for path in paths):
            result.append(str(frontmatter.get("note_id") or item["key"].rsplit("/", 1)[-1][:-3]))
    return result


def _purge_one(owner: str, note_id: str, refs_doc: dict[str, Any]) -> int:
    freed = 0
    active_body = ""
    active_fm: dict[str, Any] = {}
    pointer = common.get_note_map(owner, note_id)
    if pointer and pointer.get("state") == const.TARGET_ACTIVE:
        obj = common.get_object(str(pointer.get("key") or ""), missing_ok=True)
        if obj:
            freed += len(obj["body"])
            try:
                active_fm, active_body = common.document_from_bytes(obj["body"])
                common.write_search_delete(
                    owner,
                    note_id,
                    str(active_fm.get("title") or ""),
                    list(active_fm.get("tags") or []),
                    active_body,
                )
                if active_fm.get("public_token"):
                    common.write_public_search_delete(
                        note_id,
                        str(active_fm.get("title") or ""),
                        list(active_fm.get("tags") or []),
                        active_body,
                    )
            except Exception:  # noqa: BLE001 - 正文损坏也继续删除
                active_body = ""
        common.delete(str(pointer.get("key") or ""))
    versions = common.list_all(common.versions_prefix(owner, note_id))
    if versions:
        freed += sum(item["size"] for item in versions)
        common.delete_many([item["key"] for item in versions])
    trash_obj = common.get_object(common.trash_key(owner, note_id), missing_ok=True)
    if trash_obj:
        freed += len(trash_obj["body"])
    common.delete(common.trash_key(owner, note_id))
    body_text = ""
    purge_fm: dict[str, Any] = {}
    if trash_obj:
        try:
            purge_fm, body_text = common.document_from_bytes(trash_obj["body"])
            common.write_search_delete(
                owner,
                note_id,
                str(purge_fm.get("title") or ""),
                list(purge_fm.get("tags") or []),
                body_text,
            )
            if purge_fm.get("public_token"):
                common.write_public_search_delete(
                    note_id,
                    str(purge_fm.get("title") or ""),
                    list(purge_fm.get("tags") or []),
                    body_text,
                )
        except Exception:  # noqa: BLE001
            body_text = ""
    body_text = body_text or active_body
    public_token = str(purge_fm.get("public_token") or active_fm.get("public_token") or "")
    if public_token:
        common.revoke_publink(owner, public_token)
    refs = refs_doc.setdefault("refs", {})
    for asset_id in dict.fromkeys(common.asset_placeholders(body_text)):
        note_ids = [str(value) for value in (refs.get(asset_id) or []) if value != note_id]
        if note_ids:
            refs[asset_id] = note_ids
            continue
        meta, _etag = common.asset_meta(owner, asset_id)
        if meta:
            storage_key = str(meta.get("storage_key") or "")
            if storage_key:
                head = common.head(storage_key)
                if head:
                    freed += int(head.get("content_length") or 0)
                common.delete(storage_key)
            common.delete(common.asset_meta_key(owner, asset_id))
        refs.pop(asset_id, None)
    for item in common.list_all(common.user_key(owner, f"{const.ASSETS_TRASH}{note_id}/")):
        common.delete(item["key"])
    common.delete_note_map(owner, note_id)
    common.mark_index_deleted(owner, note_id)
    return freed


def _revoke_shares_for_purge(owner: str, job: Mapping[str, Any]) -> int:
    """撤销指向已彻底删除内容的共享，并刷新收件箱。"""

    scope = job.get("scope") or {}
    kind = str(scope.get("kind") or "notes")
    note_ids = {str(value) for value in (scope.get("note_ids") or [])}
    paths = [str(value) for value in (scope.get("paths") or []) if value]
    now = common.now_ms()
    revoked = 0
    for record in common.list_outgoing_shares(owner):
        if record.get("status") != const.TARGET_ACTIVE:
            continue
        should_revoke = False
        if kind == "all":
            should_revoke = True
        elif record.get("target_type") == "note":
            target_note_id = str(record.get("target_note_id") or "")
            if target_note_id in note_ids:
                should_revoke = True
            elif kind == "dir" and common.get_note_map(owner, target_note_id) is None:
                should_revoke = True
        elif record.get("target_type") == "dir" and kind == "dir":
            target_dir = str(record.get("target_dir") or "")
            if any(_under(target_dir, path) for path in paths):
                should_revoke = True
        if not should_revoke:
            continue
        if common.revoke_share_record(record, owner, now):
            revoked += 1
    return revoked


def _job_purge(owner: str, job: Mapping[str, Any], cursor: Any, budget: _Budget) -> tuple[int, list[str], bool, dict[str, Any]]:
    attempts = _attempts(cursor)
    note_ids = _purge_note_ids(owner, job)
    pending = _pending(note_ids, attempts)
    processed = 0
    failed: list[str] = []
    freed = 0
    if pending:
        batch = pending[:BATCH]
        refs_doc = common.read_refs(owner)
        done_ids: list[str] = []
        for note_id in batch:
            if budget.expired():
                break
            try:
                freed += _purge_one(owner, note_id, refs_doc)
            except Exception:  # noqa: BLE001
                failed.append(note_id)
            processed += 1
            done_ids.append(note_id)
        if done_ids:
            common.write_refs(owner, refs_doc)
        _mark(attempts, done_ids)
    remaining = [
        note_id for note_id in _purge_note_ids(owner, job)
        if common.head(common.trash_key(owner, note_id)) is not None
    ]
    done = not _pending(remaining, attempts)
    result = dict(job.get("result") or {})
    result["purged"] = int(result.get("purged") or 0) + processed - len(failed)
    result["freed_bytes"] = int(result.get("freed_bytes") or 0) + freed
    result["cursor"] = {"attempts": attempts}
    if done and not failed:
        if budget.expired():
            return processed, failed, False, result
        scope = job.get("scope") or {}
        paths = [str(value) for value in (scope.get("paths") or []) if value]
        if scope.get("kind") == "all":
            ddbx.delete_trashed_dirs(owner)
        elif paths:
            for value in ddbx.query_trashed_dirs(owner):
                dir_path = str(value.get("path") or "")
                if dir_path and any(_under(dir_path, path) for path in paths):
                    common.delete_dir_meta(owner, dir_path)
        result["shares_revoked"] = _revoke_shares_for_purge(owner, job)
    return processed, failed, done, result


_DELETE_USER_COUNT_KEYS = ("objects", "notes", "dirs", "shares", "jobs")


def _delete_user_counts(cursor: Any) -> dict[str, int]:
    if isinstance(cursor, dict) and isinstance(cursor.get("counts"), dict):
        return {key: int(cursor["counts"].get(key) or 0) for key in _DELETE_USER_COUNT_KEYS}
    return {key: 0 for key in _DELETE_USER_COUNT_KEYS}


def _job_delete_user(owner: str, job: Mapping[str, Any], cursor: Any, budget: _Budget) -> tuple[int, list[str], bool, dict[str, Any]]:
    job_id = str(job.get("job_id") or "")
    phase = str(cursor.get("phase") or "objects") if isinstance(cursor, dict) else "objects"
    phase_order = ("objects", "notes", "dirs", "shares", "jobs", "finish")
    if phase not in phase_order:
        phase = "objects"
    counts = _delete_user_counts(cursor)
    exclude = {common.job_key(owner, job_id), common.lock_key_file(owner, common.lock_key("delete_user", owner))}
    legacy_locks = common.user_key(owner, const.LOCKS)

    def _object_keys() -> list[str]:
        items = common.list_all(common.user_prefix(owner)) + common.list_all(common.export_prefix(owner))
        return [
            item["key"]
            for item in items
            if item["key"] not in exclude and not item["key"].startswith(legacy_locks)
        ]

    while phase != "finish":
        if budget.expired():
            return 0, [], False, {"cursor": {"phase": phase, "counts": counts}}
        if phase == "objects":
            keys = _object_keys()
            if budget.expired():
                return 0, [], False, {"cursor": {"phase": phase, "counts": counts}}
            if keys:
                batch = keys[:BATCH]
                common.delete_many(batch)
                counts["objects"] += len(batch)
                return len(batch), [], False, {"cursor": {"phase": "objects", "counts": counts}}
            phase = "notes"
            continue
        if phase == "notes":
            deleted = ddb.delete_notes_for_owner_batch(owner, BATCH)
        elif phase == "dirs":
            deleted = ddbx.delete_dirs_for_owner_batch(owner, BATCH)
        elif phase == "shares":
            deleted = ddbx.delete_shares_for_user_batch(owner, BATCH)
        else:  # phase == "jobs"
            deleted = ddbx.delete_jobs_for_owner_batch(
                owner,
                current_job_id=job_id,
                current_lock_key=common.lock_key("delete_user", owner),
                limit=BATCH,
            )
        if deleted:
            counts[phase] += deleted
            return deleted, [], False, {"cursor": {"phase": phase, "counts": counts}}
        phase = phase_order[phase_order.index(phase) + 1]

    if budget.expired():
        return 0, [], False, {"cursor": {"phase": "finish", "counts": counts}}

    # 收尾：公开链接与收件箱 → users 辅助项 → AdminDeleteUser → 最后删除 REGISTRY 行
    owner_doc, _etag = common.get_json(common.publish_owner_key(owner), missing_ok=True)
    if isinstance(owner_doc, dict):
        for token in owner_doc.get("tokens") or []:
            if budget.expired():
                return 0, [], False, {"cursor": {"phase": "finish", "counts": counts}}
            value = token.get("token") if isinstance(token, dict) else token
            if value:
                common.delete(common.publish_key(str(value)))
    common.delete(common.publish_owner_key(owner))

    row = common.registry_row(owner) or {}
    username = str(row.get("username") or "")
    username_lower = str(row.get("username_lower") or username.lower())
    ddbx.delete_all_file_items(owner)
    ddbx.delete_profile_item(owner)
    if username_lower:
        ddbx.delete_username_item(username_lower)
    if username:
        try:
            common.cognito().admin_delete_user(UserPoolId=common.user_pool_id(), Username=username)
        except Exception as exc:  # noqa: BLE001
            code = str((getattr(exc, "res" + "ponse", {}).get("Error") or {}).get("Code") or "")
            if code != "UserNotFoundException":
                raise
    common.delete_registry_row(owner)
    result = {
        "deleted": True,
        "objects_deleted": counts["objects"],
        "notes_deleted": counts["notes"],
        "dirs_deleted": counts["dirs"],
        "shares_deleted": counts["shares"],
        "jobs_deleted": counts["jobs"],
        "cursor": {"phase": "finish", "counts": counts},
    }
    return 0, [], True, result


def _export_zip_prefix(owner: str, job_id: str) -> str:
    return f"{common.export_prefix(owner)}{job_id}/_zip/"


def _export_pending_key(prefix: str, seq: int) -> str:
    return f"{prefix}pending-{seq:06d}.bin"


def _export_batch_key(prefix: str, seq: int) -> str:
    return f"{prefix}batch-{seq:06d}.json"


def _export_assets_key(prefix: str, seq: int) -> str:
    return f"{prefix}assets-{seq:06d}.json"


def _zip_dos_datetime(when: float | None = None) -> tuple[int, int]:
    local = time.localtime(when if when is not None else time.time())
    year = max(int(local.tm_year), 1980)
    dos_time = (int(local.tm_hour) << 11) | (int(local.tm_min) << 5) | (int(local.tm_sec) // 2)
    dos_date = ((year - 1980) << 9) | (int(local.tm_mon) << 5) | int(local.tm_mday)
    return dos_time, dos_date


def _zip_local_entry(archive_path: str, data: bytes, offset: int, dos_time: int, dos_date: int) -> tuple[bytes, list[Any]]:
    """构造 ZIP local file header + 文件名 + raw deflate 数据，返回字节与 central directory 元数据。"""
    name_bytes = archive_path.encode("utf-8")
    crc = zlib.crc32(data) & 0xFFFFFFFF
    compressor = zlib.compressobj(level=zlib.Z_DEFAULT_COMPRESSION, method=zlib.DEFLATED, wbits=-15)
    compressed = compressor.compress(data) + compressor.flush()
    if (
        len(compressed) > ZIP_MAX_UINT32
        or len(data) > ZIP_MAX_UINT32
        or offset + 30 + len(name_bytes) + len(compressed) > ZIP_MAX_UINT32
    ):
        raise RuntimeError("export_too_large")
    header = struct.pack(
        "<IHHHHHIIIHH",
        0x04034B50,
        20,
        0x0800,
        8,
        dos_time,
        dos_date,
        crc,
        len(compressed),
        len(data),
        len(name_bytes),
        0,
    )
    entry = [archive_path, crc, len(compressed), len(data), offset, dos_time, dos_date]
    return header + name_bytes + compressed, entry


def _zip_central_entry(entry: Sequence[Any]) -> bytes:
    archive_path, crc, csize, usize, offset, dos_time, dos_date = entry
    name_bytes = str(archive_path).encode("utf-8")
    return struct.pack(
        "<IHHHHHHIIIHHHHHII",
        0x02014B50,
        20,
        20,
        0x0800,
        8,
        int(dos_time),
        int(dos_date),
        int(crc),
        int(csize),
        int(usize),
        len(name_bytes),
        0,
        0,
        0,
        0,
        0,
        int(offset),
    ) + name_bytes


def _zip_eocd(entry_count: int, cd_size: int, cd_offset: int) -> bytes:
    if entry_count > ZIP_MAX_ENTRIES or cd_size > ZIP_MAX_UINT32 or cd_offset > ZIP_MAX_UINT32:
        raise RuntimeError("export_too_large")
    return struct.pack("<IHHHHIIH", 0x06054B50, 0, 0, entry_count, entry_count, cd_size, cd_offset, 0)


def _export_note_ids(owner: str, scope: Mapping[str, Any]) -> list[str]:
    note_ids = [str(value) for value in (scope.get("note_ids") or [])]
    if not note_ids:
        paths = [str(value) for value in (scope.get("paths") or []) if value]
        recursive = bool(scope.get("recursive"))
        prefix = common.notes_prefix(owner, paths[0] if paths else "")
        for item in common.list_all(prefix):
            if not item["key"].endswith(".md"):
                continue
            obj = common.get_object(item["key"], missing_ok=True)
            if obj is None:
                continue
            frontmatter, _body = common.document_from_bytes(obj["body"])
            category = str(frontmatter.get("category") or "")
            matched = any(_under(category, path) if recursive else category == path for path in paths) if paths else (category == "" if not recursive else True)
            if matched:
                note_ids.append(str(frontmatter.get("note_id") or ""))
    return [value for value in dict.fromkeys(note_ids) if value]


def _export_finalize(
    owner: str,
    state: Mapping[str, Any],
    bundle_key: str,
    manifest_key: str,
    zip_prefix: str,
    tags: Mapping[str, str],
    budget: _Budget,
) -> tuple[int, list[str], bool, dict[str, Any]]:
    if budget.expired():
        return 0, [], False, {"cursor": dict(state)}
    # 上次可能已完成 complete 但任务进度未写回：bundle 已存在时只需补写 manifest 与清理临时对象。
    already_done = common.head(bundle_key) is not None
    if not already_done:
        upload_id = str(state.get("upload_id") or "")
        seq = int(state.get("seq") or 0)
        offset = int(state.get("offset") or 0)
        parts = [[int(part[0]), str(part[1])] for part in (state.get("parts") or [])]

        central = bytearray()
        entry_count = 0
        for number in range(1, seq + 1):
            if budget.expired():
                return 0, [], False, {"cursor": dict(state)}
            meta, _etag = common.get_json(_export_batch_key(zip_prefix, number), missing_ok=True)
            if not isinstance(meta, dict):
                raise RuntimeError("export_batch_missing")
            for entry in meta.get("entries") or []:
                central.extend(_zip_central_entry(entry))
                entry_count += 1
        central_size = len(central)
        if entry_count > ZIP_MAX_ENTRIES or offset > ZIP_MAX_UINT32 or central_size > ZIP_MAX_UINT32 or offset + central_size + 22 > ZIP_MAX_UINT32:
            raise RuntimeError("export_too_large")
        eocd = _zip_eocd(entry_count, central_size, offset)
        pending = common.get_bytes(_export_pending_key(zip_prefix, seq), missing_ok=True) if seq > 0 else b""
        payload = bytes(pending or b"") + bytes(central) + eocd
        if budget.expired():
            return 0, [], False, {"cursor": dict(state)}

        try:
            part_number = len(parts) + 1
            part_response = common.s3().upload_part(
                Bucket=common.bucket(),
                Key=bundle_key,
                UploadId=upload_id,
                PartNumber=part_number,
                Body=payload,
            )
            parts.append([part_number, str(part_response.get("ETag") or "")])
            common.s3().complete_multipart_upload(
                Bucket=common.bucket(),
                Key=bundle_key,
                UploadId=upload_id,
                MultipartUpload={"Parts": [{"PartNumber": int(n), "ETag": str(e)} for n, e in parts]},
            )
        except Exception:
            # 并发/重试场景下 bundle 已存在，按已完成继续写 manifest/清理。
            if common.head(bundle_key) is None:
                raise

    manifest_entries = int(state.get("plan_len") or 0)
    if manifest_entries <= 0:
        plan_doc, _etag = common.get_json(f"{zip_prefix}plan.json", missing_ok=True)
        if isinstance(plan_doc, list):
            manifest_entries = len(plan_doc)
    common.put_json(
        manifest_key,
        {
            "schema_version": const.SCHEMA_VERSION,
            "entries": manifest_entries,
            "total_bytes": int(state.get("bytes") or 0),
            "failed": 0,
            "created_at": common.now_ms(),
        },
        tags=tags,
        cache_control="private, no-store",
    )
    try:
        leftover = [item["key"] for item in common.list_all(zip_prefix)]
        if leftover:
            common.delete_many(leftover)
    except Exception:  # noqa: BLE001 - 临时对象由生命周期兜底清理
        pass
    return 0, [], True, {"exported": int(state.get("exported") or 0), "bytes": int(state.get("bytes") or 0)}


def _job_export(owner: str, job: Mapping[str, Any], cursor: Any, budget: _Budget) -> tuple[int, list[str], bool, dict[str, Any]]:
    state = dict(cursor) if isinstance(cursor, dict) else {}
    job_id = str(job.get("job_id") or "")
    scope = job.get("scope") or {}
    bundle_key = common.export_bundle_key(owner, job_id)
    manifest_key = common.export_manifest_key(owner, job_id)
    zip_prefix = _export_zip_prefix(owner, job_id)
    tags = {const.TAG_RETENTION_KEY: const.TAG_RETENTION_1D}
    upload_id = str(state.get("upload_id") or "")
    try:
        if str(state.get("phase") or "") == "finalize":
            return _export_finalize(owner, state, bundle_key, manifest_key, zip_prefix, tags, budget)
        if not upload_id:
            if budget.expired():
                return 0, [], False, {"cursor": state or None}
            note_ids = _export_note_ids(owner, scope)
            common.put_json(f"{zip_prefix}plan.json", note_ids, tags=tags, cache_control="private, no-store")
            response = common.s3().create_multipart_upload(
                Bucket=common.bucket(),
                Key=bundle_key,
                ContentType="application/zip",
                CacheControl="private, no-store",
                Tagging="&".join(f"{quote(str(k))}={quote(str(v))}" for k, v in tags.items()),
            )
            upload_id = str(response.get("UploadId") or "")
            if not upload_id:
                raise RuntimeError("export_upload_init_failed")
            state = {
                "phase": "pack",
                "upload_id": upload_id,
                "parts": [],
                "offset": 0,
                "seq": 0,
                "index": 0,
                "exported": 0,
                "bytes": 0,
                "assets_seq": 0,
                "plan_len": len(note_ids),
            }
        else:
            plan_doc, _etag = common.get_json(f"{zip_prefix}plan.json", missing_ok=True)
            if isinstance(plan_doc, list):
                note_ids = [str(value) for value in plan_doc]
            else:
                note_ids = _export_note_ids(owner, scope)
                common.put_json(f"{zip_prefix}plan.json", note_ids, tags=tags, cache_control="private, no-store")
            if budget.expired():
                return 0, [], False, {"cursor": state}

        root_path = str((scope.get("paths") or [""])[0] or "")
        seq = int(state.get("seq") or 0)
        index = int(state.get("index") or 0)
        exported = int(state.get("exported") or 0)
        total_bytes = int(state.get("bytes") or 0)
        offset = int(state.get("offset") or 0)
        parts = [[int(part[0]), str(part[1])] for part in (state.get("parts") or [])]
        assets_seq = int(state.get("assets_seq") or 0)
        pending = bytearray(common.get_bytes(_export_pending_key(zip_prefix, seq), missing_ok=True) or b"" if seq > 0 else b"")
        added: set[str] = set()
        if assets_seq > 0:
            assets_doc, _etag = common.get_json(_export_assets_key(zip_prefix, assets_seq), missing_ok=True)
            if isinstance(assets_doc, list):
                added = {str(value) for value in assets_doc}
        new_entries: list[list[Any]] = []
        new_assets: list[str] = []
        processed = 0
        limit = min(len(note_ids), index + BATCH)
        dos_time, dos_date = _zip_dos_datetime()

        def flush_pending() -> None:
            nonlocal pending
            if len(pending) < ZIP_PART_SIZE:
                return
            part_number = len(parts) + 1
            part_response = common.s3().upload_part(
                Bucket=common.bucket(),
                Key=bundle_key,
                UploadId=upload_id,
                PartNumber=part_number,
                Body=bytes(pending),
            )
            parts.append([part_number, str(part_response.get("ETag") or "")])
            pending = bytearray()

        while index < limit:
            if budget.expired():
                break
            note_id = note_ids[index]
            index += 1
            processed += 1
            note = common.get_note(owner, note_id)
            if note is None:
                continue
            _pointer, frontmatter, body, _text, _etag = note
            category = str(frontmatter.get("category") or "")
            depth = len(category.split("/")) if category else 0
            files: list[tuple[str, str]] = []

            def resolver(asset_id: str) -> str | None:
                meta, _etag = common.asset_meta(owner, asset_id)
                if not meta:
                    return None
                filename = common.safe_filename(str(meta.get("filename") or "file"))
                rel = f"{meta.get('note_id')}/{asset_id}/{filename}"
                files.append((f"public/{rel}", str(meta.get("storage_key") or "")))
                return f"{'../' * depth}public/{rel}"

            content = common.replace_asset_placeholders(body, resolver)
            relative = category[len(root_path) + 1 :] if root_path and category.startswith(root_path + "/") else category
            slug = str(frontmatter.get("slug") or note_id)
            archive_path = f"{relative}/{slug}.md" if relative else f"{slug}.md"
            # 导出只写正文，不带 YAML Frontmatter。
            data = content.encode("utf-8")
            header_bytes, entry = _zip_local_entry(archive_path, data, offset, dos_time, dos_date)
            pending.extend(header_bytes)
            offset += len(header_bytes)
            new_entries.append(entry)
            total_bytes += len(data)
            exported += 1
            flush_pending()
            for zip_name, storage_key in files:
                if zip_name in added or not storage_key:
                    continue
                obj = common.get_object(storage_key, missing_ok=True)
                if obj is None:
                    continue
                asset_data = obj["body"]
                header_bytes, entry = _zip_local_entry(zip_name, asset_data, offset, dos_time, dos_date)
                pending.extend(header_bytes)
                offset += len(header_bytes)
                new_entries.append(entry)
                total_bytes += len(asset_data)
                added.add(zip_name)
                new_assets.append(zip_name)
                flush_pending()

        if processed > 0:
            new_seq = seq + 1
            common.put_json(_export_batch_key(zip_prefix, new_seq), {"entries": new_entries, "assets": new_assets}, tags=tags, cache_control="private, no-store")
            common.put_bytes(_export_pending_key(zip_prefix, new_seq), bytes(pending), "application/octet-stream", tags=tags, cache_control="private, no-store")
            if new_assets:
                common.put_json(_export_assets_key(zip_prefix, new_seq), sorted(added), tags=tags, cache_control="private, no-store")
                assets_seq = new_seq
            seq = new_seq
        new_state = {
            "phase": "finalize" if index >= len(note_ids) else "pack",
            "upload_id": upload_id,
            "parts": parts,
            "offset": offset,
            "seq": seq,
            "index": index,
            "exported": exported,
            "bytes": total_bytes,
            "assets_seq": assets_seq,
            "plan_len": len(note_ids),
        }
        return processed, [], False, {"cursor": new_state, "exported": exported, "bytes": total_bytes}
    except Exception:
        if upload_id:
            try:
                common.s3().abort_multipart_upload(Bucket=common.bucket(), Key=bundle_key, UploadId=upload_id)
            except Exception:  # noqa: BLE001
                pass
        try:
            leftover = [item["key"] for item in common.list_all(zip_prefix)]
            if leftover:
                common.delete_many(leftover)
        except Exception:  # noqa: BLE001
            pass
        raise


# ---------------------------------------------------------------------------
# 入口
# ---------------------------------------------------------------------------


def _rebuild_note_keys(owner: str) -> list[str]:
    keys = [item["key"] for item in common.list_all(common.notes_prefix(owner)) if item["key"].endswith(".md")]
    keys += [item["key"] for item in common.list_all(common.user_key(owner, const.TRASH)) if item["key"].endswith(".md")]
    keys.sort()
    return keys


def _rebuild_reset_user(owner: str) -> None:
    """scan 起点：清掉 DDB 笔记索引、refs、回收站目录与用户搜索索引，等待从 S3 正文重扫。"""

    common.clear_ddb_notes(owner)
    common.write_refs(owner, {"schema_version": const.SCHEMA_VERSION, "updated_at": common.now_ms(), "refs": {}})
    ddbx.delete_trashed_dirs(owner)
    # 旧 base/段可能携带历史 snippet 列或过期 posting，重建先清空该用户整个 search/ 前缀
    search_keys = [item["key"] for item in common.list_all(common.search_prefix(owner))]
    if search_keys:
        common.delete_many(search_keys)


def _reset_public_index() -> None:
    """全量重建时清空全局公开索引（base 分片、段、水位）。"""

    segments = [item["key"] for item in common.list_all(common.public_index_segments_prefix())]
    if segments:
        common.delete_many(segments)
    base = [item["key"] for item in common.list_all(f"{const.PUBLIC_INDEX}base/")]
    if base:
        common.delete_many(base)
    common.delete(common.public_index_compaction_key())


def _note_share_counts(owner: str) -> dict[str, int]:
    counts: dict[str, int] = {}
    for record in common.list_outgoing_shares(owner):
        if record.get("status") != const.TARGET_ACTIVE or record.get("target_type") != "note":
            continue
        note_id = str(record.get("target_note_id") or "")
        if note_id:
            counts[note_id] = counts.get(note_id, 0) + 1
    return counts


def _rebuild_scan_batch(
    owner: str, keys: list[str], budget: _Budget | None = None
) -> tuple[int, dict[str, list[str]], dict[str, Any], list[dict[str, Any]], list[dict[str, Any]], int, list[str], int]:
    refs_acc: dict[str, list[str]] = {}
    dirs_acc: dict[str, Any] = {}
    search_rows: list[dict[str, Any]] = []
    public_rows: list[dict[str, Any]] = []
    scanned = 0
    corrupt = 0
    corrupt_keys: list[str] = []
    consumed = 0
    share_counts = _note_share_counts(owner)
    trash_prefix = common.user_key(owner, const.TRASH)
    for key in keys:
        if budget is not None and budget.expired():
            break
        consumed += 1
        obj = common.get_object(key, missing_ok=True)
        if obj is None:
            continue
        try:
            frontmatter, body = common.document_from_bytes(obj["body"])
        except Exception:  # noqa: BLE001 - 正文损坏：跳过并记入失败清单，不中断整批
            corrupt += 1
            corrupt_keys.append(key)
            continue
        note_id = str(frontmatter.get("note_id") or "")
        if not note_id:
            corrupt += 1
            corrupt_keys.append(key)
            continue
        is_trash = key.startswith(trash_prefix)
        state = const.TARGET_TRASHED if is_trash else const.TARGET_ACTIVE
        slug = str(frontmatter.get("slug") or "")
        category = str(frontmatter.get("category") or "")
        if is_trash:
            category = str(frontmatter.get("original_category") or category)
        common.put_note_map(
            owner,
            note_id,
            {
                "schema_version": const.SCHEMA_VERSION,
                "note_id": note_id,
                "key": key,
                "category_path": category,
                "slug": slug,
                "state": state,
                "updated_at": int(frontmatter.get("updated_at") or common.now_ms()),
            },
        )
        row = common.note_index_row(
            owner,
            {"note_id": note_id, "slug": slug, "category_path": category},
            frontmatter,
            len(obj["body"]),
            active_share_count=share_counts.get(note_id, 0),
            state=state,
            trashed_at=frontmatter.get("trashed_at"),
            links=common.parse_wiki_links(body),
            files=common.parse_file_refs(body),
        )
        common.append_index_row(owner, row)
        for asset_id in dict.fromkeys(common.asset_placeholders(body)):
            note_ids = refs_acc.setdefault(asset_id, [])
            if note_id not in note_ids:
                note_ids.append(note_id)
        has_public_link = bool(frontmatter.get("public_token"))
        title = str(frontmatter.get("title") or "")
        tags = [str(tag) for tag in (frontmatter.get("tags") or [])]
        if is_trash:
            original = str(frontmatter.get("original_category") or "")
            if original:
                deleted_at = int(frontmatter.get("trashed_at") or 0)
                dirs_acc[common.scope_hash(original)] = {
                    "path": original,
                    "deleted_at": deleted_at,
                    "purge_after": int(frontmatter.get("purge_after") or (deleted_at + const.TRASH_RETENTION_MS)),
                }
            if has_public_link:
                public_rows.extend(common.search_postings_rows(note_id, "delete", title, tags, body))
        else:
            search_rows.extend(common.search_postings_rows(note_id, "upsert", title, tags, body))
            if has_public_link:
                public_rows.extend(common.search_postings_rows(note_id, "upsert", title, tags, body))
        scanned += 1
    return scanned, refs_acc, dirs_acc, search_rows, public_rows, corrupt, corrupt_keys, consumed


def _rebuild_flush_batch(
    owner: str,
    refs_acc: Mapping[str, Sequence[str]],
    dirs_acc: Mapping[str, Any],
    search_rows: Sequence[Mapping[str, Any]],
) -> None:
    if refs_acc:
        refs_doc = common.read_refs(owner)
        merged = refs_doc.setdefault("refs", {})
        for asset_id, note_ids in refs_acc.items():
            merged[asset_id] = list(dict.fromkeys(list(merged.get(asset_id) or []) + list(note_ids)))
        refs_doc["updated_at"] = common.now_ms()
        common.write_refs(owner, refs_doc)
    for value in dirs_acc.values():
        if not isinstance(value, Mapping):
            continue
        path = str(value.get("path") or "")
        if not path:
            continue
        deleted_at = int(value.get("deleted_at") or 0)
        purge_after = int(value.get("purge_after") or 0)
        meta = {
            "schema_version": const.SCHEMA_VERSION,
            "path": path,
            "name": path.rsplit("/", 1)[-1],
            "description": None,
            "created_at": deleted_at,
            "updated_at": deleted_at,
            "created_by": owner,
        }
        try:
            # 仅在不存在同名目录项时补建回收站项：active 笔记本（只是其中部分笔记进了回收站）
            # 的原值必须保留，不能被覆盖成 state=trashed。
            common.write_dir_meta(
                owner,
                path,
                meta,
                state=const.TARGET_TRASHED,
                trashed_at=deleted_at,
                purge_after=purge_after,
                if_none_match=True,
            )
        except common.S3Conflict:
            continue
    if search_rows:
        common.write_search_segment(owner, list(search_rows))


def _rebuild_finalize_user(owner: str) -> None:
    """扫描阶段已逐条写入 DDB；这里幂等回写索引并收敛公开链接视图。"""

    rows = common.read_index_rows(owner)
    common.write_index_rows_to_ddb(rows.values())

    tokens: list[dict[str, Any]] = []
    for item in common.list_all(const.PUBLINKS):
        key = item["key"]
        if "/_owners/" in key or not key.endswith(".json"):
            continue
        value, _etag = common.get_json(key, missing_ok=True)
        if isinstance(value, dict) and value.get("owner_uuid") == owner:
            tokens.append({"token": value.get("token"), "note_id": value.get("note_id"), "status": value.get("status")})
    common.put_json(
        common.publish_owner_key(owner),
        {"schema_version": const.SCHEMA_VERSION, "owner_uuid": owner, "updated_at": common.now_ms(), "tokens": tokens},
    )


def _job_rebuild_index(owner: str, job: Mapping[str, Any], cursor: Any, budget: _Budget) -> tuple[int, list[str], bool, dict[str, Any]]:
    cursor = cursor if isinstance(cursor, dict) else {}
    scope = job.get("scope") or {}
    users = cursor.get("users")
    if not isinstance(users, list) or not users:
        if str(scope.get("kind") or "all") == "user" and scope.get("user_uuid"):
            users = [str(scope["user_uuid"])]
        else:
            users = []
            for prefix in common.list_common_prefixes(const.USERS):
                candidate = prefix[len(const.USERS) :].rstrip("/")
                if candidate and not candidate.startswith("_"):
                    users.append(candidate)
        cursor = {**cursor, "users": users, "index": 0, "key_cursor": None}
    index = int(cursor.get("index") or 0)
    key_cursor = cursor.get("key_cursor")

    result_extra: dict[str, Any] = {}
    if not cursor.get("counted"):
        if budget.expired():
            return 0, [], False, {"cursor": cursor}
        total = 0
        for uuid in users:
            if budget.expired():
                return 0, [], False, {"cursor": cursor}
            total += len(_rebuild_note_keys(uuid))
        updated = common.update_job_fields(job, {"total": total})
        if updated is None:
            raise _JobConflict()
        if isinstance(job, dict):
            job.clear()
            job.update(updated)
        if str(scope.get("kind") or "all") == "all":
            _reset_public_index()
        cursor = {**cursor, "counted": True}
        result_extra["total"] = total

    processed = 0
    failed: list[str] = []
    scanned_this_call = 0
    corrupt_this_call = 0
    while processed < BATCH and index < len(users):
        if budget.expired():
            break
        uuid = users[index]
        if key_cursor is None:
            _rebuild_reset_user(uuid)
        keys = [key for key in _rebuild_note_keys(uuid) if key_cursor is None or key > key_cursor]
        if not keys:
            _rebuild_finalize_user(uuid)
            index += 1
            key_cursor = None
            continue
        batch = keys[: BATCH - processed]
        scanned, refs_acc, dirs_acc, search_rows, public_rows, corrupt, corrupt_keys, consumed = _rebuild_scan_batch(
            uuid, batch, budget
        )
        if consumed:
            _rebuild_flush_batch(uuid, refs_acc, dirs_acc, search_rows)
            if public_rows:
                common.write_public_search_segment(public_rows)
            processed += consumed
            scanned_this_call += scanned
            corrupt_this_call += corrupt
            failed.extend(corrupt_keys)
            key_cursor = batch[consumed - 1]
        if consumed < len(batch):
            break

    done = index >= len(users)
    previous = job.get("result") if isinstance(job.get("result"), dict) else {}
    result: dict[str, Any] = {
        "cursor": {"users": users, "index": index, "key_cursor": key_cursor, "counted": True},
        "users_done": index,
        "scanned": int(previous.get("scanned") or 0) + scanned_this_call,
    }
    if corrupt_this_call:
        result["corrupt"] = int(previous.get("corrupt") or 0) + corrupt_this_call
    result.update(result_extra)
    return processed, failed, done, result


def _find_job_owner(job_id: str) -> str | None:
    for prefix in common.list_common_prefixes(const.USERS):
        owner = prefix[len(const.USERS) :].rstrip("/")
        if not owner or owner.startswith("_"):
            continue
        if common.get_job(owner, job_id) is not None:
            return owner
    return None


def _job_lock_value(job: Mapping[str, Any], owner: str) -> str | None:
    job_type = str(job.get("type") or "")
    scope = job.get("scope") or {}
    if job_type == "move_dir":
        return common.lock_key("move_dir", str(scope.get("source_path") or ""))
    if job_type == "trash_dir":
        return common.lock_key("trash_dir", str((scope.get("paths") or [""])[0] or ""))
    if job_type == "delete_dir":
        return common.lock_key("delete_dir", str((scope.get("paths") or [""])[0] or ""))
    if job_type == "restore_dir":
        return "trash_ops"
    if job_type in const.PURGE_JOB_TYPES:
        return "trash_ops"
    if job_type == "delete_user":
        return common.lock_key("delete_user", owner)
    if job_type == "export_dir":
        # 多选导出没有共享的笔记本路径，任务之间互不影响，不占目录锁。
        if scope.get("kind") == "notes":
            return None
        return common.lock_key("export_dir", str((scope.get("paths") or [""])[0] or ""))
    if job_type == "rebuild_index":
        return common.lock_key("rebuild_index")
    return None


def _finalize(owner: str, job: dict[str, Any], failed_keys: list[str], result: dict[str, Any]) -> bool:
    now = common.now_ms()
    status = const.JOB_STATUS_PARTIAL if failed_keys else const.JOB_STATUS_DONE
    error = {"code": "JOB_PARTIAL", "message": "部分对象处理失败", "failed_keys": failed_keys[:MAX_FAILED_KEYS]} if failed_keys else None
    updated = common.update_job_fields(
        job,
        {
            "status": status,
            "error": error,
            "result": result or None,
            "completed_at": now,
        },
    )
    if updated is None:
        return False
    lock_value = _job_lock_value(job, owner)
    if lock_value:
        common.release_lock(owner, lock_value, str(job["job_id"]))
    return True


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    started = time.perf_counter()
    job_id = str(event.get("job_id") or "")
    reason = str(event.get("reason") or "")
    owner = str(event.get("user_uuid") or "")
    if not common.is_ulid(job_id) or reason not in ("start", "continue"):
        print(json.dumps({"level": "ERROR", "route_key": "job:invalid", "reason": "bad_event"}, ensure_ascii=False))
        return {"ok": False}
    if not owner:
        owner = _find_job_owner(job_id) or ""
    if not owner:
        return {"ok": False}

    job = common.get_job(owner, job_id)
    if not job:
        return {"ok": False}
    if job.get("status") in (const.JOB_STATUS_DONE, const.JOB_STATUS_FAILED):
        return {"ok": True}
    if int(job.get("expires_at") or 0) and int(job.get("expires_at") or 0) < common.now_ms():
        return {"ok": False}

    job_type = str(job.get("type") or "")
    handlers = {
        "move_dir": _job_move_dir,
        "trash_dir": _job_trash_dir,
        "delete_dir": _job_delete_dir,
        "restore_dir": _job_restore_dir,
        "purge_note": _job_purge,
        "purge_notes": _job_purge,
        "purge_dir": _job_purge,
        "purge_all": _job_purge,
        "delete_user": _job_delete_user,
        "export_dir": _job_export,
        "rebuild_index": _job_rebuild_index,
    }
    if job_type not in handlers:
        _finalize(owner, job, [job_type], {"error": "unknown_job_type"})
        return {"ok": False}

    budget = _Budget(context)
    try:
        processed, failed, done, result = handlers[job_type](owner, job, job.get("cursor"), budget)
    except _JobConflict:
        print(json.dumps({"level": "WARN", "route_key": f"job:{job_type}", "job_id": job_id, "reason": "job_conflict"}, ensure_ascii=False))
        return {"ok": True, "conflict": True}
    except Exception as exc:  # noqa: BLE001
        updated = common.update_job_fields(
            job,
            {
                "status": const.JOB_STATUS_FAILED,
                "error": {"code": "JOB_FAILED", "message": "任务执行失败", "failed_keys": []},
            },
        )
        if updated is not None:
            lock_value = _job_lock_value(job, owner)
            if lock_value:
                common.release_lock(owner, lock_value, job_id)
        print(
            json.dumps(
                {
                    "level": "ERROR",
                    "route_key": f"job:{job_type}",
                    "job_id": job_id,
                    "reason": type(exc).__name__,
                    "conflict": updated is None,
                },
                ensure_ascii=False,
            )
        )
        return {"ok": False}

    progress = int(job.get("progress") or 0) + processed
    total = max(int(job.get("total") or 0), progress)
    if isinstance(result, dict) and result.get("total") is not None:
        total = max(total, int(result["total"]))
    all_failed = list(((job.get("error") or {}).get("failed_keys") or [])) + failed
    next_result: Any = job.get("result") or {}
    if isinstance(result, dict) and result and any(key in result for key in ("purged", "scanned", "total", "freed_bytes")):
        merged_result = dict(job.get("result") or {})
        merged_result.update(result)
        next_result = merged_result
    if isinstance(result, dict) and result.get("purged") is not None:
        next_result = result
    fields: dict[str, Any] = {
        "progress": progress,
        "total": total,
        "cursor": result.get("cursor") if isinstance(result, dict) else job.get("cursor"),
        "result": next_result,
    }
    if failed:
        fields["error"] = {"code": "JOB_PARTIAL", "message": "部分对象处理失败", "failed_keys": all_failed[:MAX_FAILED_KEYS]}
    updated = common.update_job_fields(job, fields)
    if updated is None:
        conflict_line: dict[str, Any] = {"level": "WARN", "route_key": f"job:{job_type}", "job_id": job_id, "reason": "job_conflict"}
        if budget.yielded:
            conflict_line.update(common.metric_fields({"JobsRunTimeoutStop": 1}))
            conflict_line["timeout_stop"] = True
        print(json.dumps(conflict_line, ensure_ascii=False))
        return {"ok": True, "conflict": True}

    final_counts: dict[str, int] = {}
    if not done:
        try:
            common.invoke_job_worker(job_id, "continue", owner)
        except Exception:  # noqa: BLE001 - 交给平台重试/下次调度
            pass
    else:
        final_result = updated.get("result") or {}
        if isinstance(result, dict):
            final_result.update({k: v for k, v in result.items() if k not in ("purged", "freed_bytes")})
        if not _finalize(owner, updated, all_failed, final_result):
            print(json.dumps({"level": "WARN", "route_key": f"job:{job_type}", "job_id": job_id, "reason": "job_conflict", "phase": "finalize"}, ensure_ascii=False))
            return {"ok": True, "conflict": True}
        if job_type == "delete_user":
            for key in ("objects_deleted", "notes_deleted", "dirs_deleted", "shares_deleted", "jobs_deleted"):
                final_counts[key] = int(final_result.get(key) or 0)
            if not all_failed:
                try:
                    common.delete_job(owner, job_id)
                except Exception as exc:  # noqa: BLE001 - 任务记录由 TTL 兜底
                    print(json.dumps({"level": "WARN", "route_key": f"job:{job_type}", "job_id": job_id, "reason": "job_delete_failed", "error": type(exc).__name__}, ensure_ascii=False))

    elapsed = int((time.perf_counter() - started) * 1000)
    log_line: dict[str, Any] = {
        "level": "INFO",
        "route_key": f"job:{job_type}",
        "status": "batch_done" if not done else ("partial" if all_failed else "done"),
        "job_id": job_id,
        "job_type": job_type,
        "user_uuid": owner[:8],
        "items": processed,
        "failed": len(failed),
        "progress": progress,
        "total": total,
        "ms": elapsed,
        "reason": reason,
        **final_counts,
    }
    if budget.yielded:
        log_line["timeout_stop"] = True
        log_line.update(common.metric_fields({"JobsRunTimeoutStop": 1}))
    print(json.dumps(log_line, ensure_ascii=False))
    return {"ok": True}
