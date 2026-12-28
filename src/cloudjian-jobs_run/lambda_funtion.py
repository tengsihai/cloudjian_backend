"""异步任务执行（cloudjian-jobs-run-api，无 HTTP 路由）。

事件：{"job_id": "...", "reason": "start|continue", "user_uuid": "..."}
每次处理约 100 个对象；未完成时以 Event 方式调用自身继续。
"""

from __future__ import annotations

import random
import struct
import time
import zlib
from typing import Any, Callable, Mapping, Sequence, TypeVar
from urllib.parse import quote

from botocore.exceptions import ClientError

from cloudjian_common import common, const, ddb, ddb_domains as ddbx

BATCH = const.JOB_BATCH_SIZE
MAX_FAILED_KEYS = 200
MAX_ATTEMPTS = 2
MAX_RUN_RETRIES = 2
TIMEOUT_RESERVE_MS = 30_000
ZIP_PART_SIZE = 8 * 1024 * 1024
ZIP_MAX_UINT32 = 0xFFFFFFFF
ZIP_MAX_ENTRIES = 0xFFFF
_DESC_KEY = "description"
DDB_THROTTLE_CODES = frozenset({
    "ProvisionedThroughputExceededException",
    "RequestLimitExceeded",
    "SlowDown",
    "Throttling",
    "ThrottlingException",
})
DDB_THROTTLE_MAX_ATTEMPTS = 20
DDB_THROTTLE_BASE_DELAY_SEC = 0.25
DDB_THROTTLE_MAX_DELAY_SEC = 2.0
_T = TypeVar("_T")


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


def _retry_ddb_throttle(fn: Callable[[], _T]) -> _T:
    """低预置容量下 DynamoDB 限流按指数退避重试；非限流异常原样抛出。"""
    attempt = 0
    while True:
        try:
            return fn()
        except Exception as exc:  # noqa: BLE001 - 仅重试明确的 DynamoDB 限流错误
            code = str(((getattr(exc, "response", None) or {}).get("Error") or {}).get("Code") or "")
            if not isinstance(exc, ClientError) or code not in DDB_THROTTLE_CODES or attempt >= DDB_THROTTLE_MAX_ATTEMPTS - 1:
                raise
            delay = min(DDB_THROTTLE_MAX_DELAY_SEC, DDB_THROTTLE_BASE_DELAY_SEC * (2 ** attempt))
            attempt += 1
            if delay > 0:
                time.sleep(delay + random.uniform(0, delay * 0.25))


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


def _update_index(
    user_uuid: str,
    note_id: str,
    frontmatter: Mapping[str, Any],
    pointer: Mapping[str, Any],
    state: str,
    trashed_at: int | None = None,
    size_bytes: int | None = None,
    expected_version: int | None = None,
    expected_state: str | None = None,
    expected_key: str | None = None,
    generation: str | None = None,
) -> None:
    """条件更新笔记行；行缺失时条件新建。条件含 generation/version/state/key，未命中抛错进失败清单。"""
    gen = generation if generation is not None else common.active_index_generation(user_uuid)
    existing = common.get_note_row(user_uuid, note_id, generation=gen) or {}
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
        version = int(expected_version if expected_version is not None else existing.get("version") or 1)
        state_value = expected_state if expected_state is not None else (str(existing.get("state") or "") or None)
        key_value = expected_key if expected_key is not None else (str(existing.get("key") or "") or None)
        ok = common.update_index_row(
            user_uuid,
            row,
            expected_version=version,
            expected_state=state_value,
            expected_key=key_value,
            generation=gen,
        )
    else:
        ok = common.create_index_row(user_uuid, row, generation=gen)
    if not ok:
        raise RuntimeError("index_conflict")


def _restore_assets_for_note(
    user_uuid: str,
    note_id: str,
    body: str,
) -> list[str]:
    """恢复回收站图片；返回本次恢复的 asset_id 列表，引用合并由批末条件写完成。"""
    restored_ids: list[str] = []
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
        restored_ids.append(asset_id)
    return restored_ids


def _merge_restored_asset_refs(
    owner: str,
    note_id: str,
    asset_ids: Sequence[str],
    generation: str | None = None,
) -> None:
    try:
        common.merge_note_asset_refs(owner, note_id, asset_ids, generation=generation)
    except Exception as exc:  # noqa: BLE001 - refs 可重建，失败记软字段由对账兜底
        common.record_soft_log(refs_merge_failed=type(exc).__name__)


def _ensure_dir(user_uuid: str, category_path: str, created_by: str) -> None:
    common.ensure_ancestor_dirs(user_uuid, category_path, created_by)


# ---------------------------------------------------------------------------
# 各任务类型
# ---------------------------------------------------------------------------


def _move_dir_note(owner: str, source: str, target: str, key: str) -> None:
    """搬移单篇笔记：在每笔记写锁内推进 version，并按旧 version/state/key 条件更新索引。"""
    loaded = _read_note_by_key(owner, key)
    if loaded is None:
        return
    frontmatter = loaded[0]
    note_id = str(frontmatter.get("note_id") or "")
    if not note_id:
        raise RuntimeError("note_id_missing")
    with common.note_write_lock(owner, note_id, conflict_error=lambda: RuntimeError("note_lock_busy")):
        generation = common.active_index_generation(owner)
        pointer = common.get_note_map(owner, note_id, generation=generation)
        if not pointer or pointer.get("state") != const.TARGET_ACTIVE:
            raise RuntimeError("note_changed")
        if str(pointer.get("key") or "") != key:
            stale = _read_note_by_key(owner, key)
            if stale is not None and str(stale[0].get("note_id") or "") == note_id:
                common.delete(key)
                return
            raise RuntimeError("note_changed")
        loaded = _read_note_by_key(owner, key)
        if loaded is None:
            raise RuntimeError("note_missing")
        frontmatter, body, _text, _etag = loaded
        old_version = int(frontmatter.get("version") or 1)
        old_category = str(frontmatter.get("category") or "")
        relative = old_category[len(source) :].strip("/") if old_category.startswith(source) else ""
        new_category = f"{target}/{relative}" if relative else target
        slug = str(frontmatter.get("slug") or "")
        new_key = common.note_key(owner, new_category, slug)
        now = common.now_ms()
        new_frontmatter = dict(frontmatter)
        new_frontmatter["category"] = new_category
        new_frontmatter["schema_version"] = const.SCHEMA_VERSION
        new_frontmatter["version"] = old_version + 1
        new_frontmatter["updated_at"] = now
        written = False
        try:
            _write_note(owner, new_key, new_frontmatter, body, if_none_match=True)
            written = True
            new_pointer = dict(pointer)
            new_pointer.update({"key": new_key, "category_path": new_category, "state": const.TARGET_ACTIVE, "updated_at": now})
            _update_index(
                owner,
                note_id,
                new_frontmatter,
                new_pointer,
                const.TARGET_ACTIVE,
                size_bytes=len(body.encode("utf-8")),
                expected_version=old_version,
                expected_state=const.TARGET_ACTIVE,
                expected_key=key,
                generation=generation,
            )
        except Exception:
            if written:
                try:
                    common.delete(new_key)
                except Exception:  # noqa: BLE001 - 新对象清理失败由对账处理
                    pass
            raise
        if new_key != key:
            common.delete(key)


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
                _move_dir_note(owner, source, target, key)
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


def _delete_dir_note_ids(owner: str, path: str, generation: str | None = None) -> list[str]:
    rows = common.read_index_rows(owner, missing_ok=True, generation=generation)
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
    generation = common.active_index_generation(owner)
    note_ids = _delete_dir_note_ids(owner, path, generation)
    pending = _pending(note_ids, attempts)
    processed = 0
    failed: list[str] = []
    freed = 0
    if pending:
        batch = pending[:BATCH]
        done_ids: list[str] = []
        releases: dict[str, list[str]] = {}
        for note_id in batch:
            if budget.expired():
                break
            try:
                note_freed, asset_ids = _purge_one(owner, note_id, generation)
                freed += note_freed
                if asset_ids:
                    releases[note_id] = asset_ids
            except Exception:  # noqa: BLE001
                failed.append(note_id)
            processed += 1
            done_ids.append(note_id)
        if releases:
            freed += _purge_released_assets(owner, releases, generation)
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
    generation = common.active_index_generation(owner)
    processed = 0
    failed: list[str] = []

    def _restore_one(note_id: str, base_path: str | None, dest_base: str | None = None) -> tuple[list[str], str | None]:
        trash_key = common.trash_key(owner, note_id)
        obj = common.get_object(trash_key, missing_ok=True)
        if obj is None:
            return [], None
        with common.note_write_lock(owner, note_id, conflict_error=lambda: RuntimeError("note_lock_busy")):
            note_generation = common.active_index_generation(owner)
            obj = common.get_object(trash_key, missing_ok=True)
            if obj is None:
                return [], None
            frontmatter, body = common.document_from_bytes(obj["body"])
            old_version = int(frontmatter.get("version") or 1)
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
            existing = common.get_note_row(owner, note_id, generation=note_generation) or {}
            restored_fm = dict(frontmatter)
            for field in ("trashed_at", "purge_after", "original_category", "original_slug"):
                restored_fm.pop(field, None)
            restored_fm["category"] = category
            restored_fm["slug"] = slug
            restored_fm["schema_version"] = const.SCHEMA_VERSION
            restored_fm["version"] = old_version + 1
            restored_fm["updated_at"] = common.now_ms()
            key = common.note_key(owner, category, slug)
            written = False
            try:
                _write_note(owner, key, restored_fm, body, if_none_match=True)
                written = True
                restored_pointer = {"note_id": note_id, "slug": slug, "category_path": category, "key": key}
                _update_index(
                    owner,
                    note_id,
                    restored_fm,
                    restored_pointer,
                    const.TARGET_ACTIVE,
                    size_bytes=len(body.encode("utf-8")),
                    expected_version=old_version,
                    expected_state=const.TARGET_TRASHED,
                    expected_key=str(existing.get("key") or "") or None if existing else None,
                    generation=note_generation,
                )
            except Exception:
                if written:
                    try:
                        common.delete(key)
                    except Exception:  # noqa: BLE001 - 新对象清理失败由对账处理
                        pass
                raise
            restored_assets = _restore_assets_for_note(owner, note_id, body)
            common.write_search_upsert(
                owner,
                note_id,
                str(restored_fm.get("title") or ""),
                list(restored_fm.get("tags") or []),
                body,
                generation=note_generation,
            )
            if restored_fm.get("public_token"):
                common.write_public_search_upsert(
                    note_id,
                    str(restored_fm.get("title") or ""),
                    list(restored_fm.get("tags") or []),
                    body,
                )
            common.delete(trash_key)
            return restored_assets, note_generation
        return [], None

    if kind == "note":
        note_ids = [str(v) for v in (scope.get("note_ids") or [])]
        pending = _pending(note_ids, attempts)
        batch = pending[:BATCH]
        done_ids: list[str] = []
        restored_refs: list[tuple[str, list[str], str | None]] = []
        for note_id in batch:
            if budget.expired():
                break
            try:
                asset_ids, note_gen = _restore_one(note_id, None)
            except Exception:  # noqa: BLE001
                failed.append(note_id)
            else:
                if asset_ids:
                    restored_refs.append((note_id, asset_ids, note_gen))
            processed += 1
            done_ids.append(note_id)
        for note_id, asset_ids, note_gen in restored_refs:
            _merge_restored_asset_refs(owner, note_id, asset_ids, note_gen)
        _mark(attempts, done_ids)
        done = not _pending(note_ids, attempts)
        return processed, failed, done, {"cursor": {"attempts": attempts, "phase": "note"}}

    path = str((scope.get("paths") or [""])[0] or "")
    trashed_dirs = [
        value
        for value in sorted(ddbx.query_trashed_dirs(owner, generation), key=lambda item: str(item.get("path") or ""))
        if str(value.get("path") or "") and _under(str(value.get("path") or ""), path)
    ]
    restore_base = str(cursor.get("restore_base") or "") if isinstance(cursor, dict) else ""
    if not restore_base:
        desired_base = target_override if target_override is not None else path
        has_root_dir = any(str(value.get("path") or "") == path for value in trashed_dirs)
        restore_base = _unique_restore_base(owner, desired_base) if has_root_dir else desired_base

    # 记录恢复开始前已经存在的 active 子目录：这些目录可能已被用户重建并修改元数据，
    # 恢复旧目录只合并笔记，绝不用回收站旧元数据覆盖它们；仅对本次恢复新建的目录写回收站元数据。
    candidate_paths: set[str] = set()
    for value in trashed_dirs:
        original = str(value.get("path") or "")
        relative = original[len(path) :].strip("/") if path and _under(original, path) else ""
        candidate_paths.add(f"{restore_base}/{relative}" if relative else restore_base)
    if isinstance(cursor, dict) and isinstance(cursor.get("preexisting_dirs"), list):
        preexisting_dirs = {str(value) for value in (cursor.get("preexisting_dirs") or [])}
    else:
        preexisting_dirs = candidate_paths & set(common.list_all_dir_paths(owner))

    def _dir_cursor(phase: str) -> dict[str, Any]:
        return {
            "attempts": attempts,
            "phase": phase,
            "restore_base": restore_base,
            "preexisting_dirs": sorted(preexisting_dirs),
        }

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
        restored_refs: list[tuple[str, list[str], str | None]] = []
        for note_id in batch:
            if budget.expired():
                break
            try:
                asset_ids, note_gen = _restore_one(note_id, path, restore_base)
            except Exception:  # noqa: BLE001
                failed.append(note_id)
            else:
                if asset_ids:
                    restored_refs.append((note_id, asset_ids, note_gen))
            processed += 1
            done_ids.append(note_id)
        for note_id, asset_ids, note_gen in restored_refs:
            _merge_restored_asset_refs(owner, note_id, asset_ids, note_gen)
        _mark(attempts, done_ids)
        remaining = [note_id for note_id in trash_notes if common.head(common.trash_key(owner, note_id)) is not None]
        if _pending(remaining, attempts):
            return processed, failed, False, {"cursor": _dir_cursor("notes")}
        if budget.expired():
            return processed, failed, False, {"cursor": _dir_cursor("notes")}
    elif trash_notes:
        return processed, failed, True, {"cursor": _dir_cursor("notes")}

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
                if new_path not in preexisting_dirs:
                    _ensure_dir(owner, new_path, owner)
                    restored = dict(value)
                    restored["path"] = new_path
                    restored["name"] = new_path.rsplit("/", 1)[-1]
                    restored["updated_at"] = common.now_ms()
                    restored["schema_version"] = const.SCHEMA_VERSION
                    common.write_dir_meta(owner, new_path, restored, state=const.TARGET_ACTIVE)
                if generation != const.DEFAULT_INDEX_GENERATION or original != new_path:
                    common.delete_trashed_dir_meta(owner, original, generation)
            except Exception:  # noqa: BLE001
                failed.append(original)
                continue
            processed += 1
        _mark(attempts, done_dirs)
        remaining_dirs = [
            str(value.get("path") or "")
            for value in ddbx.query_trashed_dirs(owner, generation)
            if str(value.get("path") or "") and _under(str(value.get("path") or ""), path)
        ]
        if _pending(remaining_dirs, attempts):
            return processed, failed, False, {"cursor": _dir_cursor("dirs")}
        if remaining_dirs:
            return processed, failed, True, {"cursor": _dir_cursor("dirs")}
    return processed, failed, True, {"cursor": _dir_cursor("dirs")}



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
        if any(_under(category, path) for path in paths):
            result.append(str(frontmatter.get("note_id") or item["key"].rsplit("/", 1)[-1][:-3]))
    return result


def _purge_one(
    owner: str,
    note_id: str,
    generation: str | None = None,
) -> tuple[int, list[str]]:
    """彻底删除与同步写路径共用单篇笔记写锁，避免与保存/移动/删除/公开链接交错。

    返回 (本批释放的字节数, 正文引用的 asset_id 列表)；引用移除与引用归零图片的
    对象/元数据删除由批末条件写完成后统一执行。
    """
    with common.note_write_lock(owner, note_id, conflict_error=lambda: RuntimeError("note_lock_busy")):
        return _purge_one_locked(owner, note_id, generation)


def _purge_one_locked(
    owner: str,
    note_id: str,
    generation: str | None = None,
) -> tuple[int, list[str]]:
    gen = generation if generation is not None else const.DEFAULT_INDEX_GENERATION
    freed = 0
    # 先删版本批：delete_many 响应 Errors 非空会抛 S3BatchDeleteError；
    # 此时尚未动正文、搜索、回收站副本、笔记表项、图片与共享，保留可重试现场。
    versions = common.list_all(common.versions_prefix(owner, note_id))
    if versions:
        freed += sum(item["size"] for item in versions)
        common.delete_many([item["key"] for item in versions])
    active_body = ""
    active_fm: dict[str, Any] = {}
    pointer = common.get_note_map(owner, note_id, generation=gen)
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
                    generation=gen,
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
                generation=gen,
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
    asset_ids = list(dict.fromkeys(common.asset_placeholders(body_text)))
    for item in common.list_all(common.user_key(owner, f"{const.ASSETS_TRASH}{note_id}/")):
        common.delete(item["key"])
    common.delete_note_map(owner, note_id)
    common.mark_index_deleted(owner, note_id, generation=gen)
    return freed, asset_ids


def _release_note_asset_refs(owner: str, releases: Mapping[str, Sequence[str]], generation: str | None = None) -> list[str]:
    """批末以条件写移除本批已删笔记的图片引用；返回引用列表归零的 asset_id。"""
    empty: list[str] = []

    def _mutate(refs: dict[str, Any]) -> bool:
        empty.clear()
        changed = False
        for note_id, asset_ids in releases.items():
            for asset_id in asset_ids:
                raw = refs.get(asset_id)
                if not isinstance(raw, list) or note_id not in raw:
                    continue
                remaining = [str(value) for value in raw if value != note_id]
                if remaining:
                    refs[asset_id] = remaining
                else:
                    refs.pop(asset_id, None)
                    if asset_id not in empty:
                        empty.append(asset_id)
                changed = True
        return changed

    common.update_refs(owner, _mutate, generation=generation)
    return list(empty)


def _delete_released_assets(owner: str, asset_ids: Sequence[str]) -> int:
    """删除引用归零的图片对象与 _meta；单张失败记软字段，由重建/对账兜底。"""
    freed = 0
    for asset_id in asset_ids:
        try:
            meta, _etag = common.asset_meta(owner, asset_id)
            if not meta:
                continue
            storage_key = str(meta.get("storage_key") or "")
            if storage_key:
                head = common.head(storage_key)
                if head:
                    freed += int(head.get("content_length") or 0)
                common.delete(storage_key)
            common.delete(common.asset_meta_key(owner, asset_id))
        except Exception as exc:  # noqa: BLE001 - 单张清理失败不阻断批收尾
            common.record_soft_log(asset_purge_failed=type(exc).__name__)
    return freed


def _purge_released_assets(owner: str, releases: Mapping[str, Sequence[str]], generation: str | None = None) -> int:
    try:
        released = _release_note_asset_refs(owner, releases, generation=generation)
    except Exception as exc:  # noqa: BLE001 - refs 可重建，失败保留条目由对账兜底
        common.record_soft_log(refs_release_failed=type(exc).__name__)
        return 0
    return _delete_released_assets(owner, released)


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
        if record.get("target_type") == "note":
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
    generation = common.active_index_generation(owner)
    if pending:
        batch = pending[:BATCH]
        done_ids: list[str] = []
        releases: dict[str, list[str]] = {}
        for note_id in batch:
            if budget.expired():
                break
            try:
                note_freed, asset_ids = _purge_one(owner, note_id, generation)
                freed += note_freed
                if asset_ids:
                    releases[note_id] = asset_ids
            except Exception:  # noqa: BLE001
                failed.append(note_id)
            processed += 1
            done_ids.append(note_id)
        if releases:
            freed += _purge_released_assets(owner, releases, generation)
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
        if paths:
            for value in ddbx.query_trashed_dirs(owner, generation):
                dir_path = str(value.get("path") or "")
                if dir_path and any(_under(dir_path, path) for path in paths):
                    common.delete_trashed_dir_meta(owner, dir_path, generation)
        result["shares_revoked"] = _revoke_shares_for_purge(owner, job)
    return processed, failed, done, result


_DELETE_USER_COUNT_KEYS = ("objects", "notes", "dirs", "shares", "jobs", "shares_revoked")


def _delete_user_counts(cursor: Any) -> dict[str, int]:
    if isinstance(cursor, dict) and isinstance(cursor.get("counts"), dict):
        return {key: int(cursor["counts"].get(key) or 0) for key in _DELETE_USER_COUNT_KEYS}
    return {key: 0 for key in _DELETE_USER_COUNT_KEYS}


def _delete_user_result(counts: Mapping[str, int], deleted: bool, cursor: Any) -> dict[str, Any]:
    return {
        "deleted": deleted,
        "objects_deleted": counts["objects"],
        "notes_deleted": counts["notes"],
        "dirs_deleted": counts["dirs"],
        "shares_revoked": counts["shares_revoked"],
        "shares_deleted": counts["shares"],
        "jobs_deleted": counts["jobs"],
        "cursor": cursor,
    }


def _job_delete_user(owner: str, job: Mapping[str, Any], cursor: Any, budget: _Budget) -> tuple[int, list[str], bool, dict[str, Any]]:
    job_id = str(job.get("job_id") or "")
    phase = str(cursor.get("phase") or "revoke_shares") if isinstance(cursor, dict) else "revoke_shares"
    phase_order = ("revoke_shares", "objects", "notes", "dirs", "shares", "jobs", "finish")
    if phase not in phase_order:
        phase = "revoke_shares"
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
        if phase == "revoke_shares":
            attempts = _attempts(cursor)
            active: dict[str, dict[str, Any]] = {}
            for record in common.list_outgoing_shares(owner) + common.list_incoming_shares(owner):
                if not isinstance(record, dict) or record.get("status") != const.TARGET_ACTIVE:
                    continue
                share_id = str(record.get("share_id") or "")
                if share_id:
                    active.setdefault(share_id, record)
            if not active:
                phase = "objects"
                continue
            pending_ids = [share_id for share_id in sorted(active) if attempts.get(share_id, 0) < MAX_ATTEMPTS]
            if not pending_ids:
                cursor_out = {"phase": "revoke_shares", "counts": counts, "attempts": attempts}
                return 0, sorted(active), True, _delete_user_result(counts, False, cursor_out)
            batch = pending_ids[:BATCH]
            attempted: list[str] = []
            failed_ids: list[str] = []
            revoked_now = 0
            for share_id in batch:
                if budget.expired():
                    break
                attempted.append(share_id)
                try:
                    if common.revoke_share_record(active[share_id], owner, common.now_ms()):
                        revoked_now += 1
                    attempts.pop(share_id, None)
                except Exception:  # noqa: BLE001 - 单项失败按 cursor.attempts 重试
                    failed_ids.append(share_id)
            for share_id in failed_ids:
                attempts[share_id] = attempts.get(share_id, 0) + 1
            counts["shares_revoked"] += revoked_now
            cursor_out = {"phase": "revoke_shares", "counts": counts, "attempts": attempts}
            if not attempted:
                return 0, [], False, {"cursor": cursor_out}
            attempted_set = set(attempted)
            failed_set = set(failed_ids)
            remaining_active = [
                share_id for share_id in active
                if share_id not in attempted_set or share_id in failed_set
            ]
            remaining_pending = [
                share_id for share_id in remaining_active
                if attempts.get(share_id, 0) < MAX_ATTEMPTS
            ]
            if remaining_pending:
                return len(attempted), [], False, {"cursor": cursor_out}
            exhausted = sorted(
                share_id for share_id in remaining_active
                if attempts.get(share_id, 0) >= MAX_ATTEMPTS
            )
            if exhausted:
                # 撤销重试耗尽：终态 partial，绝不进入后续用户数据删除阶段。
                return len(attempted), exhausted, True, _delete_user_result(counts, False, cursor_out)
            return len(attempted), [], False, {"cursor": cursor_out}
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

    # 收尾：公开链接（全部保留代际的 owner 清单）→ users 辅助项 → AdminDeleteUser → 最后删除 REGISTRY 行
    seen_tokens: set[str] = set()
    for gen in common.index_generations(owner):
        owner_key = common.publish_owner_key(owner, gen)
        owner_doc, _etag = common.get_json(owner_key, missing_ok=True)
        if isinstance(owner_doc, dict):
            for token in owner_doc.get("tokens") or []:
                if budget.expired():
                    return 0, [], False, {"cursor": {"phase": "finish", "counts": counts}}
                value = token.get("token") if isinstance(token, dict) else token
                note_id = str(token.get("note_id") or "") if isinstance(token, dict) else ""
                if value and str(value) not in seen_tokens:
                    seen_tokens.add(str(value))
                    if note_id:
                        try:
                            common.clear_publish_by_note_index(note_id, str(value))
                        except Exception as exc:  # noqa: BLE001 - 派生索引由对账清理
                            common.record_soft_log(publink_by_note_clear_failed=type(exc).__name__)
                    common.delete(common.publish_key(str(value)))
        common.delete(owner_key)

    row = common.registry_row(owner) or {}
    username = str(row.get("username") or "")
    username_lower = str(row.get("username_lower") or username.lower())
    ddbx.delete_all_file_items(owner)
    ddbx.delete_api_keys_for_user(owner)
    ddbx.delete_profile_item(owner)
    ddb.delete_index_generation_state(owner)
    if username_lower:
        ddbx.delete_username_item(username_lower)
    if username:
        try:
            common.cognito().admin_delete_user(UserPoolId=common.user_pool_id(), Username=username)
        except Exception as exc:  # noqa: BLE001
            code = str((getattr(exc, "response", {}).get("Error") or {}).get("Code") or "")
            if code != "UserNotFoundException":
                raise
    common.delete_registry_row(owner)
    result = _delete_user_result(counts, True, {"phase": "finish", "counts": counts})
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

    planned = int(state.get("plan_len") or 0)
    if planned <= 0:
        plan_doc, _etag = common.get_json(f"{zip_prefix}plan.json", missing_ok=True)
        if isinstance(plan_doc, list):
            planned = len(plan_doc)
    exported = int(state.get("exported") or 0)
    skipped = int(state.get("skipped") or 0)
    failed_count = int(state.get("failed") or 0)
    common.put_json(
        manifest_key,
        {
            "schema_version": const.SCHEMA_VERSION,
            "planned": planned,
            "entries": exported,
            "skipped": skipped,
            "failed": failed_count,
            "total_bytes": int(state.get("bytes") or 0),
            "created_at": common.now_ms(),
        },
        tags=tags,
        cache_control="private, no-store",
    )
    try:
        leftover = [item["key"] for item in common.list_all(zip_prefix)]
        if leftover:
            common.delete_many(leftover)
    except Exception as exc:  # noqa: BLE001 - 临时对象由生命周期兜底清理
        common.record_soft_log(export_cleanup_failed=type(exc).__name__)
    return 0, [], True, {
        "planned": planned,
        "exported": exported,
        "skipped": skipped,
        "failed": failed_count,
        "bytes": int(state.get("bytes") or 0),
    }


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
                "skipped": 0,
                "failed": 0,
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
        skipped = int(state.get("skipped") or 0)
        failed_count = int(state.get("failed") or 0)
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
                skipped += 1
                continue
            _pointer, frontmatter, body, _text, _etag = note
            category = str(frontmatter.get("category") or "")
            relative = category[len(root_path) + 1 :] if root_path and category.startswith(root_path + "/") else category
            # 图片相对路径基于 archive 内路径深度（relative 的目录层数），而不是完整
            # category；否则导出嵌套目录子树时 archive_path 与 ../ 层数失配导致图片断链。
            depth = len([part for part in relative.split("/") if part])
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
            "skipped": skipped,
            "failed": failed_count,
            "bytes": total_bytes,
            "assets_seq": assets_seq,
            "plan_len": len(note_ids),
        }
        return processed, [], False, {
            "cursor": new_state,
            "planned": len(note_ids),
            "exported": exported,
            "skipped": skipped,
            "failed": failed_count,
            "bytes": total_bytes,
        }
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
        except Exception as cleanup_exc:  # noqa: BLE001
            common.record_soft_log(export_cleanup_failed=type(cleanup_exc).__name__)
        raise


# ---------------------------------------------------------------------------
# 入口
# ---------------------------------------------------------------------------


def _rebuild_note_keys(owner: str) -> list[str]:
    keys = [item["key"] for item in common.list_all(common.notes_prefix(owner)) if item["key"].endswith(".md")]
    keys += [item["key"] for item in common.list_all(common.user_key(owner, const.TRASH)) if item["key"].endswith(".md")]
    keys.sort()
    return keys


def _rebuild_distinct_note_ids(owner: str) -> set[str]:
    """有效对象去重后的 note_id 集合；同一 note_id 多对象时 shadow 只有一行。"""
    note_ids: set[str] = set()
    for key in _rebuild_note_keys(owner):
        obj = common.get_object(key, missing_ok=True)
        if obj is None:
            continue
        try:
            frontmatter, _body = common.document_from_bytes(obj["body"])
        except Exception:  # noqa: BLE001 - 与扫描阶段相同的损坏跳过口径
            continue
        note_id = str(frontmatter.get("note_id") or "")
        if note_id:
            note_ids.add(note_id)
    return note_ids


def _rebuild_reset_user(owner: str, generation: str, kind: str = "user") -> None:
    """scan 起点：只清该用户 shadow 代际的搜索索引、staging、DDB 行、refs 与回收站目录行。

    S3 批量删除逐键失败会抛 S3BatchDeleteError，此时不先清 DDB 元数据；live 代际始终不触碰。
    """

    gen = str(generation)
    search_keys = [item["key"] for item in common.list_all(common.search_prefix(owner, gen))]
    if search_keys:
        common.delete_many(search_keys)
    if kind == "user":
        staging_keys = [
            item["key"]
            for item in common.list_all(common.public_index_staging_prefix(owner, gen))
        ]
        if staging_keys:
            common.delete_many(staging_keys)
    _retry_ddb_throttle(lambda: common.clear_ddb_notes(owner, gen))
    common.write_refs(
        owner,
        {"schema_version": const.SCHEMA_VERSION, "updated_at": common.now_ms(), "refs": {}},
        generation=gen,
    )
    ddbx.delete_trashed_dirs(owner, gen)


def _reset_public_index(generation: str) -> None:
    """清空指定公开索引代际（全量重建只清 shadow 代际：段合并标记、水位、base 分片、段）。"""

    gen = str(generation)
    common.delete(common.public_index_compaction_pending_key(gen))
    common.delete(common.public_index_compaction_key(gen))
    segments = [item["key"] for item in common.list_all(common.public_index_segments_prefix(gen))]
    if segments:
        common.delete_many(segments)
    base = [item["key"] for item in common.list_all(common.public_index_base_prefix(gen))]
    if base:
        common.delete_many(base)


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
    owner: str,
    keys: list[str],
    budget: _Budget | None = None,
    generation: str | None = None,
) -> tuple[int, dict[str, list[str]], dict[str, Any], list[dict[str, Any]], list[dict[str, Any]], int, list[str], int]:
    gen = str(generation) if generation is not None else common.active_index_generation(owner)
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
        _retry_ddb_throttle(lambda: common.append_index_row(owner, row, generation=gen))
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
    generation: str,
    public_rows: Sequence[Mapping[str, Any]] = (),
    kind: str = "all",
) -> None:
    gen = str(generation)
    if refs_acc:

        def _merge_refs(refs: dict[str, Any]) -> bool:
            changed = False
            for asset_id, note_ids in refs_acc.items():
                raw = refs.get(asset_id)
                existing = [str(v) for v in raw] if isinstance(raw, list) else []
                merged_ids = list(dict.fromkeys(existing + [str(v) for v in note_ids]))
                if not isinstance(raw, list) or merged_ids != existing:
                    refs[asset_id] = merged_ids
                    changed = True
            return changed

        common.update_refs(owner, _merge_refs, generation=gen)
    for value in dirs_acc.values():
        if not isinstance(value, Mapping):
            continue
        path = str(value.get("path") or "")
        if not path:
            continue
        try:
            active_item = ddbx.get_dir_item(owner, path)
        except Exception:
            active_item = None
        if isinstance(active_item, Mapping) and active_item.get("state") == const.TARGET_ACTIVE:
            # active 目录项是真相，重建 shadow 不为它写回收站派生项。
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
            common.write_dir_meta(
                owner,
                path,
                meta,
                state=const.TARGET_TRASHED,
                trashed_at=deleted_at,
                purge_after=purge_after,
                if_none_match=True,
                generation=gen,
            )
        except common.S3Conflict:
            continue
    if search_rows:
        common.write_search_segment(owner, list(search_rows), generation=gen, strict=True)
    if public_rows:
        if kind == "user":
            common.write_public_staging_segment(owner, gen, list(public_rows))
        else:
            common.write_public_search_segment(list(public_rows), generation=gen, strict=True)


def _validate_rebuild_user(owner: str, generation: str, expected_rows: int) -> int:
    """校验 shadow 代际：全分页读取 DDB 行，核对归属/代际/状态/行数。"""
    gen = str(generation)
    items = _retry_ddb_throttle(lambda: ddb.query_all_notes(owner, gen))
    if len(items) != int(expected_rows):
        # 同一 note_id 的历史重复对象会折叠为同一 shadow 行；按有效对象去重集合核对。
        row_ids = {str(item.get("note_id") or "") for item in items}
        row_ids.discard("")
        if row_ids != _rebuild_distinct_note_ids(owner):
            raise RuntimeError("rebuild_validation_count")
    owner_key = f"USER#{owner}#GEN#{gen}"
    expected_sk = f"GEN#{gen}"
    for item in items:
        row = ddb.note_row_from_item(item)
        if str(item.get("owner_uuid") or "") != owner:
            raise RuntimeError("rebuild_validation_owner")
        if str(item.get("generation") or "") != gen:
            raise RuntimeError("rebuild_validation_generation")
        if str(item.get("sk") or "") != expected_sk:
            raise RuntimeError("rebuild_validation_sk")
        if str(item.get("gsi_owner_pk") or "") != owner_key:
            raise RuntimeError("rebuild_validation_gsi")
        if not str(row.get("note_id") or ""):
            raise RuntimeError("rebuild_validation_note_id")
        if str(row.get("owner_uuid") or "") != owner:
            raise RuntimeError("rebuild_validation_row_owner")
        if str(row.get("state") or "") not in (const.TARGET_ACTIVE, const.TARGET_TRASHED):
            raise RuntimeError("rebuild_validation_state")
        if not str(row.get("key") or ""):
            raise RuntimeError("rebuild_validation_key")
    return len(items)


def _scan_publish_tokens_by_owner() -> dict[str, list[dict[str, Any]]]:
    """一次遍历 publinks 真源，按 owner 归集 token 清单；重建多个用户时复用同一轮扫描。"""
    grouped: dict[str, list[dict[str, Any]]] = {}
    for item in common.list_all(const.PUBLINKS):
        key = item["key"]
        if "/_owners/" in key or "/_by_note/" in key or not key.endswith(".json"):
            continue
        value, _etag = common.get_json(key, missing_ok=True)
        if not isinstance(value, dict):
            continue
        owner = str(value.get("owner_uuid") or "")
        if not owner:
            continue
        grouped.setdefault(owner, []).append(
            {"token": value.get("token"), "note_id": value.get("note_id"), "status": value.get("status")}
        )
    return grouped


def _rebuild_write_publish_owner(
    owner: str,
    generation: str,
    cache: dict[str, Any] | None = None,
) -> None:
    gen = str(generation)
    grouped: Mapping[str, Sequence[Mapping[str, Any]]] | None = None
    if cache is not None:
        grouped = cache.get("by_owner")
    if grouped is None:
        grouped = _scan_publish_tokens_by_owner()
        if cache is not None:
            cache["by_owner"] = grouped
    tokens = [dict(entry) for entry in (grouped.get(owner) or [])]
    common.put_json(
        common.publish_owner_key(owner, gen),
        {"schema_version": const.SCHEMA_VERSION, "owner_uuid": owner, "updated_at": common.now_ms(), "tokens": tokens},
    )


def _apply_user_public_staging(owner: str, generation: str) -> None:
    gen = str(generation)
    prefix = common.public_index_staging_prefix(owner, gen)
    items = common.list_all(prefix)
    if not items:
        return
    items.sort(key=lambda item: item["key"])
    rows: list[dict[str, Any]] = []
    for item in items:
        rows.extend(
            common.read_parquet(
                item["key"],
                columns=common.PUBLIC_SEARCH_READ_COLUMNS,
                missing_ok=True,
            )
        )
    if rows:
        active_public_generation = common.public_index_active_generation()
        common.write_public_search_segment(rows, generation=active_public_generation, strict=True)
    common.delete_many([item["key"] for item in items])


def _job_rebuild_index(owner: str, job: Mapping[str, Any], cursor: Any, budget: _Budget) -> tuple[int, list[str], bool, dict[str, Any]]:
    lock_state: dict[str, Any] = {"user": None}
    try:
        return _job_rebuild_index_inner(owner, job, cursor, budget, lock_state)
    except Exception:
        locked = lock_state.get("user")
        if locked:
            try:
                common.release_lock(str(locked), const.REBUILD_TARGET_LOCK, str(job.get("job_id") or ""))
            except Exception as exc:  # noqa: BLE001 - 释放失败由 TTL 兜底
                common.record_soft_log(rebuild_target_unlock_failed=type(exc).__name__)
        raise


def _job_rebuild_index_inner(
    owner: str,
    job: Mapping[str, Any],
    cursor: Any,
    budget: _Budget,
    lock_state: dict[str, Any],
) -> tuple[int, list[str], bool, dict[str, Any]]:
    job_id = str(job.get("job_id") or "")
    scope = job.get("scope") or {}
    kind = str(scope.get("kind") or "all")
    cursor = dict(cursor) if isinstance(cursor, dict) else {}
    publish_owner_cache: dict[str, Any] = {}

    users = cursor.get("users")
    if not isinstance(users, list):
        users = []
        if kind == "user" and scope.get("user_uuid"):
            users = [str(scope["user_uuid"])]
        else:
            for prefix in common.list_common_prefixes(const.USERS):
                candidate = prefix[len(const.USERS) :].rstrip("/")
                if candidate and not candidate.startswith("_"):
                    users.append(candidate)
        cursor = {
            **cursor,
            "users": users,
            "index": 0,
            "key_cursor": None,
            "locked_user": None,
            "user_base_generation": None,
            "user_scanned": 0,
        }
    # 每次调用都基于最新 cursor 状态重建局部变量。
    index = int(cursor.get("index") or 0)
    key_cursor = cursor.get("key_cursor")
    locked_user = cursor.get("locked_user")
    user_base_generation = cursor.get("user_base_generation")
    user_scanned = int(cursor.get("user_scanned") or 0)
    public_base_generation = cursor.get("public_base_generation")
    public_switched = bool(cursor.get("public_switched"))

    def _cursor_out(counted: bool = True) -> dict[str, Any]:
        return {
            "users": users,
            "index": index,
            "key_cursor": key_cursor,
            "counted": counted,
            "locked_user": locked_user,
            "user_base_generation": user_base_generation,
            "user_scanned": user_scanned,
            "public_base_generation": public_base_generation,
            "public_switched": public_switched,
        }

    result_extra: dict[str, Any] = {}
    if not cursor.get("counted"):
        if budget.expired():
            return 0, [], False, {"cursor": _cursor_out(False)}
        total = 0
        for uuid in users:
            if budget.expired():
                return 0, [], False, {"cursor": _cursor_out(False)}
            total += len(_rebuild_note_keys(uuid))
        if kind == "all":
            public_state = common.index_generation_state(const.PUBLIC_INDEX_OWNER) or {}
            active_public = str(public_state.get("generation") or const.DEFAULT_INDEX_GENERATION)
            if active_public == job_id:
                # 上次已切换公开指针（进度未写回）：绝不清理已切换的 live 代际。
                public_switched = True
                public_base_generation = str(
                    public_state.get("previous_generation") or const.DEFAULT_INDEX_GENERATION
                )
            elif str(public_state.get("building_generation") or "") == job_id:
                public_base_generation = active_public
            else:
                if budget.expired():
                    return 0, [], False, {"cursor": _cursor_out(False)}
                _reset_public_index(job_id)
                public_base_generation = _retry_ddb_throttle(lambda: common.begin_public_index_build(job_id))
        updated = common.update_job_fields(job, {"total": total})
        if updated is None:
            raise _JobConflict()
        if isinstance(job, dict):
            job.clear()
            job.update(updated)
        result_extra["total"] = total

    processed = 0
    failed: list[str] = []
    scanned_this_call = 0
    corrupt_this_call = 0

    while processed < BATCH and index < len(users):
        if budget.expired():
            break
        uuid = users[index]
        active = common.active_index_generation(uuid)
        if active == job_id:
            # 上次已成功切换指针但任务进度未写回：跳过构建，仅补齐单用户 staging 应用与释放锁。
            if kind == "user":
                _apply_user_public_staging(uuid, job_id)
            common.release_lock(uuid, const.REBUILD_TARGET_LOCK, job_id)
            index += 1
            key_cursor = None
            locked_user = None
            lock_state["user"] = None
            user_base_generation = None
            user_scanned = 0
            continue

        busy = common.acquire_or_renew_lock(
            uuid,
            const.REBUILD_TARGET_LOCK,
            job_id,
            job_fields={"type": "rebuild_index", "scope": scope},
            ttl_sec=const.REBUILD_TARGET_LOCK_TTL_SEC,
        )
        while busy:
            # 在线写短暂持有同一目标锁（online_write）时等待其提交后再进入 shadow 构建，
            # 避免重建扫描/切换与在线写交错；其他重建任务占用则直接视为冲突。
            found = common.find_lock(uuid, const.REBUILD_TARGET_LOCK)
            if found:
                found_job = found.get("job") if isinstance(found.get("job"), Mapping) else {}
                if str(found_job.get("type") or "") != const.ONLINE_WRITE_LOCK_TYPE:
                    raise RuntimeError("rebuild_target_busy")
            if budget.expired():
                return processed, failed, False, {"cursor": _cursor_out(False)}
            time.sleep(0.05)
            busy = common.acquire_or_renew_lock(
                uuid,
                const.REBUILD_TARGET_LOCK,
                job_id,
                job_fields={"type": "rebuild_index", "scope": scope},
                ttl_sec=const.REBUILD_TARGET_LOCK_TTL_SEC,
            )
        locked_user = uuid
        lock_state["user"] = uuid

        if user_base_generation is None:
            user_base_generation = active
            key_cursor = None
            user_scanned = 0
            _rebuild_reset_user(uuid, job_id, kind)
        elif str(user_base_generation) != active:
            raise RuntimeError("generation_changed")

        keys = _rebuild_note_keys(uuid)
        remaining = [key for key in keys if key_cursor is None or key > str(key_cursor)]
        if remaining:
            batch = remaining[: BATCH - processed]
            scanned, refs_acc, dirs_acc, search_rows, public_rows, corrupt, corrupt_keys, consumed = _rebuild_scan_batch(
                uuid, batch, budget, job_id
            )
            if consumed:
                _rebuild_flush_batch(
                    uuid,
                    refs_acc,
                    dirs_acc,
                    search_rows,
                    job_id,
                    public_rows=public_rows,
                    kind=kind,
                )
                processed += consumed
                scanned_this_call += scanned
                corrupt_this_call += corrupt
                failed.extend(corrupt_keys)
                key_cursor = batch[consumed - 1]
                user_scanned += scanned
            if consumed < len(batch):
                break
            remaining_after = [key for key in keys if key > str(key_cursor or "")]
            if remaining_after:
                continue

        _validate_rebuild_user(uuid, job_id, user_scanned)
        _rebuild_write_publish_owner(uuid, job_id, publish_owner_cache)
        switched = _retry_ddb_throttle(lambda: common.switch_index_generation(uuid, job_id, str(user_base_generation)))
        if not switched:
            latest_active = common.active_index_generation(uuid)
            if latest_active != job_id:
                raise RuntimeError("generation_switch_conflict")
        if kind == "user":
            _apply_user_public_staging(uuid, job_id)
        common.release_lock(uuid, const.REBUILD_TARGET_LOCK, job_id)
        index += 1
        key_cursor = None
        locked_user = None
        lock_state["user"] = None
        user_base_generation = None
        user_scanned = 0

    done = index >= len(users)
    if done and kind == "all" and not public_switched:
        if budget.expired():
            done = False
        else:
            for uuid in users:
                if common.active_index_generation(uuid) != job_id:
                    raise RuntimeError("rebuild_public_validation_failed")
            switched_public = _retry_ddb_throttle(
                lambda: common.switch_public_index_generation(
                    job_id,
                    str(public_base_generation if public_base_generation is not None else const.DEFAULT_INDEX_GENERATION),
                )
            )
            if not switched_public and common.public_index_active_generation() != job_id:
                raise RuntimeError("public_generation_switch_conflict")
            public_switched = True

    previous = job.get("result") if isinstance(job.get("result"), dict) else {}
    result: dict[str, Any] = {
        "cursor": _cursor_out(),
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


def _rebuild_current_target(job: Mapping[str, Any]) -> str | None:
    scope = job.get("scope") or {}
    if str(scope.get("kind") or "all") == "user" and scope.get("user_uuid"):
        return str(scope["user_uuid"])
    cursor = job.get("cursor")
    if isinstance(cursor, dict):
        locked = cursor.get("locked_user")
        if locked:
            return str(locked)
        users = cursor.get("users")
        index = cursor.get("index")
        if isinstance(users, list) and isinstance(index, int) and 0 <= index < len(users):
            return str(users[index])
    return None


def _rebuild_release_all(owner: str, job: Mapping[str, Any], failed: bool) -> None:
    job_id = str(job.get("job_id") or "")
    if not job_id:
        return
    target = _rebuild_current_target(job)
    if target:
        try:
            common.release_lock(target, const.REBUILD_TARGET_LOCK, job_id)
        except Exception as exc:  # noqa: BLE001 - TTL 兜底
            common.record_soft_log(rebuild_target_unlock_failed=type(exc).__name__)
    try:
        common.release_lock(owner, common.lock_key("rebuild_index"), job_id)
    except Exception as exc:  # noqa: BLE001 - TTL 兜底
        common.record_soft_log(rebuild_admin_unlock_failed=type(exc).__name__)
    try:
        common.release_global_lock(const.REBUILD_GLOBAL_LOCK, job_id)
    except Exception as exc:  # noqa: BLE001 - TTL 兜底
        common.record_soft_log(rebuild_global_unlock_failed=type(exc).__name__)
    if failed:
        try:
            common.cancel_public_index_build(job_id)
        except Exception as exc:  # noqa: BLE001 - building 标记可由下一次重建覆盖
            common.record_soft_log(rebuild_cancel_build_failed=type(exc).__name__)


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
    if str(job.get("type") or "") == "rebuild_index":
        _rebuild_release_all(owner, job, failed=False)
    return True


def _elapsed_ms(started: float) -> int:
    return max(0, int((time.perf_counter() - started) * 1000))


def _retry_or_fail(
    owner: str,
    job: dict[str, Any],
    job_type: str,
    job_id: str,
    exc: Exception,
    context: Any,
    started: float,
) -> dict[str, Any]:
    """运行级异常：前 2 次以 continue 重投，第 3 次置 failed 并保留已有失败清单。"""
    existing_error = job.get("error") if isinstance(job.get("error"), dict) else {}
    failed_keys = [str(value) for value in (existing_error.get("failed_keys") or []) if value]
    attempts = int(job.get("attempts") or 0) + 1
    invoke_error = ""
    route_key = f"job:{job_type}"
    is_s3_config = isinstance(exc, common.S3ConfigError)
    failure_reason = "s3_config_error" if is_s3_config else type(exc).__name__
    config_metrics = {const.METRIC_S3_CONFIG_ERROR: 1} if is_s3_config else None
    failed_metrics = dict(config_metrics or {})
    failed_metrics[const.METRIC_JOB_FAILED] = 1
    if attempts <= MAX_RUN_RETRIES:
        updated = common.update_job_fields(job, {"attempts": attempts})
        if updated is None:
            common.log_event(
                route_key,
                status="conflict",
                context=context,
                error_code=const.LOG_CODE_JOB_CONFLICT,
                elapsed_ms=_elapsed_ms(started),
                user_uuid=owner,
                job_id=job_id,
                extra={"job_type": job_type, "reason": "job_conflict"},
            )
            return {"ok": True, "conflict": True}
        try:
            common.invoke_job_worker(job_id, "continue", owner)
        except Exception as invoke_exc:  # noqa: BLE001 - 重投失败直接置 failed
            job = updated
            invoke_error = type(invoke_exc).__name__
        else:
            common.log_event(
                route_key,
                status="retrying",
                context=context,
                error_code=None,
                elapsed_ms=_elapsed_ms(started),
                user_uuid=owner,
                job_id=job_id,
                extra={
                    "job_type": job_type,
                    "reason": failure_reason,
                    "attempts": attempts,
                    "retrying": True,
                },
                metrics=config_metrics,
            )
            return {"ok": True}
    updated = common.update_job_fields(
        job,
        {
            "status": const.JOB_STATUS_FAILED,
            "attempts": attempts,
            "error": {"code": "JOB_FAILED", "message": "任务执行失败", "failed_keys": failed_keys[:MAX_FAILED_KEYS]},
        },
    )
    if updated is not None:
        lock_value = _job_lock_value(job, owner)
        if lock_value:
            common.release_lock(owner, lock_value, job_id)
        if job_type == "rebuild_index":
            _rebuild_release_all(owner, updated, failed=True)
    extra: dict[str, Any] = {
        "job_type": job_type,
        "reason": failure_reason,
        "attempts": attempts,
        "failed_keys": len(failed_keys),
        "conflict": updated is None,
    }
    if invoke_error:
        extra["invoke_error"] = invoke_error
    common.log_event(
        route_key,
        status="failed",
        context=context,
        level="ERROR",
        error_code=const.LOG_CODE_S3_CONFIG_ERROR if is_s3_config else const.LOG_CODE_JOB_FAILED,
        elapsed_ms=_elapsed_ms(started),
        user_uuid=owner,
        job_id=job_id,
        extra=extra,
        metrics=failed_metrics,
    )
    return {"ok": False}


def _handle(event: dict[str, Any], context: Any) -> dict[str, Any]:
    started = time.perf_counter()
    job_id = str(event.get("job_id") or "")
    reason = str(event.get("reason") or "")
    owner = str(event.get("user_uuid") or "")
    if not common.is_ulid(job_id) or reason not in ("start", "continue"):
        common.log_event(
            "job:invalid",
            status="rejected",
            context=context,
            error_code=const.LOG_CODE_EVENT_INVALID,
            elapsed_ms=_elapsed_ms(started),
            user_uuid=owner or None,
            job_id=job_id or None,
            extra={"reason": "bad_event"},
        )
        return {"ok": False}
    if not owner:
        owner = _find_job_owner(job_id) or ""
    if not owner:
        common.log_event(
            "job:invalid",
            status="failed",
            context=context,
            error_code=const.LOG_CODE_JOB_NOT_FOUND,
            elapsed_ms=_elapsed_ms(started),
            job_id=job_id,
            extra={"reason": "owner_missing"},
        )
        return {"ok": False}

    job = common.get_job(owner, job_id)
    if not job:
        common.log_event(
            "job:invalid",
            status="failed",
            context=context,
            error_code=const.LOG_CODE_JOB_NOT_FOUND,
            elapsed_ms=_elapsed_ms(started),
            user_uuid=owner,
            job_id=job_id,
            extra={"reason": "job_missing"},
        )
        return {"ok": False}
    job_type = str(job.get("type") or "")
    route_key = f"job:{job_type}" if job_type else "job:invalid"
    if job.get("status") in (const.JOB_STATUS_DONE, const.JOB_STATUS_FAILED, const.JOB_STATUS_PARTIAL):
        common.log_event(
            route_key,
            status="skipped",
            context=context,
            error_code=None,
            elapsed_ms=_elapsed_ms(started),
            user_uuid=owner,
            job_id=job_id,
            extra={"job_type": job_type or None, "reason": "already_terminal"},
        )
        return {"ok": True}
    if int(job.get("expires_at") or 0) and int(job.get("expires_at") or 0) < common.now_ms():
        common.log_event(
            route_key,
            status="expired",
            context=context,
            error_code=const.LOG_CODE_JOB_EXPIRED,
            elapsed_ms=_elapsed_ms(started),
            user_uuid=owner,
            job_id=job_id,
            extra={"job_type": job_type or None, "reason": "job_expired"},
        )
        return {"ok": False}

    handlers = {
        "move_dir": _job_move_dir,
        "delete_dir": _job_delete_dir,
        "restore_dir": _job_restore_dir,
        "purge_note": _job_purge,
        "purge_notes": _job_purge,
        "purge_dir": _job_purge,
        "delete_user": _job_delete_user,
        "export_dir": _job_export,
        "rebuild_index": _job_rebuild_index,
    }
    if job_type not in handlers:
        _finalize(owner, job, [job_type], {"error": "unknown_job_type"})
        common.log_event(
            route_key,
            status="failed",
            context=context,
            error_code=const.LOG_CODE_JOB_INVALID,
            elapsed_ms=_elapsed_ms(started),
            user_uuid=owner,
            job_id=job_id,
            extra={"job_type": job_type or None, "reason": "unknown_job_type"},
            metrics={const.METRIC_JOB_FAILED: 1},
        )
        return {"ok": False}

    budget = _Budget(context)
    try:
        if job_type == "rebuild_index":
            if not common.renew_global_lock(const.REBUILD_GLOBAL_LOCK, job_id):
                raise RuntimeError("rebuild_global_lock_lost")
            if not common.renew_lock(owner, common.lock_key("rebuild_index"), job_id):
                raise RuntimeError("rebuild_admin_lock_lost")
        processed, failed, done, result = handlers[job_type](owner, job, job.get("cursor"), budget)
    except _JobConflict:
        common.log_event(
            route_key,
            status="conflict",
            context=context,
            error_code=const.LOG_CODE_JOB_CONFLICT,
            elapsed_ms=_elapsed_ms(started),
            user_uuid=owner,
            job_id=job_id,
            extra={"job_type": job_type, "reason": "job_conflict"},
        )
        return {"ok": True, "conflict": True}
    except Exception as exc:  # noqa: BLE001
        return _retry_or_fail(owner, job, job_type, job_id, exc, context, started)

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
        "attempts": 0,
    }
    if failed:
        fields["error"] = {"code": "JOB_PARTIAL", "message": "部分对象处理失败", "failed_keys": all_failed[:MAX_FAILED_KEYS]}
    updated = common.update_job_fields(job, fields)
    if updated is None:
        extra: dict[str, Any] = {"job_type": job_type, "reason": "job_conflict"}
        if budget.yielded:
            extra["timeout_stop"] = True
        common.log_event(
            route_key,
            status="conflict",
            context=context,
            error_code=const.LOG_CODE_JOB_CONFLICT,
            elapsed_ms=_elapsed_ms(started),
            user_uuid=owner,
            job_id=job_id,
            extra=extra,
            metrics={"JobsRunTimeoutStop": 1} if budget.yielded else None,
        )
        return {"ok": True, "conflict": True}

    final_counts: dict[str, int] = {}
    delete_failed = False
    if not done:
        try:
            common.invoke_job_worker(job_id, "continue", owner)
        except Exception as exc:  # noqa: BLE001 - 续跑投递失败进入运行级异常重试
            return _retry_or_fail(owner, updated, job_type, job_id, exc, context, started)
    else:
        final_result = updated.get("result") or {}
        if isinstance(result, dict):
            final_result.update({k: v for k, v in result.items() if k not in ("purged", "freed_bytes")})
        if not _finalize(owner, updated, all_failed, final_result):
            common.log_event(
                route_key,
                status="conflict",
                context=context,
                error_code=const.LOG_CODE_JOB_CONFLICT,
                elapsed_ms=_elapsed_ms(started),
                user_uuid=owner,
                job_id=job_id,
                extra={"job_type": job_type, "reason": "job_conflict", "phase": "finalize"},
            )
            return {"ok": True, "conflict": True}
        if job_type == "delete_user":
            for key in ("objects_deleted", "notes_deleted", "dirs_deleted", "shares_revoked", "shares_deleted", "jobs_deleted"):
                final_counts[key] = int(final_result.get(key) or 0)
            if not all_failed:
                try:
                    common.delete_job(owner, job_id)
                except Exception as exc:  # noqa: BLE001 - 任务记录由 TTL 兜底
                    delete_failed = True
                    common.record_soft_log(job_delete_failed=type(exc).__name__)

    status = "batch_done" if not done else ("partial" if all_failed else "done")
    error_code = const.LOG_CODE_JOB_PARTIAL if all_failed else (const.LOG_CODE_JOB_DELETE_FAILED if delete_failed else None)
    extra = {
        "job_type": job_type,
        "items": processed,
        "failed": len(failed),
        "progress": progress,
        "total": total,
        "reason": reason,
        **final_counts,
    }
    if budget.yielded:
        extra["timeout_stop"] = True
    common.log_event(
        route_key,
        status=status,
        context=context,
        level="WARN" if (status == "partial" or delete_failed) else "INFO",
        error_code=error_code,
        elapsed_ms=_elapsed_ms(started),
        user_uuid=owner,
        job_id=job_id,
        extra=extra,
        metrics={"JobsRunTimeoutStop": 1} if budget.yielded else None,
    )
    return {"ok": True}


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    token = common.begin_log_capture()
    try:
        return _handle(event, context)
    finally:
        common.end_log_capture(token)
