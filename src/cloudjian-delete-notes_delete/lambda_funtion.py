"""DELETE /notes/{note_id} —— 删除笔记进回收站（cloudjian-notes-delete-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, const


def _trash_document(frontmatter: Mapping[str, Any], body: str, now: int, deleted_by: str) -> str:
    trashed = dict(frontmatter)
    trashed["trashed_at"] = now
    trashed["purge_after"] = now + const.TRASH_RETENTION_MS
    trashed["deleted_by"] = deleted_by
    trashed["original_category"] = str(frontmatter.get("category") or "")
    trashed["original_slug"] = str(frontmatter.get("slug") or "")
    return common.render_document(trashed, body)


def _move_assets(owner_uuid: str, note_id: str, body: str) -> tuple[int, int, str | None]:
    refs_doc = common.read_refs(owner_uuid)
    refs = refs_doc.get("refs") or {}
    moved = 0
    failed = 0
    failed_reason: str | None = None
    changed_refs = False
    for asset_id in dict.fromkeys(common.asset_placeholders(body)):
        try:
            meta, _etag = common.asset_meta(owner_uuid, asset_id)
            if not meta:
                continue
            referenced_by = common.ref_note_ids(owner_uuid, asset_id, refs_doc)
            if referenced_by != [note_id]:
                continue
            storage_key = str(meta.get("storage_key") or "")
            if not storage_key or storage_key.startswith(common.user_key(owner_uuid, const.ASSETS_TRASH)):
                continue
            filename = str(meta.get("filename") or "file")
            target = common.asset_trash_key(owner_uuid, note_id, asset_id, filename)
            common.copy_object(storage_key, target, tags={const.TAG_RETENTION_KEY: const.TAG_RETENTION_30D})
            meta = dict(meta)
            meta["storage_key"] = target
            meta["state"] = "trashed"
            meta["updated_at"] = common.now_ms()
            common.put_json(common.asset_meta_key(owner_uuid, asset_id), meta)
            common.delete(storage_key)
            refs.pop(asset_id, None)
            changed_refs = True
            moved += 1
        except Exception as exc:  # noqa: BLE001 - 单张失败不阻断删除
            failed += 1
            if failed_reason is None:
                failed_reason = type(exc).__name__
    if changed_refs:
        refs_doc["refs"] = refs
        refs_doc["updated_at"] = common.now_ms()
        common.write_refs(owner_uuid, refs_doc)
    return moved, failed, failed_reason


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event)
    caller_uuid = caller["user_uuid"]
    raw_note_id = common.path_params(event).get("note_id") or ""
    if not common.is_ulid(raw_note_id):
        raise common.ApiError(400, "NOTE_PATH_INVALID")
    note_id = raw_note_id.upper()
    if_match = common.header(event, "If-Match")

    owner_uuid = common.find_note_owner(caller_uuid, note_id)
    if not owner_uuid:
        raise common.ApiError(404, "NOTE_NOT_FOUND")
    if owner_uuid != caller_uuid:
        raise common.ApiError(403, "NOTE_FORBIDDEN")
    pointer = common.get_note_map(owner_uuid, note_id)
    if not pointer:
        raise common.ApiError(404, "NOTE_NOT_FOUND")
    if pointer.get("state") == const.TARGET_TRASHED:
        raise common.ApiError(409, "DELETE_CONFLICT")
    conflict = common.note_job_conflict(owner_uuid, note_id)
    if conflict:
        raise common.job_running_error(conflict)

    note = common.get_note(owner_uuid, note_id)
    if note is None:
        raise common.ApiError(404, "NOTE_NOT_FOUND")
    _pointer, frontmatter, body, text, etag = note
    if if_match and if_match.strip() and if_match != etag and if_match.strip('"') != str(etag or "").strip('"'):
        raise common.ApiError(412, "NOTE_CONFLICT", headers={"ETag": etag})

    now = common.now_ms()
    common.put_bytes(
        common.trash_key(owner_uuid, note_id),
        _trash_document(frontmatter, body, now, caller_uuid).encode("utf-8"),
        const.MARKDOWN_CONTENT_TYPE,
        if_none_match=True,
        tags={const.TAG_RETENTION_KEY: const.TAG_RETENTION_30D},
        cache_control="private, no-store",
    )
    new_pointer = dict(pointer)
    new_pointer["state"] = const.TARGET_TRASHED
    new_pointer["updated_at"] = now
    common.put_note_map(owner_uuid, note_id, new_pointer)

    row = common.note_index_row(
        owner_uuid,
        pointer,
        frontmatter,
        len(text.encode("utf-8")),
        state=const.TARGET_TRASHED,
        trashed_at=now,
        links=common.parse_wiki_links(body),
        files=common.parse_file_refs(body),
    )
    if not common.update_index_row(
        owner_uuid,
        row,
        expected_version=int(frontmatter.get("version") or 1),
    ):
        raise common.ApiError(412, "NOTE_CONFLICT", headers={"ETag": etag})

    moved, failed, failed_reason = _move_assets(owner_uuid, note_id, body)
    common.write_search_delete(
        owner_uuid,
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

    try:
        common.delete(str(pointer.get("key") or ""))
    except Exception:  # noqa: BLE001 - 删除失败由对账清理
        pass

    log_fields: dict[str, Any] = {"assets_moved": moved, "assets_failed": failed}
    if failed_reason:
        log_fields["reason"] = failed_reason
    common.attach_log(event, **log_fields)
    return common.ok({"note_id": note_id, "trashed": True, "deleted_at": now})


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("DELETE /notes/{note_id}", event, context, logic)
