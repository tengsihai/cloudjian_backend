"""DELETE /notes/{note_id} —— 删除笔记进回收站（cloudjian-notes-delete-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, const, ddb


def _trash_document(frontmatter: Mapping[str, Any], body: str, now: int, deleted_by: str) -> str:
    trashed = dict(frontmatter)
    trashed["version"] = int(frontmatter.get("version") or 1) + 1
    trashed["trashed_at"] = now
    trashed["purge_after"] = now + const.TRASH_RETENTION_MS
    trashed["deleted_by"] = deleted_by
    trashed["original_category"] = str(frontmatter.get("category") or "")
    trashed["original_slug"] = str(frontmatter.get("slug") or "")
    return common.render_document(trashed, body)


def _move_assets(owner_uuid: str, note_id: str, body: str, generation: str | None = None) -> tuple[int, int, str | None]:
    asset_ids = list(dict.fromkeys(common.asset_placeholders(body)))
    if not asset_ids:
        # 正文没有图片引用时无需读取 assets/_refs.msgpack。
        return 0, 0, None
    gen = generation if generation is not None else common.active_index_generation(owner_uuid)
    refs_doc = common.read_refs(owner_uuid, generation=gen)
    moved = 0
    failed = 0
    failed_reason: str | None = None
    moved_ids: list[str] = []
    for asset_id in asset_ids:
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
            moved_ids.append(asset_id)
            moved += 1
        except Exception as exc:  # noqa: BLE001 - 单张失败不阻断删除
            failed += 1
            if failed_reason is None:
                failed_reason = type(exc).__name__
    if moved_ids:

        def _mutate(refs_map: dict[str, Any]) -> bool:
            changed = False
            for asset_id in moved_ids:
                raw = refs_map.get(asset_id)
                if not isinstance(raw, list) or note_id not in raw:
                    continue
                remaining = [str(value) for value in raw if value != note_id]
                if remaining:
                    refs_map[asset_id] = remaining
                else:
                    refs_map.pop(asset_id, None)
                changed = True
            return changed

        try:
            common.update_refs(owner_uuid, _mutate, generation=gen)
        except Exception:  # noqa: BLE001 - 引用索引可重建，失败由对账兜底
            common.record_soft_log(refs_cleaned=False)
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
    conflict = common.note_job_conflict(owner_uuid, note_id)
    if conflict:
        raise common.job_running_error(conflict)

    with common.note_write_lock(owner_uuid, note_id):
        conflict = common.note_job_conflict(owner_uuid, note_id)
        if conflict:
            raise common.job_running_error(conflict)
        generation = common.active_index_generation(owner_uuid)
        item = ddb.get_note_item(note_id, owner_uuid=owner_uuid, generation=generation)
        if not item:
            raise common.ApiError(404, "NOTE_NOT_FOUND")
        pointer = ddb.note_pointer_from_item(item)
        if pointer.get("state") == const.TARGET_TRASHED:
            raise common.ApiError(409, "DELETE_CONFLICT")
        if pointer.get("state") != const.TARGET_ACTIVE:
            raise common.ApiError(404, "NOTE_NOT_FOUND")
        # 直接按索引行指针读正文，避免 get_note 再重读同一条笔记行。
        obj = common.get_object(str(pointer.get("key") or ""), missing_ok=True)
        if obj is None:
            raise common.ApiError(404, "NOTE_NOT_FOUND")
        raw_body = obj["body"]
        frontmatter, body = common.document_from_bytes(raw_body)
        if not frontmatter.get("note_id"):
            frontmatter["note_id"] = note_id
        etag = obj.get("etag")
        if if_match and if_match.strip() and if_match != etag and if_match.strip('"') != str(etag or "").strip('"'):
            raise common.ApiError(412, "NOTE_CONFLICT", headers={"ETag": etag})

        public_token = frontmatter.get("public_token")
        public_generation = common.public_index_write_generation() if public_token else None
        old_version = int(frontmatter.get("version") or 1)
        old_key = str(pointer.get("key") or "")
        now = common.now_ms()
        trash_document = _trash_document(frontmatter, body, now, caller_uuid)
        trash_document_bytes = trash_document.encode("utf-8")
        trash_fm, _trash_body = common.document_from_bytes(trash_document_bytes)
        trash_key = common.trash_key(owner_uuid, note_id)
        common.put_bytes(
            trash_key,
            trash_document_bytes,
            const.MARKDOWN_CONTENT_TYPE,
            if_none_match=True,
            tags={const.TAG_RETENTION_KEY: const.TAG_RETENTION_30D},
            cache_control="private, no-store",
        )

        row = common.note_index_row(
            owner_uuid,
            pointer,
            trash_fm,
            len(raw_body),
            state=const.TARGET_TRASHED,
            trashed_at=now,
            links=common.parse_wiki_links(body),
            files=common.parse_file_refs(body),
        )
        try:
            updated = common.update_index_row(
                owner_uuid,
                row,
                expected_version=old_version,
                expected_state=const.TARGET_ACTIVE,
                expected_key=old_key,
                generation=generation,
            )
        except Exception:
            try:
                common.delete(trash_key)
            except Exception:  # noqa: BLE001 - 垃圾对象清理失败由生命周期兜底
                pass
            raise
        if not updated:
            try:
                common.delete(trash_key)
            except Exception:  # noqa: BLE001 - 垃圾对象清理失败由生命周期兜底
                pass
            latest = common.head(old_key) if old_key else None
            raise common.ApiError(412, "NOTE_CONFLICT", headers={"ETag": (latest or {}).get("etag")})

        moved, failed, failed_reason = _move_assets(owner_uuid, note_id, body, generation=generation)
        # 私有与公开搜索删除段共用同一份分词结果，避免有公开链接时重复分词/编码。
        search_rows = common.search_postings_rows(
            note_id,
            "delete",
            str(frontmatter.get("title") or ""),
            list(frontmatter.get("tags") or []),
            body,
        )
        if search_rows:
            common.write_search_segment(owner_uuid, search_rows, generation=generation)
            if public_token:
                common.write_public_search_segment(search_rows, generation=public_generation)

        if old_key:
            try:
                common.delete(old_key)
            except Exception:  # noqa: BLE001 - 删除失败由对账清理
                pass

        log_fields: dict[str, Any] = {"assets_moved": moved, "assets_failed": failed}
        if failed_reason:
            log_fields["reason"] = failed_reason
        common.attach_log(event, **log_fields)
        return common.ok({"note_id": note_id, "trashed": True, "deleted_at": now})


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("DELETE /notes/{note_id}", event, context, logic)
