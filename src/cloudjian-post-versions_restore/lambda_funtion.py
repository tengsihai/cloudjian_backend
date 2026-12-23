"""POST /notes/{note_id}/versions/{ts}/restore —— 回滚版本（cloudjian-versions-restore-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, const


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event)
    caller_uuid = caller["user_uuid"]
    params = common.path_params(event)
    raw_note_id = params.get("note_id") or ""
    ts = params.get("ts") or ""
    if not common.is_ulid(raw_note_id) or not common.is_ts(ts):
        raise common.ApiError(400, "NOTE_PATH_INVALID")
    note_id = raw_note_id.upper()
    body = common.parse_json_body(event)
    if "base_version" not in body:
        raise common.ApiError(400, "NOTE_PATH_INVALID")
    base_version = common.parse_int(body.get("base_version"), minimum=1, code="NOTE_PATH_INVALID")

    owner_uuid = common.find_note_owner(caller_uuid, note_id)
    if not owner_uuid:
        raise common.ApiError(404, "NOTE_NOT_FOUND")
    conflict = common.note_job_conflict(owner_uuid, note_id)
    if conflict:
        raise common.job_running_error(conflict)

    with common.note_write_lock(owner_uuid, note_id):
        conflict = common.note_job_conflict(owner_uuid, note_id)
        if conflict:
            raise common.job_running_error(conflict)
        generation = common.active_index_generation(owner_uuid)
        public_generation = common.public_index_write_generation()
        pointer = common.get_note_map(owner_uuid, note_id, generation=generation)
        if not pointer:
            raise common.ApiError(404, "NOTE_NOT_FOUND")
        if pointer.get("state") == const.TARGET_TRASHED:
            raise common.ApiError(409, "DELETE_CONFLICT")

        common.require_note_access(
            caller_uuid,
            owner_uuid,
            note_id,
            str(pointer.get("category_path") or ""),
            need="edit",
            forbidden_code="NOTE_ROLLBACK_FORBIDDEN",
        )
        conflict = common.note_job_conflict(owner_uuid, note_id)
        if conflict:
            raise common.job_running_error(conflict)

        note = common.get_note(owner_uuid, note_id, generation=generation)
        if note is None:
            raise common.ApiError(404, "NOTE_NOT_FOUND")
        _pointer, current_fm, current_body, current_text, current_etag = note
        current_version = int(current_fm.get("version") or 0)
        if current_version != base_version:
            raise common.ApiError(412, "NOTE_CONFLICT")

        target_obj = common.get_object(common.version_key(owner_uuid, note_id, ts), missing_ok=True)
        if target_obj is None:
            raise common.ApiError(404, "VERSION_NOT_FOUND")
        target_fm, target_body = common.document_from_bytes(target_obj["body"])

        snapshot_saved, _snapshot_ts = common.save_version_snapshot(owner_uuid, note_id, current_text, common.now_ms())

        now = common.now_ms()
        new_fm = dict(current_fm)
        for field in ("title", "tags", "lang"):
            if field in target_fm and target_fm.get(field) is not None:
                new_fm[field] = target_fm[field]
        new_fm["version"] = current_version + 1
        new_fm["updated_at"] = now
        new_fm["updated_by"] = caller_uuid
        contributors = [str(uid) for uid in (current_fm.get("contributors") or []) if isinstance(uid, str)]
        if owner_uuid not in contributors:
            contributors.insert(0, owner_uuid)
        if caller_uuid not in contributors:
            contributors.append(caller_uuid)
        new_fm["contributors"] = contributors
        new_fm["content_sha256"] = common.sha256_text(target_body)
        new_fm["schema_version"] = const.SCHEMA_VERSION
        document = common.render_document(new_fm, target_body)
        key = str(pointer.get("key") or "")
        try:
            new_etag = common.put_bytes(
                key,
                document.encode("utf-8"),
                const.MARKDOWN_CONTENT_TYPE,
                if_match=current_etag,
                cache_control="private, no-store",
            )
        except common.S3Conflict as exc:
            latest = common.head(key)
            raise common.ApiError(412, "NOTE_CONFLICT", headers={"ETag": (latest or {}).get("etag")}) from exc

        row = common.note_index_row(
            owner_uuid,
            pointer,
            new_fm,
            len(document.encode("utf-8")),
            has_public_token=bool(new_fm.get("public_token")),
            links=common.parse_wiki_links(target_body),
            files=common.parse_file_refs(target_body),
        )
        try:
            updated = common.update_index_row(
                owner_uuid,
                row,
                expected_version=current_version,
                expected_state=const.TARGET_ACTIVE,
                expected_key=key,
                generation=generation,
            )
        except Exception:
            if not common.restore_object_document(key, current_text, new_etag):
                common.attach_log(event, s3_rollback="failed")
                raise common.ApiError(500, "INTERNAL_ERROR")
            raise
        if not updated:
            if not common.restore_object_document(key, current_text, new_etag):
                common.attach_log(event, s3_rollback="failed")
                raise common.ApiError(500, "INTERNAL_ERROR")
            latest = common.head(key)
            raise common.ApiError(412, "NOTE_CONFLICT", headers={"ETag": (latest or {}).get("etag")})
        common.write_search_update(
            owner_uuid,
            note_id,
            str(current_fm.get("title") or ""),
            list(current_fm.get("tags") or []),
            current_body,
            str(new_fm.get("title") or ""),
            list(new_fm.get("tags") or []),
            target_body,
            generation=generation,
        )
        # 公开搜索索引只看有没有分享 token；是否过期由 publink 记录在读取时复核。
        old_public = bool(current_fm.get("public_token"))
        new_public = bool(new_fm.get("public_token"))
        if old_public and new_public:
            common.write_public_search_update(
                note_id,
                str(current_fm.get("title") or ""),
                list(current_fm.get("tags") or []),
                current_body,
                str(new_fm.get("title") or ""),
                list(new_fm.get("tags") or []),
                target_body,
                generation=public_generation,
            )
        elif old_public:
            common.write_public_search_delete(
                note_id,
                str(current_fm.get("title") or ""),
                list(current_fm.get("tags") or []),
                current_body,
                generation=public_generation,
            )
        elif new_public:
            common.write_public_search_upsert(
                note_id,
                str(new_fm.get("title") or ""),
                list(new_fm.get("tags") or []),
                target_body,
                generation=public_generation,
            )

        # 与保存共用同一引用校正逻辑（条件写 + 冲突重试）；失败不影响回滚结果，由维护任务对账兜底。
        try:
            common.sync_note_asset_refs(owner_uuid, note_id, target_body, generation=generation)
        except Exception as exc:  # noqa: BLE001 - 引用索引可重建，失败不影响回滚
            common.record_soft_log(refs_correction_failed=type(exc).__name__)

        common.attach_log(
            event,
            version_from=current_version,
            version_to=int(new_fm["version"]),
            restored_from=int(ts),
            snapshot=snapshot_saved,
        )
        return common.ok(
            {"note_id": note_id, "version": new_fm["version"], "restored_from": int(ts)},
            headers={"ETag": new_etag},
        )


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("POST /notes/{note_id}/versions/{ts}/restore", event, context, logic)
