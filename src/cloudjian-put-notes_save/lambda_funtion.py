"""PUT /notes/{note_id} —— 保存笔记（cloudjian-notes-save-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, const


def _etag_equal(left: str | None, right: str | None) -> bool:
    if left is None or right is None:
        return False
    return left == right or left.strip('"') == right.strip('"')


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event)
    caller_uuid = caller["user_uuid"]
    raw_note_id = common.path_params(event).get("note_id") or ""
    if not common.is_ulid(raw_note_id):
        raise common.ApiError(400, "NOTE_PATH_INVALID")
    note_id = raw_note_id.upper()

    if_match = common.header(event, "If-Match")
    if not if_match or not if_match.strip():
        raise common.ApiError(400, "NOTE_IF_MATCH_REQUIRED")

    body = common.parse_json_body(event)
    if "content" not in body or not isinstance(body.get("content"), str):
        raise common.ApiError(400, "NOTE_PATH_INVALID")
    content = body["content"]
    if len(content.encode("utf-8")) > const.MAX_BODY_BYTES:
        raise common.ApiError(413, "NOTE_TOO_LARGE")
    title = common.normalize_title(body["title"]) if "title" in body else None
    tags = common.parse_tags(body.get("tags")) if "tags" in body else None
    lang = common.validate_lang(body.get("lang")) if "lang" in body else None
    if "base_version" in body and body.get("base_version") is not None:
        common.parse_int(body.get("base_version"), minimum=1, code="NOTE_PATH_INVALID")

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
            forbidden_code="NOTE_FORBIDDEN",
        )
        note = common.get_note(owner_uuid, note_id, generation=generation)
        if note is None:
            raise common.ApiError(404, "NOTE_NOT_FOUND")
        _pointer, frontmatter, _old_body, old_text, current_etag = note
        if not _etag_equal(if_match, current_etag):
            raise common.ApiError(412, "NOTE_CONFLICT", headers={"ETag": current_etag})

        old_version = int(frontmatter.get("version") or 1)
        key = str(pointer.get("key") or common.note_key(owner_uuid, str(pointer.get("category_path") or ""), str(pointer.get("slug") or "")))
        now = common.now_ms()
        # 只有正文变化才进入历史；标题/标签等元数据更新不生成版本快照。
        snapshot_saved, _ts = (False, None)
        if content != _old_body:
            snapshot_saved, _ts = common.save_version_snapshot(owner_uuid, note_id, old_text, now)

        new_frontmatter = dict(frontmatter)
        if title is not None:
            new_frontmatter["title"] = title
        if tags is not None:
            new_frontmatter["tags"] = tags
        if lang is not None:
            new_frontmatter["lang"] = lang
        new_frontmatter["version"] = old_version + 1
        new_frontmatter["updated_at"] = now
        new_frontmatter["updated_by"] = caller_uuid
        contributors = [str(uid) for uid in (frontmatter.get("contributors") or []) if isinstance(uid, str)]
        if owner_uuid not in contributors:
            contributors.insert(0, owner_uuid)
        if caller_uuid not in contributors:
            contributors.append(caller_uuid)
        new_frontmatter["contributors"] = contributors
        new_frontmatter["content_sha256"] = common.sha256_text(content)
        new_frontmatter["schema_version"] = const.SCHEMA_VERSION
        document = common.render_document(new_frontmatter, content)

        # 04-笔记保存 §3⑧：条件写冲突重试一次，仍冲突即 412
        new_etag = None
        for attempt in range(2):
            try:
                new_etag = common.put_bytes(
                    key,
                    document.encode("utf-8"),
                    const.MARKDOWN_CONTENT_TYPE,
                    if_match=current_etag,
                    cache_control="private, no-store",
                )
                break
            except common.S3Conflict as exc:
                if attempt == 0:
                    continue
                latest = common.head(key)
                raise common.ApiError(412, "NOTE_CONFLICT", headers={"ETag": (latest or {}).get("etag")}) from exc

        row = common.note_index_row(
            owner_uuid,
            pointer,
            new_frontmatter,
            len(document.encode("utf-8")),
            has_public_token=bool(new_frontmatter.get("public_token")),
            links=common.parse_wiki_links(content),
            files=common.parse_file_refs(content),
        )
        try:
            updated = common.update_index_row(
                owner_uuid,
                row,
                expected_version=old_version,
                expected_state=const.TARGET_ACTIVE,
                expected_key=key,
                generation=generation,
            )
        except Exception:
            # S3 已写入新正文但索引更新异常：尝试写回旧正文，避免索引与正文失配。
            if not common.restore_object_document(key, old_text, new_etag):
                common.attach_log(event, rollback=False)
            raise
        if not updated:
            # 索引条件未命中（并发写）：回滚刚写入的正文，再返回冲突。
            if not common.restore_object_document(key, old_text, new_etag):
                raise common.ApiError(500, "INTERNAL_ERROR")
            latest = common.head(key) or {}
            if latest.get("etag"):
                raise common.ApiError(412, "NOTE_CONFLICT", headers={"ETag": latest.get("etag")})
            raise common.ApiError(412, "NOTE_CONFLICT")

        common.write_search_update(
            owner_uuid,
            note_id,
            str(frontmatter.get("title") or ""),
            list(frontmatter.get("tags") or []),
            _old_body,
            str(new_frontmatter.get("title") or ""),
            list(new_frontmatter.get("tags") or []),
            content,
            generation=generation,
        )
        # 公开搜索索引只看有没有分享 token；是否过期由 publink 记录在读取时复核。
        old_public = bool(frontmatter.get("public_token"))
        new_public = bool(new_frontmatter.get("public_token"))
        if old_public and new_public:
            common.write_public_search_update(
                note_id,
                str(frontmatter.get("title") or ""),
                list(frontmatter.get("tags") or []),
                _old_body,
                str(new_frontmatter.get("title") or ""),
                list(new_frontmatter.get("tags") or []),
                content,
                generation=public_generation,
            )
        elif old_public:
            common.write_public_search_delete(
                note_id,
                str(frontmatter.get("title") or ""),
                list(frontmatter.get("tags") or []),
                _old_body,
                generation=public_generation,
            )
        elif new_public:
            common.write_public_search_upsert(
                note_id,
                str(new_frontmatter.get("title") or ""),
                list(new_frontmatter.get("tags") or []),
                content,
                generation=public_generation,
            )

        # 保存后按正文校正图片引用索引：删掉正文里的图片引用后，ref_count 归零才能物理删除。
        try:
            referenced = set(common.asset_placeholders(content))
            refs_doc = common.read_refs(owner_uuid, generation=generation)
            refs = refs_doc.get("refs") or {}
            changed = False
            for asset_id, note_ids in list(refs.items()):
                ids = [value for value in (note_ids or []) if value]
                if asset_id in referenced:
                    if note_id not in ids:
                        ids.append(note_id)
                        changed = True
                elif note_id in ids:
                    ids = [value for value in ids if value != note_id]
                    changed = True
                refs[asset_id] = ids
            if changed:
                refs_doc["refs"] = refs
                refs_doc["updated_at"] = now
                common.write_refs(owner_uuid, refs_doc, generation=generation)
        except Exception:  # noqa: BLE001 - 引用索引可重建，失败不影响保存
            pass

        common.attach_log(
            event,
            content_len=len(content),
            version_from=old_version,
            version_to=int(new_frontmatter["version"]),
            snapshot=snapshot_saved,
        )
        return common.ok(
            {"note_id": note_id, "version": new_frontmatter["version"], "updated_at": now},
            headers={"ETag": new_etag},
        )


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("PUT /notes/{note_id}", event, context, logic)
