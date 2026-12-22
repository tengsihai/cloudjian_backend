"""POST /notes/{note_id}/copy —— 复制笔记到其他笔记本（cloudjian-notes-copy-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, const


def _write_new_note(
    owner_uuid: str,
    category_path: str,
    title: str,
    frontmatter: Mapping[str, Any],
    body: str,
    initial_slug: str,
) -> tuple[str, str, str]:
    used_slug = initial_slug
    for attempt in range(3):
        candidate = dict(frontmatter)
        candidate["slug"] = used_slug
        document = common.render_document(candidate, body)
        key = common.note_key(owner_uuid, category_path, used_slug)
        try:
            common.put_bytes(
                key,
                document.encode("utf-8"),
                const.MARKDOWN_CONTENT_TYPE,
                if_none_match=True,
                cache_control="private, no-store",
            )
            return used_slug, key, document
        except common.S3Conflict:
            used_slug = common.ensure_unique_slug(owner_uuid, category_path, title)
    raise common.ApiError(409, "JOB_RUNNING", "同名笔记过多，请稍后再试", log_code=const.LOG_CODE_SLUG_EXHAUSTED)


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event)
    caller_uuid = caller["user_uuid"]
    raw_note_id = common.path_params(event).get("note_id") or ""
    if not common.is_ulid(raw_note_id):
        raise common.ApiError(400, "NOTE_PATH_INVALID")
    source_id = raw_note_id.upper()

    body = common.parse_json_body(event)
    if "category_path" not in body:
        raise common.ApiError(400, "NOTE_PATH_INVALID")
    target = common.validate_category_path(body.get("category_path"))

    owner_uuid = common.find_note_owner(caller_uuid, source_id)
    if not owner_uuid:
        raise common.ApiError(404, "NOTE_NOT_FOUND")
    conflict = common.rebuild_conflict(owner_uuid)
    if conflict:
        raise common.job_running_error(conflict)
    with common.rebuild_write_guard(owner_uuid):
        generation = common.active_index_generation(owner_uuid)
        pointer = common.get_note_map(owner_uuid, source_id, generation=generation)
        if not pointer or pointer.get("state") != const.TARGET_ACTIVE:
            raise common.ApiError(404, "NOTE_NOT_FOUND")
        common.require_note_access(
            caller_uuid,
            owner_uuid,
            source_id,
            str(pointer.get("category_path") or ""),
            need="owner",
            forbidden_code="NOTE_FORBIDDEN",
        )
        if not common.dir_exists(owner_uuid, target):
            raise common.ApiError(404, "DIR_NOT_FOUND")
        conflict = common.dir_job_conflict(owner_uuid, target)
        if conflict:
            raise common.job_running_error(conflict)

        note = common.get_note(owner_uuid, source_id, generation=generation)
        if note is None:
            raise common.ApiError(404, "NOTE_NOT_FOUND")
        _pointer, source_fm, source_body, _old_text, _etag = note
        title = common.normalize_title(source_fm.get("title"))
        tags = common.parse_tags(source_fm.get("tags"))
        lang = common.validate_lang(source_fm.get("lang"))

        # 复制出的笔记不带分享链接。
        now = common.now_ms()
        note_id = common.new_ulid()
        slug = common.ensure_unique_slug(owner_uuid, target, title)
        frontmatter = common.build_frontmatter(
            note_id=note_id,
            title=title,
            slug=slug,
            category_path=target,
            tags=tags,
            lang=lang,
            public_token=None,
            version=1,
            created_at=now,
            updated_at=now,
            updated_by=caller_uuid,
            body=source_body,
            contributors=[owner_uuid],
        )
        actual_slug, key, document = _write_new_note(
            owner_uuid, target, title, frontmatter, source_body, slug
        )
        frontmatter["slug"] = actual_slug

        asset_ids = common.asset_placeholders(source_body)
        try:
            common.merge_note_asset_refs(owner_uuid, note_id, asset_ids, generation=generation)
        except Exception as exc:  # noqa: BLE001 - 引用索引失败时回滚新对象
            common.delete(key, missing_ok=True)
            raise common.ApiError(500, "INTERNAL_ERROR") from exc

        if not common.create_index_row(
            owner_uuid,
            common.note_index_row(
                owner_uuid,
                {"note_id": note_id, "key": key, "category_path": target, "slug": actual_slug},
                frontmatter,
                len(document.encode("utf-8")),
                active_share_count=0,
                has_public_token=False,
                links=common.parse_wiki_links(source_body),
                files=common.parse_file_refs(source_body),
            ),
            generation=generation,
        ):
            raise common.ApiError(500, "INTERNAL_ERROR")
        common.write_search_upsert(owner_uuid, note_id, title, tags, source_body, generation=generation)

        common.attach_log(
            event,
            content_len=len(source_body),
            slug_retry=actual_slug != slug,
            path_depth=len(target.split("/")) if target else 0,
        )
        return common.ok(
            {
                "note_id": note_id,
                "category_path": target,
                "slug": actual_slug,
                "version": 1,
                "created_at": now,
            },
            status=201,
        )


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("POST /notes/{note_id}/copy", event, context, logic)
