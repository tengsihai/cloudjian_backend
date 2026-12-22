"""POST /notes/{note_id}/move —— 移动笔记到其他笔记本（cloudjian-notes-move-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, const


def _write_new_object(
    owner_uuid: str,
    category_path: str,
    slug: str,
    title: str,
    frontmatter: Mapping[str, Any],
    body: str,
) -> tuple[str, str, str]:
    """写新路径；同名冲突时换 slug 重试一次。返回 (actual_slug, key, document)。"""
    used_slug = slug
    for attempt in range(2):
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
            if attempt == 0:
                used_slug = common.ensure_unique_slug(owner_uuid, category_path, title)
    raise common.ApiError(409, "JOB_RUNNING", "同名笔记过多，请稍后再试", log_code=const.LOG_CODE_SLUG_EXHAUSTED)


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event)
    caller_uuid = caller["user_uuid"]
    raw_note_id = common.path_params(event).get("note_id") or ""
    if not common.is_ulid(raw_note_id):
        raise common.ApiError(400, "NOTE_PATH_INVALID")
    note_id = raw_note_id.upper()

    body = common.parse_json_body(event)
    if "category_path" not in body:
        raise common.ApiError(400, "NOTE_PATH_INVALID")
    target = common.validate_category_path(body.get("category_path"))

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
        pointer = common.get_note_map(owner_uuid, note_id, generation=generation)
        if not pointer or pointer.get("state") != const.TARGET_ACTIVE:
            raise common.ApiError(404, "NOTE_NOT_FOUND")

        current_path = str(pointer.get("category_path") or "")
        common.require_note_access(
            caller_uuid,
            owner_uuid,
            note_id,
            current_path,
            need="owner",
            forbidden_code="NOTE_FORBIDDEN",
        )
        if target == current_path:
            raise common.ApiError(400, "NOTE_MOVE_SAME_DIR")
        if not common.dir_exists(owner_uuid, target):
            raise common.ApiError(404, "DIR_NOT_FOUND")
        conflict = common.dir_job_conflict(owner_uuid, target)
        if conflict:
            raise common.job_running_error(conflict)
        conflict = common.rebuild_conflict(owner_uuid)
        if conflict:
            raise common.job_running_error(conflict)

        note = common.get_note(owner_uuid, note_id, generation=generation)
        if note is None:
            raise common.ApiError(404, "NOTE_NOT_FOUND")
        _pointer, frontmatter, note_body, _old_text, _etag = note
        title = common.normalize_title(frontmatter.get("title"))
        base_slug = str(frontmatter.get("slug") or pointer.get("slug") or "") or common.slugify(title)
        old_version = int(frontmatter.get("version") or 1)
        old_key = str(pointer.get("key") or "")

        moved_frontmatter = dict(frontmatter)
        moved_frontmatter["category"] = target
        # 移动改变 key：与保存共用同一 version 序列，条件更新按旧 version/state/key。
        moved_frontmatter["version"] = old_version + 1
        moved_frontmatter["updated_at"] = common.now_ms()
        actual_slug, key, document = _write_new_object(
            owner_uuid, target, base_slug, title, moved_frontmatter, note_body
        )
        new_frontmatter = dict(moved_frontmatter)
        new_frontmatter["slug"] = actual_slug

        row = common.note_index_row(
            owner_uuid,
            {"note_id": note_id, "key": key, "category_path": target, "slug": actual_slug},
            new_frontmatter,
            len(document.encode("utf-8")),
            has_public_token=bool(new_frontmatter.get("public_token")),
            links=common.parse_wiki_links(note_body),
            files=common.parse_file_refs(note_body),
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
                common.delete(key)
            except Exception:  # noqa: BLE001 - 新对象清理失败由对账处理
                pass
            raise
        if not updated:
            try:
                common.delete(key)
            except Exception:  # noqa: BLE001 - 新对象清理失败由对账处理
                pass
            raise common.ApiError(412, "NOTE_CONFLICT")

        if old_key and old_key != key:
            try:
                common.delete(old_key)
            except Exception as exc:  # 旧对象由对账清理，不影响移动结果
                common.attach_log(event, old_delete_error=type(exc).__name__)

        common.attach_log(
            event,
            slug_changed=actual_slug != base_slug,
            path_depth=len(target.split("/")) if target else 0,
        )
        return common.ok(
            {
                "note_id": note_id,
                "category_path": target,
                "slug": actual_slug,
                "updated_at": new_frontmatter["updated_at"],
            },
            headers={"Cache-Control": "private, no-store"},
        )


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("POST /notes/{note_id}/move", event, context, logic)
