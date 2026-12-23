"""POST /notes —— 新建笔记（cloudjian-notes-create-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, const


def _resolve_owner(caller_uuid: str, category_path: str, share_id: str | None) -> str:
    if share_id:
        owner_uuid = ""
        for row in common.find_incoming_shares(caller_uuid):
            if str(row.get("share_id") or "") == share_id:
                owner_uuid = str(row.get("owner_uuid") or "")
                break
        if not owner_uuid:
            raise common.ApiError(403, "NOTE_FORBIDDEN")
        record = common.get_share_record(owner_uuid, share_id)
        if not isinstance(record, dict) or record.get("status") != const.TARGET_ACTIVE:
            raise common.ApiError(403, "NOTE_FORBIDDEN")
        if not common.account_readable(owner_uuid):
            raise common.ApiError(403, "NOTE_FORBIDDEN")
        root = str(record.get("target_dir") or "")
        if (
            record.get("grantee_uuid") != caller_uuid
            or record.get("target_type") != "dir"
            or record.get("level") != "edit"
            or not root
            or not (category_path == root or category_path.startswith(root + "/"))
        ):
            raise common.ApiError(403, "NOTE_FORBIDDEN")
        # 目标笔记本必须已存在；共享根下的既有嵌套路径可写，但不自动创建目录/嵌套。
        if not common.dir_exists(owner_uuid, category_path):
            raise common.ApiError(404, "DIR_NOT_FOUND")
        return owner_uuid
    # 不带 share_id 时只允许写自己的笔记本：不按路径反推共享 owner。
    # 路径落在共享笔记本内却没带 share_id → 403；自己的笔记本不存在 → 404，交给后续统一检查。
    if not category_path or common.dir_exists(caller_uuid, category_path):
        return caller_uuid
    shared_owner, _share_id = common.find_dir_share_owner(caller_uuid, category_path, need_edit=False)
    if shared_owner:
        raise common.ApiError(403, "NOTE_FORBIDDEN")
    raise common.ApiError(404, "DIR_NOT_FOUND")


def _rollback_created_note(
    owner_uuid: str, note_id: str, key: str, *, delete_index: bool
) -> None:
    """新建失败回滚：删除刚写入的正文对象，必要时清理可能已落的索引行，避免孤儿。"""
    try:
        common.delete(key)
    except Exception as exc:  # noqa: BLE001 - 回滚尽力而为，失败只记软日志供人工/对账发现
        common.record_soft_log(note_create_rollback_s3_failed=type(exc).__name__)
    if delete_index:
        try:
            common.delete_note_map(owner_uuid, note_id)
        except Exception as exc:  # noqa: BLE001
            common.record_soft_log(note_create_rollback_index_failed=type(exc).__name__)


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event)
    caller_uuid = caller["user_uuid"]
    body = common.parse_json_body(event)
    if "category_path" not in body:
        raise common.ApiError(400, "NOTE_PATH_INVALID")
    category_path = common.validate_category_path(body.get("category_path"))
    title = common.normalize_title(body.get("title"))
    content = body.get("content", "")
    if not isinstance(content, str):
        raise common.ApiError(400, "NOTE_PATH_INVALID")
    if len(content.encode("utf-8")) > const.MAX_BODY_BYTES:
        raise common.ApiError(413, "NOTE_TOO_LARGE")
    tags = common.parse_tags(body.get("tags"))
    lang = common.validate_lang(body.get("lang"))

    raw_share_id = body.get("share_id")
    if raw_share_id is not None and (not isinstance(raw_share_id, str) or not raw_share_id.strip()):
        raise common.ApiError(400, "NOTE_PATH_INVALID")
    share_id = raw_share_id.strip() if isinstance(raw_share_id, str) else None
    owner_uuid = _resolve_owner(caller_uuid, category_path, share_id)
    conflict = common.rebuild_conflict(owner_uuid) or common.dir_job_conflict(owner_uuid, category_path)
    if conflict:
        raise common.job_running_error(conflict)
    with common.rebuild_write_guard(owner_uuid):
        # 目标笔记本必须已存在；不自动创建目录或嵌套（新数据只写既有单层笔记本）。
        if not common.dir_exists(owner_uuid, category_path):
            raise common.ApiError(404, "DIR_NOT_FOUND")
        generation = common.active_index_generation(owner_uuid)

        now = common.now_ms()
        note_id = common.new_ulid()
        slug = common.ensure_unique_slug(owner_uuid, category_path, title)
        frontmatter = common.build_frontmatter(
            note_id=note_id,
            title=title,
            slug=slug,
            category_path=category_path,
            tags=tags,
            lang=lang,
            public_token=None,
            version=1,
            created_at=now,
            updated_at=now,
            updated_by=caller_uuid,
            body=content,
            contributors=[owner_uuid] if owner_uuid == caller_uuid else [owner_uuid, caller_uuid],
        )
        document = common.render_document(frontmatter, content)

        etag: str | None = None
        used_slug = slug
        for _attempt in range(3):
            key = common.note_key(owner_uuid, category_path, used_slug)
            try:
                etag = common.put_bytes(
                    key,
                    document.encode("utf-8"),
                    const.MARKDOWN_CONTENT_TYPE,
                    if_none_match=True,
                    cache_control="private, no-store",
                )
                break
            except common.S3Conflict:
                used_slug = common.ensure_unique_slug(owner_uuid, category_path, title)
                frontmatter["slug"] = used_slug
                document = common.render_document(frontmatter, content)
        if etag is None:
            raise common.ApiError(409, "JOB_RUNNING", "同名笔记过多，请稍后再试", log_code=const.LOG_CODE_SLUG_EXHAUSTED)

        common.put_note_map(
            owner_uuid,
            note_id,
            {
                "schema_version": const.SCHEMA_VERSION,
                "note_id": note_id,
                "key": key,
                "category_path": category_path,
                "slug": used_slug,
                "state": const.TARGET_ACTIVE,
                "updated_at": now,
            },
            if_none_match=True,
        )
        row = common.note_index_row(
            owner_uuid,
            {"note_id": note_id, "slug": used_slug, "category_path": category_path},
            frontmatter,
            len(document.encode("utf-8")),
            links=common.parse_wiki_links(content),
            files=common.parse_file_refs(content),
        )
        try:
            created = common.create_index_row(owner_uuid, row, generation=generation)
        except Exception:
            _rollback_created_note(owner_uuid, note_id, key, delete_index=True)
            raise
        if not created:
            # 条件未命中表示已有同 note_id 行（极罕见 ULID 冲突）；不能删既有行，只回收本次正文对象。
            _rollback_created_note(owner_uuid, note_id, key, delete_index=False)
            raise common.ApiError(500, "INTERNAL_ERROR")
        common.write_search_upsert(owner_uuid, note_id, title, tags, content, generation=generation)

        common.attach_log(
            event,
            category_path_len=len(category_path),
            tags=len(tags),
            content_len=len(content),
            slug_retries=0 if used_slug == slug else 1,
        )
        return common.ok(
            {
                "note_id": note_id,
                "slug": used_slug,
                "category_path": category_path,
                "share_id": share_id,
                "version": 1,
            },
            status=201,
            headers={"ETag": etag},
        )


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("POST /notes", event, context, logic)
