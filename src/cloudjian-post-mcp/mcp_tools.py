"""POST /mcp —— MCP 工具定义与执行（仅访问 API Key 所属用户自己的笔记）。"""

from __future__ import annotations

import json
from typing import Any, Callable, Mapping, Sequence

from cloudjian_common import common, const, ddb, ddb_domains as ddbx


class McpInvalidParams(Exception):
    """tools/call 结构 / 类型 / 范围不合法：映射为 JSON-RPC -32602。"""


class McpToolError(Exception):
    """工具级失败：返回 isError:true 与 {error, message, ...}。"""

    def __init__(self, code: str, message: str | None = None, **extra: Any) -> None:
        default = const.ERRORS.get(code, (400, code))[1]
        self.code = code
        self.message = message or default
        self.extra = extra
        super().__init__(self.message)

    def payload(self) -> dict[str, Any]:
        data: dict[str, Any] = {"error": self.code, "message": self.message}
        data.update(self.extra)
        return data


def _normalize_match_text(value: str) -> str:
    return common.normalize_text(value).replace("　", " ").lower()


def _require_str(args: Mapping[str, Any], name: str) -> str:
    value = args.get(name)
    if not isinstance(value, str):
        raise McpInvalidParams(f"{name} must be a string")
    return value


def _optional_str(args: Mapping[str, Any], name: str) -> str | None:
    if name not in args or args.get(name) is None:
        return None
    value = args.get(name)
    if not isinstance(value, str):
        raise McpInvalidParams(f"{name} must be a string")
    return value


def _optional_int(
    args: Mapping[str, Any],
    name: str,
    default: int,
    minimum: int | None = None,
    maximum: int | None = None,
) -> int:
    if name not in args or args.get(name) is None:
        return default
    value = args.get(name)
    if isinstance(value, bool) or not isinstance(value, int):
        raise McpInvalidParams(f"{name} must be an integer")
    if minimum is not None and value < minimum:
        raise McpInvalidParams(f"{name} must be >= {minimum}")
    if maximum is not None and value > maximum:
        raise McpInvalidParams(f"{name} must be <= {maximum}")
    return value


def _optional_tags(args: Mapping[str, Any]) -> list[str] | None:
    if "tags" not in args or args.get("tags") is None:
        return None
    value = args.get("tags")
    if not isinstance(value, list):
        raise McpInvalidParams("tags must be an array of strings")
    return common.parse_tags(value)


def _optional_title(args: Mapping[str, Any]) -> str | None:
    if "title" not in args or args.get("title") is None:
        return None
    value = args.get("title")
    if not isinstance(value, str):
        raise McpInvalidParams("title must be a string")
    return common.normalize_title(value)


def _require_content(args: Mapping[str, Any]) -> str:
    value = args.get("content")
    if not isinstance(value, str):
        raise McpInvalidParams("content must be a string")
    if len(value.encode("utf-8")) > const.MAX_BODY_BYTES:
        raise common.ApiError(413, "NOTE_TOO_LARGE")
    return value


def _note_id_arg(args: Mapping[str, Any], name: str = "note_id") -> str:
    raw = _require_str(args, name)
    if not common.is_ulid(raw):
        raise common.ApiError(400, "NOTE_PATH_INVALID")
    return raw.upper()


def _sort_rows(rows: list[dict[str, Any]], sort: str, direction: str) -> list[dict[str, Any]]:
    reverse = direction == "desc"
    if sort in ("updated", "created"):
        field = "updated_at" if sort == "updated" else "created_at"
        rows.sort(
            key=lambda row: (int(row.get(field) or 0), str(row.get("note_id") or "")),
            reverse=reverse,
        )
        return rows
    rows.sort(key=lambda row: str(row.get("note_id") or ""), reverse=True)
    rows.sort(
        key=lambda row: (not str(row.get("title") or ""), str(row.get("title") or "").casefold()),
        reverse=reverse,
    )
    return rows


def _rollback_created_note(owner_uuid: str, note_id: str, key: str, *, delete_index: bool) -> None:
    try:
        common.delete(key)
    except Exception as exc:  # noqa: BLE001 - 回滚尽力而为
        common.record_soft_log(note_create_rollback_s3_failed=type(exc).__name__)
    if delete_index:
        try:
            common.delete_note_map(owner_uuid, note_id)
        except Exception as exc:  # noqa: BLE001
            common.record_soft_log(note_create_rollback_index_failed=type(exc).__name__)


def _version_conflict(owner_uuid: str, note_id: str) -> Exception:
    note = common.get_note(owner_uuid, note_id)
    if note is None:
        return common.ApiError(404, "NOTE_NOT_FOUND")
    _pointer, frontmatter, body, _text, _etag = note
    return McpToolError(
        "VERSION_CONFLICT",
        const.ERRORS["VERSION_CONFLICT"][1],
        current_version=int(frontmatter.get("version") or 1),
        title=frontmatter.get("title"),
        updated_at=frontmatter.get("updated_at"),
        content=body,
    )


# ---------------------------------------------------------------------------
# 工具实现
# ---------------------------------------------------------------------------


def list_notebooks(owner_uuid: str, _args: Mapping[str, Any]) -> dict[str, Any]:
    metas = ddbx.query_all_active_dir_metas(owner_uuid)
    return {
        "notebooks": [
            {
                "path": meta.get("path"),
                "name": meta.get("name"),
                "description": meta.get("description"),
                "icon": meta.get("icon"),
                "created_at": meta.get("created_at"),
                "updated_at": meta.get("updated_at"),
            }
            for meta in metas
        ]
    }


def list_notes(owner_uuid: str, args: Mapping[str, Any]) -> dict[str, Any]:
    category_path: str | None = None
    if "category_path" in args and args.get("category_path") is not None:
        raw_category = args.get("category_path")
        if not isinstance(raw_category, str):
            raise McpInvalidParams("category_path must be a string")
        category_path = common.validate_category_path(raw_category, code="NOTE_QUERY_INVALID")
        if not common.dir_exists(owner_uuid, category_path):
            raise common.ApiError(404, "DIR_NOT_FOUND")

    tag: str | None = None
    if "tag" in args and args.get("tag") is not None:
        raw_tag = args.get("tag")
        if not isinstance(raw_tag, str):
            raise McpInvalidParams("tag must be a string")
        tag = common.validate_tag(raw_tag)

    sort = _optional_str(args, "sort") or "updated"
    if sort not in const.SORTS:
        raise McpInvalidParams("sort must be one of updated/created/title")
    order = _optional_str(args, "order")
    if order is not None and order not in ("asc", "desc"):
        raise McpInvalidParams("order must be asc or desc")
    if order is None:
        order = "desc" if sort in ("updated", "created") else "asc"
    page = _optional_int(args, "page", 1, 1)
    page_size = _optional_int(args, "page_size", const.MCP_PAGE_SIZE_DEFAULT, 1, const.MCP_PAGE_SIZE_MAX)

    rows: list[dict[str, Any]] = []
    for row in common.read_index_rows(owner_uuid, missing_ok=True).values():
        if str(row.get("state") or "") != const.TARGET_ACTIVE:
            continue
        row_category = str(row.get("category_path") if row.get("category_path") is not None else "")
        if category_path is not None and row_category != category_path:
            continue
        if tag is not None and tag not in (row.get("tags") or []):
            continue
        rows.append(dict(row))
    _sort_rows(rows, sort, order)

    total = len(rows)
    start = (page - 1) * page_size
    page_rows = rows[start : start + page_size]
    items = [
        {
            "note_id": str(row.get("note_id") or ""),
            "title": row.get("title"),
            "category_path": str(row.get("category_path") if row.get("category_path") is not None else ""),
            "slug": row.get("slug"),
            "tags": list(row.get("tags") or []),
            "version": int(row.get("version") or 1),
            "created_at": row.get("created_at"),
            "updated_at": row.get("updated_at"),
        }
        for row in page_rows
    ]
    return {
        "items": items,
        "page": page,
        "page_size": page_size,
        "has_more": total > page * page_size,
    }


def search_notes(owner_uuid: str, args: Mapping[str, Any]) -> dict[str, Any]:
    raw_query = _require_str(args, "query")
    q = _normalize_match_text(raw_query).strip()
    if len(q) < 2:
        raise common.ApiError(400, "SEARCH_QUERY_TOO_SHORT")
    limit = _optional_int(args, "limit", const.MCP_SEARCH_LIMIT_DEFAULT, 1, const.MCP_SEARCH_LIMIT_MAX)

    terms = common.tokenize(q, unique=True)
    if not terms:
        raise common.ApiError(400, "SEARCH_QUERY_TOO_SHORT")

    postings, _legacy_snippets, _scanned = common.read_search_postings(owner_uuid, terms)
    if not postings:
        return {"items": []}

    rows = common.read_index_rows(owner_uuid, missing_ok=True)
    scores: dict[str, int] = {}
    candidates: dict[str, dict[str, Any]] = {}
    for note_id, fields in postings.items():
        row = rows.get(note_id)
        if not row or str(row.get("state") or "") != const.TARGET_ACTIVE:
            continue
        candidates[note_id] = row
        scores[note_id] = common.search_score(fields)

    ranked = sorted(
        candidates.items(),
        key=lambda pair: (
            -scores.get(pair[0], 0),
            -int(pair[1].get("updated_at") or 0),
            str(pair[0]),
        ),
    )

    items: list[dict[str, Any]] = []
    for note_id, row in ranked:
        if len(items) >= limit:
            break
        note = common.get_note(owner_uuid, note_id)
        if note is None:
            continue
        _pointer, frontmatter, body, _text, _etag = note
        title = str(frontmatter.get("title") or "")
        if q not in _normalize_match_text(title + "\n" + body):
            continue
        items.append(
            {
                "note_id": note_id,
                "title": row.get("title"),
                "category_path": row.get("category_path") if row.get("category_path") is not None else "",
                "snippet": common.search_snippet(common.normalize_text(body).replace("　", " "), q),
                "updated_at": row.get("updated_at"),
            }
        )
    return {"items": items}


def get_note(owner_uuid: str, args: Mapping[str, Any]) -> dict[str, Any]:
    note_id = _note_id_arg(args)
    item = ddb.get_note_item(note_id)
    if not item or str(item.get("owner_uuid") or "") != owner_uuid:
        raise common.ApiError(404, "NOTE_NOT_FOUND")
    note = common.get_note(owner_uuid, note_id)
    if note is None:
        raise common.ApiError(404, "NOTE_NOT_FOUND")
    pointer, frontmatter, body, _text, _etag = note
    return {
        "note_id": note_id,
        "title": frontmatter.get("title"),
        "category_path": str(
            frontmatter.get("category")
            if frontmatter.get("category") is not None
            else pointer.get("category_path") or ""
        ),
        "slug": str(frontmatter.get("slug") or pointer.get("slug") or ""),
        "tags": list(frontmatter.get("tags") or []),
        "lang": str(frontmatter.get("lang") or "unknown"),
        "version": int(frontmatter.get("version") or 1),
        "created_at": int(frontmatter.get("created_at") or 0),
        "updated_at": int(frontmatter.get("updated_at") or 0),
        "content": body,
    }


def create_note(owner_uuid: str, args: Mapping[str, Any]) -> dict[str, Any]:
    if "category_path" not in args or not isinstance(args.get("category_path"), str):
        raise McpInvalidParams("category_path is required and must be a string")
    category_path = common.validate_category_path(args.get("category_path"))
    title = _optional_title(args)
    if title is None:
        title = const.DEFAULT_SLUG
    content = _require_content(args)
    tags = _optional_tags(args) or []

    conflict = common.rebuild_conflict(owner_uuid) or common.dir_job_conflict(owner_uuid, category_path)
    if conflict:
        raise common.job_running_error(conflict)
    with common.rebuild_write_guard(owner_uuid):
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
            lang="unknown",
            public_token=None,
            version=1,
            created_at=now,
            updated_at=now,
            updated_by=owner_uuid,
            body=content,
            contributors=[owner_uuid],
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
            raise common.ApiError(
                409,
                "JOB_RUNNING",
                "同名笔记过多，请稍后再试",
                log_code=const.LOG_CODE_SLUG_EXHAUSTED,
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
            _rollback_created_note(owner_uuid, note_id, key, delete_index=False)
            raise common.ApiError(500, "INTERNAL_ERROR")
        common.write_search_upsert(owner_uuid, note_id, title, tags, content, generation=generation)

        return {
            "note_id": note_id,
            "title": title,
            "category_path": category_path,
            "slug": used_slug,
            "version": 1,
            "created_at": now,
        }


def update_note(owner_uuid: str, args: Mapping[str, Any]) -> dict[str, Any]:
    note_id = _note_id_arg(args)
    content = _require_content(args)
    if "expected_version" not in args or isinstance(args.get("expected_version"), bool) or not isinstance(
        args.get("expected_version"), int
    ):
        raise McpInvalidParams("expected_version is required and must be an integer")
    expected_version = int(args["expected_version"])
    if expected_version < 1:
        raise McpInvalidParams("expected_version must be >= 1")
    title = _optional_title(args)
    tags = _optional_tags(args)

    item = ddb.get_note_item(note_id)
    if not item or str(item.get("owner_uuid") or "") != owner_uuid:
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

        note = common.get_note(owner_uuid, note_id, generation=generation)
        if note is None:
            raise common.ApiError(404, "NOTE_NOT_FOUND")
        _pointer, frontmatter, _old_body, old_text, current_etag = note
        old_version = int(frontmatter.get("version") or 1)
        if expected_version != old_version:
            raise McpToolError(
                "VERSION_CONFLICT",
                const.ERRORS["VERSION_CONFLICT"][1],
                current_version=old_version,
                title=frontmatter.get("title"),
                updated_at=frontmatter.get("updated_at"),
                content=_old_body,
            )

        key = str(
            pointer.get("key")
            or common.note_key(
                owner_uuid,
                str(pointer.get("category_path") or ""),
                str(pointer.get("slug") or ""),
            )
        )
        now = common.now_ms()
        if content != _old_body:
            common.save_version_snapshot(owner_uuid, note_id, old_text, now)

        new_frontmatter = dict(frontmatter)
        if title is not None:
            new_frontmatter["title"] = title
        if tags is not None:
            new_frontmatter["tags"] = tags
        new_frontmatter["version"] = old_version + 1
        new_frontmatter["updated_at"] = now
        new_frontmatter["updated_by"] = owner_uuid
        contributors = [str(uid) for uid in (frontmatter.get("contributors") or []) if isinstance(uid, str)]
        if owner_uuid not in contributors:
            contributors.insert(0, owner_uuid)
        new_frontmatter["contributors"] = contributors
        new_frontmatter["content_sha256"] = common.sha256_text(content)
        new_frontmatter["schema_version"] = const.SCHEMA_VERSION
        document = common.render_document(new_frontmatter, content)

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
                raise _version_conflict(owner_uuid, note_id) from exc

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
            if not common.restore_object_document(key, old_text, new_etag):
                common.record_soft_log(rollback=False)
            raise
        if not updated:
            if not common.restore_object_document(key, old_text, new_etag):
                raise common.ApiError(500, "INTERNAL_ERROR")
            raise _version_conflict(owner_uuid, note_id)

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

        try:
            common.sync_note_asset_refs(owner_uuid, note_id, content, generation=generation)
        except Exception as exc:  # noqa: BLE001 - 引用索引可重建，失败不影响保存
            common.record_soft_log(refs_correction_failed=type(exc).__name__)

        return {
            "note_id": note_id,
            "title": new_frontmatter["title"],
            "version": new_frontmatter["version"],
            "updated_at": now,
        }


# ---------------------------------------------------------------------------
# 工具清单与调用
# ---------------------------------------------------------------------------

_READ = "read"
_WRITE = "write"

_EMPTY_SCHEMA = {"type": "object", "properties": {}}

TOOLS: dict[str, dict[str, Any]] = {
    "list_notebooks": {
        "name": "list_notebooks",
        "description": "列出当前用户的全部笔记本（路径、名称、描述、图标与时间）。",
        "inputSchema": _EMPTY_SCHEMA,
        "scope": _READ,
        "handler": list_notebooks,
    },
    "list_notes": {
        "name": "list_notes",
        "description": "分页列出当前用户的笔记，可按笔记本、标签过滤与排序；不返回正文。",
        "inputSchema": {
            "type": "object",
            "properties": {
                "category_path": {"type": "string", "description": "笔记本路径；省略表示全部本人笔记，提供时必须存在。"},
                "tag": {"type": "string", "description": "按标签过滤。"},
                "sort": {"type": "string", "enum": list(const.SORTS), "description": "排序字段，默认 updated。"},
                "order": {"type": "string", "enum": ["asc", "desc"], "description": "排序方向；默认 updated/created 为 desc，title 为 asc。"},
                "page": {"type": "integer", "minimum": 1, "description": "页码，从 1 开始，默认 1。"},
                "page_size": {"type": "integer", "minimum": 1, "maximum": const.MCP_PAGE_SIZE_MAX, "description": "每页条数，1–100，默认 20。"},
            },
        },
        "scope": _READ,
        "handler": list_notes,
    },
    "search_notes": {
        "name": "search_notes",
        "description": "在当前用户自己的笔记标题与正文中搜索，返回命中摘要。",
        "inputSchema": {
            "type": "object",
            "properties": {
                "query": {"type": "string", "description": "搜索关键词，归一化后至少 2 个字符。"},
                "limit": {"type": "integer", "minimum": 1, "maximum": const.MCP_SEARCH_LIMIT_MAX, "description": "返回条数，1–20，默认 10。"},
            },
            "required": ["query"],
        },
        "scope": _READ,
        "handler": search_notes,
    },
    "get_note": {
        "name": "get_note",
        "description": "读取一篇本人笔记的元数据与 Markdown 正文（含 version，供 update_note 使用）。",
        "inputSchema": {
            "type": "object",
            "properties": {
                "note_id": {"type": "string", "description": "笔记 ULID。"},
            },
            "required": ["note_id"],
        },
        "scope": _READ,
        "handler": get_note,
    },
    "create_note": {
        "name": "create_note",
        "description": "在指定笔记本中新建一篇笔记（标题可省略，默认「未命名笔记」）。",
        "inputSchema": {
            "type": "object",
            "properties": {
                "category_path": {"type": "string", "description": "目标笔记本路径；空字符串表示根层。"},
                "title": {"type": "string", "description": "标题，默认「未命名笔记」。"},
                "content": {"type": "string", "description": "Markdown 正文，UTF-8 ≤2MB。"},
                "tags": {"type": "array", "items": {"type": "string"}, "description": "标签，最多 20 个，每个 ≤24 字符。"},
            },
            "required": ["category_path", "content"],
        },
        "scope": _WRITE,
        "handler": create_note,
    },
    "update_note": {
        "name": "update_note",
        "description": "按 expected_version 更新本人笔记正文（可同时改标题 / 标签）；版本不一致时返回 VERSION_CONFLICT 与最新内容。",
        "inputSchema": {
            "type": "object",
            "properties": {
                "note_id": {"type": "string", "description": "笔记 ULID。"},
                "content": {"type": "string", "description": "新的 Markdown 正文，UTF-8 ≤2MB。"},
                "expected_version": {"type": "integer", "minimum": 1, "description": "来自 get_note 的 version。"},
                "title": {"type": "string", "description": "新标题；省略则保持不变。"},
                "tags": {"type": "array", "items": {"type": "string"}, "description": "新标签列表；省略则保持不变。"},
            },
            "required": ["note_id", "content", "expected_version"],
        },
        "scope": _WRITE,
        "handler": update_note,
    },
}

TOOL_ORDER = ("list_notebooks", "list_notes", "search_notes", "get_note", "create_note", "update_note")


def tool_definitions(scopes: Sequence[str]) -> list[dict[str, Any]]:
    can_write = const.API_KEY_SCOPE_WRITE in scopes
    result: list[dict[str, Any]] = []
    for name in TOOL_ORDER:
        tool = TOOLS[name]
        if tool["scope"] == _WRITE and not can_write:
            continue
        result.append(
            {
                "name": tool["name"],
                "description": tool["description"],
                "inputSchema": tool["inputSchema"],
            }
        )
    return result


def is_known_tool(name: str) -> bool:
    return name in TOOLS


def invoke(name: str, arguments: Mapping[str, Any], caller: Mapping[str, Any]) -> dict[str, Any]:
    """执行工具并返回 MCP tools/call 的 result；未知工具由调用方提前返回 -32602。"""

    tool = TOOLS[name]
    scopes = caller.get("scopes") or []
    if tool["scope"] == _WRITE and const.API_KEY_SCOPE_WRITE not in scopes:
        return _tool_result(McpToolError("API_KEY_FORBIDDEN").payload(), is_error=True)
    owner_uuid = str(caller.get("user_uuid") or "")
    handler: Callable[[str, Mapping[str, Any]], dict[str, Any]] = tool["handler"]
    try:
        payload = handler(owner_uuid, arguments)
    except McpToolError as exc:
        return _tool_result(exc.payload(), is_error=True)
    except common.ApiError as exc:
        return _tool_result({"error": exc.code, "message": exc.message}, is_error=True)
    return _tool_result(payload, is_error=False)


def _tool_result(payload: Mapping[str, Any], is_error: bool) -> dict[str, Any]:
    text = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    return {
        "content": [{"type": "text", "text": text}],
        "isError": bool(is_error),
    }
