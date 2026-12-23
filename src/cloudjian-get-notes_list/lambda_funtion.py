"""GET /notes —— 笔记列表（cloudjian-notes-list-api）。"""

from __future__ import annotations

import re
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Mapping

from cloudjian_common import common, const

SNIPPET_WORKERS = 8


def _excerpt(note_key: str) -> str:
    """按索引行 key 直接读正文生成摘要：不逐条回查 DynamoDB，折叠空白，最多 160 字。"""
    if not note_key:
        return ""
    obj = common.get_object(note_key, missing_ok=True)
    if obj is None:
        return ""
    try:
        _frontmatter, body = common.document_from_bytes(obj["body"])
    except common.ApiError:
        # 单篇正文损坏不拖垮整页列表，该条摘要留空
        return ""
    text = re.sub(r"```[\s\S]*?```", " ", body or "")
    text = re.sub(r"!?\[([^\]]*)\]\([^)]*\)", r"\1", text)
    text = re.sub(r"^\s*#{1,6}\s+", "", text, flags=re.MULTILINE)
    text = re.sub(r"^\s*(?:[-*+]\s+|\d+\.\s+)", "", text, flags=re.MULTILINE)
    text = re.sub(r"[*_~`>]", "", text)
    text = re.sub(r"\s+", " ", text).strip()
    return text[:160]


def _excerpts(page_rows: list[dict[str, Any]]) -> list[str]:
    """并发生成整页摘要；每篇只读 S3 正文，避免逐条回查 DynamoDB。"""
    if not page_rows:
        return []
    keys = [str(row.get("key") or "") for row in page_rows]
    # 在主线程先初始化共享 S3 客户端，避免工作线程并发创建
    common.s3()
    workers = min(SNIPPET_WORKERS, len(keys))
    with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="snippet") as pool:
        return list(pool.map(_excerpt, keys))


def _active_incoming_shares(caller_uuid: str) -> list[dict[str, Any]]:
    """共享表项即真源，只保留 active 记录。"""
    return [row for row in common.find_incoming_shares(caller_uuid) if row.get("status") == const.TARGET_ACTIVE]


def _shared_rows(caller_uuid: str, tag: str | None) -> list[dict[str, Any]]:
    """共享给我的笔记：单篇共享 + 笔记本共享下的全部笔记，按 note_id 去重取更高权限。"""
    index_cache: dict[str, dict[str, dict[str, Any]]] = {}
    name_cache: dict[str, str | None] = {}
    found: dict[str, dict[str, Any]] = {}

    def owner_name(owner_uuid: str) -> str | None:
        if owner_uuid not in name_cache:
            row = common.registry_row(owner_uuid)
            name_cache[owner_uuid] = str(row.get("username")) if row and row.get("username") else None
        return name_cache[owner_uuid]

    def add(row: Mapping[str, Any], record: Mapping[str, Any], relative_path: str | None, share_root: str | None) -> None:
        if str(row.get("state") or "") != const.TARGET_ACTIVE:
            return
        if tag is not None and tag not in (row.get("tags") or []):
            return
        note_id = str(row.get("note_id") or "")
        if not note_id:
            return
        level = str(record.get("level") or "read")
        existing = found.get(note_id)
        if existing is not None and (existing.get("_level") == "edit" or level != "edit"):
            return
        item = dict(row)
        owner_uuid = str(record.get("owner_uuid") or "")
        item["_owner_uuid"] = owner_uuid
        item["_owner_name"] = record.get("owner_name") or owner_name(owner_uuid)
        item["_share_id"] = str(record.get("share_id") or "")
        item["_level"] = level
        item["_relative_path"] = relative_path
        item["_share_root_name"] = share_root
        found[note_id] = item

    for record in _active_incoming_shares(caller_uuid):
        owner_uuid = str(record.get("owner_uuid") or "")
        if not owner_uuid:
            continue
        rows = index_cache.get(owner_uuid)
        if rows is None:
            rows = common.read_index_rows(owner_uuid, missing_ok=True)
            index_cache[owner_uuid] = rows
        if record.get("target_type") == "note":
            target_note_id = str(record.get("target_note_id") or "")
            row = rows.get(target_note_id)
            if row is not None:
                add(row, record, None, None)
            continue
        root = str(record.get("target_dir") or "")
        if not root:
            continue
        share_root = root.rsplit("/", 1)[-1]
        for row in rows.values():
            category = str(row.get("category_path") or "")
            if category != root and not category.startswith(root + "/"):
                continue
            relative = "" if category == root else category[len(root) + 1 :]
            add(row, record, relative, share_root)
    return list(found.values())


def _sort_rows(
    rows: list[dict[str, Any]], sort: str, locale: str, direction: str
) -> list[dict[str, Any]]:
    reverse = direction == "desc"
    if sort in ("updated", "created"):
        field = "updated_at" if sort == "updated" else "created_at"
        rows.sort(
            key=lambda row: (int(row.get(field) or 0), str(row.get("note_id") or "")),
            reverse=reverse,
        )
        return rows
    # 方案 A：PyPI 的 PyICU 无 wheel，排序降级为大小写不敏感的码点序（locale 仅校验、不参与定序）
    rows.sort(key=lambda row: str(row.get("note_id") or ""), reverse=True)
    rows.sort(
        key=lambda row: (not str(row.get("title") or ""), str(row.get("title") or "").casefold()),
        reverse=reverse,
    )
    return rows


def _own_share_sets(caller_uuid: str) -> tuple[set[str], set[str]]:
    note_ids: set[str] = set()
    dirs: set[str] = set()
    for record in common.list_outgoing_shares(caller_uuid):
        if record.get("status") != const.TARGET_ACTIVE:
            continue
        if record.get("target_type") == "note" and record.get("target_note_id"):
            note_ids.add(str(record["target_note_id"]))
        elif record.get("target_type") == "dir" and record.get("target_dir"):
            dirs.add(str(record["target_dir"]))
    return note_ids, dirs


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event)
    caller_uuid = caller["user_uuid"]
    query = common.parse_query(event)

    scope = query.get("scope", "mine")
    if scope not in ("mine", "shared"):
        raise common.ApiError(400, "NOTE_QUERY_INVALID")
    all_raw = query.get("all")
    if all_raw is None:
        all_flag = False
    elif str(all_raw).lower() in ("1", "true"):
        all_flag = True
    elif str(all_raw).lower() in ("0", "false"):
        all_flag = False
    else:
        raise common.ApiError(400, "NOTE_QUERY_INVALID")
    include = query.get("include")
    if include is None:
        include_snippet = False
    elif include == "snippet":
        include_snippet = True
    else:
        raise common.ApiError(400, "NOTE_QUERY_INVALID")

    category_path = common.validate_category_path(
        query.get("category_path"), code="NOTE_QUERY_INVALID"
    )
    if scope == "shared" and (all_flag or category_path):
        raise common.ApiError(400, "NOTE_QUERY_INVALID")
    if all_flag and category_path:
        raise common.ApiError(400, "NOTE_QUERY_INVALID")
    tag_raw = query.get("tag")
    if tag_raw is None:
        tag = None
    else:
        try:
            tag = common.validate_tag(tag_raw)
        except common.ApiError as exc:
            raise common.ApiError(400, "NOTE_QUERY_INVALID") from exc
    sort = query.get("sort", "updated")
    if sort not in const.SORTS:
        raise common.ApiError(400, "NOTE_QUERY_INVALID")
    sort_dir = query.get("sort_dir")
    if sort_dir is None:
        direction = "desc" if sort in ("updated", "created") else "asc"
    elif sort_dir in ("asc", "desc"):
        direction = sort_dir
    else:
        raise common.ApiError(400, "NOTE_QUERY_INVALID")
    locale = query.get("locale", "zh-CN")
    if locale not in const.LOCALES:
        raise common.ApiError(400, "NOTE_QUERY_INVALID")
    if query.get("page") == "" or query.get("page_size") == "":
        raise common.ApiError(400, "NOTE_QUERY_INVALID")
    page, page_size = common.parse_paging(query)

    if scope == "mine" and not all_flag:
        if category_path and not common.dir_exists(caller_uuid, category_path):
            raise common.ApiError(404, "DIR_NOT_FOUND")
        conflict = common.dir_job_conflict(caller_uuid, category_path)
        if conflict:
            raise common.job_running_error(conflict)

    note_share_ids, share_dirs = _own_share_sets(caller_uuid)

    has_more = False
    if scope == "shared":
        rows = _shared_rows(caller_uuid, tag)
        _sort_rows(rows, sort, locale, direction)
        total = len(rows)
        start = (page - 1) * page_size
        page_rows = rows[start : start + page_size]
        has_more = total > page * page_size
    else:
        # 默认 updated 且无标签：DynamoDB Query Limit 分页，第 1 页只读 page_size 条。
        fast_page = (
            common.list_note_page(
                caller_uuid, category_path, all_flag, sort, tag, page, page_size
            )
            if sort == "updated" and direction == "desc"
            else None
        )
        if fast_page is not None:
            page_rows, has_more, total = fast_page
            for row in page_rows:
                row["_owner_uuid"] = caller_uuid
                row["_owner_name"] = None
                row["_share_id"] = None
                row["_level"] = "owner"
                row["_relative_path"] = str(row.get("category_path") or "")
                row["_share_root_name"] = None
        else:
            rows = []
            for row in common.read_index_rows(caller_uuid, missing_ok=True).values():
                if str(row.get("state") or "") != const.TARGET_ACTIVE:
                    continue
                row_category = str(row.get("category_path") if row.get("category_path") is not None else "")
                if not all_flag and row_category != category_path:
                    continue
                if tag is not None and tag not in (row.get("tags") or []):
                    continue
                item = dict(row)
                item["_owner_uuid"] = caller_uuid
                item["_owner_name"] = None
                item["_share_id"] = None
                item["_level"] = "owner"
                item["_relative_path"] = row_category
                item["_share_root_name"] = None
                rows.append(item)
            _sort_rows(rows, sort, locale, direction)
            total = len(rows)
            start = (page - 1) * page_size
            page_rows = rows[start : start + page_size]
            has_more = total > page * page_size

    snippets = _excerpts(page_rows) if include_snippet else []
    items = []
    for index, row in enumerate(page_rows):
        note_id = str(row.get("note_id") or "")
        row_category = str(row.get("category_path") or "")
        own_share = note_id in note_share_ids or any(
            row_category == d or row_category.startswith(d + "/") for d in share_dirs
        )
        item = {
            "note_id": note_id,
            "title": row.get("title"),
            "slug": row.get("slug"),
            "category_path": row_category,
            "tags": row.get("tags") or [],
            "created_at": row.get("created_at"),
            "updated_at": row.get("updated_at"),
            "version": row.get("version"),
            "own_share": bool(own_share),
            "relative_path": row.get("_relative_path"),
            "share_root_name": row.get("_share_root_name"),
            "share_id": row.get("_share_id"),
            "owner_name": row.get("_owner_name"),
            "level": row.get("_level"),
        }
        if include_snippet:
            item["snippet"] = snippets[index]
        items.append(item)

    common.attach_log(
        event,
        scope=scope,
        all=all_flag,
        category_path_len=len(category_path),
        tag=tag is not None,
        sort=sort,
        sort_dir=direction,
        page=page,
        page_size=page_size,
        items=len(items),
        total=total,
        snippet=include_snippet,
    )
    return common.ok(
        {
            "items": items,
            "page": page,
            "page_size": page_size,
            "has_more": has_more,
        }
    )


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("GET /notes", event, context, logic)
