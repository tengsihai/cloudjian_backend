"""GET /notes —— 笔记列表（cloudjian-notes-list-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, const


def _sort_rows(rows: list[dict[str, Any]], sort: str, locale: str) -> list[dict[str, Any]]:
    if sort in ("updated", "created"):
        field = "updated_at" if sort == "updated" else "created_at"
        rows.sort(key=lambda row: (int(row.get(field) or 0), str(row.get("note_id") or "")), reverse=True)
        return rows
    # 方案 A：PyPI 的 PyICU 无 wheel，排序降级为大小写不敏感的码点序（locale 仅保留参数兼容）
    rows.sort(key=lambda row: str(row.get("note_id") or ""), reverse=True)
    rows.sort(key=lambda row: (not str(row.get("title") or ""), str(row.get("title") or "").casefold()))
    return rows


def _own_share_sets(caller_uuid: str) -> tuple[set[str], set[str]]:
    index, _ = common.get_json(common.shares_index_key(caller_uuid), missing_ok=True)
    items = index.get("items") if isinstance(index, dict) else None
    note_ids: set[str] = set()
    dirs: set[str] = set()
    if isinstance(items, list):
        for item in items:
            if not isinstance(item, dict):
                continue
            if item.get("target_type") == "note" and item.get("target_note_id"):
                note_ids.add(str(item["target_note_id"]))
            elif item.get("target_type") == "dir" and item.get("target_dir"):
                dirs.add(str(item["target_dir"]))
    return note_ids, dirs


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event)
    caller_uuid = caller["user_uuid"]
    query = common.parse_query(event)

    category_path = common.validate_category_path(query.get("category_path"))
    tag = query.get("tag")
    if tag is not None and tag != "":
        tag = common.validate_tag(tag)
    else:
        tag = None
    sort = query.get("sort") or "updated"
    if sort not in const.SORTS:
        raise common.ApiError(400, "NOTE_QUERY_INVALID")
    locale = query.get("locale") or "zh-CN"
    if locale not in const.LOCALES:
        raise common.ApiError(400, "NOTE_QUERY_INVALID")
    page, page_size = common.parse_paging(query)

    if category_path and not common.dir_exists(caller_uuid, category_path):
        raise common.ApiError(404, "DIR_NOT_FOUND")

    conflict = common.dir_job_conflict(caller_uuid, category_path)
    if conflict:
        raise common.job_running_error(conflict)

    rows_by_id = common.read_index_rows(caller_uuid)
    note_share_ids, share_dirs = _own_share_sets(caller_uuid)

    rows: list[dict[str, Any]] = []
    for note_id, row in rows_by_id.items():
        if str(row.get("state") or "") != const.TARGET_ACTIVE:
            continue
        row_category = str(row.get("category_path") if row.get("category_path") is not None else "")
        if row_category != category_path:
            continue
        if tag is not None and tag not in (row.get("tags") or []):
            continue
        rows.append(row)

    _sort_rows(rows, sort, locale)
    total = len(rows)
    start = (page - 1) * page_size
    page_rows = rows[start : start + page_size]

    items = []
    for row in page_rows:
        note_id = str(row.get("note_id") or "")
        row_category = str(row.get("category_path") or "")
        own_share = note_id in note_share_ids or any(
            row_category == d or row_category.startswith(d + "/") for d in share_dirs
        )
        items.append(
            {
                "note_id": note_id,
                "title": row.get("title"),
                "slug": row.get("slug"),
                "category_path": row_category,
                "tags": row.get("tags") or [],
                "updated_at": row.get("updated_at"),
                "version": row.get("version"),
                "own_share": bool(own_share),
                "visibility": row.get("visibility") or "private",
            }
        )

    common.attach_log(
        event,
        category_path_len=len(category_path),
        tag=tag is not None,
        sort=sort,
        page=page,
        page_size=page_size,
        items=len(items),
        total=total,
    )
    return common.ok(
        {
            "items": items,
            "page": page,
            "page_size": page_size,
            "has_more": total > page * page_size,
        }
    )


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("GET /notes", event, context, logic)
