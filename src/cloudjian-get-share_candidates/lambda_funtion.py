"""GET /share-candidates —— 共享成员搜索（cloudjian-share-candidates-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, const


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event)
    user_uuid = caller["user_uuid"]
    query = common.parse_query(event, code="USER_QUERY_INVALID")
    q = query.get("q") or ""
    if len(q) > 32 or common.has_control(q):
        raise common.ApiError(400, "USER_QUERY_INVALID")
    q_lower = common.normalize_text(q).strip().lower()

    page_raw = query.get("page")
    size_raw = query.get("page_size")
    page = 1
    if page_raw not in (None, ""):
        if not page_raw.isdigit() or int(page_raw) < 1:
            raise common.ApiError(400, "USER_QUERY_INVALID")
        page = int(page_raw)
    page_size = 20
    if size_raw not in (None, ""):
        if not size_raw.isdigit() or not 1 <= int(size_raw) <= const.SHARE_CANDIDATE_PAGE_SIZE_MAX:
            raise common.ApiError(400, "USER_QUERY_INVALID")
        page_size = int(size_raw)

    rows = common.read_registry() or []
    candidates = [
        row
        for row in rows
        if row.get("status") == const.USER_STATUS_ACTIVE
        and row.get("user_uuid") != user_uuid
        and (not q_lower or str(row.get("username_lower") or "").startswith(q_lower))
    ]
    candidates.sort(key=lambda row: str(row.get("username_lower") or ""))
    total = len(candidates)
    start = (page - 1) * page_size
    items = [
        {"user_uuid": row.get("user_uuid"), "username": row.get("username")}
        for row in candidates[start : start + page_size]
    ]
    common.attach_log(event, q_len=len(q), items=len(items), has_more=total > page * page_size)
    return common.ok({"items": items, "page": page, "page_size": page_size, "has_more": total > page * page_size})


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("GET /share-candidates", event, context, logic)
