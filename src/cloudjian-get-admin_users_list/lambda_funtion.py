"""GET /admin/users —— 用户列表（cloudjian-admin-users-list-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, const


def _effective_status(row: Mapping[str, Any]) -> str:
    status = str(row.get("status") or const.USER_STATUS_ACTIVE)
    if status == const.USER_STATUS_ACTIVE and row.get("must_change_password"):
        return "FORCE_CHANGE_PASSWORD"
    return status


def _last_login_region(row: Mapping[str, Any]) -> str | None:
    """只读注册表里已回填的访问记录归属地，不在请求路径调用第三方归属地服务。"""
    ip = str(row.get("last_login_ip") or "").strip()
    if not ip:
        return None
    for entry in row.get("access_logs") or []:
        if isinstance(entry, Mapping) and str(entry.get("ip") or "").strip() == ip:
            location = str(entry.get("location") or "").strip()
            if location:
                return common.to_simplified_zh(location)
    return "未知地区"


def logic(event: Mapping[str, Any]) -> common.Response:
    common.auth_guard(event, require_admin=True)
    query = common.parse_query(event, code="USER_PARAM_INVALID")
    q = query.get("q") or ""
    if len(q) > 64 or common.has_control(q):
        raise common.ApiError(400, "USER_PARAM_INVALID")
    q_lower = common.normalize_text(q).strip().lower()
    status_filter = query.get("status")
    allowed_status = ("active", "disabled", "FORCE_CHANGE_PASSWORD", "deleting")
    if status_filter not in (None, "") and status_filter not in allowed_status:
        raise common.ApiError(400, "USER_PARAM_INVALID")

    page_raw = query.get("page")
    size_raw = query.get("page_size")
    page = 1
    if page_raw not in (None, ""):
        if not page_raw.isdigit() or int(page_raw) < 1:
            raise common.ApiError(400, "USER_PARAM_INVALID")
        page = int(page_raw)
    page_size = 20
    if size_raw not in (None, ""):
        if not size_raw.isdigit() or not 1 <= int(size_raw) <= 100:
            raise common.ApiError(400, "USER_PARAM_INVALID")
        page_size = int(size_raw)

    rows = common.read_registry() or []
    filtered = []
    for row in rows:
        effective = _effective_status(row)
        if status_filter and effective != status_filter:
            continue
        if q_lower and not str(row.get("username_lower") or "").startswith(q_lower):
            continue
        filtered.append((row, effective))
    filtered.sort(key=lambda pair: int(pair[0].get("created_at") or 0), reverse=True)

    total = len(filtered)
    start = (page - 1) * page_size
    items = []
    for row, effective in filtered[start : start + page_size]:
        item = {
            "user_uuid": row.get("user_uuid"),
            "username": row.get("username"),
            "email": row.get("email"),
            "role": row.get("role"),
            "status": effective,
            "created_at": row.get("created_at"),
            "last_login_at": row.get("last_login_at"),
            "last_login_ip": row.get("last_login_ip"),
            "last_login_region": _last_login_region(row),
        }
        if effective == const.USER_STATUS_DELETING:
            job = common.get_job(str(row.get("user_uuid")), str(row.get("delete_job_id") or "")) if row.get("delete_job_id") else None
            item["progress"] = (
                {"done": int(job.get("progress") or 0), "total": int(job.get("total") or 0)} if job else None
            )
        items.append(item)

    common.attach_log(event, items=len(items), filter_status=status_filter)
    return common.ok({"items": items, "page": page, "page_size": page_size, "has_more": total > page * page_size})


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("GET /admin/users", event, context, logic)
