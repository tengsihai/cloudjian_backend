"""GET /profile/access-logs —— 笔记访问记录（cloudjian-profile-access-logs-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, const


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event)
    user_uuid = caller["user_uuid"]
    row = common.registry_row(user_uuid) or {}

    items = [entry for entry in (row.get("access_logs") or []) if isinstance(entry, dict)]
    items.sort(key=lambda entry: int(entry.get("accessed_at") or 0), reverse=True)
    # 同一 IP 只展示最近一次；历史里已写入的重复记录也在读取侧折叠。
    deduped: list[dict[str, Any]] = []
    seen_ips: set[str] = set()
    for entry in items:
        ip = str(entry.get("ip") or "")
        if ip:
            if ip in seen_ips:
                continue
            seen_ips.add(ip)
        deduped.append(entry)
    items = deduped

    ip = common.client_ip(event)
    common.attach_log(event, items=len(items[: const.ACCESS_LOG_LIMIT]), has_ip=bool(ip))
    return common.ok(
        {
            "current": {"ip": ip, "location": common.region_of_ip(ip)},
            "items": items[: const.ACCESS_LOG_LIMIT],
        },
        headers={"Cache-Control": "private, no-store"},
    )


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("GET /profile/access-logs", event, context, logic)
