"""GET /shares —— 共享列表（cloudjian-shares-list-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, const


def _username(user_uuid: str) -> str | None:
    row = common.registry_row(user_uuid)
    return str(row.get("username")) if row else None


def _item(record: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "share_id": record.get("share_id"),
        "owner_uuid": record.get("owner_uuid"),
        "owner_name": record.get("owner_name") or _username(str(record.get("owner_uuid") or "")),
        "grantee_uuid": record.get("grantee_uuid"),
        "grantee_name": record.get("grantee_name") or _username(str(record.get("grantee_uuid") or "")),
        "target_type": record.get("target_type"),
        "target_note_id": record.get("target_note_id"),
        "target_dir": record.get("target_dir"),
        "level": record.get("level"),
        "created_at": record.get("created_at"),
    }


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event)
    user_uuid = caller["user_uuid"]
    query = common.parse_query(event, code="SHARE_PARAM_INVALID")
    scope = query.get("scope") or "incoming"
    if scope not in ("incoming", "outgoing"):
        raise common.ApiError(400, "SHARE_PARAM_INVALID")
    page, page_size = common.parse_paging(query, code="SHARE_PARAM_INVALID")

    records: list[dict[str, Any]] = []
    if scope == "incoming":
        try:
            inbox = common.read_share_inbox(user_uuid)
        except Exception as exc:  # noqa: BLE001
            raise common.ApiError(500, "SHARE_INBOX_CONFLICT") from exc
        for row in inbox:
            owner = str(row.get("owner_uuid") or "")
            share_id = str(row.get("share_id") or "")
            if not owner or not share_id:
                continue
            record, _ = common.get_json(common.share_key(owner, share_id), missing_ok=True)
            if isinstance(record, dict) and record.get("status") == const.TARGET_ACTIVE:
                record = dict(record)
                record["owner_name"] = record.get("owner_name") or row.get("owner_name")
                records.append(record)
    else:
        index, _ = common.get_json(common.shares_index_key(user_uuid), missing_ok=True)
        items = index.get("items") if isinstance(index, dict) else []
        for item in items or []:
            if not isinstance(item, dict):
                continue
            share_id = str(item.get("share_id") or "")
            record, _ = common.get_json(common.share_key(user_uuid, share_id), missing_ok=True)
            if isinstance(record, dict) and record.get("status") == const.TARGET_ACTIVE:
                records.append(record)

    # 过滤（复核后、分页前）：共享面板按目标查询
    target_type = query.get("target_type")
    target_note_id = query.get("target_note_id")
    target_dir = query.get("target_dir")
    if target_type not in (None, "", "note", "dir"):
        raise common.ApiError(400, "SHARE_PARAM_INVALID")
    if target_note_id and target_dir:
        raise common.ApiError(400, "SHARE_PARAM_INVALID")
    if target_note_id:
        if target_type != "note" or not common.is_ulid(target_note_id):
            raise common.ApiError(400, "SHARE_PARAM_INVALID")
        target_note_id = str(target_note_id).upper()
    if target_dir:
        if target_type != "dir":
            raise common.ApiError(400, "SHARE_PARAM_INVALID")
        target_dir = common.validate_category_path(target_dir, code="SHARE_PARAM_INVALID")
    if target_type:
        records = [record for record in records if record.get("target_type") == target_type]
    if target_note_id:
        records = [record for record in records if record.get("target_note_id") == target_note_id]
    if target_dir:
        records = [record for record in records if record.get("target_dir") == target_dir]

    records.sort(key=lambda record: int(record.get("created_at") or 0), reverse=True)
    total = len(records)
    start = (page - 1) * page_size
    items = [_item(record) for record in records[start : start + page_size]]
    common.attach_log(
        event,
        scope=scope,
        items=len(items),
        target_type=target_type,
        filtered=bool(target_note_id or target_dir or target_type),
        cached=False,
    )
    return common.ok({"items": items, "page": page, "page_size": page_size, "has_more": total > page * page_size})


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("GET /shares", event, context, logic)
