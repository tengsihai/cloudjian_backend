"""GET /search —— 搜索（cloudjian-search-query-api）。

数据来源：`search/base/{shard}.parquet` + `search/segments/*.parquet`（按 q 分词定位分片与段）；
出结果前回读当页正文做子串校验（剔除 bigram 假阳性）并生成 snippet。
"""

from __future__ import annotations

import json
from typing import Any, Mapping

from cloudjian_common import common, const

_PAGE_SIZE = 20
_MAX_PAGE = 100
_RESP_BYTES = 512 * 1024


def _normalize_match_text(value: str) -> str:
    return common.normalize_text(value).replace("　", " ").lower()


def _normalize_query(value: Any) -> str:
    if not isinstance(value, str):
        raise common.ApiError(400, "SEARCH_QUERY_TOO_SHORT")
    normalized = _normalize_match_text(value).strip()
    if len(normalized) < 2:
        raise common.ApiError(400, "SEARCH_QUERY_TOO_SHORT")
    return normalized


def _owner_name(owner_uuid: str) -> str | None:
    row = common.registry_row(owner_uuid)
    return str(row.get("username")) if row else None


def _shared_grants(user_uuid: str) -> dict[str, list[dict[str, Any]]]:
    """按 owner 聚合仍有效的共享（读侧逐条复核 shares/{share_id}.json）。"""

    grouped: dict[str, list[dict[str, Any]]] = {}
    for share in common.find_incoming_shares(user_uuid):
        if share.get("status") != const.TARGET_ACTIVE:
            continue
        owner_uuid = str(share.get("owner_uuid") or "")
        share_id = str(share.get("share_id") or "")
        if not owner_uuid or not share_id:
            continue
        record = common.get_share_record(owner_uuid, share_id)
        if not isinstance(record, dict) or record.get("status") != const.TARGET_ACTIVE:
            continue
        grouped.setdefault(owner_uuid, []).append(record)
    return grouped


def _valid_public_record(value: Any, note_id: str | None = None) -> dict[str, str] | None:
    if (
        not isinstance(value, dict)
        or value.get("status") != const.TARGET_ACTIVE
        or "expires_at" not in value
        or not value.get("note_id")
        or not value.get("owner_uuid")
        or not value.get("token")
    ):
        return None
    if note_id is not None and str(value.get("note_id")) != note_id:
        return None
    expires_at = value.get("expires_at")
    if expires_at is not None and int(expires_at) <= common.now_ms():
        return None
    return {
        "owner_uuid": str(value["owner_uuid"]),
        "token": str(value["token"]),
    }


def _legacy_public_links(wanted: set[str]) -> dict[str, dict[str, str]]:
    """兼容旧数据（反查索引尚未由维护任务回填）：全量扫描 publinks/*.json。"""

    result: dict[str, dict[str, str]] = {}
    for item in common.list_all(const.PUBLINKS):
        key = item["key"]
        if "/_owners/" in key or "/_by_note/" in key or not key.endswith(".json"):
            continue
        value, _ = common.get_json(key, missing_ok=True)
        entry = _valid_public_record(value)
        if entry is None:
            continue
        note_id = str(value["note_id"])
        if wanted and note_id not in wanted:
            continue
        result[note_id] = entry
    return result


def _indexed_public_link(note_id: str) -> dict[str, str] | None:
    """按 note_id 反查指针，再读 publinks/{token}.json 复核状态/有效期/归属（真源仍是 token 记录）。"""

    pointer = common.read_publish_by_note_index(note_id)
    if not pointer:
        return None
    token = str(pointer.get("token") or "")
    value, _ = common.get_json(common.publish_key(token), missing_ok=True)
    entry = _valid_public_record(value, note_id)
    if entry is None or entry["token"] != token:
        return None
    if str(value.get("owner_uuid") or "") != str(pointer.get("owner_uuid") or ""):
        return None
    return entry


def _public_links(wanted: set[str]) -> dict[str, dict[str, str]]:
    """note_id → {owner_uuid, token}：优先走按笔记反查索引，未回填时回退旧全量扫描。"""

    if not wanted:
        return {}
    if not common.publish_by_note_index_ready():
        return _legacy_public_links(wanted)
    result: dict[str, dict[str, str]] = {}
    for note_id in sorted(wanted):
        entry = _indexed_public_link(note_id)
        if entry is not None:
            result[note_id] = entry
    return result


def _granted(record: Mapping[str, Any], note_id: str, category_path: str) -> bool:
    if record.get("target_type") == "note":
        return record.get("target_note_id") == note_id
    target_dir = str(record.get("target_dir") or "")
    if not target_dir:
        return False
    return category_path == target_dir or category_path.startswith(target_dir + "/")


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event)
    user_uuid = caller["user_uuid"]
    query = common.parse_query(event, code="SEARCH_PARAM_INVALID")
    q = _normalize_query(query.get("q"))
    page_raw = query.get("page")
    if page_raw is None or page_raw == "":
        page = 1
    else:
        if not page_raw.isdigit() or len(page_raw) > 3:
            raise common.ApiError(400, "SEARCH_PARAM_INVALID")
        page = int(page_raw)
        if not 1 <= page <= _MAX_PAGE:
            raise common.ApiError(400, "SEARCH_PARAM_INVALID")
    size_raw = query.get("page_size")
    if size_raw is None or size_raw == "":
        page_size = _PAGE_SIZE
    else:
        if not size_raw.isdigit() or not 1 <= int(size_raw) <= _PAGE_SIZE:
            raise common.ApiError(400, "SEARCH_PARAM_INVALID")
        page_size = int(size_raw)

    terms = common.tokenize(q, unique=True)
    if not terms:
        raise common.ApiError(400, "SEARCH_QUERY_TOO_SHORT")

    # 搜索范围固定：当前用户与有效共享（读各 owner 的 search/）+ 全局 public_index（公开）
    grants_by_owner = _shared_grants(user_uuid)
    owners: set[str] = {user_uuid} | set(grants_by_owner)

    candidates: dict[str, tuple[dict[str, Any], str, str, str | None, dict[str, Any]]] = {}
    scores: dict[str, int] = {}
    segments_scanned = 0
    for owner_uuid in owners:
        # 索引不存摘要（第二项仅为兼容旧函数包恒为空），摘要由下方 search_snippet 从正文生成
        owner_postings, _legacy_snippets, scanned = common.read_search_postings(owner_uuid, terms)
        segments_scanned += scanned
        if not owner_postings:
            continue
        owner_rows = common.read_index_rows(owner_uuid, missing_ok=True)
        grants = grants_by_owner.get(owner_uuid) or []
        for note_id, fields in owner_postings.items():
            if note_id in candidates:
                continue
            row = owner_rows.get(note_id)
            if not row or row.get("state") != const.TARGET_ACTIVE:
                continue
            category = str(row.get("category_path") or "")
            if owner_uuid == user_uuid:
                origin = "own"
                access = {
                    "share_id": None,
                    "level": "owner",
                    "relative_path": category,
                    "share_root_name": None,
                    "public_token": None,
                }
            else:
                matched = next((record for record in grants if _granted(record, note_id, category)), None)
                if matched is not None:
                    origin = "shared"
                    detail = {
                        "level": matched.get("level") or "read",
                        "target_type": matched.get("target_type"),
                        "target_dir": matched.get("target_dir"),
                    }
                    access = {
                        "share_id": matched.get("share_id"),
                        "level": detail["level"],
                        "relative_path": common.relative_path_for(category, detail),
                        "share_root_name": common.share_root_name_for(detail),
                        "public_token": None,
                    }
                else:
                    # 公开结果只走全局 public_index（见下方独立分支），owner 前缀只读当前用户前缀与共享前缀
                    continue
            candidates[note_id] = (row, owner_uuid, origin, None if origin == "own" else _owner_name(owner_uuid), access)
            scores[note_id] = common.search_score(fields)

    # 公开结果：从全局 public_index 命中，再用按笔记反查索引 + publinks 复核 token/owner
    public_postings, public_segments = common.read_public_search_postings(terms)
    if public_postings:
        public_links = _public_links(set(public_postings))
        owner_rows_cache: dict[str, dict[str, dict[str, Any]]] = {}
        readable_cache: dict[str, bool] = {}
        for note_id, fields in public_postings.items():
            if note_id in candidates:
                continue
            entry = public_links.get(note_id)
            if not entry:
                continue
            owner_uuid = entry["owner_uuid"]
            if not common.account_readable(owner_uuid, readable_cache):
                continue
            owner_rows = owner_rows_cache.get(owner_uuid)
            if owner_rows is None:
                owner_rows = common.read_index_rows(owner_uuid, missing_ok=True)
                owner_rows_cache[owner_uuid] = owner_rows
            row = owner_rows.get(note_id)
            if not row or row.get("state") != const.TARGET_ACTIVE or not row.get("has_public_token"):
                continue
            candidates[note_id] = (
                row,
                owner_uuid,
                "public",
                _owner_name(owner_uuid),
                {
                    "share_id": None,
                    "level": "read",
                    "relative_path": None,
                    "share_root_name": None,
                    "public_token": entry["token"],
                },
            )
            scores[note_id] = common.search_score(fields)

    ranked = sorted(
        candidates.items(),
        key=lambda pair: (
            -scores.get(pair[0], 0),
            -int(pair[1][0].get("updated_at") or 0),
            str(pair[0]),
        ),
    )

    start = (page - 1) * page_size
    verified: list[dict[str, Any]] = []
    for note_id, (row, owner_uuid, origin, owner_name, access) in ranked:
        if len(verified) >= start + page_size + 1:
            break
        note = common.get_note(owner_uuid, note_id)
        if note is None:
            continue
        _pointer, frontmatter, body, _text, _etag = note
        title = str(frontmatter.get("title") or "")
        if q not in _normalize_match_text(title + "\n" + body):
            continue
        verified.append(
            {
                "note_id": note_id,
                "title": row.get("title"),
                "category_path": row.get("category_path") if row.get("category_path") is not None else "",
                "relative_path": access.get("relative_path"),
                "share_root_name": access.get("share_root_name"),
                "share_id": access.get("share_id"),
                "level": access.get("level"),
                "public_token": access.get("public_token"),
                "snippet": common.search_snippet(common.normalize_text(body).replace("　", " "), q),
                "origin": origin,
                "owner_name": owner_name,
                "updated_at": row.get("updated_at"),
            }
        )

    page_items = verified[start : start + page_size]
    total_hint = len(candidates)
    # 所有候选均已回读校验；has_more 只反映是否还有已校验的后续结果，不再用“未校验候选”猜测
    has_more = len(verified) > start + page_size

    truncated_by_bytes = False
    while page_items:
        probe = {"items": page_items, "has_more": has_more, "total_hint": total_hint}
        if len(json.dumps(probe, ensure_ascii=False).encode("utf-8")) <= _RESP_BYTES:
            break
        page_items.pop()
        truncated_by_bytes = True
    if truncated_by_bytes:
        has_more = True

    if (
        segments_scanned > const.SEARCH_COMPACTION_ALERT_THRESHOLD
        or public_segments > const.SEARCH_COMPACTION_ALERT_THRESHOLD
    ):
        common.attach_metric(event, {const.METRIC_SEARCH_SEGMENTS_UNCOMPACTED: 1})

    common.attach_log(
        event,
        q_len=len(q),
        page_size=page_size,
        shards=len({common.search_shard(term) for term in terms}),
        segments=segments_scanned,
        public_shards=len({common.search_shard(term) for term in terms}),
        public_segments=public_segments,
        candidates=len(ranked),
        verified=len(verified),
        items=len(page_items),
        has_more=has_more,
        truncated_by_bytes=truncated_by_bytes,
    )
    return common.ok({"items": page_items, "has_more": has_more, "total_hint": total_hint})


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("GET /search", event, context, logic)
