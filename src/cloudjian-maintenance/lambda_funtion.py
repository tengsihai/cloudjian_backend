"""定时维护（cloudjian-maintenance-api，无 HTTP 路由）。

EventBridge Scheduler 入参：{"source": "aws.scheduler", "task": "...", "schedule": "..."}
"""

from __future__ import annotations

import bisect
import os
import time
from typing import Any

from cloudjian_common import common, const, ddb_domains as ddbx
from contract_manifest import FUNCTION_LAYERS, FUNCTIONS, ROUTES

TASKS = ("daily_reconcile", "daily_index_check", "weekly_contract", "repair_ttl")
AUTH_PENDING_STALE_MS = 10 * 60 * 1000
STUCK_JOB_AGE_MS = 30 * 60 * 1000
IP_REGION_BACKFILL_LIMIT = 50

def _queue_expired_trash_purges() -> dict[str, int]:
    """回收站超过 14 天的笔记交给 purge_notes 任务彻底删除。"""
    now = common.now_ms()
    users = 0
    notes = 0
    for row in common.read_registry() or []:
        owner = str(row.get("user_uuid") or "")
        if not owner:
            continue
        if common.rebuild_conflict(owner):
            continue
        expired: list[str] = []
        for item in common.list_all(common.user_key(owner, const.TRASH)):
            key = item["key"]
            if not key.endswith(".md"):
                continue
            obj = common.get_object(key, missing_ok=True)
            if obj is None:
                continue
            try:
                frontmatter, _body = common.document_from_bytes(obj["body"])
            except Exception:  # noqa: BLE001
                continue
            note_id = str(frontmatter.get("note_id") or key.rsplit("/", 1)[-1][:-3])
            purge_after = int(frontmatter.get("purge_after") or 0)
            trashed_at = int(frontmatter.get("trashed_at") or 0)
            if not purge_after and trashed_at:
                purge_after = trashed_at + const.TRASH_RETENTION_MS
            if purge_after and purge_after <= now:
                expired.append(note_id)
        if not expired:
            continue
        job = common.create_job(owner, "purge_notes", {"kind": "notes", "note_ids": expired}, len(expired))
        job_id = str(job["job_id"])
        busy = common.acquire_lock(owner, "trash_ops", job_id)
        if busy:
            common.delete_job(owner, job_id)
            continue
        try:
            common.invoke_job_worker(job_id, "start", owner)
        except Exception:  # noqa: BLE001
            common.delete_job(owner, job_id)
            common.release_lock(owner, "trash_ops", job_id)
            continue
        users += 1
        notes += len(expired)
    return {"users": users, "notes": notes}


def _reconcile_owner_index(owner_uuid: str, tokens: list[dict[str, str]], now: int) -> bool:
    """按真源重建单个 owner 索引；内容一致跳过，写入用条件写 + 冲突重试。"""

    owner_key = common.publish_owner_key(owner_uuid)
    for attempt in range(3):
        owner_doc, etag = common.get_json(owner_key, missing_ok=True)
        if isinstance(owner_doc, dict):
            raw_tokens = owner_doc.get("tokens")
            if isinstance(raw_tokens, list):
                existing = sorted(
                    (
                        {
                            "token": str(entry.get("token") or ""),
                            "note_id": str(entry.get("note_id") or ""),
                            "status": str(entry.get("status") or ""),
                        }
                        for entry in raw_tokens
                        if isinstance(entry, dict)
                    ),
                    key=lambda entry: entry["token"],
                )
                if existing == tokens:
                    return False
        else:
            owner_doc = {
                "schema_version": const.SCHEMA_VERSION,
                "owner_uuid": owner_uuid,
                "updated_at": now,
                "tokens": [],
            }
        owner_doc["tokens"] = tokens
        owner_doc["updated_at"] = now
        try:
            if etag:
                common.put_json(owner_key, owner_doc, if_match=etag)
            else:
                common.put_json(owner_key, owner_doc, if_none_match=True)
            return True
        except common.S3Conflict:
            if attempt == 2:
                raise
    return False


def _reconcile_publish_by_note_index() -> dict[str, int]:
    """回填/修复 publinks/_by_note/{note_id}.json 与 _owners 索引并写就绪标记。"""

    now = common.now_ms()
    active: dict[str, tuple[str, str]] = {}
    owner_tokens: dict[str, dict[str, dict[str, str]]] = {}
    for item in common.list_all(const.PUBLINKS):
        key = item["key"]
        if "/_owners/" in key or "/_by_note/" in key or not key.endswith(".json"):
            continue
        value, _etag = common.get_json(key, missing_ok=True)
        if not isinstance(value, dict):
            continue
        raw_owner = str(value.get("owner_uuid") or "")
        raw_token = str(value.get("token") or "")
        if raw_owner and raw_token:
            owner_tokens.setdefault(raw_owner, {})[raw_token] = {
                "token": raw_token,
                "note_id": str(value.get("note_id") or ""),
                "status": str(value.get("status") or ""),
            }
        if value.get("status") != const.TARGET_ACTIVE or "expires_at" not in value:
            continue
        note_id = str(value.get("note_id") or "")
        owner_uuid = raw_owner
        token = raw_token
        if not note_id or not owner_uuid or not token:
            continue
        expires_at = value.get("expires_at")
        if expires_at is not None and int(expires_at) <= now:
            continue
        active[note_id] = (owner_uuid, token)

    indexed = 0
    skipped = 0
    removed = 0
    for note_id, (owner_uuid, token) in active.items():
        try:
            pointer = common.read_publish_by_note_index(note_id)
            if pointer and pointer.get("token") == token and pointer.get("owner_uuid") == owner_uuid:
                continue
            if pointer and pointer.get("token") != token:
                # 不覆盖并发写入且仍然有效的新指针
                existing_token = str(pointer.get("token") or "")
                existing, _etag = common.get_json(common.publish_key(existing_token), missing_ok=True)
                if (
                    isinstance(existing, dict)
                    and existing.get("status") == const.TARGET_ACTIVE
                    and "expires_at" in existing
                    and str(existing.get("note_id") or "") == note_id
                ):
                    exp = existing.get("expires_at")
                    if exp is None or int(exp) > now:
                        skipped += 1
                        continue
            common.write_publish_by_note_index(owner_uuid, note_id, token, now=now)
            indexed += 1
        except Exception as exc:  # noqa: BLE001 - 单条失败由下一轮对账收敛
            common.record_soft_log(publink_by_note_reconcile_failed=type(exc).__name__)

    for item in common.list_all(const.PUBLINK_BY_NOTE):
        key = item["key"]
        if key == const.PUBLINK_BY_NOTE_META or not key.endswith(".json"):
            continue
        note_id = key.rsplit("/", 1)[-1][:-5]
        try:
            pointer = common.read_publish_by_note_index(note_id)
            if not pointer:
                continue
            token = str(pointer.get("token") or "")
            entry = active.get(note_id)
            if entry and entry[1] == token:
                continue
            record, _etag = common.get_json(common.publish_key(token), missing_ok=True)
            still_valid = (
                isinstance(record, dict)
                and record.get("status") == const.TARGET_ACTIVE
                and "expires_at" in record
                and str(record.get("note_id") or "") == note_id
            )
            if still_valid:
                exp = record.get("expires_at")
                still_valid = exp is None or int(exp) > now
            if still_valid:
                continue
            common.delete(key)
            removed += 1
        except Exception as exc:  # noqa: BLE001
            common.record_soft_log(publink_by_note_reconcile_failed=type(exc).__name__)

    owners_indexed = 0
    owners_skipped = 0
    for owner_uuid, token_map in sorted(owner_tokens.items()):
        tokens = sorted(token_map.values(), key=lambda entry: entry["token"])
        try:
            if _reconcile_owner_index(owner_uuid, tokens, now):
                owners_indexed += 1
            else:
                owners_skipped += 1
        except Exception as exc:  # noqa: BLE001 - 派生 owner 索引失败由下一轮对账收敛
            common.record_soft_log(publink_owner_reconcile_failed=type(exc).__name__)

    marker_written = True
    try:
        common.put_json(
            const.PUBLINK_BY_NOTE_META,
            {
                "schema_version": const.SCHEMA_VERSION,
                "backfilled_at": now,
                "active_links": len(active),
            },
        )
    except Exception as exc:  # noqa: BLE001 - 标记写失败时搜索继续回退旧全量扫描
        marker_written = False
        common.record_soft_log(publink_by_note_marker_failed=type(exc).__name__)
    return {
        "active_links": len(active),
        "indexed": indexed,
        "skipped": skipped,
        "stale_removed": removed,
        "owners_indexed": owners_indexed,
        "owners_skipped": owners_skipped,
        "marker_written": 1 if marker_written else 0,
    }


def _auth_pending_stats(rows: list[dict[str, Any]], now: int) -> tuple[int, int]:
    pending = 0
    stale = 0
    for row in rows:
        if not row.get("auth_pending"):
            continue
        pending += 1
        try:
            pending_at = int(row.get("auth_pending_at") or 0)
        except (TypeError, ValueError):
            pending_at = 0
        if pending_at <= 0 or now - pending_at > AUTH_PENDING_STALE_MS:
            stale += 1
    return pending, stale


def _backfill_ip_regions(rows: list[dict[str, Any]]) -> dict[str, int]:
    """异步回填公开 IP 归属地：请求路径只记 IP，维护任务按批补 location，失败不影响主流程。"""
    now = common.now_ms()
    lookups = 0
    backfilled = 0
    users_updated = 0
    failed = 0
    for row in rows:
        owner = str(row.get("user_uuid") or "")
        raw_logs = row.get("access_logs")
        if not owner or not isinstance(raw_logs, list):
            continue
        logs = [dict(entry) for entry in raw_logs if isinstance(entry, dict)]
        changed = False
        for entry in logs:
            ip = str(entry.get("ip") or "").strip()
            if not ip:
                continue
            location = str(entry.get("location") or "").strip()
            if location and location != "未知地区":
                continue
            if lookups >= IP_REGION_BACKFILL_LIMIT:
                break
            lookups += 1
            resolved = common.region_of_ip(ip)
            if resolved and resolved != "未知地区":
                entry["location"] = resolved
                changed = True
                backfilled += 1
        if not changed:
            continue
        try:
            expected_updated = int(row.get("updated_at") or 0)
            if common.update_registry_fields(
                owner,
                {"access_logs": logs, "updated_at": now},
                expected_updated_at=expected_updated,
            ):
                users_updated += 1
            else:
                # 与鉴权/管理写入并发冲突，下一轮对账再回填，不覆盖新数据。
                common.record_soft_log(ip_region_backfill_conflict=1)
        except Exception as exc:  # noqa: BLE001 - 归属地只作展示
            failed += 1
            common.record_soft_log(ip_region_backfill_failed=type(exc).__name__)
    return {
        "ip_regions_backfilled": backfilled,
        "ip_region_users": users_updated,
        "ip_region_failed": failed,
    }


def _scan_stuck_jobs(cutoff_ms: int) -> list[dict[str, Any]]:
    table = ddbx._table_for(const.ENV_JOBS_TABLE)
    rows: list[dict[str, Any]] = []
    kwargs: dict[str, Any] = {
        "FilterExpression": "#status = :running AND #updated_at < :cutoff",
        "ExpressionAttributeNames": {"#status": "status", "#updated_at": "updated_at"},
        "ExpressionAttributeValues": {
            ":running": const.JOB_STATUS_RUNNING,
            ":cutoff": int(cutoff_ms),
        },
    }
    while True:
        response = table.scan(**kwargs)
        for item in response.get("Items") or []:
            if isinstance(item, dict):
                rows.append(ddbx.job_doc_from_item(item))
        start = response.get("LastEvaluatedKey")
        if not start:
            return rows
        kwargs["ExclusiveStartKey"] = start


def _requeue_stuck_jobs() -> dict[str, int]:
    """运行中但长时间无推进的任务（如异步事件重试耗尽/OOM）重新投递续跑，避免永久卡住。"""
    now = common.now_ms()
    try:
        jobs = _scan_stuck_jobs(now - STUCK_JOB_AGE_MS)
    except Exception as exc:  # noqa: BLE001 - 扫描失败不影响其他对账
        common.record_soft_log(stuck_job_scan_failed=type(exc).__name__)
        return {"stuck_jobs": 0, "stuck_jobs_requeued": 0, "stuck_job_requeue_failed": 0}
    requeued = 0
    failed = 0
    for job in jobs:
        job_id = str(job.get("job_id") or "")
        owner = str(job.get("owner_uuid") or "")
        if not job_id or not owner:
            continue
        expires_at = int(job.get("expires_at") or 0)
        if expires_at and expires_at <= now:
            continue
        try:
            common.invoke_job_worker(job_id, "continue", owner)
            requeued += 1
        except Exception as exc:  # noqa: BLE001
            failed += 1
            common.record_soft_log(stuck_job_requeue_failed=type(exc).__name__)
    return {"stuck_jobs": len(jobs), "stuck_jobs_requeued": requeued, "stuck_job_requeue_failed": failed}


def _daily_reconcile() -> dict[str, Any]:
    registry_rows = common.read_registry() or []
    now = common.now_ms()
    auth_pending_users, auth_pending_stale = _auth_pending_stats(registry_rows, now)
    geo = _backfill_ip_regions(registry_rows)
    records = ddbx.scan_all_shares()
    purge = _queue_expired_trash_purges()
    publinks = _reconcile_publish_by_note_index()
    stuck = _requeue_stuck_jobs()
    return {
        "users": len(registry_rows),
        "auth_pending_users": auth_pending_users,
        "auth_pending_stale": auth_pending_stale,
        "ip_regions_backfilled": geo["ip_regions_backfilled"],
        "ip_region_users": geo["ip_region_users"],
        "ip_region_failed": geo["ip_region_failed"],
        "shares_indexed": len(records),
        "revoked_skipped": sum(1 for record in records if record.get("status") != const.TARGET_ACTIVE),
        "trash_purge_users": purge["users"],
        "trash_purge_notes": purge["notes"],
        "publinks_active": publinks["active_links"],
        "publinks_indexed": publinks["indexed"],
        "publinks_stale_removed": publinks["stale_removed"],
        "publinks_owners_indexed": publinks.get("owners_indexed", 0),
        "publinks_index_ready": bool(publinks["marker_written"]),
        "stuck_jobs": stuck["stuck_jobs"],
        "stuck_jobs_requeued": stuck["stuck_jobs_requeued"],
        "stuck_job_requeue_failed": stuck["stuck_job_requeue_failed"],
    }


def _repair_ttl() -> dict[str, Any]:
    """一次性修正历史毫秒 TTL：仅匹配毫秒量级项并条件 SET ttl 为 epoch 秒。"""
    shares = ddbx.repair_legacy_ttl(const.ENV_SHARES_TABLE)
    jobs = ddbx.repair_legacy_ttl(const.ENV_JOBS_TABLE)
    return {
        "shares_scanned": shares["scanned"],
        "shares_repaired": shares["repaired"],
        "shares_conflicts": shares["conflicts"],
        "jobs_scanned": jobs["scanned"],
        "jobs_repaired": jobs["repaired"],
        "jobs_conflicts": jobs["conflicts"],
        "conflicts": shares["conflicts"] + jobs["conflicts"],
        "pages": shares["pages"] + jobs["pages"],
    }


# 段对象打 cj:retention=1d，生命周期会在创建后 1–2 天内删除；若等待段数阈值，
# 低写入用户（尤其重建后只有少量段的用户）的段会在合并前过期，导致 base 缺 posting。
# daily_index_check 每日运行，存在未合并段即合并进 base（1 段也合并）。
SEARCH_COMPACT_THRESHOLD = 1


def _compaction_pending_key(compaction_key: str) -> str:
    if compaction_key.endswith("compaction.json"):
        return compaction_key[: -len("compaction.json")] + "compaction.pending.json"
    return f"{compaction_key}.pending"


def _compact_index(
    base_key_fn: Any,
    segments_prefix: str,
    compaction_key: str,
    label: str,
) -> int:
    """段数超阈值时把增量段回放进 base 分片并清段（两阶段、幂等、可重试）。"""

    pending_key = _compaction_pending_key(compaction_key)
    cleaned = 0
    pending, _pending_etag = common.get_json(pending_key, missing_ok=True)
    if isinstance(pending, dict):
        # 上一轮已把 segment_keys 回放进 base，但清段时 DeleteObjects 返回逐键失败：
        # 只重试删除这些待删段，绝不把它们重新回放（避免旧 upsert 复活已删除 posting）。
        applied_keys = [str(value) for value in (pending.get("segment_keys") or []) if value]
        if applied_keys:
            existing_keys = {str(item["key"]) for item in common.list_all(segments_prefix)}
            stale = [key for key in applied_keys if key in existing_keys]
            if stale:
                common.delete_many(stale)
                cleaned = len(stale)
        final_meta = {key: value for key, value in pending.items() if key != "segment_keys"}
        if final_meta:
            common.put_json(compaction_key, final_meta)
        common.delete(pending_key)

    segments = common.list_all(segments_prefix)
    if len(segments) < SEARCH_COMPACT_THRESHOLD:
        return cleaned
    segments.sort(key=lambda item: item["key"])
    # None 表示墓碑：必须保留并合并进 base 分片，不能直接丢弃，否则旧 base posting 会复活
    state: dict[tuple[str, str, str], int | None] = {}
    for item in segments:
        for row in common.read_parquet(item["key"], missing_ok=True):
            term = str(row.get("term") or "")
            note_id = str(row.get("note_id") or "")
            field = str(row.get("field") or "body")
            if not term or not note_id:
                continue
            key = (term, note_id, field)
            if str(row.get("op") or "upsert") == "delete":
                state[key] = None
            else:
                state[key] = int(row.get("tf") or 1)

    by_shard: dict[int, list[tuple[tuple[str, str, str], int | None]]] = {}
    for key, tf in state.items():
        shard = common.search_shard(key[0])
        by_shard.setdefault(shard, []).append((key, tf))
    # 先写全部受影响的 base 分片（含仅删除/墓碑分片），成功后才进入 pending 与清段阶段
    for shard, entries in by_shard.items():
        existing = common.read_parquet(base_key_fn(shard), missing_ok=True)
        merged = {
            (str(r.get("term") or ""), str(r.get("note_id") or ""), str(r.get("field") or "body")): int(r.get("tf") or 1)
            for r in existing
        }
        for (term, note_id, field), tf in entries:
            if tf is None:
                merged.pop((term, note_id, field), None)
            else:
                merged[(term, note_id, field)] = tf
        common.write_parquet(
            base_key_fn(shard),
            [{"term": t, "note_id": n, "field": f, "tf": tf} for (t, n, f), tf in merged.items()],
        )
    previous, _etag = common.get_json(compaction_key, missing_ok=True)
    live_keys = [key for key, tf in state.items() if tf is not None]
    final_meta = {
        "schema_version": const.SCHEMA_VERSION,
        "generation": int((previous or {}).get("generation") or 0) + 1,
        "base_built_at": common.now_ms(),
        "segment_cutoff_ulid": segments[-1]["key"].rsplit("/", 1)[-1][:-8],
        "note_count": len({note_id for _t, note_id, _f in live_keys}),
        "term_count": len({term for term, _n, _f in live_keys}),
    }
    segment_keys = [item["key"] for item in segments]
    common.put_json(pending_key, {**final_meta, "segment_keys": segment_keys})
    common.delete_many(segment_keys)
    common.put_json(compaction_key, final_meta)
    common.delete(pending_key)
    return cleaned + len(segments)


def _compact_search(owner: str, generation: str | None = None) -> int:
    gen = generation if generation is not None else common.active_index_generation(owner)
    return _compact_index(
        lambda shard: common.search_base_key(owner, shard, gen),
        common.search_segments_prefix(owner, gen),
        common.search_compaction_key(owner, gen),
        f"users/{owner[:8]}",
    )


def _compact_public_index(generation: str | None = None) -> int:
    gen = generation if generation is not None else common.public_index_active_generation()
    return _compact_index(
        lambda shard: common.public_index_base_key(shard, gen),
        common.public_index_segments_prefix(gen),
        common.public_index_compaction_key(gen),
        "public_index",
    )


def _term_diffs(expected: dict[str, set[str]], base_key_fn: Any, segments_prefix: str, label: str) -> list[str]:
    """抽查段/base 与正文分词是否一致：正文有而索引没有 = missing，反之 = stale。"""

    if not expected:
        return []
    actual: dict[str, set[str]] = {}
    for item in common.list_all(segments_prefix):
        if not item["key"].endswith(".parquet"):
            continue
        for row in common.read_parquet(item["key"], missing_ok=True):
            note_id = str(row.get("note_id") or "")
            term = str(row.get("term") or "")
            if note_id in expected and term and str(row.get("op") or "upsert") != "delete":
                actual.setdefault(note_id, set()).add(term)
    # 读全部 64 个 base 分片：stale term 的分片无法由 expected 推出，只能全扫
    for shard in range(common.SEARCH_BASE_SHARDS):
        for row in common.read_parquet(base_key_fn(shard), missing_ok=True):
            note_id = str(row.get("note_id") or "")
            term = str(row.get("term") or "")
            if note_id in expected and term:
                actual.setdefault(note_id, set()).add(term)
    out: list[str] = []
    for note_id, terms in expected.items():
        have = actual.get(note_id, set())
        missing = len(terms - have)
        stale = len(have - terms)
        if missing or stale:
            out.append(f"{label}/{note_id[-5:]} missing={missing} stale={stale}")
    return out


def _search_term_diffs(
    owner: str,
    expected: dict[str, set[str]],
    generation: str | None = None,
) -> list[str]:
    gen = generation if generation is not None else common.active_index_generation(owner)
    return _term_diffs(
        expected,
        lambda shard: common.search_base_key(owner, shard, gen),
        common.search_segments_prefix(owner, gen),
        f"users/{owner[:8]}/search",
    )


def _schema_diff(columns: list[str], segment: bool, label: str) -> str | None:
    """索引文件列集合校验：base 只允许 term/note_id/field/tf，段另有 op；snippet 记为历史遗留。"""

    required = set(common.SEARCH_INDEX_COLUMNS)
    allowed = set(common.SEARCH_SEGMENT_COLUMNS if segment else common.SEARCH_INDEX_COLUMNS)
    actual = set(columns)
    issues: list[str] = []
    extra = sorted(actual - allowed)
    if "snippet" in extra:
        issues.append("legacy_snippet")
    unknown = [name for name in extra if name != "snippet"]
    if unknown:
        issues.append("unexpected:" + ",".join(unknown))
    missing = sorted(required - actual)
    if missing:
        issues.append("missing:" + ",".join(missing))
    return f"{label} " + ";".join(issues) if issues else None


def _owner_prefixes() -> list[str]:
    owners: list[str] = []
    for prefix in common.list_common_prefixes(const.USERS):
        owner = prefix[len(const.USERS) :].rstrip("/")
        if owner and not owner.startswith("_"):
            owners.append(owner)
    return sorted(set(owners))


def _rotate_owners(owners: list[str], cursor: str) -> list[str]:
    if not owners:
        return []
    if cursor and cursor in owners:
        index = owners.index(cursor)
        return owners[index:] + owners[:index]
    if cursor:
        index = bisect.bisect_left(owners, cursor)
        if index >= len(owners):
            index = 0
        return owners[index:] + owners[:index]
    return list(owners)


def _rotated_notes(note_ids: list[str], last_note_id: str) -> list[str]:
    ordered = sorted(note_ids)
    if not ordered:
        return []
    if last_note_id and last_note_id in ordered:
        index = ordered.index(last_note_id) + 1
    elif last_note_id:
        index = bisect.bisect_right(ordered, last_note_id)
    else:
        index = 0
    index %= len(ordered)
    return ordered[index:] + ordered[:index]


def _index_schema_diffs(
    cursor: str = "",
    limit: int | None = None,
) -> tuple[list[str], int, int, str, bool]:
    """按持久化游标轮转检查用户 search 与全局 public_index 的 base/段列名。"""

    owners = _owner_prefixes()
    total = len(owners)
    budget = const.DAILY_SCHEMA_USER_BUDGET if limit is None else max(0, int(limit))
    ordered = _rotate_owners(owners, cursor)
    diffs: list[str] = []
    checked = 0
    for owner in ordered:
        if checked >= budget:
            break
        checked += 1
        label_owner = f"users/{owner[:8]}/search"
        try:
            owner_generation = common.active_index_generation(owner)
            base_keys = sorted(
                item["key"]
                for item in common.list_all(common.search_base_prefix(owner, owner_generation))
                if item["key"].endswith(".parquet")
            )
            segment_keys = sorted(
                item["key"]
                for item in common.list_all(common.search_segments_prefix(owner, owner_generation))
                if item["key"].endswith(".parquet")
            )
            if base_keys:
                columns = common.parquet_columns(base_keys[0], missing_ok=True)
                if columns is not None:
                    diff = _schema_diff(columns, False, f"{label_owner}/base")
                    if diff:
                        diffs.append(diff)
            if segment_keys:
                columns = common.parquet_columns(segment_keys[-1], missing_ok=True)
                if columns is not None:
                    diff = _schema_diff(columns, True, f"{label_owner}/segments")
                    if diff:
                        diffs.append(diff)
        except Exception as exc:  # noqa: BLE001 - 单个用户失败不阻断后续用户轮转
            diffs.append(f"{label_owner}/schema ({type(exc).__name__})")
    truncated = checked < total
    next_cursor = ordered[checked] if truncated and checked < len(ordered) else ""
    try:
        public_generation = common.public_index_active_generation()
        public_base_keys = sorted(
            item["key"]
            for item in common.list_all(common.public_index_base_prefix(public_generation))
            if item["key"].endswith(".parquet")
        )
        if public_base_keys:
            columns = common.parquet_columns(public_base_keys[0], missing_ok=True)
            if columns is not None:
                diff = _schema_diff(columns, False, "public_index/base")
                if diff:
                    diffs.append(diff)
        public_segment_keys = sorted(
            item["key"]
            for item in common.list_all(common.public_index_segments_prefix(public_generation))
            if item["key"].endswith(".parquet")
        )
        if public_segment_keys:
            columns = common.parquet_columns(public_segment_keys[-1], missing_ok=True)
            if columns is not None:
                diff = _schema_diff(columns, True, "public_index/segments")
                if diff:
                    diffs.append(diff)
    except Exception as exc:  # noqa: BLE001
        diffs.append(f"public_index/schema ({type(exc).__name__})")
    return diffs, checked, total, next_cursor, truncated


def _load_index_cursor() -> dict[str, Any]:
    try:
        value, _etag = common.get_json(const.MAINTENANCE_INDEX_CURSOR, missing_ok=True)
    except Exception as exc:  # noqa: BLE001 - 游标损坏/不可读时从头发起，仍显式报告
        common.record_soft_log(maintenance_cursor_read_failed=type(exc).__name__)
        return {}
    return value if isinstance(value, dict) else {}


def _save_index_cursor(cursor: dict[str, Any]) -> None:
    payload = {
        "schema_version": const.SCHEMA_VERSION,
        "updated_at": common.now_ms(),
        **cursor,
    }
    try:
        common.put_json(const.MAINTENANCE_INDEX_CURSOR, payload)
    except Exception as exc:  # noqa: BLE001 - 游标写失败下一轮从旧游标继续，不阻断本轮检查
        common.record_soft_log(maintenance_cursor_write_failed=type(exc).__name__)


def _daily_index_check() -> dict[str, Any]:
    owners = _owner_prefixes()
    total_users = len(owners)
    cursor_doc = _load_index_cursor()
    raw_offsets = cursor_doc.get("note_offsets")
    note_offsets: dict[str, str] = {
        str(key): str(value)
        for key, value in (raw_offsets.items() if isinstance(raw_offsets, dict) else [])
        if key and value
    }
    user_cursor = str(cursor_doc.get("user_cursor") or "")
    schema_cursor = str(cursor_doc.get("schema_cursor") or "")
    ordered_owners = _rotate_owners(owners, user_cursor)
    sample_budget = const.DAILY_INDEX_SAMPLE_BUDGET
    per_user_sample = const.DAILY_INDEX_PER_USER_SAMPLE

    sampled = 0
    users_checked = 0
    users_sampled = 0
    notes_total = 0
    next_user_cursor = ""
    diffs: list[str] = []
    term_diffs: list[str] = []
    refs_diffs = 0
    compacted = 0
    public_compacted = 0
    public_expected: dict[str, set[str]] = {}
    try:
        public_compacted = _compact_public_index()
    except Exception as exc:  # noqa: BLE001 - 合并失败下一轮重试
        diffs.append(f"public_index ({type(exc).__name__})")
    for owner_index, owner in enumerate(ordered_owners):
        users_checked += 1
        try:
            owner_generation = common.active_index_generation(owner)
        except Exception as exc:  # noqa: BLE001
            diffs.append(f"users/{owner[:8]}/* ({type(exc).__name__})")
            continue
        try:
            compacted += _compact_search(owner, owner_generation)
        except Exception as exc:  # noqa: BLE001 - 合并失败下一轮重试
            diffs.append(f"users/{owner[:8]}/search ({type(exc).__name__})")
        try:
            rows = common.read_index_rows(owner, missing_ok=True, generation=owner_generation)
        except Exception:  # noqa: BLE001
            diffs.append(f"users/{owner[:8]}/*")
            continue
        notes_total += len(rows)
        remaining_budget = sample_budget - sampled
        if remaining_budget <= 0:
            continue
        refs_by_note: dict[str, set[str]] = {}
        refs_ok = True
        try:
            refs_doc = common.read_refs(owner, owner_generation)
            for asset_id, note_ids in (refs_doc.get("refs") or {}).items():
                for referenced_note in note_ids or []:
                    refs_by_note.setdefault(str(referenced_note), set()).add(str(asset_id).upper())
        except Exception as exc:  # noqa: BLE001
            refs_ok = False
            diffs.append(f"users/{owner[:8]}/refs ({type(exc).__name__})")
        rotated_notes = _rotated_notes(list(rows), note_offsets.get(owner, ""))
        take = min(per_user_sample, remaining_budget, len(rotated_notes))
        if take <= 0:
            note_offsets.pop(owner, None)
            continue
        users_sampled += 1
        sampled_this_run = rotated_notes[:take]
        expected_terms: dict[str, set[str]] = {}
        for note_id in sampled_this_run:
            row = rows[note_id]
            sampled += 1
            pointer = common.get_note_map(owner, note_id, generation=owner_generation)
            if not pointer:
                diffs.append(f"users/{owner[:8]}/note_map")
                continue
            if row.get("state") == const.TARGET_ACTIVE:
                note = common.get_note(owner, note_id, generation=owner_generation)
                if note is None:
                    diffs.append(f"users/{owner[:8]}/notes")
                    continue
                _p, frontmatter, body, _text, _etag = note
                if (
                    str(frontmatter.get("note_id")) != note_id
                    or int(frontmatter.get("version") or 0) != int(row.get("version") or 0)
                    or int(frontmatter.get("updated_at") or 0) != int(row.get("updated_at") or 0)
                    or str(frontmatter.get("category") if frontmatter.get("category") is not None else "") != str(row.get("category_path") or "")
                ):
                    diffs.append(f"users/{owner[:8]}/notes/{note_id[-5:]}")
                if refs_ok:
                    actual_assets = {asset_id.upper() for asset_id in common.asset_placeholders(body)}
                    if actual_assets != refs_by_note.get(note_id, set()):
                        refs_diffs += 1
                        diffs.append(f"users/{owner[:8]}/refs/{note_id[-5:]}")
                tags = " ".join(str(tag) for tag in (frontmatter.get("tags") or []))
                title_text = str(frontmatter.get("title") or "")
                terms = set(common.tokenize(title_text + " " + tags + " " + body, unique=True))
                expected_terms[note_id] = terms
                if frontmatter.get("public_token"):
                    public_expected[note_id] = terms
            elif row.get("state") == const.TARGET_TRASHED:
                if common.head(common.trash_key(owner, note_id)) is None:
                    diffs.append(f"users/{owner[:8]}/trash")
        try:
            term_diffs.extend(_search_term_diffs(owner, expected_terms, owner_generation))
        except Exception as exc:  # noqa: BLE001
            term_diffs.append(f"users/{owner[:8]}/search-terms ({type(exc).__name__})")
        if take < len(rotated_notes):
            note_offsets[owner] = sampled_this_run[-1]
        else:
            note_offsets.pop(owner, None)
        if sampled >= sample_budget:
            next_user_cursor = ordered_owners[(owner_index + 1) % len(ordered_owners)] if ordered_owners else ""
    if sampled < sample_budget:
        next_user_cursor = ""
    # 清理已不存在用户的偏移
    owner_set = set(owners)
    note_offsets = {key: value for key, value in note_offsets.items() if key in owner_set}

    try:
        public_generation = common.public_index_active_generation()
        public_diffs = _term_diffs(
            public_expected,
            lambda shard: common.public_index_base_key(shard, public_generation),
            common.public_index_segments_prefix(public_generation),
            "public_index",
        )
    except Exception as exc:  # noqa: BLE001
        public_diffs = [f"public_index/terms ({type(exc).__name__})"]
    term_diffs.extend(public_diffs)
    diffs.extend(term_diffs)
    schema_diffs, schema_checked, schema_total, schema_next_cursor, schema_truncated = _index_schema_diffs(
        schema_cursor
    )
    diffs.extend(schema_diffs)
    _save_index_cursor(
        {
            "user_cursor": next_user_cursor,
            "note_offsets": note_offsets,
            "schema_cursor": schema_next_cursor,
        }
    )
    return {
        "sampled": sampled,
        "notes_total": notes_total,
        "users_total": total_users,
        "users_checked": users_checked,
        "users_sampled": users_sampled,
        "truncated": sampled < notes_total,
        "diffs": len(diffs),
        "samples": diffs[:20],
        "search_segments_compacted": compacted,
        "public_segments_compacted": public_compacted,
        "search_term_diffs": len(term_diffs),
        "refs_diffs": refs_diffs,
        "schema_diffs": len(schema_diffs),
        "schema_users_total": schema_total,
        "schema_users_checked": schema_checked,
        "schema_truncated": schema_truncated,
        "repaired": False,
    }


def _parse_layer_arn(arn: str) -> tuple[str, str] | None:
    """解析 Lambda Layer ARN，返回 (层名, 版本号)；格式不合法返回 None。"""
    parts = str(arn or "").split(":")
    if (
        len(parts) != 8
        or parts[0] != "arn"
        or parts[2] != "lambda"
        or parts[5] != "layer"
        or not parts[6]
    ):
        return None
    return parts[6], parts[7]


def _weekly_contract() -> dict[str, Any]:
    import boto3

    api_id = os.environ.get(const.ENV_API_ID, "")
    alias = common.lambda_alias()
    diff: list[str] = []
    routes_found = 0
    if api_id:
        apigw = boto3.client("apigatewayv2", region_name=common.region())
        try:
            found: set[str] = set()
            next_token: str | None = None
            while True:
                kwargs: dict[str, Any] = {"ApiId": api_id, "MaxResults": "500"}
                if next_token:
                    kwargs["NextToken"] = next_token
                page_result = apigw.get_routes(**kwargs)
                for item in page_result.get("Items") or []:
                    route_key = item.get("RouteKey")
                    if route_key is not None:
                        found.add(str(route_key))
                next_token = page_result.get("NextToken")
                if not next_token:
                    break
            routes_found = len(found)
            for route in ROUTES:
                if route not in found:
                    diff.append(f"missing_route:{route}")
        except Exception as exc:  # noqa: BLE001
            diff.append(f"apigw_error:{type(exc).__name__}")
    else:
        diff.append("missing_env:API_ID")

    lambda_client = boto3.client("lambda", region_name=common.region())
    alias_mismatch = 0
    layer_mismatch = 0
    functions_checked = 0
    layer_seen: dict[str, set[str]] = {}
    for name in FUNCTIONS:
        try:
            alias_info = lambda_client.get_alias(FunctionName=name, Name=alias)
        except Exception as exc:  # noqa: BLE001
            alias_mismatch += 1
            diff.append(f"function_error:{name}:{type(exc).__name__}")
            continue
        functions_checked += 1
        version = str(alias_info.get("FunctionVersion") or "")
        if not version.isdigit():
            alias_mismatch += 1
            diff.append(f"alias_invalid:{name}")

        try:
            config = lambda_client.get_function_configuration(FunctionName=name, Qualifier=alias)
        except Exception as exc:  # noqa: BLE001
            layer_mismatch += 1
            diff.append(f"function_error:{name}:{type(exc).__name__}")
            continue

        expected_layers = FUNCTION_LAYERS.get(name, ())
        present_layers: set[str] = set()
        for layer in config.get("Layers") or []:
            arn = str((layer or {}).get("Arn") or "")
            parsed = _parse_layer_arn(arn)
            if parsed is None:
                layer_mismatch += 1
                layer_hint = arn.split(":layer:")[-1].split(":")[0] if ":layer:" in arn else ""
                diff.append(f"layer_version_invalid:{name}:{layer_hint or 'unknown'}")
                continue
            layer_name, layer_version = parsed
            present_layers.add(layer_name)
            if not layer_version.isdigit():
                layer_mismatch += 1
                diff.append(f"layer_version_invalid:{name}:{layer_name}")
                continue
            layer_seen.setdefault(layer_name, set()).add(layer_version)

        for layer_name in expected_layers:
            if layer_name not in present_layers:
                layer_mismatch += 1
                diff.append(f"layer_missing:{name}:{layer_name}")
        for layer_name in sorted(present_layers - set(expected_layers)):
            layer_mismatch += 1
            diff.append(f"layer_unexpected:{name}:{layer_name}")

    layer_versions: dict[str, str] = {}
    for layer_name in sorted(layer_seen):
        versions = sorted(layer_seen[layer_name])
        layer_versions[layer_name] = versions[0] if len(versions) == 1 else ",".join(versions)
        if len(versions) > 1:
            layer_mismatch += 1
            diff.append(f"layer_version_drift:{layer_name}:{','.join(versions)}")

    return {
        "routes_expected": len(ROUTES),
        "routes_found": routes_found,
        "functions_expected": len(FUNCTIONS),
        "functions_checked": functions_checked,
        "alias_mismatch": alias_mismatch,
        "layer_mismatch": layer_mismatch,
        "layer_versions": layer_versions,
        "diffs": len(diff),
        "samples": diff[:20],
    }


RETRY_MIN_REMAINING_MS = 60_000


def _remaining_ms(context: Any) -> int | None:
    getter = getattr(context, "get_remaining_time_in_millis", None)
    if not callable(getter):
        return None
    try:
        return int(getter())
    except Exception:  # noqa: BLE001
        return None


def _elapsed_ms(started: float) -> int:
    return max(0, int((time.perf_counter() - started) * 1000))


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    token = common.begin_log_capture()
    try:
        return _handle(event, context)
    finally:
        common.end_log_capture(token)


def _handle(event: dict[str, Any], context: Any) -> dict[str, Any]:
    started = time.perf_counter()
    source = str((event or {}).get("source") or "")
    task = str((event or {}).get("task") or "")
    schedule = str((event or {}).get("schedule") or "")
    if source not in ("aws.scheduler", "aws.events") or task not in TASKS:
        common.log_event(
            "EVENT maintenance",
            status="rejected",
            context=context,
            error_code=const.LOG_CODE_EVENT_INVALID,
            elapsed_ms=_elapsed_ms(started),
            extra={"reason": "bad_event"},
        )
        return {"ok": False}

    status = "done"
    summary: dict[str, Any] = {}
    task_fn = {
        "daily_reconcile": _daily_reconcile,
        "daily_index_check": _daily_index_check,
        "repair_ttl": _repair_ttl,
        "weekly_contract": _weekly_contract,
    }[task]
    last_error: Exception | None = None
    for attempt in range(2):
        try:
            summary = task_fn()
            last_error = None
            break
        except Exception as exc:  # noqa: BLE001
            last_error = exc
            if attempt == 0:
                remaining = _remaining_ms(context)
                if remaining is None or remaining >= RETRY_MIN_REMAINING_MS:
                    continue
            break
    if last_error is not None:
        status = "failed"
        summary = {"error_type": type(last_error).__name__}
    elif summary.get("diffs") or summary.get("alias_mismatch") or summary.get("layer_mismatch") or summary.get("conflicts"):
        status = "partial"

    s3_config_error = isinstance(last_error, common.S3ConfigError)
    error_code = {
        "done": None,
        "partial": const.LOG_CODE_MAINTENANCE_DIFF,
        "failed": const.LOG_CODE_S3_CONFIG_ERROR if s3_config_error else const.LOG_CODE_MAINTENANCE_FAILED,
    }[status]
    level = {"done": "INFO", "partial": "WARN", "failed": "ERROR"}[status]
    metrics: dict[str, int] = {}
    if s3_config_error:
        metrics[const.METRIC_S3_CONFIG_ERROR] = 1
    if status == "failed":
        metrics[const.METRIC_MAINTENANCE_FAILED] = 1
    if task == "daily_index_check" and int(summary.get("diffs") or 0) > 0:
        metrics["IndexDrift"] = 1
    if task == "daily_reconcile":
        if int(summary.get("auth_pending_stale") or 0) > 0:
            metrics["AuthPendingStale"] = 1
        if int(summary.get("stuck_jobs_requeued") or 0) > 0:
            metrics["StuckJobs"] = 1
    common.log_event(
        "EVENT maintenance",
        status=status,
        context=context,
        level=level,
        error_code=error_code,
        elapsed_ms=_elapsed_ms(started),
        extra={"task": task, "schedule": schedule, **summary},
        metrics=metrics or None,
    )
    return {"ok": status != "failed", "task": task, "status": status, "summary": summary}
