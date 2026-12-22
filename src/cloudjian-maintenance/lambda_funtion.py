"""定时维护（cloudjian-maintenance-api，无 HTTP 路由）。

EventBridge Scheduler 入参：{"source": "aws.scheduler", "task": "...", "schedule": "..."}
"""

from __future__ import annotations

import os
import time
from typing import Any

from cloudjian_common import common, const, ddb_domains as ddbx
from contract_manifest import FUNCTION_LAYERS, FUNCTIONS, ROUTES

TASKS = ("daily_reconcile", "daily_index_check", "weekly_contract", "repair_ttl")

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


def _daily_reconcile() -> dict[str, Any]:
    users = len(common.read_registry() or [])
    records = ddbx.scan_all_shares()
    purge = _queue_expired_trash_purges()
    return {
        "users": users,
        "shares_indexed": len(records),
        "revoked_skipped": sum(1 for record in records if record.get("status") != const.TARGET_ACTIVE),
        "trash_purge_users": purge["users"],
        "trash_purge_notes": purge["notes"],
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


SEARCH_COMPACT_THRESHOLD = 50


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
    state: dict[tuple[str, str, str], int] = {}
    for item in segments:
        for row in common.read_parquet(item["key"], missing_ok=True):
            term = str(row.get("term") or "")
            note_id = str(row.get("note_id") or "")
            field = str(row.get("field") or "body")
            if not term or not note_id:
                continue
            key = (term, note_id, field)
            if str(row.get("op") or "upsert") == "delete":
                state.pop(key, None)
            else:
                state[key] = int(row.get("tf") or 1)

    by_shard: dict[int, list[dict[str, Any]]] = {}
    for (term, note_id, field), tf in state.items():
        shard = common.search_shard(term)
        by_shard.setdefault(shard, []).append({"term": term, "note_id": note_id, "field": field, "tf": tf})
    for shard, rows in by_shard.items():
        existing = common.read_parquet(base_key_fn(shard), missing_ok=True)
        merged = {(str(r.get("term") or ""), str(r.get("note_id") or ""), str(r.get("field") or "body")): int(r.get("tf") or 1) for r in existing}
        for row in rows:
            merged[(row["term"], row["note_id"], row["field"])] = row["tf"]
        common.write_parquet(
            base_key_fn(shard),
            [{"term": t, "note_id": n, "field": f, "tf": tf} for (t, n, f), tf in merged.items()],
        )
    previous, _etag = common.get_json(compaction_key, missing_ok=True)
    final_meta = {
        "schema_version": const.SCHEMA_VERSION,
        "generation": int((previous or {}).get("generation") or 0) + 1,
        "base_built_at": common.now_ms(),
        "segment_cutoff_ulid": segments[-1]["key"].rsplit("/", 1)[-1][:-8],
        "note_count": len({note_id for _t, note_id, _f in state}),
        "term_count": len({term for term, _n, _f in state}),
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


def _index_schema_diffs() -> list[str]:
    """抽样读取一个用户 search 与全局 public_index 的 base/段列名，报告 schema 差异。"""

    diffs: list[str] = []
    for prefix in common.list_common_prefixes(const.USERS):
        owner = prefix[len(const.USERS) :].rstrip("/")
        if not owner or owner.startswith("_"):
            continue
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
        if not base_keys and not segment_keys:
            continue
        label_owner = f"users/{owner[:8]}/search"
        try:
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
        except Exception as exc:  # noqa: BLE001
            diffs.append(f"{label_owner}/schema ({type(exc).__name__})")
        break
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
    return diffs


def _daily_index_check() -> dict[str, Any]:
    sampled = 0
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
    for prefix in common.list_common_prefixes(const.USERS):
        owner = prefix[len(const.USERS) :].rstrip("/")
        if not owner or owner.startswith("_"):
            continue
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
        expected_terms: dict[str, set[str]] = {}
        for note_id, row in list(rows.items())[:200]:
            if sampled >= 200:
                break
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
    schema_diffs = _index_schema_diffs()
    diffs.extend(schema_diffs)
    return {
        "sampled": sampled,
        "diffs": len(diffs),
        "samples": diffs[:20],
        "search_segments_compacted": compacted,
        "public_segments_compacted": public_compacted,
        "search_term_diffs": len(term_diffs),
        "refs_diffs": refs_diffs,
        "schema_diffs": len(schema_diffs),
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

    error_code = {
        "done": None,
        "partial": const.LOG_CODE_MAINTENANCE_DIFF,
        "failed": const.LOG_CODE_MAINTENANCE_FAILED,
    }[status]
    level = {"done": "INFO", "partial": "WARN", "failed": "ERROR"}[status]
    common.log_event(
        "EVENT maintenance",
        status=status,
        context=context,
        level=level,
        error_code=error_code,
        elapsed_ms=_elapsed_ms(started),
        extra={"task": task, "schedule": schedule, **summary},
    )
    return {"ok": status != "failed", "task": task, "status": status, "summary": summary}
