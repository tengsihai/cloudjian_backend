"""定时维护（cloudjian-maintenance-api，无 HTTP 路由）。

EventBridge Scheduler 入参：{"source": "aws.scheduler", "task": "...", "schedule": "..."}
"""

from __future__ import annotations

import json
import os
import time
from typing import Any

from cloudjian_common import common, const

TASKS = ("daily_reconcile", "daily_index_check", "weekly_contract")

EXPECTED_ROUTES = [
    "GET /notes",
    "POST /notes",
    "GET /notes/{note_id}",
    "PUT /notes/{note_id}",
    "DELETE /notes/{note_id}",
    "GET /trash",
    "POST /trash/purge",
    "POST /notes/{note_id}/visibility",
    "GET /public/notes/{public_token}",
    "GET /notes/{note_id}/versions",
    "GET /notes/{note_id}/versions/{ts}",
    "POST /notes/{note_id}/versions/{ts}/restore",
    "DELETE /notes/{note_id}/versions/{ts}",
    "GET /search",
    "GET /dirs",
    "POST /dirs",
    "PATCH /dirs",
    "DELETE /dirs",
    "POST /dirs/move",
    "POST /dirs/restore",
    "GET /share-candidates",
    "GET /shares",
    "POST /shares",
    "DELETE /shares/{share_id}",
    "POST /assets/presign",
    "POST /assets/register",
    "GET /assets/{asset_id}/url",
    "POST /assets/urls",
    "GET /assets",
    "DELETE /assets/{asset_id}",
    "GET /admin/users",
    "POST /admin/users",
    "PATCH /admin/users/{sub}",
    "DELETE /admin/users/{sub}",
    "POST /admin/users/{sub}/reset",
    "POST /admin/index-rebuild",
    "GET /admin/team-config",
    "PUT /admin/team-config",
    "POST /exports",
    "GET /exports/{job_id}",
    "GET /jobs/{job_id}",
    "GET /profile",
    "PUT /profile",
    "POST /profile/password",
]

EXPECTED_FUNCTIONS = [
    "cloudjian-notes-list-api",
    "cloudjian-notes-create-api",
    "cloudjian-notes-get-api",
    "cloudjian-notes-save-api",
    "cloudjian-notes-delete-api",
    "cloudjian-trash-list-api",
    "cloudjian-trash-purge-api",
    "cloudjian-notes-visibility-api",
    "cloudjian-public-note-get-api",
    "cloudjian-versions-list-api",
    "cloudjian-versions-get-api",
    "cloudjian-versions-restore-api",
    "cloudjian-versions-delete-api",
    "cloudjian-search-query-api",
    "cloudjian-dirs-list-api",
    "cloudjian-dirs-create-api",
    "cloudjian-dirs-update-api",
    "cloudjian-dirs-delete-api",
    "cloudjian-dirs-move-api",
    "cloudjian-dirs-restore-api",
    "cloudjian-share-candidates-api",
    "cloudjian-shares-list-api",
    "cloudjian-shares-create-api",
    "cloudjian-shares-revoke-api",
    "cloudjian-assets-presign-api",
    "cloudjian-assets-register-api",
    "cloudjian-assets-url-api",
    "cloudjian-assets-batch-url-api",
    "cloudjian-assets-list-api",
    "cloudjian-assets-delete-api",
    "cloudjian-admin-users-list-api",
    "cloudjian-admin-users-create-api",
    "cloudjian-admin-users-update-api",
    "cloudjian-admin-users-delete-api",
    "cloudjian-admin-users-reset-api",
    "cloudjian-admin-index-rebuild-api",
    "cloudjian-admin-config-get-api",
    "cloudjian-admin-config-update-api",
    "cloudjian-exports-create-api",
    "cloudjian-exports-get-api",
    "cloudjian-jobs-get-api",
    "cloudjian-profile-get-api",
    "cloudjian-profile-update-api",
    "cloudjian-profile-password-api",
    "cloudjian-jobs-run-api",
    "cloudjian-maintenance-api",
]


def _daily_reconcile() -> dict[str, Any]:
    rows: list[dict[str, Any]] = []
    users = 0
    shares_indexed = 0
    revoked_skipped = 0
    for prefix in common.list_common_prefixes(const.USERS):
        owner = prefix[len(const.USERS) :].rstrip("/")
        if not owner or owner.startswith("_"):
            continue
        users += 1
        for item in common.list_all(common.shares_prefix(owner)):
            if not item["key"].endswith(".json"):
                continue
            record, _etag = common.get_json(item["key"], missing_ok=True)
            if not isinstance(record, dict):
                continue
            shares_indexed += 1
            if record.get("status") != const.TARGET_ACTIVE:
                revoked_skipped += 1
                continue
            rows.append(
                {
                    "share_id": record.get("share_id"),
                    "owner_uuid": record.get("owner_uuid"),
                    "owner_name": record.get("owner_name"),
                    "grantee_uuid": record.get("grantee_uuid"),
                    "grantee_name": record.get("grantee_name"),
                    "target_type": record.get("target_type"),
                    "target_note_id": record.get("target_note_id"),
                    "target_dir": record.get("target_dir"),
                    "level": record.get("level"),
                    "status": record.get("status"),
                    "created_at": record.get("created_at"),
                    "updated_at": record.get("updated_at"),
                    "revoked_at": record.get("revoked_at"),
                }
            )
    temp_key = const.SHARE_INBOX + ".tmp"
    common.write_parquet(temp_key, rows, schema=common._share_inbox_schema())
    common.copy_object(temp_key, const.SHARE_INBOX)
    common.delete(temp_key)
    return {
        "users": users,
        "shares_indexed": shares_indexed,
        "inbox_rows": len(rows),
        "revoked_skipped": revoked_skipped,
        "rebuilt": True,
    }


SEARCH_COMPACT_THRESHOLD = 50


def _compact_index(
    base_key_fn: Any,
    segments_prefix: str,
    compaction_key: str,
    label: str,
) -> int:
    """段数超阈值时把增量段回放进 base 分片并清段（幂等，可重试）。"""

    segments = common.list_all(segments_prefix)
    if len(segments) < SEARCH_COMPACT_THRESHOLD:
        return 0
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
    common.delete_many([item["key"] for item in segments])
    common.put_json(
        compaction_key,
        {
            "schema_version": const.SCHEMA_VERSION,
            "generation": int((common.get_json(compaction_key, missing_ok=True)[0] or {}).get("generation") or 0) + 1,
            "base_built_at": common.now_ms(),
            "segment_cutoff_ulid": segments[-1]["key"].rsplit("/", 1)[-1][:-8],
            "note_count": len({note_id for _t, note_id, _f in state}),
            "term_count": len({term for term, _n, _f in state}),
        },
    )
    return len(segments)


def _compact_search(owner: str) -> int:
    return _compact_index(
        lambda shard: common.search_base_key(owner, shard),
        common.search_segments_prefix(owner),
        common.search_compaction_key(owner),
        f"users/{owner[:8]}",
    )


def _compact_public_index() -> int:
    return _compact_index(
        common.public_index_base_key,
        common.public_index_segments_prefix(),
        common.public_index_compaction_key(),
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


def _search_term_diffs(owner: str, expected: dict[str, set[str]]) -> list[str]:
    return _term_diffs(
        expected,
        lambda shard: common.search_base_key(owner, shard),
        common.search_segments_prefix(owner),
        f"users/{owner[:8]}/search",
    )


def _daily_index_check() -> dict[str, Any]:
    sampled = 0
    diffs: list[str] = []
    term_diffs: list[str] = []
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
            compacted += _compact_search(owner)
        except Exception as exc:  # noqa: BLE001 - 合并失败下一轮重试
            diffs.append(f"users/{owner[:8]}/search ({type(exc).__name__})")
        try:
            rows = common.read_index_rows(owner, missing_ok=True)
        except Exception:  # noqa: BLE001
            diffs.append(f"users/{owner[:8]}/*")
            continue
        expected_terms: dict[str, set[str]] = {}
        for note_id, row in list(rows.items())[:200]:
            if sampled >= 200:
                break
            sampled += 1
            pointer = common.get_note_map(owner, note_id)
            if not pointer:
                diffs.append(f"users/{owner[:8]}/note_map")
                continue
            if row.get("state") == const.TARGET_ACTIVE:
                note = common.get_note(owner, note_id)
                if note is None:
                    diffs.append(f"users/{owner[:8]}/notes")
                    continue
                _p, frontmatter, body, _text, _etag = note
                if (
                    str(frontmatter.get("note_id")) != note_id
                    or int(frontmatter.get("version") or 0) != int(row.get("version") or 0)
                    or str(frontmatter.get("category") if frontmatter.get("category") is not None else "") != str(row.get("category_path") or "")
                ):
                    diffs.append(f"users/{owner[:8]}/notes/{note_id[-5:]}")
                tags = " ".join(str(tag) for tag in (frontmatter.get("tags") or []))
                title_text = str(frontmatter.get("title") or "")
                terms = set(common.tokenize(title_text + " " + tags + " " + body, unique=True))
                expected_terms[note_id] = terms
                if str(frontmatter.get("visibility") or "private") == "public":
                    public_expected[note_id] = terms
            elif row.get("state") == const.TARGET_TRASHED:
                if common.head(common.trash_key(owner, note_id)) is None:
                    diffs.append(f"users/{owner[:8]}/trash")
        try:
            term_diffs.extend(_search_term_diffs(owner, expected_terms))
        except Exception as exc:  # noqa: BLE001
            term_diffs.append(f"users/{owner[:8]}/search-terms ({type(exc).__name__})")
    try:
        public_diffs = _term_diffs(
            public_expected,
            common.public_index_base_key,
            common.public_index_segments_prefix(),
            "public_index",
        )
    except Exception as exc:  # noqa: BLE001
        public_diffs = [f"public_index/terms ({type(exc).__name__})"]
    term_diffs.extend(public_diffs)
    diffs.extend(term_diffs)
    return {
        "sampled": sampled,
        "diffs": len(diffs),
        "samples": diffs[:20],
        "search_segments_compacted": compacted,
        "public_segments_compacted": public_compacted,
        "search_term_diffs": len(term_diffs),
        "repaired": False,
    }


def _weekly_contract() -> dict[str, Any]:
    import boto3

    api_id = os.environ.get(const.ENV_API_ID, "")
    alias = common.lambda_alias()
    diff: list[str] = []
    routes_found = 0
    if api_id:
        apigw = boto3.client("apigatewayv2", region_name=common.region())
        try:
            page_result = apigw.get_routes(ApiId=api_id, MaxResults="500")
            found = {item.get("RouteKey") for item in page_result.get("Items") or []}
            routes_found = len(found)
            for route in EXPECTED_ROUTES:
                if route not in found:
                    diff.append(f"missing_route:{route}")
        except Exception as exc:  # noqa: BLE001
            diff.append(f"apigw_error:{type(exc).__name__}")
    else:
        diff.append("missing_env:API_ID")

    lambda_client = boto3.client("lambda", region_name=common.region())
    alias_mismatch = 0
    functions_checked = 0
    layer_versions: dict[str, str] = {}
    for name in EXPECTED_FUNCTIONS:
        try:
            alias_info = lambda_client.get_alias(FunctionName=name, Name=alias)
            functions_checked += 1
            if not alias_info.get("FunctionVersion"):
                alias_mismatch += 1
            if name == EXPECTED_FUNCTIONS[0]:
                config = lambda_client.get_function_configuration(FunctionName=name, Qualifier=alias)
                layer_versions = {
                    str(layer.get("Arn", "")).split(":layer:")[-1].split(":")[0]: str(layer.get("Arn", "")).rsplit(":", 1)[-1]
                    for layer in (config.get("Layers") or [])
                }
        except Exception:  # noqa: BLE001
            alias_mismatch += 1
    return {
        "routes_expected": len(EXPECTED_ROUTES),
        "routes_found": routes_found,
        "functions_expected": len(EXPECTED_FUNCTIONS),
        "functions_checked": functions_checked,
        "alias_mismatch": alias_mismatch,
        "diffs": len(diff),
        "samples": diff[:20],
        "layer_versions": layer_versions,
    }


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    started = time.perf_counter()
    source = str((event or {}).get("source") or "")
    task = str((event or {}).get("task") or "")
    schedule = str((event or {}).get("schedule") or "")
    if source not in ("aws.scheduler", "aws.events") or task not in TASKS:
        print(json.dumps({"level": "ERROR", "route_key": "EVENT maintenance", "status": "rejected", "reason": "bad_event"}, ensure_ascii=False))
        return {"ok": False}

    status = "done"
    summary: dict[str, Any] = {}
    try:
        if task == "daily_reconcile":
            summary = _daily_reconcile()
        elif task == "daily_index_check":
            summary = _daily_index_check()
        else:
            summary = _weekly_contract()
        if summary.get("diffs") or summary.get("alias_mismatch"):
            status = "partial"
    except Exception as exc:  # noqa: BLE001
        status = "failed"
        summary = {"error": type(exc).__name__}

    print(
        json.dumps(
            {
                "level": "INFO" if status == "done" else "WARN",
                "route_key": "EVENT maintenance",
                "task": task,
                "schedule": schedule,
                "status": status,
                "ms": int((time.perf_counter() - started) * 1000),
                **summary,
            },
            ensure_ascii=False,
        )
    )
    return {"ok": status != "failed", "task": task, "status": status, "summary": summary}
