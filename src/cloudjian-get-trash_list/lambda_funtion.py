"""GET /trash —— 回收站列表（cloudjian-trash-list-api）。"""

from __future__ import annotations

import math
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Mapping

from cloudjian_common import common, const, ddb_domains as ddbx

TRASH_READ_WORKERS = 8


def _days_left(purge_after: int | None, now: int) -> int:
    if not purge_after:
        return 0
    days = math.ceil((int(purge_after) - now) / const.MS_PER_DAY)
    return max(0, min(const.TRASH_RETENTION_DAYS, int(days)))


def _read_trash_note(key: str) -> tuple[str, dict[str, Any] | None]:
    """并发读取单个回收站副本的 Frontmatter；返回 (状态, 条目)。"""
    obj = common.get_object(key, missing_ok=True)
    if obj is None:
        return "missing", None
    try:
        frontmatter, _body = common.document_from_bytes(obj["body"])
    except common.ApiError:
        return "corrupt", None
    category = frontmatter.get("original_category")
    slug = frontmatter.get("original_slug") or frontmatter.get("slug")
    if category is None or not slug:
        return "corrupt", None
    full_path = f"{category}/{slug}" if category else str(slug)
    purge_after = frontmatter.get("purge_after")
    if purge_after is None and frontmatter.get("trashed_at"):
        purge_after = int(frontmatter["trashed_at"]) + const.TRASH_RETENTION_MS
    return "ok", {
        "type": "note",
        "path": full_path,
        "name": str(slug),
        "note_id": frontmatter.get("note_id") or key.rsplit("/", 1)[-1][:-3],
        "deleted_at": int(frontmatter.get("trashed_at") or 0),
        "deleted_by": str(frontmatter.get("deleted_by") or ""),
        "purge_after": int(purge_after or 0),
    }


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event)
    user_uuid = caller["user_uuid"]
    query = common.parse_query(event, code="TRASH_PARAM_INVALID")
    path = common.validate_category_path(query.get("path"), code="TRASH_PARAM_INVALID")
    depth_raw = query.get("depth")
    if depth_raw is None or depth_raw == "":
        depth = 1
    else:
        try:
            depth = int(depth_raw)
        except ValueError as exc:
            raise common.ApiError(400, "TRASH_PARAM_INVALID") from exc
        if depth not in (0, 1, 2, 3):
            raise common.ApiError(400, "TRASH_PARAM_INVALID")

    now = common.now_ms()
    entries: list[dict[str, Any]] = []
    corrupt = 0
    note_total = 0
    prefix = common.user_key(user_uuid, const.TRASH)
    md_keys = [str(item["key"]) for item in common.list_all(prefix) if str(item.get("key") or "").endswith(".md")]
    if md_keys:
        # 在主线程先初始化共享 S3 客户端，避免工作线程并发创建；同时让目录查询与笔记读取重叠。
        common.s3()
        workers = min(TRASH_READ_WORKERS, len(md_keys))
        with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="trash-list") as pool:
            futures = [pool.submit(_read_trash_note, key) for key in md_keys]
            dir_rows = ddbx.query_trashed_dirs(user_uuid)
            results = [future.result() for future in futures]
    else:
        dir_rows = ddbx.query_trashed_dirs(user_uuid)
        results = []
    for status, entry in results:
        if status == "corrupt":
            corrupt += 1
        elif status == "ok" and entry is not None:
            note_total += 1
            entries.append(entry)

    for value in dir_rows:
        dir_path = str(value.get("path") or "")
        if not dir_path:
            continue
        entries.append(
            {
                "type": "dir",
                "path": dir_path,
                "name": dir_path.rsplit("/", 1)[-1],
                "note_id": None,
                "deleted_at": int(value.get("trashed_at") or 0),
                "deleted_by": str(value.get("deleted_by") or ""),
                "purge_after": int(value.get("purge_after") or 0),
            }
        )

    # 为被单独删除的笔记补出父笔记本节点，保证回收站树可导航
    known_paths = {str(entry["path"]) for entry in entries}
    synthetic: list[dict[str, Any]] = []
    for entry in list(entries):
        parts = str(entry["path"]).split("/")[:-1]
        for index in range(1, len(parts) + 1):
            ancestor = "/".join(parts[:index])
            if ancestor in known_paths:
                continue
            known_paths.add(ancestor)
            synthetic.append(
                {
                    "type": "dir",
                    "path": ancestor,
                    "name": parts[index - 1],
                    "note_id": None,
                    "deleted_at": entry.get("deleted_at") or 0,
                    "deleted_by": entry.get("deleted_by") or "",
                    "purge_after": entry.get("purge_after") or 0,
                }
            )
    entries.extend(synthetic)

    operator_names: dict[str, str] = {}
    caller_name = str(caller.get("username") or "")
    for value in {str(entry.get("deleted_by") or "") for entry in entries}:
        if not value:
            continue
        if value == user_uuid and caller_name:
            operator_names[value] = caller_name
            continue
        row = common.registry_row(value) or {}
        operator_names[value] = str(row.get("username") or "")

    if depth == 0:
        common.attach_log(event, depth=depth, path_depth=len(path.split("/")) if path else 0, items=0, total=note_total, corrupt=corrupt)
        return common.ok({"total": note_total})

    if path:
        exists = any(entry["path"] == path or str(entry["path"]).startswith(path + "/") for entry in entries)
        if not exists:
            raise common.ApiError(404, "TRASH_PATH_NOT_FOUND")

    parent_paths: set[str] = set()
    for entry in entries:
        entry_path = str(entry["path"])
        index = entry_path.rfind("/")
        while index > 0:
            parent_paths.add(entry_path[:index])
            index = entry_path.rfind("/", 0, index)

    selected: list[dict[str, Any]] = []
    for entry in entries:
        entry_path = str(entry["path"])
        if path:
            if not entry_path.startswith(path + "/"):
                continue
            relative = entry_path[len(path) + 1 :]
        else:
            relative = entry_path
        if not relative:
            continue
        relative_depth = relative.count("/") + 1
        if relative_depth > depth:
            continue
        has_children = entry_path in parent_paths
        selected.append(
            {
                "type": entry["type"],
                "path": entry_path,
                "name": entry["name"],
                "note_id": entry["note_id"],
                "deleted_at": entry["deleted_at"],
                "operator_name": operator_names.get(str(entry.get("deleted_by") or ""), ""),
                "days_left": _days_left(entry.get("purge_after"), now),
                "has_children": bool(has_children),
            }
        )

    selected.sort(key=lambda row: (0 if row["type"] == "dir" else 1, str(row["name"]).casefold(), row["path"]))
    common.attach_log(event, depth=depth, path_depth=len(path.split("/")) if path else 0, items=len(selected), total=note_total, corrupt=corrupt)
    return common.ok({"items": selected, "total": note_total})


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("GET /trash", event, context, logic)
