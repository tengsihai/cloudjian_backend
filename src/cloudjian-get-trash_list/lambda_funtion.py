"""GET /trash —— 回收站列表（cloudjian-trash-list-api）。"""

from __future__ import annotations

import math
from typing import Any, Mapping

from cloudjian_common import common, const


def _days_left(purge_after: int | None, now: int) -> int:
    if not purge_after:
        return 0
    days = math.ceil((int(purge_after) - now) / const.MS_PER_DAY)
    return max(0, min(const.RETENTION_DAYS, int(days)))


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
    for item in common.list_all(prefix):
        key = item["key"]
        if not key.endswith(".md"):
            continue
        obj = common.get_object(key, missing_ok=True)
        if obj is None:
            continue
        frontmatter, _body = common.document_from_bytes(obj["body"])
        category = frontmatter.get("original_category")
        slug = frontmatter.get("original_slug") or frontmatter.get("slug")
        if category is None or not slug:
            corrupt += 1
            continue
        note_total += 1
        full_path = f"{category}/{slug}" if category else str(slug)
        purge_after = frontmatter.get("purge_after")
        if purge_after is None and frontmatter.get("trashed_at"):
            purge_after = int(frontmatter["trashed_at"]) + const.RETENTION_MS
        entries.append(
            {
                "type": "note",
                "path": full_path,
                "name": str(slug),
                "note_id": frontmatter.get("note_id") or key.rsplit("/", 1)[-1][:-3],
                "deleted_at": int(frontmatter.get("trashed_at") or 0),
                "purge_after": int(purge_after or 0),
            }
        )

    dirs_doc, _ = common.get_json(common.trash_dirs_key(user_uuid), missing_ok=True)
    dirs = (dirs_doc or {}).get("dirs") if isinstance(dirs_doc, dict) else {}
    if isinstance(dirs, dict):
        for value in dirs.values():
            if not isinstance(value, dict) or not value.get("path"):
                continue
            dir_path = str(value["path"])
            entries.append(
                {
                    "type": "dir",
                    "path": dir_path,
                    "name": dir_path.rsplit("/", 1)[-1],
                    "note_id": None,
                    "deleted_at": int(value.get("deleted_at") or 0),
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
                    "purge_after": entry.get("purge_after") or 0,
                }
            )
    entries.extend(synthetic)

    if depth == 0:
        common.attach_log(event, depth=depth, path_depth=len(path.split("/")) if path else 0, items=0, total=note_total, corrupt=corrupt)
        return common.ok({"total": note_total})

    if path:
        exists = any(entry["path"] == path or str(entry["path"]).startswith(path + "/") for entry in entries)
        if not exists:
            raise common.ApiError(404, "TRASH_PATH_NOT_FOUND")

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
        has_children = any(
            str(other["path"]).startswith(entry_path + "/") and other is not entry
            for other in entries
        )
        selected.append(
            {
                "type": entry["type"],
                "path": entry_path,
                "name": entry["name"],
                "note_id": entry["note_id"],
                "deleted_at": entry["deleted_at"],
                "days_left": _days_left(entry.get("purge_after"), now),
                "has_children": bool(has_children),
            }
        )

    selected.sort(key=lambda row: (0 if row["type"] == "dir" else 1, str(row["name"]).casefold(), row["path"]))
    common.attach_log(event, depth=depth, path_depth=len(path.split("/")) if path else 0, items=len(selected), total=note_total, corrupt=corrupt)
    return common.ok({"items": selected, "total": note_total})


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("GET /trash", event, context, logic)
