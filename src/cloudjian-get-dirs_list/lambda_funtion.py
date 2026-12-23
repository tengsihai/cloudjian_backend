"""GET /dirs —— 笔记本列表（cloudjian-dirs-list-api）。

scope=mine：当前用户的笔记索引推导的树。
scope=shared：不传 path 回共享根与 note 级共享条目；传 path + share_id 展开 owner 的真实子树。
所有条目统一带 relative_path / share_root_name / share_id / owner_name / level。
"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, const


def _basename(path: str) -> str:
    return path.rsplit("/", 1)[-1]


def _all_dir_paths(owner_uuid: str) -> list[str]:
    """一次查询取 owner 全部目录路径；旧 Layer 回退为逐层 ByParent 遍历。"""

    loader = getattr(common, "list_all_dir_paths", None)
    if callable(loader):
        return [str(path) for path in loader(owner_uuid) if path]
    paths: set[str] = set()
    queue = [""]
    scanned: set[str] = set()
    while queue:
        parent = queue.pop()
        if parent in scanned:
            continue
        scanned.add(parent)
        for meta in common.list_dir_metas(owner_uuid, parent):
            path = str(meta.get("path") or "")
            if path and path not in paths:
                paths.add(path)
                queue.append(path)
    return sorted(paths)


def _raw_tree_items(user_uuid: str, path: str, depth: int) -> list[dict[str, Any]]:
    """按 owner 数据推导树（与 mine 同一套逻辑，可作用于任意 owner）。"""

    dir_metas = common.list_dir_metas(user_uuid, path)
    rows = common.read_index_rows(user_uuid, missing_ok=True)
    note_rows = [row for row in rows.values() if row.get("state") == const.TARGET_ACTIVE]
    # 有更深层 category 的目录（例如存在 A/B 笔记则 A 有子项），预先一次算好避免逐目录扫描。
    note_child_prefixes: set[str] = set()
    for row in note_rows:
        category = str(row.get("category_path") or "")
        while "/" in category:
            category = category.rsplit("/", 1)[0]
            note_child_prefixes.add(category)
    dir_paths_cache: list[str] | None = None

    def _has_children(target: str) -> bool:
        if target in note_child_prefixes:
            return True
        nonlocal dir_paths_cache
        if dir_paths_cache is None:
            dir_paths_cache = _all_dir_paths(user_uuid)
        return any(dir_path.startswith(target + "/") for dir_path in dir_paths_cache)

    if path:
        exists = bool(dir_metas) or common.dir_exists(user_uuid, path) or any(
            str(row.get("category_path") or "") == path for row in note_rows
        )
        if not exists:
            raise common.ApiError(404, "DIR_NOT_FOUND")

    items: list[dict[str, Any]] = []
    for meta in sorted(dir_metas, key=lambda item: str(item.get("path") or "")):
        dir_path = str(meta.get("path") or "")
        if not dir_path:
            continue
        relative = _relative(dir_path, path)
        if relative is None or relative == "":
            continue
        if relative.count("/") + 1 > depth:
            continue
        updated_at = int(meta.get("updated_at") or 0)
        items.append(
            {
                "path": dir_path,
                "name": _basename(dir_path),
                "icon": meta.get("icon"),
                "title": None,
                "type": "dir",
                "note_id": None,
                "created_at": int(meta.get("created_at") or updated_at),
                "updated_at": updated_at,
                "has_children": _has_children(dir_path),
            }
        )

    for row in note_rows:
        category = str(row.get("category_path") or "")
        relative = _relative(category, path)
        if relative is None:
            continue
        note_depth = (relative.count("/") + 1 if relative else 0) + 1
        if note_depth > depth:
            continue
        slug = str(row.get("slug") or "")
        if not slug:
            continue
        note_path = f"{category}/{slug}.md" if category else f"{slug}.md"
        items.append(
            {
                "path": note_path,
                "name": f"{slug}.md",
                "icon": None,
                # 树节点显示标题；path / name 仍是文件名，标题改名不改变路径
                "title": str(row.get("title") or ""),
                "type": "note",
                "note_id": row.get("note_id"),
                "created_at": row.get("created_at"),
                "updated_at": row.get("updated_at"),
                "has_children": False,
            }
        )

    # 按显示名排序：笔记用 title，笔记本用 name（title 为 null）
    items.sort(key=lambda item: (str(item.get("title") or item["name"]).casefold(), item["type"], item["path"]))
    return items


def _relative(path: str, root: str) -> str | None:
    if not root:
        return path
    if path == root:
        return ""
    if path.startswith(root + "/"):
        return path[len(root) + 1 :]
    return None


def _mine_items(user_uuid: str, path: str, depth: int) -> list[dict[str, Any]]:
    items = _raw_tree_items(user_uuid, path, depth)
    for item in items:
        # mine：树节点自身路径（note 项含 .md），与共享树同粒度
        item.update(
            {
                "relative_path": item["path"],
                "share_root_name": None,
                "share_id": None,
                "owner_name": None,
                "level": "owner",
            }
        )
    return items


def _shared_roots(user_uuid: str) -> list[dict[str, Any]]:
    """不传 path：各笔记本共享根 + note 级共享条目。"""

    items: list[dict[str, Any]] = []
    rows_cache: dict[str, list[dict[str, Any]]] = {}
    dir_paths_cache: dict[str, list[str]] = {}

    def _active_rows(owner: str) -> list[dict[str, Any]]:
        if owner not in rows_cache:
            rows = common.read_index_rows(owner, missing_ok=True)
            rows_cache[owner] = [
                row for row in rows.values() if row.get("state") == const.TARGET_ACTIVE
            ]
        return rows_cache[owner]

    def _dir_paths(owner: str) -> list[str]:
        if owner not in dir_paths_cache:
            dir_paths_cache[owner] = _all_dir_paths(owner)
        return dir_paths_cache[owner]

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
        owner_name = str(record.get("owner_name") or "") or None
        if not owner_name:
            owner_row = common.registry_row(owner_uuid)
            owner_name = str(owner_row.get("username")) if owner_row else None
        level = str(record.get("level") or "read")
        target_dir = str(record.get("target_dir") or "")

        if record.get("target_type") == "dir" and target_dir:
            root_name = target_dir.rsplit("/", 1)[-1]
            root_meta, _ = common.dir_meta(owner_uuid, target_dir)
            root_icon = root_meta.get("icon") if root_meta else None
            # 根节点的 has_children：owner 树里是否存在更深条目（同 owner 多次共享复用聚合结果）。
            deeper = any(
                str(row.get("category_path") or "").startswith(target_dir + "/")
                for row in _active_rows(owner_uuid)
            )
            if not deeper:
                deeper = any(
                    dir_path.startswith(target_dir + "/") for dir_path in _dir_paths(owner_uuid)
                )
            items.append(
                {
                    "path": target_dir,
                    "relative_path": "",
                    "share_root_name": root_name,
                    "share_id": share_id,
                    "owner_name": owner_name,
                    "level": level,
                    "name": root_name,
                    "icon": root_icon,
                    "title": None,
                    "type": "dir",
                    "note_id": None,
                    "created_at": record.get("created_at") or record.get("updated_at"),
                    "updated_at": record.get("updated_at"),
                    "has_children": deeper,
                }
            )
        elif record.get("target_type") == "note" and record.get("target_note_id"):
            note_id = str(record["target_note_id"])
            row = common.get_note_row(owner_uuid, note_id)
            if not row or row.get("state") != const.TARGET_ACTIVE:
                continue
            slug = str(row.get("slug") or note_id)
            category = str(row.get("category_path") or "")
            note_path = f"{category}/{slug}.md" if category else f"{slug}.md"
            items.append(
                {
                    "path": note_path,
                    # note 级共享没有笔记本上下文：relative_path 为 null（与笔记本共享根的 "" 区分）
                    "relative_path": None,
                    "share_root_name": None,
                    "share_id": share_id,
                    "owner_name": owner_name,
                    "level": level,
                    "name": f"{slug}.md",
                    "icon": None,
                    "title": str(row.get("title") or ""),
                    "type": "note",
                    "note_id": note_id,
                    "created_at": row.get("created_at"),
                    "updated_at": row.get("updated_at"),
                    "has_children": False,
                }
            )
    items.sort(key=lambda item: (str(item.get("title") or item["name"]).casefold(), item["type"], item["path"]))
    return items


def _shared_subtree(user_uuid: str, path: str, depth: int, share_id: str) -> list[dict[str, Any]]:
    """按 share_id 展开 owner 的真实子树。"""

    owner_uuid = ""
    record: dict[str, Any] | None = None
    for share in common.find_incoming_shares(user_uuid):
        if str(share.get("share_id") or "") == share_id:
            owner_uuid = str(share.get("owner_uuid") or "")
            break
    if owner_uuid:
        candidate = common.get_share_record(owner_uuid, share_id)
        if isinstance(candidate, dict) and candidate.get("status") == const.TARGET_ACTIVE:
            record = candidate
    if (
        not isinstance(record, dict)
        or record.get("target_type") != "dir"
        or not record.get("target_dir")
    ):
        raise common.ApiError(400, "DIR_PARAM_INVALID")

    root = str(record["target_dir"])
    if not (path == root or path.startswith(root + "/")):
        raise common.ApiError(404, "DIR_NOT_FOUND")

    owner_name = str(record.get("owner_name") or "") or None
    if not owner_name:
        owner_row = common.registry_row(owner_uuid)
        owner_name = str(owner_row.get("username")) if owner_row else None
    level = str(record.get("level") or "read")
    root_name = root.rsplit("/", 1)[-1]

    items = _raw_tree_items(owner_uuid, path, depth)
    for item in items:
        node = str(item["path"])
        if node == root:
            relative: str | None = ""
        elif node.startswith(root + "/"):
            # note 项含自身文件名（如 协作/协作笔记.md → 协作笔记.md）
            relative = node[len(root) + 1 :]
        else:
            relative = None
        item.update(
            {
                "relative_path": relative,
                "share_root_name": root_name,
                "share_id": share_id,
                "owner_name": owner_name,
                "level": level,
            }
        )
    return items


def _sort_items(items: list[dict[str, Any]], sort: str, direction: str) -> None:
    reverse = direction == "desc"
    if sort == "name":
        items.sort(
            key=lambda item: (
                not str(item.get("title") or item.get("name") or ""),
                str(item.get("title") or item.get("name") or "").casefold(),
                str(item.get("type") or ""),
                str(item.get("path") or ""),
            ),
            reverse=reverse,
        )
        return
    field = "created_at" if sort == "created" else "updated_at"
    items.sort(
        key=lambda item: (
            int(item.get(field) or item.get("updated_at") or 0),
            str(item.get("path") or ""),
        ),
        reverse=reverse,
    )


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event)
    user_uuid = caller["user_uuid"]
    query = common.parse_query(event, code="DIR_PARAM_INVALID")
    path = common.validate_category_path(query.get("path"), code="DIR_PATH_INVALID")
    depth_raw = query.get("depth")
    if depth_raw is None or depth_raw == "":
        depth = 1
    else:
        try:
            depth = int(depth_raw)
        except ValueError as exc:
            raise common.ApiError(400, "DIR_PARAM_INVALID") from exc
        if depth not in (1, 2, 3):
            raise common.ApiError(400, "DIR_PARAM_INVALID")
    scope = query.get("scope") or "mine"
    if scope not in ("mine", "shared"):
        raise common.ApiError(400, "DIR_PARAM_INVALID")
    sort = query.get("sort") or "name"
    if sort not in ("name", "created", "updated"):
        raise common.ApiError(400, "DIR_PARAM_INVALID")
    sort_dir = query.get("sort_dir")
    if sort_dir in (None, ""):
        direction = "asc" if sort == "name" else "desc"
    elif sort_dir in ("asc", "desc"):
        direction = sort_dir
    else:
        raise common.ApiError(400, "DIR_PARAM_INVALID")

    if scope == "mine":
        conflict = common.dir_job_conflict(user_uuid, path)
        if conflict:
            raise common.job_running_error(conflict)
        items = _mine_items(user_uuid, path, depth)
    elif path:
        share_id = query.get("share_id")
        if not share_id:
            raise common.ApiError(400, "DIR_PARAM_INVALID")
        items = _shared_subtree(user_uuid, path, depth, share_id)
    else:
        items = _shared_roots(user_uuid)

    _sort_items(items, sort, direction)

    common.attach_log(
        event,
        scope=scope,
        depth=depth,
        path_depth=len(path.split("/")) if path else 0,
        sort=sort,
        sort_dir=direction,
        items=len(items),
        dirs=sum(1 for item in items if item["type"] == "dir"),
        notes=sum(1 for item in items if item["type"] == "note"),
    )
    return common.ok({"items": items})


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("GET /dirs", event, context, logic)
