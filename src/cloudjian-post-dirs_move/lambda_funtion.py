"""POST /dirs/move —— 移动或重命名目录（cloudjian-dirs-move-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, const


def _under(path: str, root: str) -> bool:
    return path == root or path.startswith(root + "/")


def _notes_under(user_uuid: str, path: str) -> list[dict[str, Any]]:
    rows = common.read_index_rows(user_uuid, missing_ok=True)
    return [
        row
        for row in rows.values()
        if row.get("state") == const.TARGET_ACTIVE and _under(str(row.get("category_path") or ""), path)
    ]


def _has_external_share(user_uuid: str, path: str, notes: list[dict[str, Any]]) -> bool:
    note_categories = {str(row.get("note_id")): str(row.get("category_path") or "") for row in notes}
    index, _ = common.get_json(common.shares_index_key(user_uuid), missing_ok=True)
    items = index.get("items") if isinstance(index, dict) else []
    for item in items or []:
        if not isinstance(item, dict):
            continue
        if item.get("target_type") == "dir" and item.get("target_dir"):
            target_dir = str(item["target_dir"])
            if _under(path, target_dir) or _under(target_dir, path):
                return True
        elif item.get("target_type") == "note" and item.get("target_note_id"):
            category = note_categories.get(str(item["target_note_id"]))
            if category is not None and _under(category, path):
                return True
    return False


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event)
    user_uuid = caller["user_uuid"]
    body = common.parse_json_body(event)
    if "source_path" not in body or "target_path" not in body:
        raise common.ApiError(400, "DIR_PATH_INVALID")
    source_path = common.validate_category_path(body.get("source_path"), code="DIR_PATH_INVALID")
    target_path = common.validate_category_path(body.get("target_path"), code="DIR_PATH_INVALID")
    mode = body.get("mode") or "move"
    if mode not in ("move", "rename"):
        raise common.ApiError(400, "DIR_PATH_INVALID")
    if not source_path:
        raise common.ApiError(400, "DIR_PATH_INVALID")

    if not common.dir_exists(user_uuid, source_path):
        owner, _share = common.find_dir_share_owner(user_uuid, source_path, need_edit=True)
        if owner:
            raise common.ApiError(403, "DIR_FORBIDDEN")
        raise common.ApiError(404, "DIR_NOT_FOUND")

    source_name = source_path.rsplit("/", 1)[-1]
    if mode == "move":
        target_parent = target_path
        if not common.dir_exists(user_uuid, target_parent):
            raise common.ApiError(404, "DIR_NOT_FOUND")
        new_path = f"{target_parent}/{source_name}" if target_parent else source_name
    else:
        new_path = target_path
        if not new_path:
            raise common.ApiError(400, "DIR_PATH_INVALID")
        target_parent = new_path.rsplit("/", 1)[0] if "/" in new_path else ""
        common.validate_dir_name(new_path.rsplit("/", 1)[-1])
        if not common.dir_exists(user_uuid, target_parent):
            raise common.ApiError(404, "DIR_NOT_FOUND")

    if new_path == source_path:
        raise common.ApiError(400, "DIR_PATH_INVALID")
    if new_path.startswith(source_path + "/"):
        raise common.ApiError(400, "DIR_MOVE_INTO_SELF")
    if common.dir_exists(user_uuid, new_path):
        raise common.ApiError(409, "DIR_EXISTS")

    notes = _notes_under(user_uuid, source_path)
    if _has_external_share(user_uuid, source_path, notes):
        raise common.ApiError(403, "DIR_FORBIDDEN")
    conflict = common.dir_job_conflict(user_uuid, source_path)
    if conflict:
        raise common.job_running_error(conflict)

    total = len(notes)
    job = common.create_job(
        user_uuid,
        "move_dir",
        {"kind": "dir", "source_path": source_path, "target_path": new_path, "mode": mode},
        total,
        result={"moved": 0, "failed": 0},
    )
    job_id = str(job["job_id"])
    lock_value = common.lock_key("move_dir", source_path)
    busy = common.acquire_lock(user_uuid, lock_value, job_id)
    if busy:
        common.delete_job(user_uuid, job_id)
        raise common.ApiError(409, "JOB_RUNNING")
    try:
        common.invoke_job_worker(job_id, "start", user_uuid)
    except Exception as exc:  # noqa: BLE001
        common.delete_job(user_uuid, job_id)
        common.release_lock(user_uuid, lock_value, job_id)
        raise common.ApiError(500, "INTERNAL_ERROR") from exc

    common.attach_log(
        event,
        mode=mode,
        source_depth=len(source_path.split("/")),
        target_depth=len(new_path.split("/")),
        total=total,
        job_id=job_id,
    )
    return common.ok({"job_id": job_id}, status=202)


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("POST /dirs/move", event, context, logic)
