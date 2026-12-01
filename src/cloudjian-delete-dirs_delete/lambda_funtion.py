"""DELETE /dirs —— 笔记本整棵进回收站（cloudjian-dirs-delete-api）。"""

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
    index, _ = common.get_doc(common.shares_index_key(user_uuid), missing_ok=True)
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
    if "path" not in body:
        raise common.ApiError(400, "DIR_PATH_INVALID")
    path = common.validate_category_path(body.get("path"), code="DIR_PATH_INVALID")
    if not path:
        raise common.ApiError(400, "DIR_PATH_INVALID")

    if not common.dir_exists(user_uuid, path):
        owner, _share = common.find_dir_share_owner(user_uuid, path, need_edit=True)
        if owner:
            raise common.ApiError(403, "DIR_FORBIDDEN")
        raise common.ApiError(404, "DIR_NOT_FOUND")

    notes = _notes_under(user_uuid, path)
    if _has_external_share(user_uuid, path, notes):
        raise common.ApiError(403, "DIR_FORBIDDEN")
    conflict = common.dir_job_conflict(user_uuid, path)
    if conflict:
        raise common.job_running_error(conflict)

    total = len(notes)
    job = common.create_job(user_uuid, "trash_dir", {"kind": "dir", "paths": [path]}, total, result={"trashed": 0})
    job_id = str(job["job_id"])
    lock_value = common.lock_key("trash_dir", path)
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

    common.attach_log(event, path_depth=len(path.split("/")), total=total, job_id=job_id)
    return common.ok({"job_id": job_id}, status=202)


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("DELETE /dirs", event, context, logic)
