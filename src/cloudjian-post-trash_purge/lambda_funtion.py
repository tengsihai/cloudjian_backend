"""POST /trash/purge —— 彻底删除（cloudjian-trash-purge-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, const


def _trash_notes(user_uuid: str) -> list[dict[str, Any]]:
    result: list[dict[str, Any]] = []
    for item in common.list_all(common.user_key(user_uuid, const.TRASH)):
        key = item["key"]
        if not key.endswith(".md"):
            continue
        obj = common.get_object(key, missing_ok=True)
        if obj is None:
            continue
        frontmatter, _body = common.document_from_bytes(obj["body"])
        category = frontmatter.get("original_category")
        if category is None:
            continue
        result.append(
            {
                "note_id": str(frontmatter.get("note_id") or key.rsplit("/", 1)[-1][:-3]),
                "category": str(category),
                "size": item["size"],
            }
        )
    return result


def _trash_dirs(user_uuid: str) -> dict[str, Any]:
    doc, _ = common.get_json(common.trash_dirs_key(user_uuid), missing_ok=True)
    value = (doc or {}).get("dirs") if isinstance(doc, dict) else None
    return value if isinstance(value, dict) else {}


def _under(category: str, root: str) -> bool:
    return category == root or category.startswith(root + "/")


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event)
    user_uuid = caller["user_uuid"]
    body = common.parse_json_body(event, required=True, code="TRASH_PURGE_SCOPE_INVALID")
    scope = body.get("scope")
    if scope not in ("note", "notes", "dir", "all"):
        raise common.ApiError(400, "TRASH_PURGE_SCOPE_INVALID")

    note_ids_raw = body.get("note_ids")
    category_path = ""
    rejected: list[dict[str, str]] = []
    accepted_notes = 0
    accepted_dirs = 0
    target_note_ids: list[str] = []
    target_paths: list[str] = []

    trash_notes = _trash_notes(user_uuid)
    trash_by_id = {row["note_id"]: row for row in trash_notes}
    dirs_map = _trash_dirs(user_uuid)

    if scope in ("note", "notes"):
        if not isinstance(note_ids_raw, list):
            raise common.ApiError(400, "TRASH_PURGE_SCOPE_INVALID")
        if scope == "note" and len(note_ids_raw) != 1:
            raise common.ApiError(400, "TRASH_PURGE_SCOPE_INVALID")
        if scope == "notes":
            if body.get("ack") is not True:
                raise common.ApiError(400, "TRASH_PURGE_SCOPE_INVALID")
            if not note_ids_raw:
                raise common.ApiError(400, "TRASH_BATCH_EMPTY")
            if len(note_ids_raw) > const.MAX_PURGE_BATCH:
                raise common.ApiError(400, "TRASH_BATCH_TOO_LARGE")
        deduped: list[str] = []
        for value in note_ids_raw:
            if not common.is_ulid(value):
                rejected.append({"note_id": str(value), "code": "TRASH_ITEM_NOT_FOUND"})
                continue
            note_id = str(value).upper()
            if note_id in deduped:
                continue
            deduped.append(note_id)
            if note_id not in trash_by_id:
                rejected.append({"note_id": note_id, "code": "TRASH_ITEM_NOT_FOUND"})
                continue
            target_note_ids.append(note_id)
            accepted_notes += 1
        if not target_note_ids:
            raise common.ApiError(404, "TRASH_ITEM_NOT_FOUND")
    elif scope == "dir":
        category_path = common.validate_category_path(body.get("category_path"), code="DIR_PATH_INVALID")
        if not category_path:
            raise common.ApiError(400, "TRASH_PURGE_SCOPE_INVALID")
        if category_path not in dirs_map:
            raise common.ApiError(404, "TRASH_ITEM_NOT_FOUND")
        target_paths = [category_path]
        accepted_dirs = 1
        accepted_notes = sum(1 for row in trash_notes if _under(row["category"], category_path))
    else:  # all
        if body.get("confirm") != "EMPTY_ALL":
            raise common.ApiError(400, "TRASH_PURGE_SCOPE_INVALID")
        target_note_ids = [row["note_id"] for row in trash_notes]
        target_paths = [str(value.get("path")) for value in dirs_map.values() if isinstance(value, dict) and value.get("path")]
        accepted_notes = len(target_note_ids)
        accepted_dirs = len(target_paths)
        if accepted_notes == 0 and accepted_dirs == 0:
            raise common.ApiError(404, "TRASH_ITEM_NOT_FOUND")

    job_type = {"note": "purge_note", "notes": "purge_notes", "dir": "purge_dir", "all": "purge_all"}[scope]
    total = accepted_notes + accepted_dirs
    job = common.create_job(
        user_uuid,
        job_type,
        {"kind": "notes" if scope in ("note", "notes") else ("dir" if scope == "dir" else "all"), "note_ids": target_note_ids, "paths": target_paths},
        total,
        result={"purged": 0, "freed_bytes": 0},
    )
    job_id = str(job["job_id"])
    busy_job = common.acquire_lock(user_uuid, common.lock_key(job_type), job_id)
    if busy_job:
        common.delete_job(user_uuid, job_id)
        raise common.ApiError(409, "JOB_RUNNING")

    try:
        common.invoke_job_worker(job_id, "start", user_uuid)
    except Exception as exc:  # noqa: BLE001
        common.delete_job(user_uuid, job_id)
        common.release_lock(user_uuid, common.lock_key(job_type), job_id)
        raise common.ApiError(500, "TRASH_PURGE_FAILED") from exc

    common.attach_log(
        event,
        scope=scope,
        accepted=accepted_notes,
        rejected=len(rejected),
        job_id=job_id,
    )
    return common.ok(
        {
            "job_id": job_id,
            "accepted": {"notes": accepted_notes, "dirs": accepted_dirs},
            "rejected": rejected,
        },
        status=202,
    )


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("POST /trash/purge", event, context, logic)
