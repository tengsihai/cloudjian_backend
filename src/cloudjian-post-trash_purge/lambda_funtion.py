"""POST /trash/purge —— 彻底删除（cloudjian-trash-purge-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, const, ddb_domains as ddbx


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


def _trash_dirs(user_uuid: str, generation: str | None = None) -> dict[str, Any]:
    return {
        str(meta.get("path") or ""): meta
        for meta in ddbx.query_trashed_dirs(user_uuid, generation=generation)
        if meta.get("path")
    }


def _under(category: str, root: str) -> bool:
    return category == root or category.startswith(root + "/")


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event)
    user_uuid = caller["user_uuid"]
    body = common.parse_json_body(event, required=True, code="TRASH_PURGE_SCOPE_INVALID")
    scope = body.get("scope")
    if scope not in ("note", "dir"):
        raise common.ApiError(400, "TRASH_PURGE_SCOPE_INVALID")

    conflict = common.rebuild_conflict(user_uuid)
    if conflict:
        raise common.job_running_error(conflict)
    with common.rebuild_write_guard(user_uuid):
        generation = common.active_index_generation(user_uuid)

        accepted_notes = 0
        accepted_dirs = 0
        target_note_ids: list[str] = []
        target_paths: list[str] = []

        if scope == "note":
            note_ids_raw = body.get("note_ids")
            if not isinstance(note_ids_raw, list) or len(note_ids_raw) != 1:
                raise common.ApiError(400, "TRASH_PURGE_SCOPE_INVALID")
            value = note_ids_raw[0]
            if not common.is_ulid(value):
                raise common.ApiError(404, "TRASH_ITEM_NOT_FOUND")
            note_id = str(value).upper()
            trash_ids = {row["note_id"] for row in _trash_notes(user_uuid)}
            if note_id not in trash_ids:
                raise common.ApiError(404, "TRASH_ITEM_NOT_FOUND")
            target_note_ids = [note_id]
            accepted_notes = 1
        else:  # dir
            category_path = common.validate_category_path(body.get("category_path"), code="DIR_PATH_INVALID")
            if not category_path:
                raise common.ApiError(400, "TRASH_PURGE_SCOPE_INVALID")
            if category_path not in _trash_dirs(user_uuid, generation):
                raise common.ApiError(404, "TRASH_ITEM_NOT_FOUND")
            target_paths = [category_path]
            accepted_dirs = 1
            accepted_notes = sum(1 for row in _trash_notes(user_uuid) if _under(row["category"], category_path))

        job_type = {"note": "purge_note", "dir": "purge_dir"}[scope]
        total = accepted_notes + accepted_dirs
        job = common.create_job(
            user_uuid,
            job_type,
            {"kind": "notes" if scope == "note" else "dir", "note_ids": target_note_ids, "paths": target_paths},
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
            job_id=job_id,
        )
        return common.ok(
            {
                "job_id": job_id,
                "accepted": {"notes": accepted_notes, "dirs": accepted_dirs},
            },
            status=202,
        )


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("POST /trash/purge", event, context, logic)
