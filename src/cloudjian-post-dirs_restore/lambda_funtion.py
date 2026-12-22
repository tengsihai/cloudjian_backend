"""POST /dirs/restore —— 从回收站恢复笔记或笔记本（cloudjian-dirs-restore-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, const, ddb_domains as ddbx


def _under(path: str, root: str) -> bool:
    return path == root or path.startswith(root + "/")


def _trash_notes(user_uuid: str) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for item in common.list_all(common.user_key(user_uuid, const.TRASH)):
        if not item["key"].endswith(".md"):
            continue
        obj = common.get_object(item["key"], missing_ok=True)
        if obj is None:
            continue
        frontmatter, _body = common.document_from_bytes(obj["body"])
        if frontmatter.get("original_category") is None:
            continue
        rows.append(
            {
                "note_id": str(frontmatter.get("note_id") or item["key"].rsplit("/", 1)[-1][:-3]),
                "category": str(frontmatter.get("original_category") or ""),
            }
        )
    return rows


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event)
    user_uuid = caller["user_uuid"]
    body = common.parse_json_body(event)
    scope = body.get("scope")
    if scope not in ("note", "dir"):
        raise common.ApiError(400, "TRASH_RESTORE_SCOPE_INVALID")

    target_path: str | None = None
    if "target_path" in body and body.get("target_path") is not None:
        target_path = common.validate_category_path(body.get("target_path"), code="DIR_PATH_INVALID") or None

    conflict = common.rebuild_conflict(user_uuid)
    if conflict:
        raise common.job_running_error(conflict)
    with common.rebuild_write_guard(user_uuid):
        generation = common.active_index_generation(user_uuid)

        total = 0
        scope_payload: dict[str, Any] = {"kind": scope}
        if scope == "note":
            raw_note_id = body.get("note_id")
            if not common.is_ulid(raw_note_id):
                raise common.ApiError(400, "TRASH_RESTORE_SCOPE_INVALID")
            note_id = str(raw_note_id).upper()
            if common.head(common.trash_key(user_uuid, note_id)) is None:
                raise common.ApiError(404, "DIR_NOT_FOUND")
            scope_payload["note_ids"] = [note_id]
            total = 1
        else:
            category_path = common.validate_category_path(body.get("category_path"), code="DIR_PATH_INVALID")
            if not category_path:
                raise common.ApiError(400, "TRASH_RESTORE_SCOPE_INVALID")
            notes = _trash_notes(user_uuid)
            notes_under = [row for row in notes if _under(row["category"], category_path)]
            known_dir = any(
                str(value.get("path") or "") == category_path
                for value in ddbx.query_trashed_dirs(user_uuid, generation=generation)
            )
            if not known_dir and not notes_under:
                raise common.ApiError(404, "DIR_NOT_FOUND")
            scope_payload["paths"] = [category_path]
            total = max(len(notes_under), 1)

        trash_lock = common.lock_key("restore_dir")  # 与 purge_* 共用 trash_ops
        if common.find_lock(user_uuid, trash_lock):
            raise common.ApiError(409, "JOB_RUNNING")

        scope_payload["target_path"] = target_path
        job = common.create_job(user_uuid, "restore_dir", scope_payload, total, result={"restored": 0, "failed": 0})
        job_id = str(job["job_id"])
        busy = common.acquire_lock(user_uuid, trash_lock, job_id)
        if busy:
            common.delete_job(user_uuid, job_id)
            raise common.ApiError(409, "JOB_RUNNING")
        try:
            common.invoke_job_worker(job_id, "start", user_uuid)
        except Exception as exc:  # noqa: BLE001
            common.delete_job(user_uuid, job_id)
            common.release_lock(user_uuid, trash_lock, job_id)
            raise common.ApiError(500, "INTERNAL_ERROR") from exc

        common.attach_log(event, scope=scope, total=total, retargeted=target_path is not None, job_id=job_id)
        return common.ok({"job_id": job_id}, status=202)


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("POST /dirs/restore", event, context, logic)
