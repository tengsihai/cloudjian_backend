"""POST /notes/{note_id}/visibility —— 设置公开或私有（cloudjian-notes-visibility-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, const


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event)
    user_uuid = caller["user_uuid"]
    raw_note_id = common.path_params(event).get("note_id") or ""
    if not common.is_ulid(raw_note_id):
        raise common.ApiError(400, "NOTE_PATH_INVALID")
    note_id = raw_note_id.upper()
    body = common.parse_json_body(event)
    visibility = body.get("visibility")
    if visibility not in const.VISIBILITIES:
        raise common.ApiError(400, "NOTE_PATH_INVALID")

    owner_uuid = common.find_note_owner(user_uuid, note_id)
    if not owner_uuid:
        raise common.ApiError(404, "NOTE_NOT_FOUND")
    if owner_uuid != user_uuid:
        raise common.ApiError(403, "NOTE_FORBIDDEN")
    pointer = common.get_note_map(owner_uuid, note_id)
    if not pointer or pointer.get("state") != const.TARGET_ACTIVE:
        raise common.ApiError(404, "NOTE_NOT_FOUND")
    note = common.get_note(owner_uuid, note_id)
    if note is None:
        raise common.ApiError(404, "NOTE_NOT_FOUND")
    _pointer, frontmatter, body_text, _text, _etag = note
    current = str(frontmatter.get("visibility") or "private")

    if visibility == "public":
        _default, force_private = common.default_visibility()
        if force_private:
            raise common.ApiError(400, "NOTE_VISIBILITY_FORBIDDEN")

    if visibility == "private":
        token = frontmatter.get("public_token")
        if token:
            common.revoke_publink(owner_uuid, str(token))

    lock_value = common.lock_key("visibility_migrate", note_id)
    existing = common.find_lock(owner_uuid, lock_value)
    if existing:
        existing_job = existing.get("job") or {}
        if visibility == current and existing_job.get("type") == "visibility_migrate":
            return common.ok({"job_id": existing_job.get("job_id"), "visibility": visibility}, status=202)
        raise common.job_running_error(existing)

    refs = common.read_refs(owner_uuid)
    asset_ids = [asset_id for asset_id in dict.fromkeys(common.asset_placeholders(body_text)) if asset_id in (refs.get("refs") or {})]
    job = common.create_job(
        owner_uuid,
        "visibility_migrate",
        {"kind": "note", "note_ids": [note_id], "asset_ids": asset_ids, "visibility_from": current, "visibility_to": visibility},
        len(asset_ids) + 1,
        result={"migrated": 0, "failed": 0},
    )
    job_id = str(job["job_id"])
    busy = common.acquire_lock(owner_uuid, lock_value, job_id)
    if busy:
        common.delete_job(owner_uuid, job_id)
        raise common.ApiError(409, "JOB_RUNNING")
    try:
        common.invoke_job_worker(job_id, "start", owner_uuid)
    except Exception as exc:  # noqa: BLE001
        common.delete_job(owner_uuid, job_id)
        common.release_lock(owner_uuid, lock_value, job_id)
        raise common.ApiError(500, "INTERNAL_ERROR") from exc

    common.attach_log(event, visibility_from=current, visibility_to=visibility, job_id=job_id)
    return common.ok({"job_id": job_id, "visibility": visibility}, status=202)


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("POST /notes/{note_id}/visibility", event, context, logic)
