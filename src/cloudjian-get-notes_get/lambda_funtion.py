"""GET /notes/{note_id} —— 读取笔记（cloudjian-notes-get-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, const


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event)
    caller_uuid = caller["user_uuid"]
    raw_note_id = common.path_params(event).get("note_id") or ""
    if not common.is_ulid(raw_note_id):
        raise common.ApiError(400, "NOTE_PATH_INVALID")
    note_id = raw_note_id.upper()

    query = common.parse_query(event)
    include = query.get("include") or "content"
    if include not in ("content", "meta"):
        raise common.ApiError(400, "NOTE_PATH_INVALID")

    owner_uuid = common.find_note_owner(caller_uuid, note_id)
    if not owner_uuid:
        raise common.ApiError(404, "NOTE_NOT_FOUND")
    pointer = common.get_note_map(owner_uuid, note_id)
    if not pointer or pointer.get("state") != const.TARGET_ACTIVE:
        raise common.ApiError(404, "NOTE_NOT_FOUND")

    pointer_category = str(pointer.get("category_path") or "")
    readable_cache: dict[str, bool] = {}
    if caller_uuid != owner_uuid and not common.account_readable(owner_uuid, readable_cache):
        raise common.ApiError(404, "NOTE_NOT_FOUND")
    detail = common.share_access_detail(caller_uuid, owner_uuid, note_id, pointer_category, cache=readable_cache)
    level = detail["level"]
    if level is None:
        raise common.ApiError(403, "SHARE_REVOKED" if detail["revoked"] else "SHARE_FORBIDDEN")

    note = common.get_note(owner_uuid, note_id)
    if note is None:
        raise common.ApiError(404, "NOTE_NOT_FOUND")
    _pointer, frontmatter, body, _text, etag = note

    category_path = frontmatter.get("category") if frontmatter.get("category") is not None else pointer.get("category_path")
    updated_by = frontmatter.get("updated_by")
    updated_by = str(updated_by) if isinstance(updated_by, str) and updated_by else None
    contributor_ids = [str(uid) for uid in (frontmatter.get("contributors") or []) if isinstance(uid, str)]
    if not contributor_ids:
        contributor_ids = [owner_uuid] + ([updated_by] if updated_by and updated_by != owner_uuid else [])
    names: dict[str, str | None] = {}
    for uid in [owner_uuid, *([updated_by] if updated_by else []), *contributor_ids]:
        if uid and uid not in names:
            row = common.registry_row(uid)
            names[uid] = row.get("username") if row else None
    owner_name = names.get(owner_uuid)
    share_link = None
    if level == "owner":
        token = frontmatter.get("public_token")
        if token:
            publink, _etag = common.get_json(common.publish_key(str(token)), missing_ok=True)
            if (
                isinstance(publink, dict)
                and publink.get("status") == const.TARGET_ACTIVE
                and "expires_at" in publink
            ):
                expires_at = publink.get("expires_at")
                if expires_at is None or int(expires_at) > common.now_ms():
                    share_link = {"token": str(token), "expires_at": expires_at}
    contributors = []
    seen: set[str] = set()
    for uid in contributor_ids:
        if uid in seen:
            continue
        seen.add(uid)
        contributors.append({"user_uuid": uid, "username": names.get(uid)})
    payload_body = {
        "note_id": note_id,
        "slug": frontmatter.get("slug") or pointer.get("slug"),
        "category_path": category_path,
        "relative_path": common.relative_path_for(str(category_path or ""), detail),
        "share_root_name": common.share_root_name_for(detail),
        "share_id": detail["share_id"],
        "owner_name": owner_name,
        "level": level,
        "title": frontmatter.get("title"),
        "tags": frontmatter.get("tags") or [],
        "lang": frontmatter.get("lang") or "unknown",
        "share_link": share_link,
        "created_at": frontmatter.get("created_at"),
        "updated_at": frontmatter.get("updated_at"),
        "version": frontmatter.get("version"),
        "updated_by": updated_by,
        "updated_by_name": names.get(updated_by) if updated_by else None,
        "contributors": contributors,
        "content": body if include == "content" else None,
    }
    common.attach_log(
        event,
        include=include,
        content_len=len(body) if include == "content" else 0,
        shared=(level != "owner"),
    )
    return common.ok(payload_body, headers={"ETag": etag})


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("GET /notes/{note_id}", event, context, logic)
