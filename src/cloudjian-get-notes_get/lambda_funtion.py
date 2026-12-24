"""GET /notes/{note_id} —— 读取笔记（cloudjian-notes-get-api）。"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, const, ddb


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

    # 一次定位到笔记索引行（route → active generation → 行），不再经
    # find_note_owner + get_note_map + get_note 重复读同一行两遍。
    item = ddb.get_note_item(note_id)
    if not item:
        raise common.ApiError(404, "NOTE_NOT_FOUND")
    owner_uuid = str(item.get("owner_uuid") or "")
    if not owner_uuid:
        raise common.ApiError(404, "NOTE_NOT_FOUND")
    pointer = ddb.note_pointer_from_item(item)
    if pointer.get("state") != const.TARGET_ACTIVE:
        raise common.ApiError(404, "NOTE_NOT_FOUND")

    pointer_category = str(pointer.get("category_path") or "")
    readable_cache: dict[str, bool] = {}
    # auth_guard 已读过当前用户注册表行，直接复用用户名，避免再按 owner_uuid 读一次。
    names: dict[str, str | None] = {caller_uuid: caller.get("username")}
    if caller_uuid != owner_uuid:
        # 与 common.account_readable 同口径读取 owner 注册表行，同时复用用户名，
        # 并把可读性写入 cache 供 share_access_detail 跳过重复 GetItem。
        owner_row = common.registry_row(owner_uuid)
        readable = isinstance(owner_row, dict) and str(owner_row.get("status") or "") != const.USER_STATUS_DELETING
        readable_cache[owner_uuid] = readable
        if not readable:
            raise common.ApiError(404, "NOTE_NOT_FOUND")
        names[owner_uuid] = owner_row.get("username") if owner_row else None
    detail = common.share_access_detail(caller_uuid, owner_uuid, note_id, pointer_category, cache=readable_cache)
    level = detail["level"]
    if level is None:
        raise common.ApiError(403, "SHARE_REVOKED" if detail["revoked"] else "SHARE_FORBIDDEN")

    obj = common.get_object(str(pointer.get("key") or ""), missing_ok=True)
    if obj is None:
        raise common.ApiError(404, "NOTE_NOT_FOUND")
    frontmatter, body = common.document_from_bytes(obj["body"])
    if not frontmatter.get("note_id"):
        frontmatter["note_id"] = note_id
    etag = obj.get("etag")

    category_path = frontmatter.get("category") if frontmatter.get("category") is not None else pointer.get("category_path")
    updated_by = frontmatter.get("updated_by")
    updated_by = str(updated_by) if isinstance(updated_by, str) and updated_by else None
    contributor_ids = [str(uid) for uid in (frontmatter.get("contributors") or []) if isinstance(uid, str)]
    if not contributor_ids:
        contributor_ids = [owner_uuid] + ([updated_by] if updated_by and updated_by != owner_uuid else [])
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
