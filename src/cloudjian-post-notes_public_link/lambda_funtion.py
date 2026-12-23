"""POST /notes/{note_id}/public-link —— 创建、更新或撤销只读分享链接（cloudjian-notes-public-link-api）。

请求体二选一：
- {"expires_in": "24h" | "7d" | "30d" | "never"}：创建或更新链接有效期，已有有效链接复用 token；
- {"revoke": true}：立即撤销链接，旧 /p/{token} 随即 404。

链接只给匿名访问者预览单篇笔记，不提供编辑与下载；有效期由 publink 记录上的
expires_at 控制（null 表示永不过期），公开读取与搜索都按它复核。

创建/续期采用 pending → 正文与表项提交 → active 两阶段提交；撤销先条件写
publink status=revoked（失败关闭）再清理正文/表项/公开搜索，后续失败返回 202
对账状态，绝不把已撤销链接恢复为 active。
"""

from __future__ import annotations

from typing import Any, Mapping

from cloudjian_common import common, const

_DURATION_DAYS = {"24h": 1, "7d": 7, "30d": 30}
_PUBLINK_TAGS = {const.TAG_RETENTION_KEY: const.TAG_RETENTION_30D}


def _expires_at(expires_in: str, now: int | None = None) -> int | None:
    days = _DURATION_DAYS.get(expires_in)
    if days is None:
        return None
    base = common.now_ms() if now is None else now
    return base + days * const.MS_PER_DAY


def _write_owner_index(
    owner_uuid: str,
    token: str,
    note_id: str,
    status: str | None,
    generation: str | None = None,
) -> None:
    """同步派生 owner 索引；status=None 时移除该 token 条目。

    owner 索引是创建/撤销/回滚多写方共享的读改写派生对象，使用条件写 + 冲突重读重试，
    避免并发写互相覆盖丢失 token；最终一致由维护任务重建兜底。
    """

    now = common.now_ms()
    owner_key = common.publish_owner_key(owner_uuid, generation)
    for attempt in range(3):
        owner_doc, etag = common.get_json(owner_key, missing_ok=True)
        if not isinstance(owner_doc, dict):
            owner_doc = {
                "schema_version": const.SCHEMA_VERSION,
                "owner_uuid": owner_uuid,
                "updated_at": now,
                "tokens": [],
            }
        tokens = [
            item
            for item in (owner_doc.get("tokens") or [])
            if not (isinstance(item, dict) and item.get("token") == token)
        ]
        if token and status:
            tokens.append({"token": token, "note_id": note_id, "status": status})
        owner_doc["tokens"] = tokens
        owner_doc["updated_at"] = now
        try:
            if etag:
                common.put_json(owner_key, owner_doc, if_match=etag)
            else:
                common.put_json(owner_key, owner_doc, if_none_match=True)
            return
        except common.S3Conflict:
            if attempt == 2:
                raise


def _try_write_owner_index(
    owner_uuid: str,
    token: str,
    note_id: str,
    status: str | None,
    generation: str | None = None,
) -> bool:
    try:
        _write_owner_index(owner_uuid, token, note_id, status, generation)
        return True
    except Exception as exc:  # noqa: BLE001 - 派生索引失败不阻断主流程
        common.record_soft_log(publink_owner_index_failed=type(exc).__name__)
        return False


def _try_write_by_note_index(owner_uuid: str, note_id: str, token: str) -> None:
    try:
        common.write_publish_by_note_index(owner_uuid, note_id, token)
    except Exception as exc:  # noqa: BLE001 - 派生反查索引失败不阻断主流程，由维护回填
        common.record_soft_log(publink_by_note_index_failed=type(exc).__name__)


def _try_clear_by_note_index(note_id: str, token: str | None = None) -> None:
    try:
        common.clear_publish_by_note_index(note_id, token)
    except Exception as exc:  # noqa: BLE001 - 派生反查索引清理失败由维护对账收敛
        common.record_soft_log(publink_by_note_clear_failed=type(exc).__name__)


def _select_token(
    owner_uuid: str,
    note_id: str,
    frontmatter: Mapping[str, Any],
    generation: str | None = None,
) -> tuple[str, dict[str, Any] | None, str | None]:
    """复用有效 active token 或同一笔 pending token；否则生成新 token。"""

    now = common.now_ms()
    candidates: list[str] = []
    current_token = frontmatter.get("public_token")
    if current_token:
        candidates.append(str(current_token))
    # 提交阶段回滚不完整时正文可能还没有 token，从派生索引里找回同一篇的 pending token 继续收敛。
    try:
        owner_doc, _etag = common.get_json(
            common.publish_owner_key(owner_uuid, generation), missing_ok=True
        )
    except Exception:  # noqa: BLE001 - 派生索引不可用则按当前正文选择
        owner_doc = None
    if isinstance(owner_doc, dict):
        for entry in reversed(owner_doc.get("tokens") or []):
            if (
                isinstance(entry, dict)
                and entry.get("status") == const.PUBLINK_STATUS_PENDING
                and entry.get("note_id") == note_id
                and entry.get("token")
            ):
                candidates.append(str(entry["token"]))

    seen: set[str] = set()
    for token in candidates:
        if token in seen:
            continue
        seen.add(token)
        record, etag = common.get_json(common.publish_key(token), missing_ok=True)
        if not isinstance(record, dict) or "expires_at" not in record:
            continue
        if record.get("owner_uuid") != owner_uuid or record.get("note_id") != note_id:
            continue
        status = record.get("status")
        if status == const.PUBLINK_STATUS_PENDING:
            return token, record, etag
        if status == const.PUBLINK_STATUS_ACTIVE:
            expires = record.get("expires_at")
            try:
                still_valid = expires is None or int(expires) > now
            except (TypeError, ValueError):
                still_valid = False
            if still_valid:
                return token, record, etag
    return common.new_public_token(), None, None


def _restore_publink(
    owner_uuid: str,
    note_id: str,
    token: str,
    previous_record: Mapping[str, Any] | None,
    pending_etag: str | None,
    generation: str | None = None,
) -> bool:
    """把 pending 记录恢复成提交前状态（首次创建则删除 pending 记录）。"""

    key = common.publish_key(token)
    try:
        if previous_record is not None:
            common.put_json(key, previous_record, if_match=pending_etag)
        else:
            common.delete(key)
    except Exception as exc:  # noqa: BLE001
        common.record_soft_log(publink_rollback_failed=type(exc).__name__)
        return False
    previous_status = previous_record.get("status") if isinstance(previous_record, Mapping) else None
    if previous_status not in (const.PUBLINK_STATUS_PENDING, const.PUBLINK_STATUS_ACTIVE):
        previous_status = None
    _try_write_owner_index(
        owner_uuid,
        token,
        note_id,
        str(previous_status) if previous_status else None,
        generation,
    )
    return True


def _mark_publink_revoked(token: str, now: int) -> bool:
    """条件把 pending/active publink 置为 revoked；返回 False 表示连续条件冲突。"""

    key = common.publish_key(token)
    for _attempt in range(2):
        record, etag = common.get_json(key, missing_ok=True)
        if not isinstance(record, dict):
            return True
        if record.get("status") == const.PUBLINK_STATUS_REVOKED:
            return True
        updated = dict(record)
        updated["status"] = const.PUBLINK_STATUS_REVOKED
        updated["revoked_at"] = now
        updated["updated_at"] = now
        try:
            common.put_json(key, updated, if_match=etag, tags=_PUBLINK_TAGS)
            return True
        except common.S3Conflict:
            continue
    return False


def _update_index(
    owner_uuid: str,
    note_id: str,
    pointer: Mapping[str, Any],
    frontmatter: Mapping[str, Any],
    body: str,
    expected_version: int,
    expected_key: str,
    *,
    allow_lag_repair: bool = False,
    generation: str | None = None,
) -> bool:
    gen = generation if generation is not None else common.active_index_generation(owner_uuid)
    existing = common.get_note_row(owner_uuid, note_id, generation=gen) or {}
    row = common.note_index_row(
        owner_uuid,
        pointer,
        frontmatter,
        int(existing.get("size_bytes") or len(body.encode("utf-8"))),
        has_public_token=bool(frontmatter.get("public_token")),
        links=existing.get("links"),
        files=existing.get("files"),
    )
    if common.update_index_row(
        owner_uuid,
        row,
        expected_version=expected_version,
        expected_state=const.TARGET_ACTIVE,
        expected_key=expected_key,
        generation=gen,
    ):
        return True
    if not allow_lag_repair:
        return False
    # 仅撤销对账分支使用：此前已清正文（版本 +1）但表项失败且正文回滚也失败，
    # 表项版本落后于当前正文；按刚读到的表项版本做条件写，把 has_public_token 收敛为 false。
    latest = common.get_note_row(owner_uuid, note_id, generation=gen) or {}
    latest_version = int(latest.get("version") or 0)
    if (
        latest_version > 0
        and latest_version < expected_version
        and str(latest.get("state") or "") == const.TARGET_ACTIVE
        and str(latest.get("key") or "") == expected_key
    ):
        return common.update_index_row(
            owner_uuid,
            row,
            expected_version=latest_version,
            expected_state=const.TARGET_ACTIVE,
            expected_key=expected_key,
            generation=gen,
        )
    return False


def _raise_reconcile(
    event: Mapping[str, Any],
    *,
    note_id: str,
    action: str,
    reason: str,
    expires_at: int | None = None,
    etag: str | None = None,
    cause: Exception | None = None,
) -> None:
    fields: dict[str, Any] = {
        "note_id": note_id,
        "action": action,
        "reconcile_pending": True,
        "reason": reason,
    }
    if expires_at is not None:
        fields["expires_at"] = expires_at
    if etag is not None:
        fields["etag"] = etag
    common.attach_log(event, **fields)
    error = common.ApiError(500, "PUBLIC_LINK_RECONCILE_PENDING")
    if cause is not None:
        raise error from cause
    raise error


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event)
    user_uuid = caller["user_uuid"]
    raw_note_id = common.path_params(event).get("note_id") or ""
    if not common.is_ulid(raw_note_id):
        raise common.ApiError(400, "NOTE_PATH_INVALID")
    note_id = raw_note_id.upper()
    body = common.parse_json_body(event)
    revoke = bool(body.get("revoke"))
    expires_in = body.get("expires_in")
    if not revoke and expires_in not in ("24h", "7d", "30d", "never"):
        raise common.ApiError(400, "NOTE_PATH_INVALID")

    owner_uuid = common.find_note_owner(user_uuid, note_id)
    if not owner_uuid:
        raise common.ApiError(404, "NOTE_NOT_FOUND")
    if owner_uuid != user_uuid:
        raise common.ApiError(403, "NOTE_FORBIDDEN")
    conflict = common.note_job_conflict(owner_uuid, note_id)
    if conflict:
        raise common.job_running_error(conflict)

    with common.note_write_lock(owner_uuid, note_id):
        conflict = common.note_job_conflict(owner_uuid, note_id)
        if conflict:
            raise common.job_running_error(conflict)
        generation = common.active_index_generation(owner_uuid)
        public_generation = common.public_index_write_generation()
        pointer = common.get_note_map(owner_uuid, note_id, generation=generation)
        if not pointer or pointer.get("state") != const.TARGET_ACTIVE:
            raise common.ApiError(404, "NOTE_NOT_FOUND")
        note = common.get_note(owner_uuid, note_id, generation=generation)
        if note is None:
            raise common.ApiError(404, "NOTE_NOT_FOUND")
        _pointer, frontmatter, body_text, old_text, etag = note
        key = str(pointer.get("key") or "")
        old_version = int(frontmatter.get("version") or 1)

        if revoke:
            raw_token = frontmatter.get("public_token")
            if not raw_token:
                # 重复撤销无副作用；若上次已清正文但表项失败残留 has_public_token，按当前正文收敛。
                try:
                    existing_row = common.get_note_row(owner_uuid, note_id, generation=generation) or {}
                except Exception:  # noqa: BLE001 - 无法读取表项时按已清理处理
                    existing_row = {}
                if existing_row.get("has_public_token"):
                    try:
                        cleaned = _update_index(
                            owner_uuid,
                            note_id,
                            pointer,
                            frontmatter,
                            body_text,
                            old_version,
                            key,
                            allow_lag_repair=True,
                            generation=generation,
                        )
                    except Exception as exc:  # noqa: BLE001
                        common.record_soft_log(publink_index_clear_failed=type(exc).__name__)
                        cleaned = False
                    else:
                        if not cleaned:
                            common.record_soft_log(publink_index_clear_failed="condition_failed")
                    if not cleaned:
                        common.attach_log(
                            event,
                            note_id=note_id,
                            action="revoke",
                            reconcile_pending=True,
                            reason="index_failed",
                        )
                        return common.ok(
                            {"token": None, "expires_at": None, "reconcile_pending": True},
                            status=202,
                        )
                    common.write_public_search_delete(
                        note_id,
                        str(frontmatter.get("title") or ""),
                        list(frontmatter.get("tags") or []),
                        body_text,
                        generation=public_generation,
                    )
                _try_clear_by_note_index(note_id)
                common.attach_log(event, note_id=note_id, action="revoke")
                return common.ok({"token": None, "expires_at": None, "reconcile_pending": False})

            token = str(raw_token)
            now = common.now_ms()
            try:
                marked = _mark_publink_revoked(token, now)
            except Exception as exc:  # noqa: BLE001 - 撤销未生效，正文保持原状
                common.attach_log(
                    event,
                    note_id=note_id,
                    action="revoke",
                    reason="publink_revoke_failed",
                    error_type=type(exc).__name__,
                )
                raise common.ApiError(500, "INTERNAL_ERROR") from exc
            if not marked:
                common.attach_log(
                    event,
                    note_id=note_id,
                    action="revoke",
                    reason="publink_revoke_conflict",
                )
                raise common.ApiError(500, "INTERNAL_ERROR")
            _try_write_owner_index(
                owner_uuid, token, note_id, const.PUBLINK_STATUS_REVOKED, generation
            )
            _try_clear_by_note_index(note_id, token)

            new_fm = dict(frontmatter)
            new_fm["public_token"] = None
            new_fm["version"] = old_version + 1
            new_fm["updated_at"] = now
            new_fm["updated_by"] = user_uuid
            document = common.render_document(new_fm, body_text)
            try:
                new_etag = common.put_bytes(
                    key,
                    document.encode("utf-8"),
                    const.MARKDOWN_CONTENT_TYPE,
                    if_match=etag,
                    cache_control="private, no-store",
                )
            except common.S3Conflict:
                common.attach_log(
                    event,
                    note_id=note_id,
                    action="revoke",
                    reconcile_pending=True,
                    reason="note_conflict",
                )
                return common.ok(
                    {"token": None, "expires_at": None, "reconcile_pending": True},
                    status=202,
                )
            except Exception as exc:  # noqa: BLE001 - 链接已 revoked，失败关闭
                common.record_soft_log(publink_body_clear_failed=type(exc).__name__)
                common.attach_log(
                    event,
                    note_id=note_id,
                    action="revoke",
                    reconcile_pending=True,
                    reason="body_write_failed",
                )
                return common.ok(
                    {"token": None, "expires_at": None, "reconcile_pending": True},
                    status=202,
                )

            try:
                updated = _update_index(
                    owner_uuid,
                    note_id,
                    pointer,
                    new_fm,
                    body_text,
                    old_version,
                    key,
                    generation=generation,
                )
            except Exception as exc:  # noqa: BLE001
                index_error: Exception | None = exc
                updated = False
            else:
                index_error = None
            if not updated:
                if index_error is not None:
                    common.record_soft_log(publink_index_clear_failed=type(index_error).__name__)
                    reason = "index_failed"
                else:
                    common.record_soft_log(publink_index_clear_failed="condition_failed")
                    reason = "note_conflict"
                if not common.restore_object_document(key, old_text, new_etag):
                    common.record_soft_log(publink_rollback_failed="body_restore_failed")
                common.attach_log(
                    event,
                    note_id=note_id,
                    action="revoke",
                    reconcile_pending=True,
                    reason=reason,
                    etag=new_etag,
                )
                return common.ok(
                    {"token": None, "expires_at": None, "reconcile_pending": True},
                    status=202,
                )

            common.write_public_search_delete(
                note_id,
                str(frontmatter.get("title") or ""),
                list(frontmatter.get("tags") or []),
                body_text,
                generation=public_generation,
            )
            common.attach_log(event, note_id=note_id, action="revoke", etag=new_etag)
            return common.ok({"token": None, "expires_at": None, "reconcile_pending": False})

        now = common.now_ms()
        token, previous_record, previous_etag = _select_token(
            owner_uuid, note_id, frontmatter, generation
        )
        expires_at = _expires_at(str(expires_in), now)
        created_at = int(previous_record.get("created_at") or now) if isinstance(previous_record, dict) else now
        pending_record = {
            "schema_version": const.SCHEMA_VERSION,
            "link_version": 2,
            "token": token,
            "note_id": note_id,
            "owner_uuid": owner_uuid,
            "status": const.PUBLINK_STATUS_PENDING,
            "created_at": created_at,
            "updated_at": now,
            "revoked_at": None,
            "expires_at": expires_at,
        }
        try:
            if previous_record is not None:
                pending_etag = common.put_json(
                    common.publish_key(token),
                    pending_record,
                    if_match=previous_etag,
                )
            else:
                pending_etag = common.put_json(
                    common.publish_key(token),
                    pending_record,
                    if_none_match=True,
                )
        except common.S3Conflict as exc:
            common.attach_log(
                event,
                note_id=note_id,
                action="share",
                reason="publink_pending_conflict",
                expires_at=expires_at,
            )
            raise common.ApiError(500, "INTERNAL_ERROR") from exc
        except Exception as exc:  # noqa: BLE001
            common.attach_log(
                event,
                note_id=note_id,
                action="share",
                reason="publink_pending_failed",
                expires_at=expires_at,
                error_type=type(exc).__name__,
            )
            raise common.ApiError(500, "INTERNAL_ERROR") from exc
        _try_write_owner_index(
            owner_uuid, token, note_id, const.PUBLINK_STATUS_PENDING, generation
        )

        new_fm = dict(frontmatter)
        new_fm["public_token"] = token
        new_fm["version"] = old_version + 1
        new_fm["updated_at"] = now
        new_fm["updated_by"] = user_uuid
        document = common.render_document(new_fm, body_text)
        try:
            new_etag = common.put_bytes(
                key,
                document.encode("utf-8"),
                const.MARKDOWN_CONTENT_TYPE,
                if_match=etag,
                cache_control="private, no-store",
            )
        except common.S3Conflict as exc:
            if not _restore_publink(
                owner_uuid, note_id, token, previous_record, pending_etag, generation
            ):
                _raise_reconcile(
                    event,
                    note_id=note_id,
                    action="share",
                    reason="rollback_failed",
                    expires_at=expires_at,
                    cause=exc,
                )
            common.attach_log(
                event,
                note_id=note_id,
                action="share",
                reason="note_conflict",
                expires_at=expires_at,
            )
            latest = common.head(key)
            raise common.ApiError(412, "NOTE_CONFLICT", headers={"ETag": (latest or {}).get("etag")}) from exc
        except Exception as exc:  # noqa: BLE001
            if not _restore_publink(
                owner_uuid, note_id, token, previous_record, pending_etag, generation
            ):
                _raise_reconcile(
                    event,
                    note_id=note_id,
                    action="share",
                    reason="rollback_failed",
                    expires_at=expires_at,
                    cause=exc,
                )
            common.attach_log(
                event,
                note_id=note_id,
                action="share",
                reason="body_write_failed",
                expires_at=expires_at,
                error_type=type(exc).__name__,
            )
            raise common.ApiError(500, "INTERNAL_ERROR") from exc

        try:
            updated = _update_index(
                owner_uuid,
                note_id,
                pointer,
                new_fm,
                body_text,
                old_version,
                key,
                generation=generation,
            )
        except Exception as exc:  # noqa: BLE001
            index_error = exc
            updated = False
        else:
            index_error = None
        if not updated:
            if not common.restore_object_document(key, old_text, new_etag):
                # 正文回滚失败时不能把旧 active 链接恢复，保持 pending 失败关闭。
                common.record_soft_log(publink_rollback_failed="body_restore_failed")
                _raise_reconcile(
                    event,
                    note_id=note_id,
                    action="share",
                    reason="rollback_failed",
                    expires_at=expires_at,
                    cause=index_error,
                )
            if not _restore_publink(
                owner_uuid, note_id, token, previous_record, pending_etag, generation
            ):
                _raise_reconcile(
                    event,
                    note_id=note_id,
                    action="share",
                    reason="rollback_failed",
                    expires_at=expires_at,
                    cause=index_error,
                )
            if index_error is not None:
                common.attach_log(
                    event,
                    note_id=note_id,
                    action="share",
                    reason="index_failed",
                    expires_at=expires_at,
                    error_type=type(index_error).__name__,
                )
                raise common.ApiError(500, "INTERNAL_ERROR") from index_error
            common.attach_log(
                event,
                note_id=note_id,
                action="share",
                reason="note_conflict",
                expires_at=expires_at,
            )
            latest = common.head(key)
            raise common.ApiError(412, "NOTE_CONFLICT", headers={"ETag": (latest or {}).get("etag")})

        active_record = dict(pending_record)
        active_record["status"] = const.PUBLINK_STATUS_ACTIVE
        active_record["updated_at"] = common.now_ms()
        active_record["revoked_at"] = None
        try:
            common.put_json(
                common.publish_key(token),
                active_record,
                if_match=pending_etag,
            )
        except Exception as exc:  # noqa: BLE001 - 已提交正文/表项但未激活，保持 pending 匿名 404
            _raise_reconcile(
                event,
                note_id=note_id,
                action="share",
                reason="publink_activate_failed",
                expires_at=expires_at,
                etag=new_etag,
                cause=exc,
            )
        _try_write_owner_index(
            owner_uuid, token, note_id, const.PUBLINK_STATUS_ACTIVE, generation
        )
        _try_write_by_note_index(owner_uuid, note_id, token)
        common.write_public_search_upsert(
            note_id,
            str(new_fm.get("title") or ""),
            list(new_fm.get("tags") or []),
            body_text,
            generation=public_generation,
        )
        common.attach_log(event, note_id=note_id, action="share", expires_at=expires_at, etag=new_etag)
        return common.ok({"token": token, "expires_at": expires_at})


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("POST /notes/{note_id}/public-link", event, context, logic)
