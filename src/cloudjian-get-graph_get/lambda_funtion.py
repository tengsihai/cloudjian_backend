"""GET /graph —— 当前用户的双链图谱数据（cloudjian-graph-api）。"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from typing import Any, Mapping

from cloudjian_common import common, const, ddb

FALLBACK_WORKERS = 8


def _fallback_body(task: tuple[str, str, str]) -> str:
    """旧索引行缺 links/files 时按行内 key 直接读正文；没有 key 才回退完整读笔记。"""
    owner_uuid, note_id, key = task
    if key:
        obj = common.get_object(key, missing_ok=True)
        if obj is None:
            return ""
        _frontmatter, body = common.document_from_bytes(obj["body"])
        return body
    note = common.get_note(owner_uuid, note_id)
    return note[2] if note else ""


def logic(event: Mapping[str, Any]) -> common.Response:
    caller = common.auth_guard(event)
    user_uuid = caller["user_uuid"]
    rows: list[dict[str, Any]] = []
    for row in ddb.query_all_notes(user_uuid):
        if str(row.get("state") or "") != const.TARGET_ACTIVE:
            continue
        if not str(row.get("note_id") or ""):
            continue
        rows.append(row)

    # 旧笔记没有 links/files 字段：并发读正文即时解析，避免逐篇串行重新定位索引行。
    pending = [row for row in rows if row.get("links") is None or row.get("files") is None]
    bodies: dict[str, str] = {}
    if pending:
        # 在主线程先初始化共享 S3 客户端，避免工作线程并发创建。
        common.s3()
        tasks = [
            (user_uuid, str(row.get("note_id") or ""), str(row.get("key") or ""))
            for row in pending
        ]
        workers = min(FALLBACK_WORKERS, len(tasks))
        with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="graph") as pool:
            for row, body in zip(pending, pool.map(_fallback_body, tasks)):
                bodies[str(row.get("note_id") or "")] = body

    notes: list[dict[str, Any]] = []
    for row in rows:
        note_id = str(row.get("note_id") or "")
        links = row.get("links")
        files = row.get("files")
        if links is None or files is None:
            body = bodies.get(note_id, "")
            if links is None:
                links = common.parse_wiki_links(body)
            if files is None:
                files = common.parse_file_refs(body)
        notes.append(
            {
                "note_id": note_id,
                "title": str(row.get("title") or ""),
                "slug": str(row.get("slug") or ""),
                "category_path": str(row.get("category_path") or ""),
                "tags": [str(tag) for tag in (row.get("tags") or [])],
                "created_at": int(row.get("created_at") or 0),
                "updated_at": int(row.get("updated_at") or 0),
                "links": [str(target) for target in (links or [])],
                "files": [str(file_id) for file_id in (files or [])],
            }
        )
    notes.sort(key=lambda item: item["note_id"])
    common.attach_log(event, notes=len(notes))
    return common.ok({"notes": notes})


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("GET /graph", event, context, logic)
