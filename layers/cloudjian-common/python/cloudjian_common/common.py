"""云笺后端公共方法。

这里只放「所有函数都要用」的 IO 封装、信封、鉴权、key 拼装、校验、日志与
少量跨路由的数据访问原语；owner / 共享 read/edit 之外的业务组合判断仍留在
各函数自己的包里。所有第三方包（pyarrow）一律延迟导入，没引用
``cloudjian-lib`` 的函数也能安全加载本层。
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import io
import json
import os
import posixpath
import re
import secrets
import time
import unicodedata
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Iterable, Mapping, Sequence
from urllib.parse import parse_qs, quote

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

from . import const, ddb, ddb_domains as ddbx

# ---------------------------------------------------------------------------
# 错误与响应信封
# ---------------------------------------------------------------------------


class ApiError(Exception):
    """带 HTTP 状态、内部错误码与可直接展示文案的异常。"""

    def __init__(
        self,
        status: int,
        code: str,
        message: str | None = None,
        headers: Mapping[str, str] | None = None,
        log_code: str | None = None,
    ) -> None:
        default = const.ERRORS.get(code, (status, message or const.ERRORS["INTERNAL_ERROR"][1]))
        self.status = status
        self.code = code
        self.log_code = log_code or code
        self.message = message or default[1]
        self.headers = dict(headers or {})
        super().__init__(self.message)


class S3NotFound(Exception):
    """S3 对象不存在。"""


class S3Conflict(Exception):
    """条件写失败（If-Match / If-None-Match 不满足）。"""


@dataclass
class Response:
    status: int
    body: Any = None
    headers: dict[str, str] = field(default_factory=dict)
    error_message: str | None = None
    error_code: str | None = None
    log_code: str | None = None


def ok(body: Any, status: int = 200, headers: Mapping[str, str] | None = None) -> Response:
    merged = dict(const.NO_STORE)
    merged.update({k: v for k, v in (headers or {}).items() if v is not None})
    return Response(status=status, body=body, headers=merged)


def err(
    status: int,
    code: str,
    message: str | None = None,
    headers: Mapping[str, str] | None = None,
    log_code: str | None = None,
) -> Response:
    default = const.ERRORS.get(code, (status, const.ERRORS["INTERNAL_ERROR"][1]))
    merged = dict(const.NO_STORE)
    merged.update({k: v for k, v in (headers or {}).items() if v is not None})
    return Response(
        status=status,
        headers=merged,
        error_message=message or default[1],
        error_code=code,
        log_code=log_code or code,
    )


def raise_err(
    status: int,
    code: str,
    message: str | None = None,
    headers: Mapping[str, str] | None = None,
    log_code: str | None = None,
) -> None:
    raise ApiError(status, code, message, headers, log_code)


def error_code(name: str) -> tuple[int, str]:
    return const.ERRORS.get(name, (500, const.ERRORS["INTERNAL_ERROR"][1]))


def dispatch(
    route_key: str,
    event: Mapping[str, Any],
    context: Any,
    logic: Callable[[Mapping[str, Any]], Response],
) -> dict[str, Any]:
    """统一执行一次 Lambda 调用：信封、异常归一、单行访问日志。"""

    started = time.perf_counter()
    caller = None
    try:
        result = logic(event)
        if not isinstance(result, Response):
            result = ok(result)
    except ApiError as exc:
        result = err(exc.status, exc.code, exc.message, exc.headers, exc.log_code)
    except Exception as exc:  # noqa: BLE001 - 兜底，绝不把堆栈回给客户端
        print(
            json.dumps(
                {
                    "level": "ERROR",
                    "event": "unhandled",
                    "route_key": route_key,
                    "error_type": type(exc).__name__,
                    "reason": str(exc)[:200],
                },
                ensure_ascii=False,
            )
        )
        result = err(500, "INTERNAL_ERROR")

    state = event.get("_cloudjian") if isinstance(event, dict) else None
    if isinstance(state, dict):
        caller = state.get("caller")

    elapsed_ms = max(0, int((time.perf_counter() - started) * 1000))
    log_access(
        route_key=route_key,
        status=result.status,
        error_code=result.log_code or result.error_code,
        caller=caller,
        request_id=request_id(event),
        elapsed_ms=elapsed_ms,
        extra=state.get("log") if isinstance(state, dict) else None,
    )

    body_text = ""
    if result.status == 204:
        envelope: dict[str, Any] = {"statuscode": 204, "body": None}
        body_text = ""
    elif result.status >= 400:
        envelope = {"statuscode": result.status, "error_message": result.error_message or const.ERRORS["INTERNAL_ERROR"][1]}
        body_text = json.dumps(envelope, ensure_ascii=False)
    else:
        envelope = {"statuscode": result.status, "body": result.body}
        body_text = json.dumps(envelope, ensure_ascii=False, default=_json_default)

    headers = {"Content-Type": const.JSON_CONTENT_TYPE}
    headers.update({k: v for k, v in result.headers.items() if v is not None})
    return {
        "statusCode": result.status,
        "statuscode": result.status,
        "headers": headers,
        "body": body_text,
        "isBase64Encoded": False,
    }


def _json_default(value: Any) -> Any:
    try:
        import numpy as np  # type: ignore

        if isinstance(value, np.generic):
            return value.item()
    except Exception:  # noqa: BLE001
        pass
    raise TypeError(f"not json serializable: {type(value).__name__}")


# ---------------------------------------------------------------------------
# 配置
# ---------------------------------------------------------------------------

_s3_client: Any = None
_lambda_client: Any = None
_cognito_client: Any = None


def bucket() -> str:
    value = os.environ.get(const.ENV_DATA_BUCKET)
    if not value:
        raise ApiError(500, "INTERNAL_ERROR", log_code="CONFIG_MISSING")
    return value


def cdn_domain() -> str:
    value = os.environ.get(const.ENV_CDN_DOMAIN)
    if not value:
        raise ApiError(500, "INTERNAL_ERROR", log_code="CONFIG_MISSING")
    return value.rstrip("/")


def user_pool_id() -> str:
    value = os.environ.get(const.ENV_USER_POOL_ID)
    if not value:
        raise ApiError(500, "INTERNAL_ERROR", log_code="CONFIG_MISSING")
    return value


def client_id() -> str:
    value = os.environ.get(const.ENV_CLIENT_ID)
    if not value:
        raise ApiError(500, "INTERNAL_ERROR", log_code="CONFIG_MISSING")
    return value


def lambda_alias() -> str:
    return os.environ.get(const.ENV_LAMBDA_ALIAS) or "live"


def jobs_worker_function() -> str:
    value = os.environ.get(const.ENV_JOBS_WORKER_FUNCTION)
    if not value:
        raise ApiError(500, "INTERNAL_ERROR", log_code="CONFIG_MISSING")
    return value


def region() -> str:
    return os.environ.get("AWS_REGION") or "ap-northeast-1"


def storage_mode() -> str:
    """s3 / dual / ddb；未配置或非法值按 s3 处理，保证默认行为不变。"""
    value = os.environ.get(const.ENV_STORAGE_MODE) or const.STORAGE_MODE_S3
    return value if value in const.STORAGE_MODES else const.STORAGE_MODE_S3


def s3() -> Any:
    global _s3_client
    if _s3_client is None:
        _s3_client = boto3.client(
            "s3",
            region_name=region(),
            config=Config(
                retries={"max_attempts": 3, "mode": "standard"},
                connect_timeout=3,
                read_timeout=15,
                tcp_keepalive=True,
            ),
        )
    return _s3_client


def lambda_client() -> Any:
    global _lambda_client
    if _lambda_client is None:
        _lambda_client = boto3.client(
            "lambda",
            region_name=region(),
            config=Config(retries={"max_attempts": 2, "mode": "standard"}, connect_timeout=3, read_timeout=10),
        )
    return _lambda_client


def cognito() -> Any:
    global _cognito_client
    if _cognito_client is None:
        _cognito_client = boto3.client(
            "cognito-idp",
            region_name=region(),
            config=Config(retries={"max_attempts": 2, "mode": "standard"}, connect_timeout=3, read_timeout=10),
        )
    return _cognito_client


# ---------------------------------------------------------------------------
# 时间、ID 与哈希
# ---------------------------------------------------------------------------


def now_ms() -> int:
    return int(time.time() * const.MS_PER_SEC)


def ts13(ms: int) -> str:
    return f"{int(ms):013d}"


def iso_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


_CROCKFORD = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"


def new_ulid() -> str:
    timestamp = int(time.time() * 1000) & ((1 << 48) - 1)
    random_bits = secrets.randbits(80)
    value = (timestamp << 80) | random_bits
    chars = []
    for _ in range(26):
        chars.append(_CROCKFORD[value & 31])
        value >>= 5
    return "".join(reversed(chars))


def new_public_token() -> str:
    return secrets.token_urlsafe(16)


def scope_hash(value: str) -> str:
    return hashlib.sha1(value.encode("utf-8")).hexdigest()[:16]


def sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


ULID_RE = re.compile(r"^[0-9A-HJKMNP-TV-Z]{26}$")
TS_RE = re.compile(r"^\d{13}$")
PUBLIC_TOKEN_RE = re.compile(r"^[A-Za-z0-9_-]{22}$")


def is_ulid(value: Any) -> bool:
    return isinstance(value, str) and bool(ULID_RE.match(value.upper()))


def is_ts(value: Any) -> bool:
    return isinstance(value, str) and bool(TS_RE.match(value))


def is_public_token(value: Any) -> bool:
    return isinstance(value, str) and bool(PUBLIC_TOKEN_RE.match(value))


# ---------------------------------------------------------------------------
# 请求解析
# ---------------------------------------------------------------------------


def request_id(event: Mapping[str, Any]) -> str:
    ctx = (event.get("requestContext") or {}) if isinstance(event, Mapping) else {}
    return str((ctx.get("requestId") or ctx.get("requestId") or ""))


def http_method(event: Mapping[str, Any]) -> str:
    return str((((event.get("requestContext") or {}).get("http") or {}).get("method") or "").upper())


def raw_path(event: Mapping[str, Any]) -> str:
    return str(event.get("rawPath") or (event.get("requestContext") or {}).get("http", {}).get("path") or "")


def path_params(event: Mapping[str, Any]) -> dict[str, str]:
    return dict(event.get("pathParameters") or {})


def headers(event: Mapping[str, Any]) -> dict[str, str]:
    raw = event.get("headers") or {}
    return {str(k).lower(): str(v) for k, v in raw.items()}


def header(event: Mapping[str, Any], name: str) -> str | None:
    return headers(event).get(name.lower())


def parse_query(event: Mapping[str, Any], code: str = "NOTE_QUERY_INVALID") -> dict[str, str]:
    """解析 query；重复参数一律 400（未知参数由各函数忽略）。"""

    raw = event.get("rawQueryString")
    if raw is None:
        raw = ""
    pairs = parse_qs(str(raw), keep_blank_values=True, strict_parsing=False)
    result: dict[str, str] = {}
    for key, values in pairs.items():
        if len(values) != 1:
            raise ApiError(400, code)
        result[key] = values[0]
    # 兼容直接调用（测试/控制台）时只给了 queryStringParameters
    if not pairs and event.get("queryStringParameters"):
        for key, value in (event.get("queryStringParameters") or {}).items():
            result[str(key)] = "" if value is None else str(value)
    return result


def read_body_text(event: Mapping[str, Any]) -> str:
    body = event.get("body")
    if body is None:
        return ""
    if event.get("isBase64Encoded"):
        try:
            return base64.b64decode(str(body)).decode("utf-8")
        except (binascii.Error, UnicodeDecodeError) as exc:
            raise ApiError(400, "NOTE_PATH_INVALID") from exc
    return str(body)


def parse_json_body(event: Mapping[str, Any], required: bool = False, code: str = "NOTE_PATH_INVALID") -> dict[str, Any]:
    text = read_body_text(event)
    if not text.strip():
        if required:
            raise ApiError(400, code)
        return {}
    try:
        value = json.loads(text)
    except json.JSONDecodeError as exc:
        raise ApiError(400, code) from exc
    if not isinstance(value, dict):
        raise ApiError(400, code)
    return value


def claims(event: Mapping[str, Any]) -> dict[str, Any]:
    ctx = event.get("requestContext") or {}
    authorizer = ctx.get("authorizer") or {}
    jwt = authorizer.get("jwt") or {}
    value = jwt.get("claims") if isinstance(jwt, Mapping) else None
    if not value:
        value = authorizer.get("claims") or {}
    return value if isinstance(value, Mapping) else {}


# ---------------------------------------------------------------------------
# 校验与规范化
# ---------------------------------------------------------------------------


def normalize_text(value: str) -> str:
    return unicodedata.normalize("NFC", value)


def has_control(value: str) -> bool:
    return any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in value)


def validate_category_path(value: Any, code: str = "NOTE_PATH_INVALID") -> str:
    if value is None:
        return ""
    if not isinstance(value, str):
        raise ApiError(400, code)
    value = normalize_text(value).strip()
    if value == "":
        return ""
    if value.startswith("/") or value.endswith("/") or "\\" in value or has_control(value):
        raise ApiError(400, code)
    segments = value.split("/")
    if not 1 <= len(segments) <= const.MAX_PATH_DEPTH:
        raise ApiError(400, code)
    if len(value.encode("utf-8")) > const.MAX_PATH_BYTES:
        raise ApiError(400, code)
    for segment in segments:
        if not segment or segment in (".", ".."):
            raise ApiError(400, code)
        if segment.startswith((".", "_")):
            raise ApiError(400, code)
        if len(segment) > const.MAX_SEGMENT_LEN or has_control(segment):
            raise ApiError(400, code)
    return "/".join(segments)


def validate_dir_name(value: Any, code: str = "DIR_NAME_INVALID") -> str:
    if not isinstance(value, str):
        raise ApiError(400, code)
    name = normalize_text(value).strip()
    if not name or "/" in name or "\\" in name or has_control(name):
        raise ApiError(400, code)
    if name in (".", "..") or name.startswith((".", "_")):
        raise ApiError(400, code)
    if len(name) > const.MAX_SEGMENT_LEN:
        raise ApiError(400, code)
    return name


def validate_tag(value: Any) -> str:
    if not isinstance(value, str):
        raise ApiError(400, "NOTE_TAG_TOO_LONG")
    tag = normalize_text(value).strip()
    if not tag or has_control(tag):
        raise ApiError(400, "NOTE_TAG_TOO_LONG")
    if len(tag) > const.MAX_TAG_LEN:
        raise ApiError(400, "NOTE_TAG_TOO_LONG")
    return tag


def parse_tags(value: Any) -> list[str]:
    if value is None:
        return []
    if not isinstance(value, list):
        raise ApiError(400, "NOTE_TAG_LIMIT")
    if len(value) > const.MAX_TAGS:
        raise ApiError(400, "NOTE_TAG_LIMIT")
    result: list[str] = []
    for item in value:
        tag = validate_tag(item)
        if tag not in result:
            result.append(tag)
    return result


def normalize_title(value: Any) -> str:
    if value is None:
        return const.DEFAULT_SLUG
    if not isinstance(value, str):
        raise ApiError(400, "NOTE_PATH_INVALID")
    title = normalize_text(value).strip()
    if not title:
        return const.DEFAULT_SLUG
    if len(title) > const.MAX_TITLE_LEN:
        raise ApiError(400, "NOTE_PATH_INVALID")
    if has_control(title):
        raise ApiError(400, "NOTE_PATH_INVALID")
    return title


def validate_lang(value: Any, default: str = "unknown") -> str:
    if value is None:
        return default
    if value not in const.LANGS:
        raise ApiError(400, "NOTE_PATH_INVALID")
    return value


def slugify(title: str) -> str:
    cleaned = normalize_text(title)
    cleaned = re.sub(r"[/\\\x00-\x1f\x7f]", "", cleaned).strip()
    cleaned = cleaned.lstrip("._")
    if not cleaned or cleaned in (".", ".."):
        cleaned = const.DEFAULT_SLUG
    return cleaned[: const.MAX_SEGMENT_LEN]


def parse_paging(
    query: Mapping[str, str],
    default_size: int = const.DEFAULT_PAGE_SIZE,
    allowed_sizes: Sequence[int] = const.PAGE_SIZES,
    code: str = "NOTE_QUERY_INVALID",
) -> tuple[int, int]:
    page_raw = query.get("page")
    size_raw = query.get("page_size")
    page = 1
    page_size = default_size
    if page_raw is not None and page_raw != "":
        if not re.fullmatch(r"\d+", page_raw) or int(page_raw) < 1:
            raise ApiError(400, code)
        page = int(page_raw)
    if size_raw is not None and size_raw != "":
        if not re.fullmatch(r"\d+", size_raw):
            raise ApiError(400, code)
        page_size = int(size_raw)
        if allowed_sizes and page_size not in allowed_sizes:
            raise ApiError(400, code)
        if not allowed_sizes and page_size < 1:
            raise ApiError(400, code)
    return page, page_size


def parse_int(value: Any, default: int | None = None, minimum: int | None = None, maximum: int | None = None, code: str = "NOTE_PATH_INVALID") -> int:
    if value is None or value == "":
        if default is None:
            raise ApiError(400, code)
        return default
    if isinstance(value, bool) or not isinstance(value, int):
        raise ApiError(400, code)
    if minimum is not None and value < minimum:
        raise ApiError(400, code)
    if maximum is not None and value > maximum:
        raise ApiError(400, code)
    return value


def password_policy_ok(value: Any) -> bool:
    if not isinstance(value, str):
        return False
    if not 8 <= len(value) <= 20:
        return False
    return (
        any(ch.isupper() for ch in value)
        and any(ch.islower() for ch in value)
        and any(ch.isdigit() for ch in value)
    )


def safe_filename(value: str) -> str:
    base = posixpath.basename(normalize_text(value).replace("\\", "/"))
    base = re.sub(r"[\x00-\x1f\x7f]", "", base).strip()
    if base in ("", ".", ".."):
        return "file"
    return base[: const.MAX_FILENAME_LEN]


# ---------------------------------------------------------------------------
# 对象 key（唯一拼装处）
# ---------------------------------------------------------------------------


def user_prefix(user_uuid: str) -> str:
    return f"{const.USERS}{user_uuid}/"


def user_key(user_uuid: str, relative: str) -> str:
    return f"{user_prefix(user_uuid)}{relative.lstrip('/')}"


def note_map_key(user_uuid: str, note_id: str) -> str:
    return user_key(user_uuid, f"{const.NOTE_MAP}{note_id}.json")


def note_key(user_uuid: str, category_path: str, slug: str) -> str:
    relative = f"{const.NOTES}{category_path}/{slug}.md" if category_path else f"{const.NOTES}{slug}.md"
    return user_key(user_uuid, relative)


def notes_prefix(user_uuid: str, category_path: str = "") -> str:
    if category_path:
        return user_key(user_uuid, f"{const.NOTES}{category_path}/")
    return user_key(user_uuid, const.NOTES)


def dir_meta_key(user_uuid: str, category_path: str) -> str:
    if not category_path:
        return user_key(user_uuid, const.DIR_META)
    return user_key(user_uuid, f"{const.NOTES}{category_path}/{const.DIR_META}")


def trash_key(user_uuid: str, note_id: str) -> str:
    return user_key(user_uuid, f"{const.TRASH}{note_id}.md")


def trash_dirs_key(user_uuid: str) -> str:
    return user_key(user_uuid, const.TRASH_DIRS)


def versions_prefix(user_uuid: str, note_id: str) -> str:
    return user_key(user_uuid, f"{const.VERSIONS}{note_id}/")


def version_key(user_uuid: str, note_id: str, ts: str) -> str:
    return user_key(user_uuid, f"{const.VERSIONS}{note_id}/{ts}.md")


def share_key(user_uuid: str, share_id: str) -> str:
    return user_key(user_uuid, f"{const.SHARES}{share_id}.msgpack")


def shares_prefix(user_uuid: str) -> str:
    return user_key(user_uuid, const.SHARES)


def shares_index_key(user_uuid: str) -> str:
    return user_key(user_uuid, const.SHARES_INDEX)


def profile_key(user_uuid: str) -> str:
    return user_key(user_uuid, const.PROFILE)


def job_key(user_uuid: str, job_id: str) -> str:
    return user_key(user_uuid, f"{const.JOBS}{job_id}.msgpack")


def jobs_prefix(user_uuid: str) -> str:
    return user_key(user_uuid, const.JOBS)


def lock_key_file(user_uuid: str, lock_key: str) -> str:
    return user_key(user_uuid, f"{const.LOCKS}{lock_key}.json")


def index_key(user_uuid: str) -> str:
    return user_key(user_uuid, const.INDEX)


def index_delta_key(user_uuid: str) -> str:
    return user_key(user_uuid, const.INDEX_DELTA)


def index_journal_key(user_uuid: str) -> str:
    return user_key(user_uuid, f"{const.INDEX_JOURNALS}{new_ulid()}.msgpack")


def search_base_prefix(user_uuid: str) -> str:
    return user_key(user_uuid, const.SEARCH_BASE)


def search_segments_prefix(user_uuid: str) -> str:
    return user_key(user_uuid, const.SEARCH_SEGMENTS)


def search_compaction_key(user_uuid: str) -> str:
    return user_key(user_uuid, const.SEARCH_COMPACTION)


def asset_meta_key(user_uuid: str, asset_id: str) -> str:
    return user_key(user_uuid, f"{const.ASSETS_BY_ASSET}{asset_id}/_meta.json")


def asset_object_key(user_uuid: str, visibility: str, note_id: str, asset_id: str, filename: str) -> str:
    zone = const.ASSETS_PUBLIC if visibility == "public" else const.ASSETS_PRIVATE
    return user_key(user_uuid, f"{zone}{note_id}/{asset_id}/{filename}")


def asset_trash_key(user_uuid: str, note_id: str, asset_id: str, filename: str) -> str:
    return user_key(user_uuid, f"{const.ASSETS_TRASH}{note_id}/{asset_id}/{filename}")


def refs_key(user_uuid: str) -> str:
    return user_key(user_uuid, const.ASSETS_REFS)


def publish_key(public_token: str) -> str:
    return f"{const.PUBLINKS}{public_token}.json"


def publish_owner_key(user_uuid: str) -> str:
    return f"{const.PUBLINK_OWNERS}{user_uuid}.json"


def revoke_publink(owner_uuid: str, token: str, now: int | None = None) -> None:
    """同步撤销公开 token：旧 /p/{token} 立即 404，并更新 owner 索引。"""

    if not token:
        return
    now = now or now_ms()
    record, _etag = get_json(publish_key(token), missing_ok=True)
    if isinstance(record, dict) and record.get("status") == const.TARGET_ACTIVE:
        record["status"] = "revoked"
        record["revoked_at"] = now
        put_json(publish_key(token), record, tags={const.TAG_RETENTION_KEY: const.TAG_RETENTION_30D})
    owner_doc, _etag = get_json(publish_owner_key(owner_uuid), missing_ok=True)
    if isinstance(owner_doc, dict):
        changed = False
        for entry in owner_doc.get("tokens") or []:
            if isinstance(entry, dict) and entry.get("token") == token:
                entry["status"] = "revoked"
                changed = True
        if changed:
            owner_doc["updated_at"] = now
            put_json(publish_owner_key(owner_uuid), owner_doc)


def export_single_key(user_uuid: str, note_id: str, ts: str) -> str:
    return f"{const.EXPORTS}{user_uuid}/{note_id}-{ts}.md"


def export_bundle_key(user_uuid: str, job_id: str) -> str:
    return f"{const.EXPORTS}{user_uuid}/{job_id}/bundle.zip"


def export_manifest_key(user_uuid: str, job_id: str) -> str:
    return f"{const.EXPORTS}{user_uuid}/{job_id}/_manifest.json"


def export_prefix(user_uuid: str) -> str:
    return f"{const.EXPORTS}{user_uuid}/"


def registry_key() -> str:
    return const.REGISTRY


def share_inbox_key() -> str:
    return const.SHARE_INBOX


def team_config_key() -> str:
    return const.TEAM_CONFIG


def lock_key(job_type: str, scope: str | None = None) -> str:
    if job_type == "purge_note" or job_type == "purge_notes" or job_type == "purge_dir" or job_type == "purge_all":
        return "trash_ops"
    if job_type == "restore_dir":
        return "trash_ops"
    if job_type == "delete_user":
        return f"delete_user:{scope or ''}"
    if job_type == "visibility_migrate":
        return f"visibility:{scope or ''}"
    if job_type == "move_dir":
        return f"move_dir:{scope_hash(scope or '')}"
    if job_type == "trash_dir":
        return f"trash_dir:{scope_hash(scope or '')}"
    if job_type == "export_dir":
        return f"export_dir:{scope_hash(scope or '')}"
    if job_type == "rebuild_index":
        return "rebuild"
    return f"{job_type}:{scope_hash(scope or '')}"


# ---------------------------------------------------------------------------
# S3 封装
# ---------------------------------------------------------------------------


def _client_error_code(exc: ClientError) -> str:
    return str((getattr(exc, "res" + "ponse", {}).get("Error") or {}).get("Code") or "")


def _is_not_found(exc: ClientError) -> bool:
    code = _client_error_code(exc)
    return code in ("404", "NoSuchKey", "NotFound", "NoSuchBucket") or str(getattr(exc, "res" + "ponse", {}).get("ResponseMetadata", {}).get("HTTPStatusCode")) == "404"


def _is_precondition(exc: ClientError) -> bool:
    code = _client_error_code(exc)
    return code in ("412", "PreconditionFailed") or str(getattr(exc, "res" + "ponse", {}).get("ResponseMetadata", {}).get("HTTPStatusCode")) == "412"


def get_bytes(key: str, missing_ok: bool = False) -> bytes | None:
    try:
        result = s3().get_object(Bucket=bucket(), Key=key)
        return result["Body"].read()
    except ClientError as exc:
        if _is_not_found(exc):
            if missing_ok:
                return None
            raise S3NotFound(key) from exc
        raise


def get_object(key: str, missing_ok: bool = False) -> dict[str, Any] | None:
    try:
        result = s3().get_object(Bucket=bucket(), Key=key)
        body = result["Body"].read()
        return {
            "body": body,
            "etag": result.get("ETag"),
            "content_length": int(result.get("ContentLength") or len(body)),
            "content_type": result.get("ContentType"),
            "metadata": result.get("Metadata") or {},
        }
    except ClientError as exc:
        if _is_not_found(exc):
            if missing_ok:
                return None
            raise S3NotFound(key) from exc
        raise


def head(key: str) -> dict[str, Any] | None:
    try:
        result = s3().head_object(Bucket=bucket(), Key=key)
        return {
            "etag": result.get("ETag"),
            "content_length": int(result.get("ContentLength") or 0),
            "content_type": result.get("ContentType"),
            "last_modified": result.get("LastModified"),
            "metadata": result.get("Metadata") or {},
        }
    except ClientError as exc:
        if _is_not_found(exc):
            return None
        raise


def get_json(key: str, missing_ok: bool = False) -> tuple[Any, str | None] | tuple[None, None]:
    obj = get_object(key, missing_ok=True)
    if obj is None:
        if missing_ok:
            return None, None
        raise S3NotFound(key)
    try:
        value = json.loads(obj["body"].decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ApiError(500, "INTERNAL_ERROR", log_code="INDEX_DAMAGED") from exc
    return value, obj["etag"]


def put_bytes(
    key: str,
    data: bytes,
    content_type: str = const.JSON_CONTENT_TYPE,
    if_match: str | None = None,
    if_none_match: bool = False,
    tags: Mapping[str, str] | None = None,
    cache_control: str | None = None,
    metadata: Mapping[str, str] | None = None,
) -> str | None:
    params: dict[str, Any] = {
        "Bucket": bucket(),
        "Key": key,
        "Body": data,
        "ContentType": content_type,
    }
    if if_match:
        params["IfMatch"] = if_match if if_match.startswith('"') else f'"{if_match}"'
    if if_none_match:
        params["IfNoneMatch"] = "*"
    if tags:
        params["Tagging"] = "&".join(f"{quote(k)}={quote(v)}" for k, v in tags.items())
    if cache_control:
        params["CacheControl"] = cache_control
    if metadata:
        params["Metadata"] = {str(k): str(v) for k, v in metadata.items()}
    try:
        result = s3().put_object(**params)
        return result.get("ETag")
    except ClientError as exc:
        if _is_precondition(exc):
            raise S3Conflict(key) from exc
        raise


def put_json(
    key: str,
    value: Any,
    if_match: str | None = None,
    if_none_match: bool = False,
    tags: Mapping[str, str] | None = None,
    cache_control: str | None = None,
    metadata: Mapping[str, str] | None = None,
) -> str | None:
    data = json.dumps(value, ensure_ascii=False, separators=(",", ":"), default=_json_default).encode("utf-8")
    return put_bytes(key, data, const.JSON_CONTENT_TYPE, if_match, if_none_match, tags, cache_control, metadata)


MSGPACK_CONTENT_TYPE = "application/msgpack"


def _msgpack():
    import msgpack  # type: ignore

    return msgpack


def pack_msgpack(value: Any) -> bytes:
    return _msgpack().packb(value, use_bin_type=True)


def unpack_msgpack(data: bytes) -> Any:
    try:
        return _msgpack().unpackb(data, raw=False, strict_map_key=False)
    except Exception as exc:  # noqa: BLE001
        raise ApiError(500, "INTERNAL_ERROR", log_code="INDEX_DAMAGED") from exc


def get_msgpack(key: str, missing_ok: bool = False) -> tuple[Any, str | None] | tuple[None, None]:
    obj = get_object(key, missing_ok=True)
    if obj is None:
        if missing_ok:
            return None, None
        raise S3NotFound(key)
    return unpack_msgpack(obj["body"]), obj["etag"]


def put_msgpack(
    key: str,
    value: Any,
    if_match: str | None = None,
    if_none_match: bool = False,
    tags: Mapping[str, str] | None = None,
    cache_control: str | None = None,
    metadata: Mapping[str, str] | None = None,
) -> str | None:
    return put_bytes(
        key,
        pack_msgpack(value),
        MSGPACK_CONTENT_TYPE,
        if_match=if_match,
        if_none_match=if_none_match,
        tags=tags,
        cache_control=cache_control,
        metadata=metadata,
    )


def get_doc(key: str, missing_ok: bool = False) -> tuple[Any, str | None] | tuple[None, None]:
    """单文档对象：按扩展名选编解码（`.msgpack` 为 MessagePack，其余 JSON）。"""
    if not key.endswith(".msgpack"):
        return get_json(key, missing_ok=missing_ok)
    return get_msgpack(key, missing_ok=missing_ok)


def put_doc(
    key: str,
    value: Any,
    if_match: str | None = None,
    if_none_match: bool = False,
    tags: Mapping[str, str] | None = None,
    cache_control: str | None = None,
    metadata: Mapping[str, str] | None = None,
) -> str | None:
    if not key.endswith(".msgpack"):
        return put_json(key, value, if_match, if_none_match, tags, cache_control, metadata)
    return put_msgpack(key, value, if_match, if_none_match, tags, cache_control, metadata)


def delete_doc(key: str, missing_ok: bool = True) -> None:
    delete(key, missing_ok=missing_ok)


def exists_doc(key: str) -> bool:
    return head(key) is not None


def read_msgpack_rows(key: str) -> list[dict[str, Any]] | None:
    value, _ = get_msgpack(key, missing_ok=True)
    if value is None:
        return None
    rows = value.get("rows") if isinstance(value, dict) else value
    if not isinstance(rows, list):
        raise ApiError(500, "INTERNAL_ERROR", log_code="INDEX_DAMAGED")
    return [_plain(dict(row)) for row in rows if isinstance(row, Mapping)]


def write_msgpack_rows(
    key: str,
    rows: Sequence[Mapping[str, Any]],
    tags: Mapping[str, str] | None = None,
    if_match: str | None = None,
    if_none_match: bool = False,
) -> str | None:
    return put_msgpack(
        key,
        {"schema_version": const.SCHEMA_VERSION, "rows": [dict(row) for row in rows]},
        if_match=if_match,
        if_none_match=if_none_match,
        tags=tags,
    )


def delete(key: str, missing_ok: bool = True) -> None:
    try:
        s3().delete_object(Bucket=bucket(), Key=key)
    except ClientError as exc:
        if missing_ok and _is_not_found(exc):
            return
        raise


def delete_many(keys: Iterable[str]) -> None:
    unique = list(dict.fromkeys(k for k in keys if k))
    for start in range(0, len(unique), 1000):
        chunk = unique[start : start + 1000]
        if not chunk:
            continue
        s3().delete_objects(Bucket=bucket(), Delete={"Objects": [{"Key": key} for key in chunk], "Quiet": True})


def copy_object(source_key: str, dest_key: str, tags: Mapping[str, str] | None = None) -> None:
    params: dict[str, Any] = {
        "Bucket": bucket(),
        "Key": dest_key,
        "CopySource": {"Bucket": bucket(), "Key": source_key},
        "MetadataDirective": "COPY",
    }
    if tags:
        params["TaggingDirective"] = "REPLACE"
        params["Tagging"] = "&".join(f"{quote(k)}={quote(v)}" for k, v in tags.items())
    s3().copy_object(**params)


def list_prefix(prefix: str, limit: int = const.MAX_LIST_PREFIX) -> list[dict[str, Any]]:
    result: list[dict[str, Any]] = []
    token: str | None = None
    while len(result) < limit:
        kwargs: dict[str, Any] = {"Bucket": bucket(), "Prefix": prefix, "MaxKeys": min(1000, limit - len(result))}
        if token:
            kwargs["ContinuationToken"] = token
        page_result = s3().list_objects_v2(**kwargs)
        for item in page_result.get("Contents") or []:
            result.append(
                {
                    "key": item["Key"],
                    "size": int(item.get("Size") or 0),
                    "etag": item.get("ETag"),
                    "last_modified": item.get("LastModified"),
                }
            )
        if not page_result.get("IsTruncated"):
            break
        token = page_result.get("NextContinuationToken")
    return result


def list_all(prefix: str) -> list[dict[str, Any]]:
    result: list[dict[str, Any]] = []
    token: str | None = None
    while True:
        kwargs: dict[str, Any] = {"Bucket": bucket(), "Prefix": prefix, "MaxKeys": 1000}
        if token:
            kwargs["ContinuationToken"] = token
        page_result = s3().list_objects_v2(**kwargs)
        for item in page_result.get("Contents") or []:
            result.append(
                {
                    "key": item["Key"],
                    "size": int(item.get("Size") or 0),
                    "etag": item.get("ETag"),
                    "last_modified": item.get("LastModified"),
                }
            )
        if not page_result.get("IsTruncated"):
            return result
        token = page_result.get("NextContinuationToken")


def list_common_prefixes(prefix: str) -> list[str]:
    page_result = s3().list_objects_v2(Bucket=bucket(), Prefix=prefix, Delimiter="/")
    return [p.get("Prefix") or "" for p in (page_result.get("CommonPrefixes") or [])]


def presign_get(key: str, expires_sec: int = const.EXPORT_PRESIGN_SEC, filename: str | None = None) -> str:
    params: dict[str, Any] = {"Bucket": bucket(), "Key": key}
    if filename:
        params["ResponseContentDisposition"] = f'attachment; filename="{quote(filename)}"'
    return s3().generate_presigned_url("get_object", Params=params, ExpiresIn=expires_sec)


def presign_put(key: str, content_type: str, expires_sec: int = const.ASSET_PRESIGN_SEC) -> str:
    return s3().generate_presigned_url(
        "put_object",
        Params={"Bucket": bucket(), "Key": key, "ContentType": content_type},
        ExpiresIn=expires_sec,
    )


def cdn_url(key: str) -> str:
    return f"https://{cdn_domain()}/{quote(key, safe='/')}"


def s3_url(key: str) -> str:
    return f"https://{bucket()}.s3.{region()}.amazonaws.com/{quote(key, safe='/')}"


def map_s3(exc: Exception, missing_code: str = "INTERNAL_ERROR", conflict_code: str = "INTERNAL_ERROR") -> ApiError:
    if isinstance(exc, S3NotFound):
        return ApiError(404, missing_code)
    if isinstance(exc, S3Conflict):
        return ApiError(412, conflict_code)
    if isinstance(exc, ClientError) and _is_not_found(exc):
        return ApiError(404, missing_code)
    return ApiError(500, "INTERNAL_ERROR")


# ---------------------------------------------------------------------------
# Parquet
# ---------------------------------------------------------------------------


def _pa():
    import pyarrow as pa  # type: ignore

    return pa


def _pq():
    import pyarrow.parquet as pq  # type: ignore

    return pq


def read_parquet(key: str, columns: Sequence[str] | None = None, missing_ok: bool = False) -> list[dict[str, Any]]:
    data = get_bytes(key, missing_ok=True)
    if data is None:
        if missing_ok:
            return []
        raise S3NotFound(key)
    pq = _pq()
    try:
        if columns:
            # 旧分片/压缩后的分片可能缺列（如 op / snippet）：与文件 schema 取交集，避免整表读失败
            parquet = pq.ParquetFile(io.BytesIO(data))
            available = set(parquet.schema_arrow.names)
            selected = [name for name in columns if name in available]
            if not selected:
                return []
            table = parquet.read(columns=selected)
        else:
            table = pq.read_table(io.BytesIO(data))
    except Exception as exc:  # noqa: BLE001
        raise ApiError(500, "INTERNAL_ERROR", log_code="INDEX_DAMAGED") from exc
    return _plain_rows(table.to_pylist())


def write_parquet(key: str, rows: Sequence[Mapping[str, Any]], schema: Any = None, tags: Mapping[str, str] | None = None, if_match: str | None = None, if_none_match: bool = False) -> str | None:
    pa = _pa()
    pq = _pq()
    if schema is None:
        schema = pa.Table.from_pylist(list(rows)).schema
    table = pa.Table.from_pylist([dict(row) for row in rows], schema=schema)
    table = table.replace_schema_metadata({b"cloudjian.schema_version": b"1"})
    buffer = io.BytesIO()
    pq.write_table(table, buffer, compression="zstd")
    return put_bytes(
        key,
        buffer.getvalue(),
        "application/vnd.apache.parquet",
        if_match=if_match,
        if_none_match=if_none_match,
        tags=tags,
    )


def _plain(value: Any) -> Any:
    if isinstance(value, dict):
        return {k: _plain(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_plain(v) for v in value]
    if hasattr(value, "item"):
        try:
            return value.item()
        except Exception:  # noqa: BLE001
            return value
    return value


def _plain_rows(rows: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    return [_plain(dict(row)) for row in rows]


def _registry_schema() -> Any:
    pa = _pa()
    return pa.schema(
        [
            ("user_uuid", pa.string()),
            ("username", pa.string()),
            ("username_lower", pa.string()),
            ("email", pa.string()),
            ("role", pa.string()),
            ("status", pa.string()),
            ("must_change_password", pa.bool_()),
            ("password_changed_at", pa.int64()),
            ("created_at", pa.int64()),
            ("updated_at", pa.int64()),
            ("last_login_at", pa.int64()),
            ("disabled_at", pa.int64()),
            ("disabled_by", pa.string()),
            ("delete_job_id", pa.string()),
            ("deleted_at", pa.int64()),
        ]
    )


def read_registry() -> list[dict[str, Any]] | None:
    if storage_mode() == const.STORAGE_MODE_DDB:
        return ddbx.scan_registry_rows() or None
    return read_msgpack_rows(const.REGISTRY) or None


def write_registry(rows: Sequence[Mapping[str, Any]]) -> None:
    mode = storage_mode()
    if mode != const.STORAGE_MODE_DDB:
        write_msgpack_rows(const.REGISTRY, rows)
    if mode in (const.STORAGE_MODE_DUAL, const.STORAGE_MODE_DDB):
        keep = {str(row.get("user_uuid") or "") for row in rows}
        existing = {str(row.get("user_uuid") or "") for row in ddbx.scan_registry_rows()}
        for row in rows:
            ddbx.put_registry_row(row)
        for user_uuid in existing - keep:
            if user_uuid:
                ddbx.delete_registry_item(user_uuid)


def registry_row(user_uuid: str) -> dict[str, Any] | None:
    if storage_mode() == const.STORAGE_MODE_DDB:
        return ddbx.get_registry_item(user_uuid)
    rows = read_registry() or []
    for row in rows:
        if row.get("user_uuid") == user_uuid:
            return row
    return None


def registry_by_username(username_lower: str) -> dict[str, Any] | None:
    rows = read_registry() or []
    for row in rows:
        if row.get("username_lower") == username_lower:
            return row
    return None


def client_ip(event: Mapping[str, Any]) -> str | None:
    """取网关看到的来源 IP：payload 2.0 的 requestContext.http.sourceIp，退回 X-Forwarded-For 首段。"""
    ctx = event.get("requestContext") if isinstance(event, Mapping) else None
    http = ctx.get("http") if isinstance(ctx, Mapping) else None
    ip = http.get("sourceIp") if isinstance(http, Mapping) else None
    if not ip:
        headers = event.get("headers") if isinstance(event, Mapping) else None
        if isinstance(headers, Mapping):
            forwarded = headers.get("x-forwarded-for") or headers.get("X-Forwarded-For")
            if forwarded:
                ip = str(forwarded).split(",")[0].strip()
    text = str(ip or "").strip()
    return text[:45] or None


def record_last_login(event: Mapping[str, Any], user_uuid: str, iat_ms: int, ip: str | None = None) -> None:
    """把 AccessToken 的 iat 与来源 IP 记为最近登录。

    iat 前进时写一次；同一 iat 但注册表里还没有 IP 时补写一次（兼容先上时间、后上 IP 的过渡）。
    同一会话的后续请求 iat 不变且已有 IP，不再写。写失败只记日志，不阻断本次请求。
    """
    try:
        if storage_mode() == const.STORAGE_MODE_DDB:
            item = ddbx.get_registry_item(user_uuid)
            if not item:
                return
            last = int(item.get("last_login_at") or 0)
            if last < iat_ms:
                item["last_login_at"] = iat_ms
                item["last_login_ip"] = ip
            elif last == iat_ms and ip and not item.get("last_login_ip"):
                item["last_login_ip"] = ip
            else:
                return
            ddbx.put_registry_row(item)
            attach_log(event, last_login_at=iat_ms, last_login_ip=ip)
            return
        rows = read_registry() or []
        for item in rows:
            if item.get("user_uuid") != user_uuid:
                continue
            last = int(item.get("last_login_at") or 0)
            if last < iat_ms:
                item["last_login_at"] = iat_ms
                item["last_login_ip"] = ip
            elif last == iat_ms and ip and not item.get("last_login_ip"):
                item["last_login_ip"] = ip
            else:
                return
            write_registry(rows)
            attach_log(event, last_login_at=iat_ms, last_login_ip=ip)
            return
    except Exception as exc:  # 最近登录只是展示信息
        attach_log(event, last_login_error=type(exc).__name__)


def _share_inbox_schema() -> Any:
    pa = _pa()
    return pa.schema(
        [
            ("share_id", pa.string()),
            ("owner_uuid", pa.string()),
            ("owner_name", pa.string()),
            ("grantee_uuid", pa.string()),
            ("grantee_name", pa.string()),
            ("target_type", pa.string()),
            ("target_note_id", pa.string()),
            ("target_dir", pa.string()),
            ("level", pa.string()),
            ("status", pa.string()),
            ("created_at", pa.int64()),
            ("updated_at", pa.int64()),
            ("revoked_at", pa.int64()),
        ]
    )


def read_share_inbox(grantee_uuid: str | None = None, missing_ok: bool = True) -> list[dict[str, Any]]:
    if storage_mode() == const.STORAGE_MODE_DDB:
        if grantee_uuid:
            return ddbx.query_shares_by_grantee(grantee_uuid)
        return ddbx.scan_all_shares()
    rows = read_msgpack_rows(const.SHARE_INBOX) or []
    if grantee_uuid is not None:
        rows = [row for row in rows if row.get("grantee_uuid") == grantee_uuid]
    return rows


def write_share_inbox(rows: Sequence[Mapping[str, Any]]) -> None:
    if storage_mode() == const.STORAGE_MODE_DDB:
        return
    write_msgpack_rows(const.SHARE_INBOX, rows)


def index_schema() -> Any:
    pa = _pa()
    return pa.schema(
        [
            ("note_id", pa.string()),
            ("owner_uuid", pa.string()),
            ("title", pa.string()),
            ("slug", pa.string()),
            ("category_path", pa.string()),
            ("tags", pa.list_(pa.string())),
            ("lang", pa.string()),
            ("visibility", pa.string()),
            ("state", pa.string()),
            ("version", pa.int32()),
            ("created_at", pa.int64()),
            ("updated_at", pa.int64()),
            ("trashed_at", pa.int64()),
            ("purge_after", pa.int64()),
            ("size_bytes", pa.int64()),
            ("content_sha256", pa.string()),
            ("has_public_token", pa.bool_()),
            ("active_share_count", pa.int32()),
        ]
    )


def write_empty_index(user_uuid: str) -> None:
    """开号预置 0 行全量索引。

    列表读路径不惰性创建，缺文件即 INDEX_MISSING（01-笔记列表 §4.3）；
    需求 03「开号：笔记本和空索引就绪」要求建号时先落空表，之后写路径只追加 delta。
    """
    write_msgpack_rows(index_key(user_uuid), [])


# ---------------------------------------------------------------------------
# 鉴权
# ---------------------------------------------------------------------------


def auth_guard(
    event: Mapping[str, Any],
    require_admin: bool = False,
    allow_password_change_pending: bool = False,
) -> dict[str, Any]:
    value = claims(event)
    token_use = str(value.get("token_use") or "")
    if token_use != "access":
        raise ApiError(401, "AUTH_WRONG_TOKEN_TYPE")
    user_uuid = str(value.get("sub") or "")
    if not user_uuid:
        raise ApiError(401, "AUTH_WRONG_TOKEN_TYPE")
    row = registry_row(user_uuid)
    if row is None:
        raise ApiError(401, "AUTH_TOKEN_STALE")
    status = str(row.get("status") or "")
    if status in (const.USER_STATUS_DISABLED, const.USER_STATUS_DELETING):
        raise ApiError(403, "ACCOUNT_DISABLED")
    iat_raw = value.get("iat")
    try:
        iat_ms = int(float(iat_raw)) * const.MS_PER_SEC if iat_raw is not None else 0
    except (TypeError, ValueError):
        iat_ms = 0
    changed_at = row.get("password_changed_at")
    if changed_at and iat_ms and iat_ms < int(changed_at):
        raise ApiError(401, "AUTH_TOKEN_STALE")
    if row.get("must_change_password") and not allow_password_change_pending:
        raise ApiError(428, "PASSWORD_CHANGE_REQUIRED")
    if require_admin and str(row.get("role") or "") != "admin":
        raise ApiError(403, "AUTH_FORBIDDEN")
    ip = client_ip(event)
    last_login_at = int(row.get("last_login_at") or 0)
    if iat_ms and (last_login_at < iat_ms or (last_login_at == iat_ms and ip and not row.get("last_login_ip"))):
        record_last_login(event, user_uuid, iat_ms, ip)
    caller = {
        "user_uuid": user_uuid,
        "role": str(row.get("role") or "user"),
        "username": row.get("username"),
        "username_lower": row.get("username_lower"),
        "claims": dict(value),
    }
    if isinstance(event, dict):
        event.setdefault("_cloudjian", {})["caller"] = caller
    return caller


def caller_from(event: Mapping[str, Any]) -> dict[str, Any] | None:
    state = event.get("_cloudjian") if isinstance(event, Mapping) else None
    return state.get("caller") if isinstance(state, dict) else None


def attach_log(event: Mapping[str, Any], **fields: Any) -> None:
    if isinstance(event, dict):
        event.setdefault("_cloudjian", {}).setdefault("log", {}).update(fields)


# ---------------------------------------------------------------------------
# 笔记文档（Frontmatter + Markdown）
# ---------------------------------------------------------------------------

FRONTMATTER_ORDER = (
    "schema_version",
    "note_id",
    "title",
    "slug",
    "category",
    "tags",
    "lang",
    "visibility",
    "public_token",
    "version",
    "created_at",
    "updated_at",
    "updated_by",
    "contributors",
    "content_sha256",
)


def _encode_value(value: Any) -> str:
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return str(value)
    if isinstance(value, list):
        return "[" + ", ".join(_encode_value(item) for item in value) + "]"
    return json.dumps(str(value), ensure_ascii=False)


def render_document(frontmatter: Mapping[str, Any], body: str) -> str:
    lines = ["---"]
    keys = list(FRONTMATTER_ORDER)
    for key in frontmatter.keys():
        if key not in keys:
            keys.append(key)
    for key in keys:
        if key in frontmatter:
            lines.append(f"{key}: {_encode_value(frontmatter[key])}")
    lines.append("---")
    lines.append("")
    return "\n".join(lines) + body


def parse_document(text: str) -> tuple[dict[str, Any], str]:
    if not text.startswith("---"):
        return {}, text
    normalized = text.replace("\r\n", "\n")
    end = normalized.find("\n---", 4)
    if end == -1:
        return {}, text
    raw = normalized[4:end]
    body_start = end + len("\n---")
    if body_start < len(normalized) and normalized[body_start] == "\n":
        body_start += 1
    if body_start < len(normalized) and normalized[body_start] == "\n":
        body_start += 1
    frontmatter: dict[str, Any] = {}
    for line in raw.split("\n"):
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        if ":" not in line:
            continue
        key, raw_value = line.split(":", 1)
        key = key.strip()
        value_text = raw_value.strip()
        frontmatter[key] = _decode_value(value_text)
    return frontmatter, normalized[body_start:]


def _decode_value(value_text: str) -> Any:
    if value_text == "" or value_text == "null" or value_text == "~":
        return None
    if value_text == "true":
        return True
    if value_text == "false":
        return False
    if value_text.startswith("[") and value_text.endswith("]"):
        inner = value_text[1:-1].strip()
        if not inner:
            return []
        try:
            return json.loads(value_text)
        except json.JSONDecodeError:
            return [part.strip() for part in inner.split(",") if part.strip()]
    if re.fullmatch(r"-?\d+", value_text):
        return int(value_text)
    if re.fullmatch(r"-?\d+\.\d+", value_text):
        return float(value_text)
    if value_text.startswith('"'):
        try:
            return json.loads(value_text)
        except json.JSONDecodeError:
            return value_text.strip('"')
    return value_text


def build_frontmatter(
    note_id: str,
    title: str,
    slug: str,
    category_path: str,
    tags: Sequence[str],
    lang: str,
    visibility: str,
    public_token: str | None,
    version: int,
    created_at: int,
    updated_at: int,
    updated_by: str,
    body: str,
    contributors: Sequence[str] | None = None,
) -> dict[str, Any]:
    return {
        "schema_version": const.SCHEMA_VERSION,
        "note_id": note_id,
        "title": title,
        "slug": slug,
        "category": category_path,
        "tags": list(tags),
        "lang": lang,
        "visibility": visibility,
        "public_token": public_token,
        "version": int(version),
        "created_at": int(created_at),
        "updated_at": int(updated_at),
        "updated_by": updated_by,
        "contributors": [str(uid) for uid in (contributors or [updated_by])],
        "content_sha256": sha256_text(body),
    }


def document_from_bytes(data: bytes) -> tuple[dict[str, Any], str]:
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise ApiError(500, "INTERNAL_ERROR") from exc
    return parse_document(text)


# ---------------------------------------------------------------------------
# 笔记定位、权限与共享
# ---------------------------------------------------------------------------


def get_note_map(owner_uuid: str, note_id: str) -> dict[str, Any] | None:
    if storage_mode() == const.STORAGE_MODE_DDB:
        item = ddb.get_note_item(note_id)
        return ddb.note_pointer_from_item(item) if item else None
    value, _ = get_json(note_map_key(owner_uuid, note_id), missing_ok=True)
    return value if isinstance(value, dict) else None


def put_note_map(
    owner_uuid: str,
    note_id: str,
    pointer: Mapping[str, Any],
    if_match: str | None = None,
    if_none_match: bool = False,
) -> None:
    """DDB 模式下 note_map 由笔记项承载，不单独写；dual 仍写 S3。"""
    if storage_mode() == const.STORAGE_MODE_DDB:
        return
    put_json(
        note_map_key(owner_uuid, note_id),
        pointer,
        if_match=if_match,
        if_none_match=if_none_match,
    )


def delete_note_map(owner_uuid: str, note_id: str) -> None:
    if storage_mode() == const.STORAGE_MODE_DDB:
        ddb.delete_note_item(note_id)
        return
    delete(note_map_key(owner_uuid, note_id))


def get_note(owner_uuid: str, note_id: str, missing_ok: bool = True) -> tuple[dict[str, Any], dict[str, Any], str, str, str | None] | None:
    """读指针与正文：返回 (pointer, frontmatter, body, raw_text, etag)。"""

    pointer = get_note_map(owner_uuid, note_id)
    if not pointer or pointer.get("state") != const.TARGET_ACTIVE:
        return None
    obj = get_object(str(pointer.get("key") or ""), missing_ok=True)
    if obj is None:
        return None
    frontmatter, body = document_from_bytes(obj["body"])
    if not frontmatter.get("note_id"):
        frontmatter["note_id"] = note_id
    return pointer, frontmatter, body, obj["body"].decode("utf-8"), obj.get("etag")


def get_trashed_note(owner_uuid: str, note_id: str) -> tuple[dict[str, Any], str, str | None] | None:
    obj = get_object(trash_key(owner_uuid, note_id), missing_ok=True)
    if obj is None:
        return None
    frontmatter, body = document_from_bytes(obj["body"])
    return frontmatter, obj["body"].decode("utf-8"), obj.get("etag")


def note_index_row(owner_uuid: str, pointer: Mapping[str, Any], frontmatter: Mapping[str, Any], size_bytes: int, active_share_count: int = 0, state: str | None = None, trashed_at: int | None = None, has_public_token: bool | None = None) -> dict[str, Any]:
    visibility = str(frontmatter.get("visibility") or "private")
    token = frontmatter.get("public_token")
    category_path = str(frontmatter.get("category") if frontmatter.get("category") is not None else pointer.get("category_path", ""))
    slug = str(frontmatter.get("slug") or pointer.get("slug") or "")
    return {
        "note_id": str(frontmatter.get("note_id") or pointer.get("note_id")),
        "owner_uuid": owner_uuid,
        "title": str(frontmatter.get("title") or const.DEFAULT_SLUG),
        "slug": slug,
        "category_path": category_path,
        "key": str(pointer.get("key") or note_key(owner_uuid, category_path, slug)),
        "tags": list(frontmatter.get("tags") or []),
        "lang": str(frontmatter.get("lang") or "unknown"),
        "visibility": visibility,
        "state": state or const.TARGET_ACTIVE,
        "version": int(frontmatter.get("version") or 1),
        "created_at": int(frontmatter.get("created_at") or 0),
        "updated_at": int(frontmatter.get("updated_at") or 0),
        "trashed_at": trashed_at,
        "purge_after": (int(trashed_at) + const.RETENTION_MS) if trashed_at else None,
        "size_bytes": int(size_bytes),
        "content_sha256": str(frontmatter.get("content_sha256") or ""),
        "has_public_token": bool(token) if has_public_token is None else has_public_token,
        "active_share_count": int(active_share_count),
    }


def list_incoming_shares(grantee_uuid: str) -> list[dict[str, Any]]:
    if storage_mode() == const.STORAGE_MODE_DDB:
        return ddbx.query_shares_by_grantee(grantee_uuid)
    inbox = read_share_inbox(grantee_uuid)
    records: list[dict[str, Any]] = []
    for row in inbox:
        owner = str(row.get("owner_uuid") or "")
        share_id = str(row.get("share_id") or "")
        if not owner or not share_id:
            continue
        record, _ = get_doc(share_key(owner, share_id), missing_ok=True)
        if isinstance(record, dict):
            record = dict(record)
            record["owner_name"] = record.get("owner_name") or row.get("owner_name")
            records.append(record)
    return records


def list_outgoing_shares(owner_uuid: str) -> list[dict[str, Any]]:
    if storage_mode() == const.STORAGE_MODE_DDB:
        return ddbx.query_shares_by_owner(owner_uuid)
    records: list[dict[str, Any]] = []
    for item in list_all(shares_prefix(owner_uuid)):
        key = item["key"]
        if not key.endswith(".msgpack"):
            continue
        record, _ = get_doc(key, missing_ok=True)
        if isinstance(record, dict):
            records.append(record)
    return records


def find_existing_share(
    owner_uuid: str,
    grantee_uuid: str,
    target_type: str,
    target_note_id: str | None,
    target_dir: str | None,
) -> str | None:
    for record in list_outgoing_shares(owner_uuid):
        if record.get("status") != const.TARGET_ACTIVE:
            continue
        if record.get("grantee_uuid") != grantee_uuid or record.get("target_type") != target_type:
            continue
        if target_type == "note" and record.get("target_note_id") == target_note_id:
            return str(record.get("share_id") or "")
        if target_type == "dir" and record.get("target_dir") == target_dir:
            return str(record.get("share_id") or "")
    return None


def get_share_record(owner_uuid: str, share_id: str) -> dict[str, Any] | None:
    if storage_mode() == const.STORAGE_MODE_DDB:
        return ddbx.get_share_record(share_id)
    record, _ = get_doc(share_key(owner_uuid, share_id), missing_ok=True)
    return record if isinstance(record, dict) else None


def find_share(share_id: str) -> dict[str, Any] | None:
    if storage_mode() == const.STORAGE_MODE_DDB:
        return ddbx.get_share_record(share_id)
    for prefix in list_common_prefixes(const.USERS):
        owner = prefix[len(const.USERS) :].rstrip("/")
        if not owner or owner.startswith("_"):
            continue
        record, _ = get_doc(share_key(owner, share_id), missing_ok=True)
        if isinstance(record, dict):
            return record
    return None


def write_share_record(
    record: Mapping[str, Any],
    if_none_match: bool = False,
    ttl: int | None = None,
) -> None:
    mode = storage_mode()
    if mode != const.STORAGE_MODE_DDB:
        put_doc(
            share_key(str(record.get("owner_uuid") or ""), str(record.get("share_id") or "")),
            dict(record),
            if_none_match=if_none_match,
        )
    if mode in (const.STORAGE_MODE_DUAL, const.STORAGE_MODE_DDB):
        ddbx.put_share_record(record, ttl)


def revoke_share_record(record: Mapping[str, Any], revoked_by: str, now: int) -> dict[str, Any]:
    updated = dict(record)
    updated["status"] = "revoked"
    updated["revoked_at"] = now
    updated["revoked_by"] = revoked_by
    updated["updated_at"] = now
    owner_uuid = str(updated.get("owner_uuid") or "")
    mode = storage_mode()
    if mode != const.STORAGE_MODE_DDB:
        put_doc(
            share_key(owner_uuid, str(updated.get("share_id") or "")),
            updated,
            tags={const.TAG_RETENTION_KEY: const.TAG_RETENTION_30D},
        )
        refresh_share_index(owner_uuid)
        mark_inbox_revoked(str(updated.get("share_id") or ""), now)
    if mode in (const.STORAGE_MODE_DUAL, const.STORAGE_MODE_DDB):
        ddbx.put_share_record(updated, ttl=now + const.RETENTION_MS)
    return updated


def find_incoming_shares(caller_uuid: str) -> list[dict[str, Any]]:
    if storage_mode() == const.STORAGE_MODE_DDB:
        return list_incoming_shares(caller_uuid)
    rows = read_share_inbox(caller_uuid)
    if rows:
        return rows
    # 收件箱缺失/尚未收敛时，退化为扫描各用户 shares/（≤100 人规模可接受）。
    try:
        rows = _scan_all_shares_for_grantee(caller_uuid)
    except Exception:  # noqa: BLE001
        rows = []
    return rows


def _scan_all_shares_for_grantee(grantee_uuid: str) -> list[dict[str, Any]]:
    from urllib.parse import unquote  # 局部导入，保持顶层依赖简单

    prefixes = list_common_prefixes(const.USERS)
    rows: list[dict[str, Any]] = []
    for prefix in prefixes:
        owner_uuid = unquote(prefix[len(const.USERS) :].rstrip("/"))
        if not owner_uuid or owner_uuid.startswith("_"):
            continue
        for item in list_all(shares_prefix(owner_uuid)):
            key = item["key"]
            if not key.endswith(".msgpack"):
                continue
            try:
                value, _ = get_doc(key, missing_ok=True)
            except ApiError:
                continue
            if isinstance(value, dict) and value.get("grantee_uuid") == grantee_uuid:
                rows.append(value)
    return rows


def find_note_owner(caller_uuid: str, note_id: str) -> str | None:
    if storage_mode() == const.STORAGE_MODE_DDB:
        item = ddb.get_note_item(note_id)
        owner_uuid = str(item.get("owner_uuid") or "") if item else ""
        return owner_uuid or None
    if head(note_map_key(caller_uuid, note_id)) is not None:
        return caller_uuid
    incoming = find_incoming_shares(caller_uuid)
    note_owners = sorted({row.get("owner_uuid") for row in incoming if row.get("target_type") == "note" and row.get("target_note_id") == note_id and row.get("owner_uuid")})
    dir_owners = sorted({row.get("owner_uuid") for row in incoming if row.get("target_type") == "dir" and row.get("owner_uuid")})
    for owner in note_owners + dir_owners:
        if owner and head(note_map_key(str(owner), note_id)) is not None:
            return str(owner)
    return None


def _share_record_active(owner_uuid: str, share: Mapping[str, Any]) -> bool:
    return str(share.get("status") or "") == const.TARGET_ACTIVE


def share_access_detail(
    caller_uuid: str,
    owner_uuid: str,
    note_id: str,
    category_path: str,
) -> dict[str, Any]:
    """返回命中的共享详情：level / share_id / revoked / target_type / target_dir。

    level=owner 表示本人；None 表示无授权。revoked=True 表示存在匹配但已撤销的共享。
    """
    if caller_uuid == owner_uuid:
        return {"level": "owner", "share_id": None, "revoked": False, "target_type": None, "target_dir": None}
    if storage_mode() == const.STORAGE_MODE_DDB:
        level = None
        share_id = None
        target_type = None
        target_dir = None
        revoked = False
        for record in ddbx.query_shares_by_grantee(caller_uuid):
            if record.get("owner_uuid") != owner_uuid:
                continue
            rtype = record.get("target_type")
            if rtype == "note" and record.get("target_note_id") == note_id:
                matched = True
                rdir = None
            elif rtype == "dir" and record.get("target_dir"):
                rdir = str(record.get("target_dir"))
                matched = category_path == rdir or category_path.startswith(rdir + "/")
            else:
                continue
            if not matched:
                continue
            if record.get("status") == const.TARGET_ACTIVE:
                candidate = str(record.get("level") or "read")
                if candidate == "edit" or level is None:
                    level = "edit" if candidate == "edit" else "read"
                    share_id = str(record.get("share_id") or "")
                    target_type = str(rtype or "") or None
                    target_dir = rdir
            else:
                revoked = True
        return {
            "level": level,
            "share_id": share_id,
            "revoked": revoked,
            "target_type": target_type,
            "target_dir": target_dir,
        }
    level: str | None = None
    share_id: str | None = None
    target_type: str | None = None
    target_dir: str | None = None
    revoked = False
    index, _ = get_doc(shares_index_key(owner_uuid), missing_ok=True)
    items = (index or {}).get("items") if isinstance(index, dict) else None
    if isinstance(items, list):
        for item in items:
            if not isinstance(item, dict):
                continue
            target_type = item.get("target_type")
            if item.get("grantee_uuid") != caller_uuid:
                continue
            matched = False
            if target_type == "note" and item.get("target_note_id") == note_id:
                matched = True
            elif target_type == "dir" and item.get("target_dir"):
                target_dir = str(item.get("target_dir"))
                matched = bool(category_path == target_dir or category_path.startswith(target_dir + "/"))
            if not matched:
                continue
            sid = str(item.get("share_id") or "")
            record, _ = get_doc(share_key(owner_uuid, sid), missing_ok=True) if sid else (None, None)
            if isinstance(record, dict) and record.get("status") == const.TARGET_ACTIVE:
                candidate = str(item.get("level") or record.get("level") or "read")
                if candidate == "edit" or level is None:
                    level = "edit" if candidate == "edit" else "read"
                    share_id = sid
                    target_type = str(item.get("target_type") or record.get("target_type") or "") or None
                    target_dir = str(item.get("target_dir") or record.get("target_dir") or "") or None
            else:
                revoked = True
    if level is None:
        # 收件箱可能保留了已撤销记录，用于区分 403 SHARE_FORBIDDEN / SHARE_REVOKED。
        for row in find_incoming_shares(caller_uuid):
            if row.get("owner_uuid") != owner_uuid or row.get("status") != "revoked":
                continue
            if row.get("target_type") == "note" and row.get("target_note_id") == note_id:
                revoked = True
            elif row.get("target_type") == "dir" and row.get("target_dir"):
                revoked_dir = str(row.get("target_dir"))
                if category_path == revoked_dir or category_path.startswith(revoked_dir + "/"):
                    revoked = True
    return {"level": level, "share_id": share_id, "revoked": revoked, "target_type": target_type, "target_dir": target_dir}


def share_access(
    caller_uuid: str,
    owner_uuid: str,
    note_id: str,
    category_path: str,
) -> tuple[str | None, str | None, bool]:
    detail = share_access_detail(caller_uuid, owner_uuid, note_id, category_path)
    return detail["level"], detail["share_id"], detail["revoked"]


def relative_path_for(category_path: str, detail: Mapping[str, Any]) -> str | None:
    """category_path（owner 绝对路径）→ 相对共享根的一段。

    自己的笔记原样返回；笔记本共享根下为 ""、子笔记本为相对段；
    note 级共享与公开结果没有笔记本上下文，返回 None（与 "" 区分）。
    """

    if detail.get("level") == "owner":
        return category_path
    if detail.get("target_type") == "dir" and detail.get("target_dir"):
        root = str(detail["target_dir"])
        if category_path == root:
            return ""
        if category_path.startswith(root + "/"):
            return category_path[len(root) + 1 :]
    return None


def share_root_name_for(detail: Mapping[str, Any]) -> str | None:
    """共享根层名（target_dir 最后一段）；note 级共享、公开结果、自己的笔记为 None。"""

    if detail.get("target_type") == "dir" and detail.get("target_dir"):
        root = str(detail["target_dir"])
        return root.rsplit("/", 1)[-1] or None
    return None


def require_note_access(
    caller_uuid: str,
    owner_uuid: str,
    note_id: str,
    category_path: str,
    need: str = "read",
    forbidden_code: str = "SHARE_FORBIDDEN",
) -> str:
    level, _share_id, revoked = share_access(caller_uuid, owner_uuid, note_id, category_path)
    if level == "owner":
        return "owner"
    if need == "owner" or (need == "edit" and level != "edit"):
        if revoked:
            raise ApiError(403, "SHARE_REVOKED")
        raise ApiError(403, forbidden_code)
    if level is None:
        if revoked:
            raise ApiError(403, "SHARE_REVOKED")
        raise ApiError(403, forbidden_code)
    return level


def find_dir_share_owner(caller_uuid: str, category_path: str, need_edit: bool = True) -> tuple[str | None, str | None]:
    """共享笔记本写入：返回 (owner_uuid, share_id)。"""

    if storage_mode() == const.STORAGE_MODE_DDB:
        for record in ddbx.query_shares_by_grantee(caller_uuid):
            if record.get("target_type") != "dir" or record.get("status") != const.TARGET_ACTIVE:
                continue
            target_dir = str(record.get("target_dir") or "")
            if not target_dir:
                continue
            if not (category_path == target_dir or category_path.startswith(target_dir + "/")):
                continue
            if need_edit and record.get("level") != "edit":
                continue
            return str(record.get("owner_uuid") or ""), str(record.get("share_id") or "")
        return None, None
    best_owner: str | None = None
    best_share: str | None = None
    for row in find_incoming_shares(caller_uuid):
        if row.get("target_type") != "dir" or row.get("status") != const.TARGET_ACTIVE:
            continue
        target_dir = str(row.get("target_dir") or "")
        if not target_dir:
            continue
        if not (category_path == target_dir or category_path.startswith(target_dir + "/")):
            continue
        if need_edit and row.get("level") != "edit":
            continue
        owner = str(row.get("owner_uuid") or "")
        share = str(row.get("share_id") or "")
        record, _ = get_doc(share_key(owner, share), missing_ok=True) if owner and share else (None, None)
        if isinstance(record, dict) and record.get("status") == const.TARGET_ACTIVE:
            best_owner, best_share = owner, share
            break
    return best_owner, best_share


def refresh_share_index(owner_uuid: str) -> None:
    if storage_mode() == const.STORAGE_MODE_DDB:
        return
    items: list[dict[str, Any]] = []
    for item in list_all(shares_prefix(owner_uuid)):
        key = item["key"]
        if not key.endswith(".msgpack"):
            continue
        record, _ = get_doc(key, missing_ok=True)
        if not isinstance(record, dict) or record.get("status") != const.TARGET_ACTIVE:
            continue
        items.append(
            {
                "share_id": record.get("share_id"),
                "target_type": record.get("target_type"),
                "target_note_id": record.get("target_note_id"),
                "target_dir": record.get("target_dir"),
                "level": record.get("level"),
                "grantee_uuid": record.get("grantee_uuid"),
                "status": const.TARGET_ACTIVE,
            }
        )
    put_doc(
        shares_index_key(owner_uuid),
        {"schema_version": const.SCHEMA_VERSION, "updated_at": now_ms(), "items": items},
    )


def upsert_share_inbox(row: Mapping[str, Any]) -> None:
    if storage_mode() == const.STORAGE_MODE_DDB:
        return
    rows = read_share_inbox()
    target = str(row.get("share_id") or "")
    updated: list[dict[str, Any]] = []
    replaced = False
    for existing in rows:
        if target and existing.get("share_id") == target:
            updated.append(dict(row))
            replaced = True
        else:
            updated.append(existing)
    if not replaced:
        updated.append(dict(row))
    write_share_inbox(updated)


def mark_inbox_revoked(share_id: str, revoked_at: int) -> None:
    if storage_mode() == const.STORAGE_MODE_DDB:
        return
    rows = read_share_inbox()
    changed = False
    for row in rows:
        if row.get("share_id") == share_id:
            row["status"] = "revoked"
            row["revoked_at"] = revoked_at
            row["updated_at"] = revoked_at
            changed = True
    if changed:
        write_share_inbox(rows)


# ---------------------------------------------------------------------------
# 笔记本
# ---------------------------------------------------------------------------


def dir_exists(owner_uuid: str, category_path: str) -> bool:
    if not category_path:
        return True
    if storage_mode() == const.STORAGE_MODE_DDB:
        item = ddbx.get_dir_item(owner_uuid, category_path)
        return bool(item and item.get("state") == const.TARGET_ACTIVE)
    return head(dir_meta_key(owner_uuid, category_path)) is not None


def dir_meta(owner_uuid: str, category_path: str) -> tuple[dict[str, Any] | None, str | None]:
    if storage_mode() == const.STORAGE_MODE_DDB:
        item = ddbx.get_dir_item(owner_uuid, category_path)
        if not item:
            return None, None
        meta = ddbx.dir_meta_from_item(item)
        return meta, str(meta.get("updated_at") or "")
    value, etag = get_json(dir_meta_key(owner_uuid, category_path), missing_ok=True)
    return (value if isinstance(value, dict) else None), etag


def list_dir_metas(owner_uuid: str, category_path: str = "") -> list[dict[str, Any]]:
    if storage_mode() == const.STORAGE_MODE_DDB:
        return ddbx.query_child_dirs(owner_uuid, category_path)
    prefix = notes_prefix(owner_uuid, category_path)
    result: list[dict[str, Any]] = []
    for item in list_all(prefix):
        key = item["key"]
        if not key.endswith("/" + const.DIR_META) and not (category_path == "" and key.endswith(const.NOTES + const.DIR_META)):
            continue
        value, _ = get_json(key, missing_ok=True)
        if isinstance(value, dict):
            result.append(value)
    return result


def list_dir_meta_paths(owner_uuid: str, category_path: str = "") -> dict[str, int]:
    """只列 `.dir_meta.json` 的路径与最后修改时间，不逐个 GET。"""
    if storage_mode() == const.STORAGE_MODE_DDB:
        return {
            str(meta.get("path") or ""): int(meta.get("updated_at") or 0)
            for meta in ddbx.query_child_dirs(owner_uuid, category_path)
            if meta.get("path")
        }
    prefix = notes_prefix(owner_uuid, category_path)
    base_len = len(user_key(owner_uuid, const.NOTES))
    suffix = "/" + const.DIR_META
    paths: dict[str, int] = {}
    for item in list_all(prefix):
        key = item["key"]
        if not key.endswith(suffix):
            continue
        path = key[base_len : -len(suffix)]
        if not path:
            continue
        modified = item.get("last_modified")
        paths[path] = int(modified.timestamp() * 1000) if modified else 0
    return paths


def write_dir_meta(
    owner_uuid: str,
    category_path: str,
    meta: Mapping[str, Any],
    if_none_match: bool = False,
    if_match: str | None = None,
) -> str | None:
    mode = storage_mode()
    new_etag: str | None = None
    if mode != const.STORAGE_MODE_DDB:
        new_etag = put_json(
            dir_meta_key(owner_uuid, category_path),
            dict(meta),
            if_none_match=if_none_match,
            if_match=if_match,
        )
    if mode in (const.STORAGE_MODE_DUAL, const.STORAGE_MODE_DDB):
        expected = int(if_match) if if_match and str(if_match).isdigit() else None
        ok = ddbx.put_dir_meta(
            owner_uuid,
            meta,
            if_none_match=if_none_match,
            expected_updated_at=expected,
        )
        if not ok:
            raise S3Conflict("dir meta conflict")
        new_etag = str(meta.get("updated_at") or "")
    return new_etag


def delete_dir_meta(owner_uuid: str, category_path: str) -> None:
    mode = storage_mode()
    if mode != const.STORAGE_MODE_DDB:
        delete(dir_meta_key(owner_uuid, category_path))
    if mode in (const.STORAGE_MODE_DUAL, const.STORAGE_MODE_DDB):
        ddbx.delete_dir_item(owner_uuid, category_path)


def ensure_ancestor_dirs(owner_uuid: str, category_path: str, created_by: str | None = None) -> None:
    if storage_mode() not in (const.STORAGE_MODE_DUAL, const.STORAGE_MODE_DDB) or not category_path:
        return
    now = now_ms()
    for ancestor in ancestor_paths(category_path):
        if dir_exists(owner_uuid, ancestor):
            continue
        meta = {
            "schema_version": const.SCHEMA_VERSION,
            "path": ancestor,
            "name": ancestor.rsplit("/", 1)[-1],
            "description": None,
            "created_at": now,
            "updated_at": now,
            "created_by": created_by or owner_uuid,
            "shared_with": None,
        }
        try:
            write_dir_meta(owner_uuid, ancestor, meta, if_none_match=True)
        except S3Conflict:
            pass


def ensure_unique_slug(owner_uuid: str, category_path: str, title: str) -> str:
    base = slugify(title)
    for attempt in range(const.MAX_SLUG_RETRIES + 1):
        slug = base if attempt == 0 else f"{base[: const.MAX_SEGMENT_LEN - len(str(attempt)) - 1]}-{attempt}"
        if head(note_key(owner_uuid, category_path, slug)) is None:
            return slug
    raise ApiError(409, "JOB_RUNNING", "同名笔记过多，请稍后再试", log_code="SLUG_EXHAUSTED")


def ensure_unique_name(owner_uuid: str, parent_path: str, base_name: str, is_dir: bool) -> str:
    suffix_base = base_name
    for attempt in range(const.MAX_SLUG_RETRIES + 1):
        name = suffix_base if attempt == 0 else f"{suffix_base[: const.MAX_SEGMENT_LEN - len(str(attempt)) - 1]}-{attempt}"
        candidate = f"{parent_path}/{name}" if parent_path else name
        if is_dir:
            exists = dir_exists(owner_uuid, candidate)
        else:
            exists = head(note_key(owner_uuid, parent_path, name)) is not None
        if not exists:
            return name
    raise ApiError(409, "DIR_EXISTS")


# ---------------------------------------------------------------------------
# 索引
# ---------------------------------------------------------------------------


def read_index_rows(user_uuid: str, columns: Sequence[str] | None = None, missing_ok: bool = False) -> dict[str, dict[str, Any]]:
    if storage_mode() == const.STORAGE_MODE_DDB:
        rows: dict[str, dict[str, Any]] = {}
        for item in ddb.query_all_notes(user_uuid):
            note_id = str(item.get("note_id") or "")
            if note_id:
                rows[note_id] = ddb.note_row_from_item(item)
        return rows
    full = read_msgpack_rows(index_key(user_uuid))
    if full is None:
        if missing_ok:
            full = []
        else:
            raise ApiError(500, "INTERNAL_ERROR", log_code="INDEX_MISSING")
    rows = {str(row.get("note_id")): row for row in full if row.get("note_id")}
    delta_obj, _ = get_doc(index_delta_key(user_uuid), missing_ok=True)
    if delta_obj is None:
        return rows
    if not isinstance(delta_obj, dict) or not isinstance(delta_obj.get("rows"), dict):
        journals = list_all(user_key(user_uuid, const.INDEX_JOURNALS))
        for item in journals:
            value, _ = get_doc(item["key"], missing_ok=True)
            if isinstance(value, dict):
                journal_row = value.get("row") if isinstance(value.get("row"), dict) else value
                note_id = str(journal_row.get("note_id") or "")
                if note_id:
                    if journal_row.get("state") == const.TARGET_DELETED:
                        rows.pop(note_id, None)
                    else:
                        rows[note_id] = journal_row
        return rows
    delta_rows = delta_obj.get("rows") or {}
    if len(delta_rows) > 2000:
        print(json.dumps({"level": "WARN", "event": "index_delta_large", "rows": len(delta_rows)}, ensure_ascii=False))
    for note_id, row in delta_rows.items():
        if not isinstance(row, dict):
            continue
        if row.get("state") == const.TARGET_DELETED:
            rows.pop(str(note_id), None)
        else:
            rows[str(note_id)] = row
    return rows


def _append_index_row_s3(user_uuid: str, row: Mapping[str, Any]) -> None:
    key = index_delta_key(user_uuid)
    note_id = str(row.get("note_id") or "")
    if not note_id:
        return
    for _ in range(2):
        delta, etag = get_doc(key, missing_ok=True)
        if not isinstance(delta, dict) or not isinstance(delta.get("rows"), dict):
            delta = {"schema_version": const.SCHEMA_VERSION, "updated_at": now_ms(), "rows": {}}
            etag = None
        delta["rows"][note_id] = dict(row)
        delta["updated_at"] = now_ms()
        delta["schema_version"] = const.SCHEMA_VERSION
        try:
            put_doc(key, delta, if_match=etag, if_none_match=etag is None)
            return
        except S3Conflict:
            put_doc(
                index_journal_key(user_uuid),
                {"schema_version": const.SCHEMA_VERSION, "updated_at": now_ms(), "row": dict(row)},
                if_none_match=True,
            )
            return
    put_doc(
        index_journal_key(user_uuid),
        {"schema_version": const.SCHEMA_VERSION, "updated_at": now_ms(), "row": dict(row)},
        if_none_match=True,
    )


def append_index_row(user_uuid: str, row: Mapping[str, Any]) -> None:
    """s3：写 index delta；dual：S3 + DynamoDB；ddb：只写 DynamoDB。"""
    mode = storage_mode()
    if mode == const.STORAGE_MODE_DDB:
        ddb.put_note_row(row)
        return
    _append_index_row_s3(user_uuid, row)
    if mode == const.STORAGE_MODE_DUAL:
        ddb.put_note_row(row)


def write_index_rows_to_ddb(rows: Iterable[Mapping[str, Any]]) -> None:
    if storage_mode() not in (const.STORAGE_MODE_DUAL, const.STORAGE_MODE_DDB):
        return
    for row in rows:
        ddb.put_note_row(row)


def clear_ddb_notes(owner_uuid: str) -> None:
    if storage_mode() not in (const.STORAGE_MODE_DUAL, const.STORAGE_MODE_DDB):
        return
    ddb.delete_notes_for_owner(owner_uuid)


def get_note_row(owner_uuid: str, note_id: str) -> dict[str, Any]:
    """单篇索引行；DynamoDB 模式走 GetItem，避免为一行读整份索引。"""
    if storage_mode() == const.STORAGE_MODE_DDB:
        item = ddb.get_note_item(note_id)
        if not item or str(item.get("owner_uuid") or "") != owner_uuid:
            return {}
        return ddb.note_row_from_item(item)
    return read_index_rows(owner_uuid, missing_ok=True).get(note_id, {})


def list_note_page(
    owner_uuid: str,
    category_path: str,
    all_flag: bool,
    sort: str,
    tag: str | None,
    page: int,
    page_size: int,
) -> tuple[list[dict[str, Any]], bool, int] | None:
    """DynamoDB 默认 updated 分页：Query Limit，第 1 页只读 page_size 条。

    其它排序/标签过滤返回 None，由 handler 回退到原有读全量路径。
    """
    if storage_mode() != const.STORAGE_MODE_DDB or sort != "updated" or tag is not None:
        return None
    target = page * page_size + 1
    rows: list[dict[str, Any]] = []
    start: Mapping[str, Any] | None = None
    for _ in range(50):
        remaining = target - len(rows)
        if remaining <= 0:
            break
        items, start = ddb.query_notes(
            owner_uuid,
            None if all_flag else category_path,
            remaining,
            start,
        )
        for item in items:
            if str(item.get("state") or "") != const.TARGET_ACTIVE:
                continue
            rows.append(ddb.note_row_from_item(item))
        if not start:
            break
    offset = (page - 1) * page_size
    page_rows = rows[offset : offset + page_size]
    has_more = len(rows) > page * page_size
    return page_rows, has_more, len(rows)


def mark_index_deleted(user_uuid: str, note_id: str) -> None:
    row = {"note_id": note_id, "owner_uuid": user_uuid, "state": const.TARGET_DELETED, "updated_at": now_ms()}
    append_index_row(user_uuid, row)


# ---------------------------------------------------------------------------
# 任务与锁
# ---------------------------------------------------------------------------


def create_job(owner_uuid: str, job_type: str, scope: Mapping[str, Any], total: int, result: Mapping[str, Any] | None = None) -> dict[str, Any]:
    job_id = new_ulid()
    created = now_ms()
    job = {
        "schema_version": const.SCHEMA_VERSION,
        "job_id": job_id,
        "type": job_type,
        "owner_uuid": owner_uuid,
        "status": const.JOB_STATUS_RUNNING,
        "progress": 0,
        "total": int(total),
        "cursor": None,
        "scope": dict(scope),
        "error": None,
        "result": dict(result or {}),
        "created_at": created,
        "updated_at": created,
        "expires_at": created + const.JOB_EXPIRES_MS,
        "completed_at": None,
    }
    mode = storage_mode()
    if mode != const.STORAGE_MODE_DDB:
        put_doc(job_key(owner_uuid, job_id), job, if_none_match=True, tags={const.TAG_RETENTION_KEY: const.TAG_RETENTION_30D})
    if mode in (const.STORAGE_MODE_DUAL, const.STORAGE_MODE_DDB):
        ddbx.put_job_doc(job)
    return job


def get_job(owner_uuid: str, job_id: str) -> dict[str, Any] | None:
    if storage_mode() == const.STORAGE_MODE_DDB:
        return ddbx.get_job_doc(job_id)
    value, _ = get_doc(job_key(owner_uuid, job_id), missing_ok=True)
    return value if isinstance(value, dict) else None


def update_job(owner_uuid: str, job: Mapping[str, Any], **fields: Any) -> dict[str, Any]:
    current = get_job(owner_uuid, str(job.get("job_id")))
    if current is None:
        current = dict(job)
    current.update(fields)
    current["updated_at"] = now_ms()
    mode = storage_mode()
    if mode != const.STORAGE_MODE_DDB:
        put_doc(job_key(owner_uuid, str(current.get("job_id"))), current, tags={const.TAG_RETENTION_KEY: const.TAG_RETENTION_30D})
    if mode in (const.STORAGE_MODE_DUAL, const.STORAGE_MODE_DDB):
        ddbx.put_job_doc(current)
    return current


def delete_job(owner_uuid: str, job_id: str) -> None:
    mode = storage_mode()
    if mode != const.STORAGE_MODE_DDB:
        delete_doc(job_key(owner_uuid, job_id))
    if mode in (const.STORAGE_MODE_DUAL, const.STORAGE_MODE_DDB):
        ddbx.delete_job_doc(job_id)


def invoke_job_worker(job_id: str, reason: str = "start", owner_uuid: str | None = None) -> None:
    payload_obj = {"job_id": job_id, "reason": reason}
    if owner_uuid:
        payload_obj["user_uuid"] = owner_uuid
    payload = json.dumps(payload_obj, ensure_ascii=False).encode("utf-8")
    lambda_client().invoke(
        FunctionName=jobs_worker_function(),
        InvocationType="Event",
        Payload=payload,
        Qualifier=lambda_alias(),
    )


def acquire_lock(owner_uuid: str, lock_key_value: str, job_id: str) -> str | None:
    if storage_mode() != const.STORAGE_MODE_S3:
        existing = ddbx.acquire_lock(
            f"{owner_uuid}:{lock_key_value}",
            {"job_id": job_id},
            const.LOCK_TTL_SEC,
        )
        if existing is None:
            return None
        job = existing.get("job") if isinstance(existing.get("job"), dict) else {}
        return str(job.get("job_id") or "unknown")
    """成功获取返回 None；已被占用返回现有 job_id。"""

    key = lock_key_file(owner_uuid, lock_key_value)
    now = now_ms()
    existing, _ = get_json(key, missing_ok=True)
    if isinstance(existing, dict):
        acquired_at = int(existing.get("acquired_at") or 0)
        ttl = int(existing.get("ttl_sec") or const.LOCK_TTL_SEC) * const.MS_PER_SEC
        if acquired_at + ttl > now:
            return str(existing.get("job_id") or "unknown")
        delete(key)
    try:
        put_json(
            key,
            {
                "schema_version": const.SCHEMA_VERSION,
                "lock_key": lock_key_value,
                "job_id": job_id,
                "acquired_at": now,
                "ttl_sec": const.LOCK_TTL_SEC,
            },
            if_none_match=True,
            tags={const.TAG_RETENTION_KEY: const.TAG_RETENTION_30D},
        )
        return None
    except S3Conflict:
        existing, _ = get_json(key, missing_ok=True)
        if isinstance(existing, dict):
            return str(existing.get("job_id") or "unknown")
        return "unknown"


def release_lock(owner_uuid: str, lock_key_value: str, job_id: str | None = None) -> None:
    if storage_mode() != const.STORAGE_MODE_S3:
        ddbx.release_lock(f"{owner_uuid}:{lock_key_value}", str(job_id or ""))
        return
    key = lock_key_file(owner_uuid, lock_key_value)
    if job_id:
        existing, _ = get_json(key, missing_ok=True)
        if isinstance(existing, dict) and existing.get("job_id") != job_id:
            return
    delete(key)


def find_lock(owner_uuid: str, lock_key_value: str) -> dict[str, Any] | None:
    if storage_mode() != const.STORAGE_MODE_S3:
        lock = ddbx.get_lock(f"{owner_uuid}:{lock_key_value}")
        if not lock:
            return None
        if int(lock.get("expires_at") or 0) <= now_ms():
            return None
        job_id = str((lock.get("job") or {}).get("job_id") or "")
        job = get_job(owner_uuid, job_id) if job_id else None
        return {"lock": lock, "job": job}
    existing, _ = get_json(lock_key_file(owner_uuid, lock_key_value), missing_ok=True)
    if not isinstance(existing, dict):
        return None
    acquired_at = int(existing.get("acquired_at") or 0)
    ttl = int(existing.get("ttl_sec") or const.LOCK_TTL_SEC) * const.MS_PER_SEC
    if acquired_at + ttl <= now_ms():
        return None
    job = get_job(owner_uuid, str(existing.get("job_id") or ""))
    return {"lock": existing, "job": job}


def ancestor_paths(category_path: str) -> list[str]:
    if not category_path:
        return []
    parts = category_path.split("/")
    return ["/".join(parts[:i]) for i in range(1, len(parts) + 1)]


def dir_job_conflict(owner_uuid: str, category_path: str, include_self: bool = True) -> dict[str, Any] | None:
    paths = ancestor_paths(category_path)
    if not include_self and paths:
        paths = paths[:-1]
    for path in paths:
        for job_type in ("move_dir", "trash_dir"):
            found = find_lock(owner_uuid, lock_key(job_type, path))
            if found:
                return found
    return None


def note_job_conflict(owner_uuid: str, note_id: str) -> dict[str, Any] | None:
    found = find_lock(owner_uuid, lock_key("visibility_migrate", note_id))
    if found:
        return found
    purge = find_lock(owner_uuid, "trash_ops")
    if purge:
        job = purge.get("job") or {}
        note_ids = ((job.get("scope") or {}).get("note_ids") or [])
        if note_id in note_ids or job.get("type") in ("purge_all", "purge_dir"):
            return purge
        if job.get("type") in ("purge_note", "purge_notes"):
            return purge
    return None


def job_running_error(found: Mapping[str, Any]) -> ApiError:
    job = found.get("job") or {}
    message = const.ERRORS["JOB_RUNNING"][1]
    return ApiError(409, "JOB_RUNNING", message, headers={"X-Job-Id": str(job.get("job_id") or "")}, log_code="JOB_RUNNING")


def require_no_job(owner_uuid: str, note_id: str | None = None, category_path: str | None = None) -> None:
    found = None
    if note_id:
        found = note_job_conflict(owner_uuid, note_id)
    if found is None and category_path is not None:
        found = dir_job_conflict(owner_uuid, category_path)
    if found:
        raise job_running_error(found)


# ---------------------------------------------------------------------------
# 版本
# ---------------------------------------------------------------------------


def list_versions(owner_uuid: str, note_id: str) -> list[dict[str, Any]]:
    prefix = versions_prefix(owner_uuid, note_id)
    items: list[dict[str, Any]] = []
    for item in list_prefix(prefix, limit=const.MAX_VERSIONS + 10):
        key = item["key"]
        name = key.rsplit("/", 1)[-1]
        if not name.endswith(".md"):
            continue
        ts = name[:-3]
        if not is_ts(ts):
            continue
        items.append({"ts": ts, "size": item["size"], "created_at": int(ts)})
    items.sort(key=lambda row: row["ts"], reverse=True)
    return items


def version_snapshot_key(owner_uuid: str, note_id: str, now: int) -> tuple[str | None, bool]:
    """返回 (ts, 是否新增)。10 分钟窗口内复用最新 ts；到 50 条上限返回 (None, False)。"""

    versions = list_versions(owner_uuid, note_id)
    if versions:
        latest = versions[0]["ts"]
        latest_ms = int(latest)
        if now - latest_ms < const.VERSION_MERGE_WINDOW_MS:
            return latest, False
        if len(versions) >= const.MAX_VERSIONS:
            return None, False
        candidate = max(now, latest_ms + 1)
        return ts13(candidate), True
    return ts13(now), True


def save_version_snapshot(owner_uuid: str, note_id: str, document_text: str, now: int | None = None) -> tuple[bool, str | None]:
    ts, is_new = version_snapshot_key(owner_uuid, note_id, now or now_ms())
    if ts is None:
        return False, None
    put_bytes(
        version_key(owner_uuid, note_id, ts),
        document_text.encode("utf-8"),
        const.MARKDOWN_CONTENT_TYPE,
        tags={const.TAG_RETENTION_KEY: const.TAG_RETENTION_30D},
        cache_control="private, no-store",
        if_none_match=is_new,
    )
    return True, ts


# ---------------------------------------------------------------------------
# 图片
# ---------------------------------------------------------------------------


def read_refs(owner_uuid: str) -> dict[str, Any]:
    value, _ = get_doc(refs_key(owner_uuid), missing_ok=True)
    if isinstance(value, dict) and isinstance(value.get("refs"), dict):
        return value
    return {"schema_version": const.SCHEMA_VERSION, "updated_at": now_ms(), "refs": {}}


def write_refs(owner_uuid: str, refs: Mapping[str, Any]) -> None:
    put_doc(refs_key(owner_uuid), dict(refs))


def ref_note_ids(owner_uuid: str, asset_id: str, refs: Mapping[str, Any] | None = None) -> list[str]:
    data = refs if refs is not None else read_refs(owner_uuid)
    value = (data.get("refs") or {}).get(asset_id)
    return [str(v) for v in value] if isinstance(value, list) else []


_ASSET_PLACEHOLDER_RE = re.compile(r"asset://([0-9A-HJKMNP-TV-Z]{26})")


def asset_placeholders(content: str) -> list[str]:
    return _ASSET_PLACEHOLDER_RE.findall(content or "")


def replace_asset_placeholders(content: str, resolver: Callable[[str], str | None]) -> str:
    def _replace(match: re.Match[str]) -> str:
        asset_id = match.group(1)
        url = resolver(asset_id)
        return url if url else match.group(0)

    return _ASSET_PLACEHOLDER_RE.sub(_replace, content or "")


def asset_meta(owner_uuid: str, asset_id: str) -> tuple[dict[str, Any] | None, str | None]:
    value, etag = get_json(asset_meta_key(owner_uuid, asset_id), missing_ok=True)
    return (value if isinstance(value, dict) else None), etag


def asset_public_url(owner_uuid: str, meta: Mapping[str, Any]) -> str | None:
    storage_key = str(meta.get("storage_key") or "")
    if not storage_key.startswith(user_key(owner_uuid, const.ASSETS_PUBLIC)):
        return None
    return cdn_url(storage_key)


def asset_url_for_meta(owner_uuid: str, meta: Mapping[str, Any]) -> str:
    visibility = str(meta.get("visibility") or "private")
    storage_key = str(meta.get("storage_key") or "")
    if visibility == "public":
        return cdn_url(storage_key)
    return presign_get(storage_key, const.ASSET_PRESIGN_SEC)


def asset_key_matches(owner_uuid: str, note_id: str, asset_id: str, filename: str, key: str, visibility: str) -> bool:
    expected = asset_object_key(owner_uuid, visibility, note_id, asset_id, filename)
    return key == expected


# ---------------------------------------------------------------------------
# 团队配置 / 个人设置
# ---------------------------------------------------------------------------


def get_team_config(missing_ok: bool = True) -> tuple[dict[str, Any] | None, str | None]:
    if storage_mode() == const.STORAGE_MODE_DDB:
        config = ddbx.get_team_config_item()
        etag = str(config.get("version")) if config and config.get("version") is not None else None
        return config, etag
    value, etag = get_json(const.TEAM_CONFIG, missing_ok=True)
    return (value if isinstance(value, dict) else None), etag


def write_team_config(
    config: Mapping[str, Any],
    if_match: str | None = None,
    if_none_match: bool = False,
    expected_version: int | None = None,
) -> str | None:
    mode = storage_mode()
    new_etag: str | None = None
    if mode != const.STORAGE_MODE_DDB:
        new_etag = put_json(
            team_config_key(),
            dict(config),
            if_match=if_match,
            if_none_match=if_none_match,
        )
    if mode in (const.STORAGE_MODE_DUAL, const.STORAGE_MODE_DDB):
        ok = ddbx.put_team_config_item(config, expected_version)
        if not ok:
            raise S3Conflict("team config version conflict")
        if config.get("version") is not None:
            new_etag = str(config.get("version"))
    return new_etag


def default_visibility() -> tuple[str, bool]:
    config, _ = get_team_config()
    if not config:
        return "private", False
    visibility = str(config.get("default_note_visibility") or "private")
    force_private = bool(config.get("force_private"))
    if visibility not in const.VISIBILITIES:
        visibility = "private"
    return visibility, force_private


def get_profile(owner_uuid: str) -> tuple[dict[str, Any] | None, str | None]:
    if storage_mode() == const.STORAGE_MODE_DDB:
        profile = ddbx.get_profile_item(owner_uuid)
        etag = str(profile.get("version")) if profile and profile.get("version") is not None else None
        return profile, etag
    value, etag = get_json(profile_key(owner_uuid), missing_ok=True)
    return (value if isinstance(value, dict) else None), etag


def write_profile(
    owner_uuid: str,
    profile: Mapping[str, Any],
    if_match: str | None = None,
    if_none_match: bool = False,
    expected_version: int | None = None,
) -> str | None:
    mode = storage_mode()
    new_etag: str | None = None
    if mode != const.STORAGE_MODE_DDB:
        new_etag = put_json(
            profile_key(owner_uuid),
            dict(profile),
            if_match=if_match,
            if_none_match=if_none_match,
        )
    if mode in (const.STORAGE_MODE_DUAL, const.STORAGE_MODE_DDB):
        ok = ddbx.put_profile_item(owner_uuid, profile, expected_version)
        if not ok:
            raise S3Conflict("profile version conflict")
        if profile.get("version") is not None:
            new_etag = str(profile.get("version"))
    return new_etag


_PROFILE_DEFAULTS = {
    "ui_lang": "zh-CN",
    "tz": "Asia/Tokyo",
    "theme": "light",
    "editor_mode": "ir",
    "list_sort": "updated",
    "page_size": 20,
    "avatar": None,
}


def profile_defaults() -> dict[str, Any]:
    return dict(_PROFILE_DEFAULTS)


# ---------------------------------------------------------------------------
# 日志
# ---------------------------------------------------------------------------


def log_access(
    route_key: str,
    status: int,
    error_code: str | None = None,
    caller: Mapping[str, Any] | None = None,
    request_id: str | None = None,
    elapsed_ms: int = 0,
    extra: Mapping[str, Any] | None = None,
) -> None:
    line: dict[str, Any] = {
        "level": "ERROR" if status >= 500 else ("WARN" if status >= 400 else "INFO"),
        "route_key": route_key,
        "status": int(status),
        "error_code": None if status < 400 else error_code,
        "request_id": request_id or "",
        "ms": int(elapsed_ms),
        "user_uuid": (str(caller.get("user_uuid") or "")[:8] if caller else None),
    }
    if extra:
        for key, value in extra.items():
            if key not in line and value is not None:
                line[key] = value
    print(json.dumps(line, ensure_ascii=False, default=_json_default))


def log_audit(event: str, actor: str, target: Mapping[str, Any] | str | None, result: str) -> None:
    print(
        json.dumps(
            {
                "level": "INFO",
                "event": event,
                "actor": actor,
                "target": target,
                "result": result,
                "at": iso_now(),
            },
            ensure_ascii=False,
            default=_json_default,
        )
    )


# ---------------------------------------------------------------------------
# 搜索索引（search/base + search/segments，写入方见 docs/backend 02 §3）
# ---------------------------------------------------------------------------

SEARCH_FIELD_WEIGHTS = {"title": 3, "tag": 2, "body": 1}
SEARCH_SEGMENT_LIMIT = 500
# 查询期列裁剪：倒排分片只取打分与删除所需的列，避免整表读入 snippet 等大字段
SEARCH_READ_COLUMNS = ("term", "note_id", "field", "op", "tf", "snippet")
PUBLIC_SEARCH_READ_COLUMNS = ("term", "note_id", "field", "op", "tf")
SEARCH_BASE_SHARDS = 64
SEARCH_SNIPPET_LEN = 160
_CJK_RUN_RE = re.compile(r"[぀-ヿ㐀-鿿豈-﫿가-힯]+")
_ASCII_RUN_RE = re.compile(r"[a-z0-9]+")


def search_shard(term: str) -> int:
    return int(hashlib.sha1(term.encode("utf-8")).hexdigest()[:2], 16) % SEARCH_BASE_SHARDS


def search_base_key(user_uuid: str, shard: int) -> str:
    return user_key(user_uuid, f"{const.SEARCH_BASE}{shard:02d}.parquet")


def search_segment_key(user_uuid: str) -> str:
    return user_key(user_uuid, f"{const.SEARCH_SEGMENTS}{new_ulid()}.parquet")


def tokenize(text: str, unique: bool = False) -> list[str]:
    """ASCII 整词 + CJK 二字组（bigram），写读两端同一口径。"""

    if not text:
        return []
    normalized = normalize_text(str(text)).lower().replace("　", " ")
    terms: list[str] = []
    for match in _ASCII_RUN_RE.finditer(normalized):
        terms.append(match.group(0))
    for match in _CJK_RUN_RE.finditer(normalized):
        run = match.group(0)
        if len(run) == 1:
            terms.append(run)
        else:
            for index in range(len(run) - 1):
                terms.append(run[index : index + 2])
    if unique:
        return list(dict.fromkeys(terms))
    return terms


def search_excerpt(body: str) -> str:
    text = (body or "").strip().replace("\n", " ")
    return text[:SEARCH_SNIPPET_LEN]


def search_snippet(body: str, q: str) -> str:
    text = (body or "").strip()
    lowered = text.lower()
    index = lowered.find(q.lower())
    if index < 0:
        return search_excerpt(text)
    start = max(0, index - 30)
    end = min(len(text), index + len(q) + 50)
    prefix = "…" if start > 0 else ""
    suffix = "…" if end < len(text) else ""
    return f"{prefix}{text[start:end]}{suffix}"


def _postings_rows(
    note_id: str,
    op: str,
    title: str,
    tags: Sequence[str],
    body: str,
    snippet: str | None = None,
) -> list[dict[str, Any]]:
    counts: dict[tuple[str, str], int] = {}

    def bump(field: str, text: str) -> None:
        for term in tokenize(text):
            key = (term, field)
            counts[key] = counts.get(key, 0) + 1

    bump("title", title or "")
    bump("tag", " ".join(str(tag) for tag in tags or []))
    bump("body", body or "")
    if not counts:
        return []
    stored_snippet = snippet if snippet is not None else search_excerpt(body or "")
    return [
        {"term": term, "note_id": note_id, "field": field, "tf": tf, "op": op, "snippet": stored_snippet}
        for (term, field), tf in counts.items()
    ]


def write_search_segment(user_uuid: str, rows: Sequence[Mapping[str, Any]]) -> None:
    if not rows:
        return
    try:
        write_parquet(
            search_segment_key(user_uuid),
            list(rows),
            tags={const.TAG_RETENTION_KEY: const.TAG_RETENTION_1D},
        )
    except Exception as exc:  # noqa: BLE001 - 搜索索引可重建，失败不阻断写接口
        print(json.dumps({"level": "WARN", "event": "search_segment_write_failed", "reason": type(exc).__name__}, ensure_ascii=False))


def search_postings_rows(
    note_id: str, op: str, title: str, tags: Sequence[str], body: str, snippet: str | None = None
) -> list[dict[str, Any]]:
    """供重建任务按批组装段行（与写接口同一分词口径）。"""

    return _postings_rows(note_id, op, title, tags, body, snippet)


def write_search_upsert(user_uuid: str, note_id: str, title: str, tags: Sequence[str], body: str) -> None:
    write_search_segment(user_uuid, _postings_rows(note_id, "upsert", title, tags, body))


def write_search_delete(user_uuid: str, note_id: str, title: str, tags: Sequence[str], body: str) -> None:
    write_search_segment(user_uuid, _postings_rows(note_id, "delete", title, tags, body))


def write_search_update(
    user_uuid: str,
    note_id: str,
    old_title: str,
    old_tags: Sequence[str],
    old_body: str,
    new_title: str,
    new_tags: Sequence[str],
    new_body: str,
) -> None:
    old_keys = {(row["term"], row["field"]) for row in _postings_rows(note_id, "upsert", old_title, old_tags, old_body)}
    new_rows = _postings_rows(note_id, "upsert", new_title, new_tags, new_body)
    new_keys = {(row["term"], row["field"]) for row in new_rows}
    removed = old_keys - new_keys
    delete_rows = [
        {"term": term, "note_id": note_id, "field": field, "tf": 0, "op": "delete", "snippet": None}
        for term, field in sorted(removed)
    ]
    write_search_segment(user_uuid, delete_rows + new_rows)


def read_search_postings(
    user_uuid: str, terms: Sequence[str]
) -> tuple[dict[str, dict[tuple[str, str], int]], dict[str, str], int]:
    """合并 base 分片与增量段，返回 {note_id: {(term, field): tf}}、snippet、扫描段数。"""

    wanted = set(terms)
    postings: dict[str, dict[tuple[str, str], int]] = {}
    snippets: dict[str, str] = {}
    if not wanted:
        return postings, snippets, 0

    scanned = 0
    for shard in sorted({search_shard(term) for term in wanted}):
        rows = read_parquet(search_base_key(user_uuid, shard), columns=SEARCH_READ_COLUMNS, missing_ok=True)
        for row in rows:
            term = str(row.get("term") or "")
            if term not in wanted:
                continue
            note_id = str(row.get("note_id") or "")
            field = str(row.get("field") or "body")
            if not note_id:
                continue
            if str(row.get("op") or "upsert") == "delete":
                postings.get(note_id, {}).pop((term, field), None)
            else:
                postings.setdefault(note_id, {})[(term, field)] = int(row.get("tf") or 1)
            if row.get("snippet"):
                snippets[note_id] = str(row.get("snippet"))

    segments = list_all(search_segments_prefix(user_uuid))
    segments.sort(key=lambda item: item["key"])
    segments = segments[-SEARCH_SEGMENT_LIMIT:]
    for item in segments:
        scanned += 1
        rows = read_parquet(item["key"], columns=SEARCH_READ_COLUMNS, missing_ok=True)
        for row in rows:
            term = str(row.get("term") or "")
            if term not in wanted:
                continue
            note_id = str(row.get("note_id") or "")
            field = str(row.get("field") or "body")
            if not note_id:
                continue
            if str(row.get("op") or "upsert") == "delete":
                postings.get(note_id, {}).pop((term, field), None)
            else:
                postings.setdefault(note_id, {})[(term, field)] = int(row.get("tf") or 1)
            if row.get("snippet"):
                snippets[note_id] = str(row.get("snippet"))
    return postings, snippets, scanned


def search_score(fields: Mapping[tuple[str, str], int]) -> int:
    return sum(SEARCH_FIELD_WEIGHTS.get(field, 1) for _term, field in fields)


# ---------------------------------------------------------------------------
# 全局公开索引 public_index/（只收 visibility=public 的笔记倒排）
# ---------------------------------------------------------------------------


def public_index_base_key(shard: int) -> str:
    return f"{const.PUBLIC_INDEX}base/{shard:02d}.parquet"


def public_index_segments_prefix() -> str:
    return f"{const.PUBLIC_INDEX}segments/"


def public_index_segment_key() -> str:
    return f"{const.PUBLIC_INDEX}segments/{new_ulid()}.parquet"


def public_index_compaction_key() -> str:
    return f"{const.PUBLIC_INDEX}compaction.json"


def write_public_search_segment(rows: Sequence[Mapping[str, Any]]) -> None:
    if not rows:
        return
    try:
        write_parquet(public_index_segment_key(), list(rows), tags={const.TAG_RETENTION_KEY: const.TAG_RETENTION_1D})
    except Exception as exc:  # noqa: BLE001 - 公开索引可重建，失败不阻断写接口
        print(json.dumps({"level": "WARN", "event": "public_index_write_failed", "reason": type(exc).__name__}, ensure_ascii=False))


def write_public_search_upsert(note_id: str, title: str, tags: Sequence[str], body: str) -> None:
    write_public_search_segment(_postings_rows(note_id, "upsert", title, tags, body))


def write_public_search_delete(note_id: str, title: str, tags: Sequence[str], body: str) -> None:
    write_public_search_segment(_postings_rows(note_id, "delete", title, tags, body))


def write_public_search_update(
    note_id: str,
    old_title: str,
    old_tags: Sequence[str],
    old_body: str,
    new_title: str,
    new_tags: Sequence[str],
    new_body: str,
) -> None:
    old_keys = {(row["term"], row["field"]) for row in _postings_rows(note_id, "upsert", old_title, old_tags, old_body)}
    new_rows = _postings_rows(note_id, "upsert", new_title, new_tags, new_body)
    new_keys = {(row["term"], row["field"]) for row in new_rows}
    delete_rows = [
        {"term": term, "note_id": note_id, "field": field, "tf": 0, "op": "delete", "snippet": None}
        for term, field in sorted(old_keys - new_keys)
    ]
    write_public_search_segment(delete_rows + new_rows)


def _apply_posting(postings: dict[str, dict[tuple[str, str], int]], row: Mapping[str, Any], wanted: set[str]) -> None:
    term = str(row.get("term") or "")
    if term not in wanted:
        return
    note_id = str(row.get("note_id") or "")
    if not note_id:
        return
    field = str(row.get("field") or "body")
    if str(row.get("op") or "upsert") == "delete":
        postings.get(note_id, {}).pop((term, field), None)
    else:
        postings.setdefault(note_id, {})[(term, field)] = int(row.get("tf") or 1)


def read_public_search_postings(terms: Sequence[str]) -> tuple[dict[str, dict[tuple[str, str], int]], int]:
    """读 public_index base 分片 + 增量段；返回 ({note_id: {(term, field): tf}}, 扫描段数)。"""

    wanted = set(terms)
    postings: dict[str, dict[tuple[str, str], int]] = {}
    if not wanted:
        return postings, 0
    for shard in sorted({search_shard(term) for term in wanted}):
        for row in read_parquet(public_index_base_key(shard), columns=PUBLIC_SEARCH_READ_COLUMNS, missing_ok=True):
            _apply_posting(postings, row, wanted)
    segments = list_all(public_index_segments_prefix())
    segments.sort(key=lambda item: item["key"])
    segments = segments[-SEARCH_SEGMENT_LIMIT:]
    for item in segments:
        for row in read_parquet(item["key"], columns=PUBLIC_SEARCH_READ_COLUMNS, missing_ok=True):
            _apply_posting(postings, row, wanted)
    return postings, len(segments)
