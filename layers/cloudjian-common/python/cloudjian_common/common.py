"""云笺后端公共方法。

这里只放「所有函数都要用」的 IO 封装、信封、鉴权、key 拼装、校验、日志与
少量跨路由的数据访问原语；owner / 共享 read/edit 之外的业务组合判断仍留在
各函数自己的包里。所有第三方包（pyarrow）一律延迟导入，没引用
``cloudjian-lib`` 的函数也能安全加载本层。
"""

from __future__ import annotations

import base64
import binascii
import contextlib
import hashlib
import hmac
import io
import ipaddress
import json
import os
import posixpath
import re
import secrets
import time
import unicodedata
import urllib.request
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Iterable, Mapping, Sequence
from urllib.parse import parse_qs, quote

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

from . import const, ddb, ddb_domains as ddbx

_soft_log_fields: ContextVar[dict[str, Any] | None] = ContextVar("cloudjian_soft_log_fields", default=None)


def begin_log_capture() -> Any:
    """开始收集本次调用的可继续异常字段，供访问日志/任务日志单行合并。"""

    return _soft_log_fields.set({})


def end_log_capture(token: Any) -> dict[str, Any]:
    current = _soft_log_fields.get()
    _soft_log_fields.reset(token)
    return dict(current) if isinstance(current, dict) else {}


def record_soft_log(**fields: Any) -> None:
    """把可继续异常（如索引段写失败）记入当前调用的日志字段，不额外写日志行。"""

    current = _soft_log_fields.get()
    if isinstance(current, dict):
        for key, value in fields.items():
            if value is not None:
                current[key] = value


def log_json(payload: Mapping[str, Any]) -> None:
    """输出单行 JSON 日志；无 dispatch 的任务/维护函数也带上本次收集的异常字段。"""

    line = dict(payload)
    current = _soft_log_fields.get()
    if isinstance(current, dict):
        for key, value in current.items():
            line.setdefault(key, value)
    print(json.dumps(line, ensure_ascii=False, default=_json_default))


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


class S3ConfigError(Exception):
    """S3 桶不存在/配置错误（如 NoSuchBucket），不得当作对象不存在处理。"""

    def __init__(self, code: str = "NoSuchBucket") -> None:
        self.code = code
        super().__init__("S3 bucket configuration error")


class S3Conflict(Exception):
    """条件写失败（If-Match / If-None-Match 不满足）。"""


class S3BatchDeleteError(Exception):
    """S3 DeleteObjects 返回逐键失败（响应 Errors 非空）。

    仅携带失败条数与错误码集合，不携带完整对象 key，避免进入异常消息/日志。
    """

    def __init__(self, errors: Any) -> None:
        if isinstance(errors, (list, tuple)):
            items = list(errors)
        elif errors is None:
            items = []
        else:
            items = [errors]
        codes: set[str] = set()
        for item in items:
            if isinstance(item, Mapping):
                code = str(item.get("Code") or "UnknownError").strip()[:64] or "UnknownError"
            else:
                code = "UnknownError"
            codes.add(code)
        self.failed_count = len(items)
        self.error_codes = tuple(sorted(codes))
        joined = ",".join(self.error_codes[:5]) or "UnknownError"
        super().__init__(f"S3 DeleteObjects failed for {self.failed_count} key(s): {joined}")


@dataclass
class Response:
    status: int
    body: Any = None
    headers: dict[str, str] = field(default_factory=dict)
    error_message: str | None = None
    error_code: str | None = None
    log_code: str | None = None
    # 裸响应：成功时直接输出 body（不套 {statuscode, body} 信封），仅 POST /mcp 使用。
    raw: bool = False


def ok(body: Any, status: int = 200, headers: Mapping[str, str] | None = None) -> Response:
    merged = dict(const.NO_STORE)
    merged.update({k: v for k, v in (headers or {}).items() if v is not None})
    return Response(status=status, body=body, headers=merged)


def raw_response(
    body: Any = None,
    status: int = 200,
    headers: Mapping[str, str] | None = None,
) -> Response:
    """裸响应（不套 {statuscode, body} 信封）；错误仍统一走 err / ApiError 信封。"""

    merged = dict(const.NO_STORE)
    merged.update({k: v for k, v in (headers or {}).items() if v is not None})
    return Response(status=status, body=body, headers=merged, raw=True)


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
    unhandled: dict[str, Any] = {}
    log_token = begin_log_capture()
    try:
        try:
            result = logic(event)
            if not isinstance(result, Response):
                result = ok(result)
        except ApiError as exc:
            result = err(exc.status, exc.code, exc.message, exc.headers, exc.log_code)
        except S3ConfigError as exc:
            unhandled = {"error_type": type(exc).__name__, "reason": "s3_bucket_missing"}
            result = err(500, "INTERNAL_ERROR", log_code=const.LOG_CODE_S3_CONFIG_ERROR)
        except Exception as exc:  # noqa: BLE001 - 兜底，绝不把堆栈回给客户端
            unhandled = {"error_type": type(exc).__name__, "reason": str(exc)[:200]}
            result = err(500, "INTERNAL_ERROR")
    finally:
        soft_fields = end_log_capture(log_token)

    state = event.get("_cloudjian") if isinstance(event, dict) else None
    if isinstance(state, dict):
        caller = state.get("caller")

    extra: dict[str, Any] = {}
    if isinstance(state, dict) and isinstance(state.get("log"), Mapping):
        extra.update(state["log"])
    extra.update(soft_fields)
    extra.update(unhandled)

    elapsed_ms = max(0, int((time.perf_counter() - started) * 1000))
    metric_name = const.ERROR_METRICS.get(result.error_code or "") if result.status >= 400 else None
    metrics: dict[str, Any] = {metric_name: 1} if metric_name else {}
    if result.log_code == const.LOG_CODE_S3_CONFIG_ERROR:
        metrics[const.METRIC_S3_CONFIG_ERROR] = 1
    log_access(
        route_key=route_key,
        status=result.status,
        error_code=result.log_code or result.error_code,
        caller=caller,
        request_id=request_id(event) or lambda_request_id(context),
        elapsed_ms=elapsed_ms,
        extra=extra or None,
        metrics=metrics or None,
    )

    body_text = ""
    if result.raw and result.status < 400:
        # POST /mcp：成功响应为裸 JSON-RPC 对象；通知（202）返回空响应体。
        if result.body is None or result.status == 204:
            body_text = ""
        else:
            body_text = json.dumps(result.body, ensure_ascii=False, default=_json_default)
    elif result.status == 204:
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
_pdf_render_client: Any = None
_cognito_client: Any = None


def bucket() -> str:
    value = os.environ.get(const.ENV_DATA_BUCKET)
    if not value:
        raise ApiError(500, "INTERNAL_ERROR", log_code=const.LOG_CODE_CONFIG_MISSING)
    return value


def cdn_domain() -> str:
    value = os.environ.get(const.ENV_CDN_DOMAIN)
    if not value:
        raise ApiError(500, "INTERNAL_ERROR", log_code=const.LOG_CODE_CONFIG_MISSING)
    return value.rstrip("/")


def user_pool_id() -> str:
    value = os.environ.get(const.ENV_USER_POOL_ID)
    if not value:
        raise ApiError(500, "INTERNAL_ERROR", log_code=const.LOG_CODE_CONFIG_MISSING)
    return value


def lambda_alias() -> str:
    return os.environ.get(const.ENV_LAMBDA_ALIAS) or "live"


def jobs_worker_function() -> str:
    value = os.environ.get(const.ENV_JOBS_WORKER_FUNCTION)
    if not value:
        raise ApiError(500, "INTERNAL_ERROR", log_code=const.LOG_CODE_CONFIG_MISSING)
    return value


def pdf_worker_function() -> str:
    value = os.environ.get(const.ENV_PDF_WORKER_FUNCTION)
    if not value:
        raise ApiError(500, "INTERNAL_ERROR", log_code=const.LOG_CODE_CONFIG_MISSING)
    return value


def pdf_render_function() -> str:
    value = os.environ.get(const.ENV_PDF_RENDER_FUNCTION)
    if not value:
        raise ApiError(500, "INTERNAL_ERROR", log_code=const.LOG_CODE_CONFIG_MISSING)
    return value


def region() -> str:
    return os.environ.get("AWS_REGION") or "ap-northeast-1"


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


def render_lambda_client() -> Any:
    """同步调用 PDF 渲染函数专用：读超时 65 秒（下游函数 60 秒 + 网络余量）。"""
    global _pdf_render_client
    if _pdf_render_client is None:
        _pdf_render_client = boto3.client(
            "lambda",
            region_name=region(),
            config=Config(retries={"max_attempts": 0, "mode": "standard"}, connect_timeout=3, read_timeout=65),
        )
    return _pdf_render_client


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
    return str(ctx.get("requestId") or "")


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
    # 直接调用（测试/控制台）时只给 queryStringParameters 也支持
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


def note_key(user_uuid: str, category_path: str, slug: str) -> str:
    relative = f"{const.NOTES}{category_path}/{slug}.md" if category_path else f"{const.NOTES}{slug}.md"
    return user_key(user_uuid, relative)


def notes_prefix(user_uuid: str, category_path: str = "") -> str:
    if category_path:
        return user_key(user_uuid, f"{const.NOTES}{category_path}/")
    return user_key(user_uuid, const.NOTES)


def trash_key(user_uuid: str, note_id: str) -> str:
    return user_key(user_uuid, f"{const.TRASH}{note_id}.md")


def versions_prefix(user_uuid: str, note_id: str) -> str:
    return user_key(user_uuid, f"{const.VERSIONS}{note_id}/")


def version_key(user_uuid: str, note_id: str, ts: str) -> str:
    return user_key(user_uuid, f"{const.VERSIONS}{note_id}/{ts}.md")


def job_key(user_uuid: str, job_id: str) -> str:
    return user_key(user_uuid, f"{const.JOBS}{job_id}.msgpack")


def lock_key_file(user_uuid: str, lock_key: str) -> str:
    return user_key(user_uuid, f"{const.LOCKS}{lock_key}.json")


def _generation_value(generation: Any | None) -> str:
    if generation is None:
        return const.DEFAULT_INDEX_GENERATION
    text = str(generation)
    return text or const.DEFAULT_INDEX_GENERATION


def _search_generation_prefix(user_uuid: str, generation: str) -> str:
    if generation == const.DEFAULT_INDEX_GENERATION:
        return user_key(user_uuid, const.SEARCH)
    return user_key(user_uuid, f"{const.SEARCH_GENERATIONS}{generation}/")


def search_prefix(user_uuid: str, generation: str | None = None) -> str:
    gen = _generation_value(generation if generation is not None else active_index_generation(user_uuid))
    return _search_generation_prefix(user_uuid, gen)


def search_segments_prefix(user_uuid: str, generation: str | None = None) -> str:
    gen = _generation_value(generation if generation is not None else active_index_generation(user_uuid))
    if gen == const.DEFAULT_INDEX_GENERATION:
        return user_key(user_uuid, const.SEARCH_SEGMENTS)
    return f"{_search_generation_prefix(user_uuid, gen)}segments/"


def search_base_prefix(user_uuid: str, generation: str | None = None) -> str:
    gen = _generation_value(generation if generation is not None else active_index_generation(user_uuid))
    if gen == const.DEFAULT_INDEX_GENERATION:
        return user_key(user_uuid, const.SEARCH_BASE)
    return f"{_search_generation_prefix(user_uuid, gen)}base/"


def search_compaction_key(user_uuid: str, generation: str | None = None) -> str:
    gen = _generation_value(generation if generation is not None else active_index_generation(user_uuid))
    if gen == const.DEFAULT_INDEX_GENERATION:
        return user_key(user_uuid, const.SEARCH_COMPACTION)
    return f"{_search_generation_prefix(user_uuid, gen)}compaction.json"


def search_compaction_pending_key(user_uuid: str, generation: str | None = None) -> str:
    gen = _generation_value(generation if generation is not None else active_index_generation(user_uuid))
    if gen == const.DEFAULT_INDEX_GENERATION:
        return user_key(user_uuid, const.SEARCH_COMPACTION_PENDING)
    return f"{_search_generation_prefix(user_uuid, gen)}compaction.pending.json"


def files_prefix(user_uuid: str) -> str:
    return user_key(user_uuid, const.FILES)


def file_key(user_uuid: str, file_id: str, filename: str) -> str:
    return user_key(user_uuid, f"{const.FILES}{file_id}/{filename}")


def file_view(meta: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "file_id": str(meta.get("file_id") or ""),
        "filename": str(meta.get("filename") or ""),
        "size": int(meta.get("size") or 0),
        "content_type": str(meta.get("content_type") or "application/octet-stream"),
        "created_at": int(meta.get("created_at") or 0),
    }


def asset_meta_key(user_uuid: str, asset_id: str) -> str:
    return user_key(user_uuid, f"{const.ASSETS_BY_ASSET}{asset_id}/_meta.json")


def asset_object_key(user_uuid: str, note_id: str, asset_id: str, filename: str) -> str:
    return user_key(user_uuid, f"{const.ASSETS_PUBLIC}{note_id}/{asset_id}/{filename}")


def asset_trash_key(user_uuid: str, note_id: str, asset_id: str, filename: str) -> str:
    return user_key(user_uuid, f"{const.ASSETS_TRASH}{note_id}/{asset_id}/{filename}")


def refs_key(user_uuid: str, generation: str | None = None) -> str:
    gen = _generation_value(generation if generation is not None else active_index_generation(user_uuid))
    if gen == const.DEFAULT_INDEX_GENERATION:
        return user_key(user_uuid, const.ASSETS_REFS)
    return user_key(user_uuid, f"{const.ASSETS_REFS_GENERATIONS}{gen}.msgpack")


def publish_key(public_token: str) -> str:
    return f"{const.PUBLINKS}{public_token}.json"


def publish_owner_key(user_uuid: str, generation: str | None = None) -> str:
    gen = _generation_value(generation if generation is not None else active_index_generation(user_uuid))
    if gen == const.DEFAULT_INDEX_GENERATION:
        return f"{const.PUBLINK_OWNERS}{user_uuid}.json"
    return f"{const.PUBLINK_OWNERS_GENERATIONS}{gen}/{user_uuid}.json"


def publish_by_note_key(note_id: str) -> str:
    return f"{const.PUBLINK_BY_NOTE}{note_id}.json"


def write_publish_by_note_index(owner_uuid: str, note_id: str, token: str, now: int | None = None) -> None:
    """写入按 note_id 反查公开链接的派生索引（查询公开搜索用）。"""

    if not note_id or not token:
        return
    put_json(
        publish_by_note_key(note_id),
        {
            "schema_version": const.SCHEMA_VERSION,
            "note_id": note_id,
            "owner_uuid": owner_uuid,
            "token": token,
            "updated_at": now if now is not None else now_ms(),
        },
        tags={const.TAG_RETENTION_KEY: const.TAG_RETENTION_30D},
    )


def read_publish_by_note_index(note_id: str) -> dict[str, Any] | None:
    value, _etag = get_json(publish_by_note_key(note_id), missing_ok=True)
    if (
        isinstance(value, dict)
        and value.get("note_id") == note_id
        and value.get("owner_uuid")
        and value.get("token")
    ):
        return value
    return None


def clear_publish_by_note_index(note_id: str, token: str | None = None) -> bool:
    """删除 note_id 反查指针；给出 token 时仅当指针仍指向该 token 才删除。"""

    if not note_id:
        return False
    value, _etag = get_json(publish_by_note_key(note_id), missing_ok=True)
    if not isinstance(value, dict):
        return False
    if token and str(value.get("token") or "") != str(token):
        return False
    delete(publish_by_note_key(note_id))
    return True


def publish_by_note_index_ready() -> bool:
    value, _etag = get_json(const.PUBLINK_BY_NOTE_META, missing_ok=True)
    return isinstance(value, dict)


def revoke_publink(owner_uuid: str, token: str, now: int | None = None) -> None:
    """同步撤销公开 token：旧 /p/{token} 立即 404，并更新 owner 索引。

    pending/active 都失败关闭置为 revoked；已 revoked 保持幂等。
    """

    if not token:
        return
    now = now or now_ms()
    note_id = ""
    for _attempt in range(2):
        record, etag = get_json(publish_key(token), missing_ok=True)
        if not isinstance(record, dict):
            break
        note_id = str(record.get("note_id") or note_id)
        if record.get("status") == const.PUBLINK_STATUS_REVOKED:
            break
        record["status"] = const.PUBLINK_STATUS_REVOKED
        record["revoked_at"] = now
        record["updated_at"] = now
        try:
            put_json(
                publish_key(token),
                record,
                if_match=etag,
                tags={const.TAG_RETENTION_KEY: const.TAG_RETENTION_30D},
            )
            break
        except S3Conflict:
            if _attempt == 1:
                raise
            continue
    if note_id:
        try:
            clear_publish_by_note_index(note_id, token)
        except Exception as exc:  # noqa: BLE001 - 派生索引清理失败由维护对账收敛
            record_soft_log(publink_by_note_clear_failed=type(exc).__name__)
    owner_key = publish_owner_key(owner_uuid)
    for _attempt in range(3):
        owner_doc, owner_etag = get_json(owner_key, missing_ok=True)
        if not isinstance(owner_doc, dict):
            return
        changed = False
        for entry in owner_doc.get("tokens") or []:
            if isinstance(entry, dict) and entry.get("token") == token:
                entry["status"] = const.PUBLINK_STATUS_REVOKED
                changed = True
        if not changed:
            return
        owner_doc["updated_at"] = now
        try:
            # 派生 owner 索引有多个写方（创建/撤销/失败回滚），必须条件写 + 冲突重试，避免丢失并发更新。
            if owner_etag:
                put_json(owner_key, owner_doc, if_match=owner_etag)
            else:
                put_json(owner_key, owner_doc, if_none_match=True)
            return
        except S3Conflict:
            if _attempt == 2:
                raise


def export_single_key(user_uuid: str, note_id: str, ts: str) -> str:
    return f"{const.EXPORTS}{user_uuid}/{note_id}-{ts}.md"


def export_pdf_key(user_uuid: str, note_id: str, ts: str) -> str:
    return f"{const.EXPORTS}{user_uuid}/{note_id}-{ts}.pdf"


def export_html_key(user_uuid: str, job_id: str) -> str:
    return f"{const.EXPORTS}{user_uuid}/tmp/{job_id}.html"


def export_bundle_key(user_uuid: str, job_id: str) -> str:
    return f"{const.EXPORTS}{user_uuid}/{job_id}/bundle.zip"


def export_manifest_key(user_uuid: str, job_id: str) -> str:
    return f"{const.EXPORTS}{user_uuid}/{job_id}/_manifest.json"


def export_prefix(user_uuid: str) -> str:
    return f"{const.EXPORTS}{user_uuid}/"


def lock_key(job_type: str, scope: str | None = None) -> str:
    if job_type == "purge_note" or job_type == "purge_notes" or job_type == "purge_dir":
        return "trash_ops"
    if job_type == "restore_dir":
        return "trash_ops"
    if job_type == "delete_user":
        return f"delete_user:{scope or ''}"
    if job_type == "move_dir":
        return f"move_dir:{scope_hash(scope or '')}"
    if job_type == "export_dir":
        return f"export_dir:{scope_hash(scope or '')}"
    if job_type == "rebuild_index":
        return "rebuild"
    if job_type == "rebuild_target":
        return const.REBUILD_TARGET_LOCK
    return f"{job_type}:{scope_hash(scope or '')}"


# ---------------------------------------------------------------------------
# 索引 generation 指针与全局锁
# ---------------------------------------------------------------------------


def active_index_generation(owner_uuid: str) -> str:
    return ddb.get_active_generation(owner_uuid)


def index_generation_state(owner_uuid: str) -> dict[str, Any] | None:
    return ddb.get_index_generation_state(owner_uuid)


def index_generations(owner_uuid: str) -> list[str]:
    return ddb.get_index_generations(owner_uuid)


def switch_index_generation(owner_uuid: str, new_generation: str, expected_generation: str) -> bool:
    return ddb.switch_index_generation(owner_uuid, new_generation, expected_generation)


def rollback_index_generation(owner_uuid: str, expected_current: str, target_generation: str) -> bool:
    return ddb.rollback_index_generation(owner_uuid, expected_current, target_generation)


def public_index_active_generation() -> str:
    return ddb.get_public_index_active_generation()


def public_index_write_generation() -> str:
    return ddb.get_public_index_write_generation()


def begin_public_index_build(job_id: str) -> str:
    return ddb.begin_public_index_build(job_id)


def cancel_public_index_build(job_id: str) -> bool:
    return ddb.cancel_public_index_build(job_id)


def switch_public_index_generation(new_generation: str, expected_generation: str) -> bool:
    return ddb.switch_public_index_generation(new_generation, expected_generation)


def public_index_staging_prefix(owner_uuid: str, job_id: str) -> str:
    return f"{const.PUBLIC_INDEX_STAGING}{owner_uuid}/{job_id}/"


def write_public_staging_segment(owner_uuid: str, job_id: str, rows: Sequence[Mapping[str, Any]]) -> None:
    if not rows:
        return
    key = f"{public_index_staging_prefix(owner_uuid, job_id)}{new_ulid()}.parquet"
    write_parquet(key, _segment_rows(rows), tags={const.TAG_RETENTION_KEY: const.TAG_RETENTION_1D})


def read_public_staging_rows(owner_uuid: str, job_id: str) -> list[dict[str, Any]]:
    items = list_all(public_index_staging_prefix(owner_uuid, job_id))
    items.sort(key=lambda item: item["key"])
    rows: list[dict[str, Any]] = []
    for item in items:
        rows.extend(read_parquet(item["key"], columns=PUBLIC_SEARCH_READ_COLUMNS, missing_ok=True))
    return rows


def acquire_global_lock(
    scope: str,
    holder: str,
    ttl_sec: int | None = None,
    job_fields: Mapping[str, Any] | None = None,
) -> str | None:
    """获取全局原始锁（PK=LOCK#global:{scope}）；成功返回 None，占用返回持有 job_id。"""
    payload: dict[str, Any] = {"job_id": str(holder)}
    for key, value in dict(job_fields or {}).items():
        if value is not None:
            payload[key] = value
    existing = ddbx.acquire_lock(
        f"{const.GLOBAL_LOCK_PREFIX}{scope}",
        payload,
        int(ttl_sec or const.LOCK_TTL_SEC),
    )
    if existing is None:
        return None
    job = existing.get("job") if isinstance(existing.get("job"), dict) else {}
    return str(job.get("job_id") or "unknown")


def renew_global_lock(scope: str, holder: str, ttl_sec: int | None = None) -> bool:
    return ddbx.renew_lock(
        f"{const.GLOBAL_LOCK_PREFIX}{scope}",
        str(holder or ""),
        int(ttl_sec or const.LOCK_TTL_SEC),
    )


def release_global_lock(scope: str, holder: str) -> None:
    ddbx.release_lock(f"{const.GLOBAL_LOCK_PREFIX}{scope}", str(holder or ""))


def find_global_lock(scope: str) -> dict[str, Any] | None:
    lock = ddbx.get_lock(f"{const.GLOBAL_LOCK_PREFIX}{scope}")
    if not lock:
        return None
    if int(lock.get("expires_at") or 0) <= now_ms():
        return None
    job = lock.get("job") if isinstance(lock.get("job"), dict) else {}
    return {"lock": lock, "job": dict(job)}


# ---------------------------------------------------------------------------
# S3 封装
# ---------------------------------------------------------------------------


def _client_error_code(exc: ClientError) -> str:
    return str((getattr(exc, "response", {}).get("Error") or {}).get("Code") or "")


def _is_bucket_missing(exc: ClientError) -> bool:
    return _client_error_code(exc) == "NoSuchBucket"


def _is_not_found(exc: ClientError) -> bool:
    if _is_bucket_missing(exc):
        return False
    code = _client_error_code(exc)
    return code in ("404", "NoSuchKey", "NotFound") or str(getattr(exc, "response", {}).get("ResponseMetadata", {}).get("HTTPStatusCode")) == "404"


def _is_precondition(exc: ClientError) -> bool:
    code = _client_error_code(exc)
    return code in ("412", "PreconditionFailed") or str(getattr(exc, "response", {}).get("ResponseMetadata", {}).get("HTTPStatusCode")) == "412"


def get_bytes(key: str, missing_ok: bool = False) -> bytes | None:
    try:
        result = s3().get_object(Bucket=bucket(), Key=key)
        return result["Body"].read()
    except ClientError as exc:
        if _is_bucket_missing(exc):
            raise S3ConfigError(_client_error_code(exc)) from exc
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
        if _is_bucket_missing(exc):
            raise S3ConfigError(_client_error_code(exc)) from exc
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
        if _is_bucket_missing(exc):
            raise S3ConfigError(_client_error_code(exc)) from exc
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
        raise ApiError(500, "INTERNAL_ERROR", log_code=const.LOG_CODE_INDEX_DAMAGED) from exc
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
        if _is_bucket_missing(exc):
            raise S3ConfigError(_client_error_code(exc)) from exc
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
        raise ApiError(500, "INTERNAL_ERROR", log_code=const.LOG_CODE_INDEX_DAMAGED) from exc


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


def delete(key: str, missing_ok: bool = True) -> None:
    try:
        s3().delete_object(Bucket=bucket(), Key=key)
    except ClientError as exc:
        if _is_bucket_missing(exc):
            raise S3ConfigError(_client_error_code(exc)) from exc
        if missing_ok and _is_not_found(exc):
            return
        raise


def delete_many(keys: Iterable[str]) -> None:
    unique = list(dict.fromkeys(k for k in keys if k))
    for start in range(0, len(unique), 1000):
        chunk = unique[start : start + 1000]
        if not chunk:
            continue
        try:
            response = s3().delete_objects(
                Bucket=bucket(),
                Delete={"Objects": [{"Key": key} for key in chunk], "Quiet": True},
            ) or {}
        except ClientError as exc:
            if _is_bucket_missing(exc):
                raise S3ConfigError(_client_error_code(exc)) from exc
            raise
        errors = response.get("Errors") or []
        if errors:
            raise S3BatchDeleteError(errors)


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
    try:
        s3().copy_object(**params)
    except ClientError as exc:
        if _is_bucket_missing(exc):
            raise S3ConfigError(_client_error_code(exc)) from exc
        raise


def list_prefix(prefix: str, limit: int = const.MAX_LIST_PREFIX) -> list[dict[str, Any]]:
    result: list[dict[str, Any]] = []
    token: str | None = None
    while len(result) < limit:
        kwargs: dict[str, Any] = {"Bucket": bucket(), "Prefix": prefix, "MaxKeys": min(1000, limit - len(result))}
        if token:
            kwargs["ContinuationToken"] = token
        try:
            page_result = s3().list_objects_v2(**kwargs)
        except ClientError as exc:
            if _is_bucket_missing(exc):
                raise S3ConfigError(_client_error_code(exc)) from exc
            raise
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
        try:
            page_result = s3().list_objects_v2(**kwargs)
        except ClientError as exc:
            if _is_bucket_missing(exc):
                raise S3ConfigError(_client_error_code(exc)) from exc
            raise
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
    prefixes: list[str] = []
    token: str | None = None
    while True:
        kwargs: dict[str, Any] = {"Bucket": bucket(), "Prefix": prefix, "Delimiter": "/"}
        if token:
            kwargs["ContinuationToken"] = token
        try:
            page_result = s3().list_objects_v2(**kwargs)
        except ClientError as exc:
            if _is_bucket_missing(exc):
                raise S3ConfigError(_client_error_code(exc)) from exc
            raise
        prefixes.extend(str(p.get("Prefix") or "") for p in (page_result.get("CommonPrefixes") or []))
        if not page_result.get("IsTruncated"):
            return [value for value in prefixes if value]
        token = page_result.get("NextContinuationToken")


def presign_get(
    key: str,
    expires_sec: int = const.EXPORT_PRESIGN_SEC,
    filename: str | None = None,
    *,
    inline: bool = False,
) -> str:
    params: dict[str, Any] = {"Bucket": bucket(), "Key": key}
    if filename:
        disposition = "inline" if inline else "attachment"
        params["ResponseContentDisposition"] = f'{disposition}; filename="{quote(filename)}"'
    return s3().generate_presigned_url("get_object", Params=params, ExpiresIn=expires_sec)


def presign_put(key: str, content_type: str, expires_sec: int = const.ASSET_PRESIGN_SEC) -> str:
    return s3().generate_presigned_url(
        "put_object",
        Params={"Bucket": bucket(), "Key": key, "ContentType": content_type},
        ExpiresIn=expires_sec,
    )


def presign_post(
    key: str,
    content_type: str,
    size: int,
    expires_sec: int = const.ASSET_PRESIGN_SEC,
) -> dict[str, Any]:
    """生成 S3 预签名 POST：固定 Content-Type 并精确约束 content-length-range 为 size。"""

    exact = int(size)
    if exact < 1:
        raise ValueError("invalid upload size")
    post = s3().generate_presigned_post(
        Bucket=bucket(),
        Key=key,
        Fields={"Content-Type": content_type},
        Conditions=[
            {"Content-Type": content_type},
            ["content-length-range", exact, exact],
        ],
        ExpiresIn=int(expires_sec),
    )
    return {"upload_url": str(post.get("url") or ""), "fields": dict(post.get("fields") or {})}


def file_quota_ok(items: Sequence[Mapping[str, Any]], new_size: int) -> bool:
    """用户文件库配额：数量 ≤ MAX_FILE_COUNT_PER_USER 且总容量 ≤ MAX_FILE_TOTAL_BYTES_PER_USER。"""

    if len(items) >= const.MAX_FILE_COUNT_PER_USER:
        return False
    total = sum(int(item.get("size") or 0) for item in items)
    return total + int(new_size) <= const.MAX_FILE_TOTAL_BYTES_PER_USER


def cdn_url(key: str) -> str:
    return f"https://{cdn_domain()}/{quote(key, safe='/')}"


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
            # 旧分片/压缩后的分片可能缺列（如 op）：与文件 schema 取交集，避免整表读失败
            parquet = pq.ParquetFile(io.BytesIO(data))
            available = set(parquet.schema_arrow.names)
            selected = [name for name in columns if name in available]
            if not selected:
                return []
            table = parquet.read(columns=selected)
        else:
            table = pq.read_table(io.BytesIO(data))
    except Exception as exc:  # noqa: BLE001
        raise ApiError(500, "INTERNAL_ERROR", log_code=const.LOG_CODE_INDEX_DAMAGED) from exc
    return _plain_rows(table.to_pylist())


def parquet_columns(key: str, missing_ok: bool = False) -> list[str] | None:
    """只读 Parquet 文件的列名（不读数据行）；缺失时 missing_ok 返回 None，否则抛 S3NotFound。"""

    data = get_bytes(key, missing_ok=True)
    if data is None:
        if missing_ok:
            return None
        raise S3NotFound(key)
    try:
        parquet = _pq().ParquetFile(io.BytesIO(data))
        return [str(name) for name in parquet.schema_arrow.names]
    except Exception as exc:  # noqa: BLE001
        raise ApiError(500, "INTERNAL_ERROR", log_code=const.LOG_CODE_INDEX_DAMAGED) from exc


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


def read_registry(consistent: bool = False) -> list[dict[str, Any]] | None:
    return ddbx.scan_registry_rows(consistent=consistent) or None


def write_registry(rows: Sequence[Mapping[str, Any]]) -> None:
    """全量覆盖注册表；仅限 bootstrap / 离线重建使用。

    在线单用户变更一律走单行条件写：create_registry_row / create_user_records /
    update_registry_fields / delete_registry_row，避免 scan→全量 put 造成并发覆盖或误删其他用户。
    """
    keep = {str(row.get("user_uuid") or "") for row in rows}
    existing = {str(row.get("user_uuid") or "") for row in ddbx.scan_registry_rows(consistent=True)}
    for row in rows:
        ddbx.put_registry_row(row)
    for user_uuid in existing - keep:
        if user_uuid:
            ddbx.delete_registry_item(user_uuid)


def create_registry_row(row: Mapping[str, Any]) -> bool:
    return ddbx.create_registry_row(row)


def create_user_records(row: Mapping[str, Any]) -> bool:
    """事务新建用户：用户名唯一项、注册表行与默认 PROFILE 三项原子写入。

    用户名唯一项条件失败返回 False（调用方按 409 USER_EXISTS 处理）；其余失败抛出。
    """
    return ddbx.create_user_records(row)


def update_registry_fields(
    user_uuid: str,
    sets: Mapping[str, Any],
    removes: Sequence[str] = (),
    *,
    expected_updated_at: int | None = None,
    forbid_deleting: bool = False,
    expected_status: str | None = None,
    expected_role: str | None = None,
    forbid_auth_pending: bool = False,
    expected_auth_pending: str | None = None,
    expected_auth_pending_at: int | None = None,
) -> bool:
    return ddbx.update_registry_fields(
        user_uuid,
        sets,
        removes,
        expected_updated_at=expected_updated_at,
        forbid_deleting=forbid_deleting,
        expected_status=expected_status,
        expected_role=expected_role,
        forbid_auth_pending=forbid_auth_pending,
        expected_auth_pending=expected_auth_pending,
        expected_auth_pending_at=expected_auth_pending_at,
    )


def delete_registry_row(user_uuid: str) -> None:
    ddbx.delete_registry_item(user_uuid)


def registry_row(user_uuid: str) -> dict[str, Any] | None:
    return ddbx.get_registry_item(user_uuid)


def account_readable(user_uuid: str, cache: dict[str, bool] | None = None) -> bool:
    """读侧复核账号可读：注册表行存在且 status != deleting（disabled 仍可读）。

    cache 可选，由调用方按请求创建，避免同一请求内重复 GetItem。
    """
    uid = str(user_uuid or "")
    if not uid:
        return False
    if cache is not None and uid in cache:
        return cache[uid]
    row = registry_row(uid)
    readable = isinstance(row, dict) and str(row.get("status") or "") != const.USER_STATUS_DELETING
    if cache is not None:
        cache[uid] = readable
    return readable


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


_IP_REGION_RULES: tuple[tuple[str, str], ...] = (
    ("203.0.113.", "日本 · 东京"),
    ("198.51.100.", "中国 · 上海"),
    ("192.0.2.", "中国 · 北京"),
    ("100.64.", "中国 · 深圳"),
)

def _local_ip_kind(value: str) -> str | None:
    """按 IP 地址标准段判断本机/内网（避免字符串前缀误判 172.2.x.x 等公网地址）。"""

    try:
        address = ipaddress.ip_address(value)
    except ValueError:
        return None
    mapped = getattr(address, "ipv4_mapped", None)
    if mapped is not None:
        address = mapped
    if address.is_loopback:
        return "本机"
    if address.is_private:
        return "内网"
    return None

_IP_REGION_CACHE: dict[str, str] = {}
_IP_REGION_TIMEOUT = 1.2


# ipwho.is 的 zh-CN 地名数据混有繁体/日文汉字（如「東京都」「聖荷西」），
# 下表由 OpenCC TSCharacters.txt（Apache-2.0，https://github.com/BYVoid/OpenCC）
# 的一对一字符合并生成，仅用于展示文本归一。
_ZH_HANS_TRAD = (
    '㑯㑳㑶㓨㗲㘚㜄㜏㜢㠏㠣㥮㩜㩳㩵㺏䁪䁻䃮䊷䋙䋚䋹䋻䍦䎱䓣䙡䜀䝼䡵䥇䥑䥕䥱䦛䦟䧢䮄䯀䰾䱷䱽䲁䲘䴉丟並乾亂亙亞佇佈佔併來侖侶侷俁係俔俠俥俬倀倆倈倉個們倖倫倲偉偑側偵偽傌傑傖傘備傢傭傯傳傴債傷傾僂僅僉僑僕僞僤僥僨僱價儀儁儂億儈儉儎儐儔儕儘償優儲儷儸儺儻儼兇兌兒兗內兩冊冑冪凈凍凜凱別刪剄則剋剎剗剛剝剮剴創剷劃劄劇劉劊劌劍劏劑劚勁動務勛勝勞勢勣勩勱勳勵勸勻匭匯匱區協卹卻卽厙厠厤厭厲厴參叄叢吒吳吶呂咼員唄唸問啓'
    '啞啟啢喎喚喪喫喬單喲嗆嗇嗊嗎嗚嗩嗰嗶嘆嘍嘓嘔嘖嘗嘜嘩嘮嘯嘰嘵嘸嘽噁噓噚噝噠噥噦噯噲噴噸噹嚀嚇嚌嚐嚕嚙嚥嚦嚧嚨嚮嚲嚳嚴嚶囀囁囂囅囈囉囌囑囪圇國圍園圓圖團垻埡埨埰執堅堊堖堝堯報場塊塋塏塒塗塚塢塤塵塸塹塿墊墜墠墮墰墳墶墻墾壇壋壎壓壗壘壙壚壜壞壟壠壢壩壪壯壺壼壽夠夢夥夾奐奧奩奪奬奮奼妝姍姦娙娛婁婦婭媧媯媰媼媽嫋嫗嫵嫺嫻嫿嬀嬃嬈嬋嬌嬙嬡嬤嬪嬰嬸孃孋孌孫學孻孿宮寀寢實寧審寫寬寵寶將專尋對導尷屆屍屓屜屢層屨屬岡'
    '峯峴島峽崍崑崗崙崢崬嵐嵗嵽嵾嶁嶄嶇嶔嶗嶠嶢嶧嶨嶮嶸嶺嶼嶽巋巒巔巖巘巰巹帥師帳帶幀幃幓幗幘幟幣幫幬幷幹幾庫廁廂廄廈廎廕廚廝廞廟廠廡廢廣廩廬廳弒弔弳張強彄彆彈彌彎彔彙彠彥彫彲彿後徑從徠復徵徹恆恥悅悞悵悶悽惡惱惲惻愛愜愨愴愷愾慄態慍慘慚慟慣慤慪慫慮慳慶慺慼慾憂憊憐憑憒憖憚憤憫憮憲憶懇應懌懍懞懟懣懤懨懲懶懷懸懺懼懾戀戇戔戧戩戰戱戲戶扞拋拚挩挱挾捨捫捱捲掃掄掆掗掙掛採揀揚換揮揯損搖搗搧搵搶摑摜摟摯摳摶摺摻撈'
    '撏撐撓撝撟撣撥撫撲撳撻撾撿擁擄擇擊擋擓擔據擠擡擣擬擯擰擱擲擴擷擺擻擼擽擾攄攆攏攔攖攙攛攜攝攢攣攤攪攬敎敓敗敘敵數斂斃斆斕斬斷於旂旣昇時晉晛晝暈暉暐暘暢暫曄曆曇曉曏曖曠曥曨曬書會朥朧朮東枴柵柺査桱桿梔梘梜條梟梲棄棊棖棗棟棡棧棲棶椏椲楊楓楨業極榘榦榪榮榲榿構槍槓槤槧槨槮槳槶槼樁樂樅樑樓標樞樢樣樧樫樳樸樹樺樿橈橋機橢橫橯檁檉檔檜檟檢檣檮檯檳檸檻櫃櫍櫓櫚櫛櫝櫞櫟櫥櫧櫨櫪櫫櫬櫱櫳櫸櫻欄欅權欏欒欓欖欞欽歎歐歟'
    '歡歲歷歸歿殘殞殤殨殫殭殮殯殰殲殺殻殼毀毆毿氂氈氌氣氫氬氳氾汎汙決沒沖況泝洩洶浹浿涇涗涼淒淚淥淨淩淪淵淶淺渙減渢渦測渾湊湋湞湧湯溈準溝溫溮溳溼滄滅滌滎滙滬滯滲滷滸滻滾滿漁漊漍漚漢漣漬漲漵漸漿潁潑潔潕潙潚潛潤潯潰潷潿澀澆澇澐澗澠澤澦澩澫澮澱澾濁濃濄濆濕濘濚濛濜濟濤濧濫濰濱濺濼濾瀂瀅瀆瀇瀉瀋瀏瀕瀘瀝瀟瀠瀦瀧瀨瀰瀲瀾灃灄灑灒灕灘灙灝灡灣灤灧灩災為烏烴無煉煒煙煢煥煩煬煱熅熒熗熰熱熲熾燀燁燈燉燒燖燙燜營燦燬燭'
    '燴燶燻燼燾爍爐爛爭爲爺爾牀牆牘牴牽犖犛犢犧狀狹狽猙猶猻獁獃獄獅獎獨獪獫獮獰獱獲獵獷獸獺獻獼玀現琱琺琿瑋瑒瑣瑤瑩瑪瑲璉璊璕璗璡璣璦璫璯環璵璸璽璿瓅瓊瓏瓔瓚瓛甌甕產産畝畢畫異畵當疇疊痙痠痾瘂瘋瘍瘓瘞瘡瘧瘮瘲瘺瘻療癆癇癉癒癘癟癡癢癤癥癧癩癬癭癮癰癱癲發皁皚皰皸皺盃盜盞盡監盤盧盪眞眥眾睍睏睜睞瞘瞜瞞瞶瞼矇矓矚矯硃硜硤硨硯碕碩碭碸確碼碽磑磚磠磣磧磯磽磾礄礎礐礙礦礪礫礬礱祕祿禍禎禕禡禦禪禮禰禱禿秈稅稈稏稜稟種'
    '稱穀穇穌積穎穠穡穢穩穫穭窩窪窮窯窵窶窺竄竅竇竈竊竪競筆筍筧筴箇箋箏箚節範築篋篔篠篢篤篩篳篸簀簍簑簞簡簣簫簹簽簾籃籅籌籔籙籛籜籟籠籤籩籪籬籮籲粵糉糝糞糧糰糲糴糶糹糾紀紂紃約紅紆紇紈紉紋納紐紓純紕紖紗紘紙級紛紜紝紞紡紬紮細紱紲紳紵紹紺紼紿絀終絃組絅絆絎結絕絛絝絞絡絢給絨絪絰統絲絳絶絹絺綁綃綄綆綈綉綌綎綏綐綑經綖綜綝綞綠綡綢綣綧綪綫綬維綯綰綱網綳綴綵綸綹綺綻綽綾綿緄緇緊緋緑緒緓緔緗緘緙線緝緞締緡緣緦編緩'
    '緬緯緱緲練緶緹緻緼縈縉縊縋縐縑縕縗縛縝縞縟縣縧縫縭縮縯縱縲縳縴縵縶縷縹總績繃繅繆繒織繕繚繞繡繢繩繪繫繭繮繯繰繳繶繸繹繻繼繽繾繿纁纆纇纈纊續纍纏纓纔纕纖纘纜缽罃罈罌罎罰罵罷羅羆羈羋羣羥羨義羶習翫翬翹翽耬耮聖聞聯聰聲聳聵聶職聹聽聾肅脅脈脛脣脩脫脹腎腖腡腦腫腳腸膃膕膚膞膠膢膩膽膾膿臉臍臏臘臚臟臠臢臥臨臺與興舉舊舖舘艙艤艦艫艱艷芻苧茲荊莊莖莢莧華菴菸萇萊萬萴萵葉葒葤葦葯葷蒍蒐蒓蒔蒕蒞蒼蓀蓆蓋蓮蓯蓴蓽蔄蔔蔘'
    '蔞蔣蔥蔦蔭蔯蔿蕁蕆蕎蕒蕓蕕蕘蕢蕩蕪蕭蕷薀薈薊薌薑薔薘薟薦薩薴薵薹薺藍藎藝藥藪藭藴藶藹藺蘀蘄蘆蘇蘊蘋蘚蘞蘟蘢蘭蘺蘿虆虉處虛虜號虧虯蛺蛻蜆蝀蝕蝟蝦蝨蝸螄螞螢螮螻螿蟄蟈蟎蟣蟬蟯蟲蟳蟶蟻蠁蠅蠆蠍蠐蠑蠔蠟蠣蠨蠱蠶蠻衆衊術衕衚衛衝袞袷裊裏補裝裡製複褌褘褲褳褸褻襀襇襉襏襖襝襠襤襪襬襯襲襴覈見覎規覓視覘覡覥覦親覬覯覲覷覺覽覿觀觴觶觸訁訂訃計訊訌討訏訐訒訓訕訖託記訛訝訟訢訣訥訩訪設許訴訶診註証詀詁詆詎詐詒詔評詖詗詘'
    '詛詝詞詠詡詢詣試詩詪詫詬詭詮詰話該詳詵詷詼詿誄誅誆誇誌認誑誒誕誘誚語誠誡誣誤誥誦誨說説誰課誶誹誼誾調諂諄談諉請諍諏諑諒諓論諗諛諜諝諞諟諡諢諤諦諧諫諭諮諱諲諳諴諶諷諸諺諼諾謀謁謂謄謅謊謎謏謐謔謖謗謙謚講謝謠謡謨謫謬謭謳謹謾譁證譎譏譓譖識譙譚譜譞譟譫譭譯議譴護譸譽譾讀讅變讋讌讎讒讓讕讖讚讜讞谿豈豎豐豔豬豶貍貓貙貝貞貟負財貢貧貨販貪貫責貯貰貲貳貴貶買貸貺費貼貽貿賀賁賂賃賄賅資賈賊賑賒賓賕賙賚賜賞賠賡賢賣'
    '賤賦賧質賫賬賭賰賴賵賺賻購賽賾贄贅贇贈贊贋贍贏贐贓贔贖贗贛贜赬趕趙趨趲跡踐踰踴蹌蹕蹟蹠蹣蹤蹺躂躉躊躋躍躎躑躒躓躕躚躡躥躦躪軀車軋軌軍軏軑軒軔軛軝軟軤軫軲軸軹軺軻軼軾較輄輅輇輈載輊輋輒輓輔輕輗輛輜輝輞輟輥輦輩輪輬輮輯輳輶輸輻輼輾輿轀轂轄轅轆轉轍轎轔轟轡轢轤辦辭辮辯農迴逕這連週進遊運過達違遙遜遞遠遡適遲遶遷選遺遼邁還邇邊邏邐郟郵鄆鄉鄒鄔鄖鄧鄩鄭鄰鄲鄳鄴鄶鄺酇酈醃醖醜醞醟醣醫醬醱醲釀釁釃釅釋釐釒釓釔釕釗'
    '釘釙針釣釤釦釧釩釴釵釷釹釺釾釿鈀鈁鈃鈄鈅鈇鈈鈉鈍鈎鈐鈑鈒鈔鈕鈞鈡鈣鈥鈦鈧鈮鈰鈳鈴鈷鈸鈹鈺鈽鈾鈿鉀鉅鉆鉈鉉鉊鉋鉍鉑鉕鉗鉚鉛鉝鉞鉢鉤鉥鉦鉧鉬鉭鉮鉳鉶鉷鉸鉺鉻鉿銀銃銅銈銍銑銓銖銘銚銛銜銠銣銥銦銨銩銪銫銬銱銳銶銷銹銻銼鋁鋃鋅鋇鋌鋏鋐鋒鋗鋙鋝鋟鋣鋤鋥鋦鋨鋩鋪鋭鋮鋯鋰鋱鋶鋸鋹鋼錀錁錄錆錇錈錏錐錒錕錘錙錚錛錞錟錠錡錢錤錦錨錩錫錮錯録錳錶錸錼鍀鍁鍃鍅鍆鍇鍈鍊鍋鍍鍔鍘鍚鍛鍠鍤鍥鍩鍬鍭鍰鍵鍶鍺鍼鍾鎂鎄鎇鎊鎌鎓鎔鎖鎘鎚'
    '鎛鎝鎡鎢鎣鎦鎧鎩鎪鎬鎭鎮鎰鎲鎳鎵鎶鎸鎿鏃鏇鏈鏌鏍鏏鏐鏑鏗鏘鏜鏝鏞鏟鏡鏢鏤鏨鏰鏵鏷鏹鏺鏻鏽鐃鐄鐇鐋鐍鐏鐐鐒鐓鐔鐘鐙鐝鐠鐥鐦鐧鐨鐩鐫鐮鐯鐲鐳鐵鐶鐸鐺鐽鐿鑄鑊鑌鑑鑒鑔鑕鑞鑠鑣鑥鑪鑭鑰鑱鑲鑷鑹鑼鑽鑾鑿钁钂長門閂閃閆閈閉開閌閎閏閑閒間閔閘閡閣閤閥閨閩閫閬閭閱閲閶閹閻閼閽閾閿闃闆闇闈闉闊闋闌闍闐闑闒闓闔闕闖關闞闠闡闢闤闥陘陝陞陣陰陳陸陽隉隊階隑隕際隤隨險隮隯隱隴隸隻雋雖雙雛雜雞離難雲電霑霢霧霽靂靄靆靈靉靚靜靝'
    '靦靨鞏鞝鞦鞽韁韃韆韉韋韌韍韓韙韜韝韞韻響頁頂頃項順頇須頊頌頍頎頏預頑頒頓頔頗領頜頠頡頤頦頫頭頮頰頲頴頵頷頸頹頻頽顆題額顎顏顒顓顔顗願顙顛類顢顥顧顫顬顯顰顱顳顴風颭颮颯颱颳颶颸颺颻颼飀飄飆飈飛飠飢飣飥飩飪飫飭飯飱飲飴飼飽飾飿餃餄餅餈餉養餌餎餏餑餒餓餕餖餗餘餚餛餜餞餡館餬餱餳餵餶餷餸餺餼餾餿饁饃饅饈饉饊饋饌饑饒饗饘饜饞饢馬馭馮馱馳馴馹馼駁駃駉駐駑駒駓駔駕駘駙駛駝駟駡駢駪駭駰駱駸駼駿騁騂騄騅騊騌騍騎騏騑'
    '騖騙騞騠騤騧騫騭騮騰騱騵騶騷騸騾驀驁驂驃驄驅驊驌驍驎驏驕驗驚驛驟驢驤驥驦驪驫骯髏髒體髕髖髮鬆鬍鬚鬢鬥鬧鬨鬩鬮鬱鬹魎魘魚魛魟魢魨魯魴魷魺鮀鮁鮃鮆鮈鮊鮋鮍鮎鮐鮑鮒鮓鮚鮜鮝鮞鮟鮠鮡鮣鮦鮪鮫鮭鮮鮳鮶鮸鮺鯀鯁鯇鯉鯊鯒鯔鯕鯖鯗鯛鯝鯡鯢鯤鯧鯨鯪鯫鯰鯴鯷鯻鯽鯿鰁鰂鰃鰆鰈鰉鰊鰌鰍鰏鰐鰒鰓鰛鰜鰟鰠鰣鰤鰥鰧鰨鰩鰭鰮鰱鰲鰳鰵鰶鰷鰹鰺鰻鰼鰾鱀鱂鱅鱇鱈鱉鱒鱔鱖鱗鱘鱚鱝鱟鱠鱣鱤鱧鱨鱭鱯鱲鱷鱸鱺鳥鳧鳩鳬鳲鳳鳴鳶鳾鴆鴇鴉鴒鴕鴛鴝鴞'
    '鴟鴣鴦鴨鴯鴰鴴鴷鴻鴿鵁鵂鵃鵏鵐鵑鵒鵓鵜鵝鵟鵠鵡鵪鵬鵮鵯鵰鵲鵷鵾鶄鶇鶉鶊鶓鶖鶘鶚鶠鶡鶥鶩鶪鶬鶯鶱鶲鶴鶹鶺鶻鶼鶿鷀鷁鷂鷄鷉鷊鷓鷖鷗鷙鷚鷟鷥鷦鷫鷭鷯鷲鷳鷴鷸鷹鷺鷽鸂鸇鸊鸌鸏鸑鸕鸘鸚鸛鸝鸞鹵鹹鹺鹼鹽麗麥麩麪麫麬麯麳麴麵麼麽黃黌點黨黲黴黶黷黽黿鼂鼉鼕鼴齊齋齎齏齒齔齕齗齘齙齜齟齠齡齣齦齧齪齬齮齯齲齶齷齼龍龎龐龑龔龕龜鿁鿓𠁞𠗣𡃕𡅏𡑍𡑭𡓾𡔖𡞵𡠹𡢃𡮉𡮣𡳳𡻕𡾱𢣚𢶫𢹿𣈶𣙎𣞻𣠩𣠲𣯶𣾷𤁣𤅶𤓩𤪺𤫩𤳸𥊝𥌃𥕥𥖅𥗽𥢢𥸠𥼽𦘧𦣎𦪙𧜗𧜵'
    '𧝞𧟀𧩙𧵳𧶧𨊰𨊸𨋢𨤻𨦫𨧀𨧜𨨏𨭆𨭎𨯅𩞯𩠴𩣑𩶘𰻞'
)
_ZH_HANS_SIMP = (
    '㑔㑇㐹刾𠵾㘎㚯㛣𡞱㟆𫵷㤘㨫㧐擜𤠋𥇢䀥鿎䌶䌺䌻䌿䌾䍠䎬𬜯䙌䜧䞍𫟦䦂鿏𬭯䥾䦶䦷𨸟𫠊䯅鲃䲣䲝鳚鳤鹮丢并干乱亘亚伫布占并来仑侣局俣系伣侠伡私伥俩俫仓个们幸伦㑈伟㐽侧侦伪㐷杰伧伞备家佣偬传伛债伤倾偻仅佥侨仆伪𫢸侥偾雇价仪俊侬亿侩俭傤傧俦侪尽偿优储俪㑩傩傥俨凶兑儿兖内两册胄幂净冻凛凯别删刭则克刹刬刚剥剐剀创铲划札剧刘刽刿剑㓥剂㔉劲动务勋胜劳势𪟝勚劢勋励劝匀匦汇匮区协恤却即厍厕历厌厉厣参叁丛咤吴呐吕呙员呗念问启'
    '哑启唡㖞唤丧吃乔单哟呛啬唝吗呜唢𠮶哔叹喽啯呕啧尝唛哗唠啸叽哓呒啴恶嘘㖊咝哒哝哕嗳哙喷吨当咛吓哜尝噜啮咽呖𠰷咙向亸喾严嘤啭嗫嚣冁呓啰苏嘱囱囵国围园圆图团坝垭𫭢采执坚垩垴埚尧报场块茔垲埘涂冢坞埙尘𫭟堑𪣻垫坠𫮃堕坛坟垯墙垦坛垱埙压𡋤垒圹垆坛坏垄垅坜坝塆壮壶壸寿够梦伙夹奂奥奁夺奖奋姹妆姗奸𫰛娱娄妇娅娲妫㛀媪妈袅妪妩娴娴婳妫媭娆婵娇嫱嫒嬷嫔婴婶娘㛤娈孙学𡥧孪宫采寝实宁审写宽宠宝将专寻对导尴届尸屃屉屡层屦属冈'
    '峰岘岛峡崃昆岗仑峥岽岚岁𫶇㟥嵝崭岖嵚崂峤峣峄峃崄嵘岭屿岳岿峦巅岩𪩘巯卺帅师帐带帧帏㡎帼帻帜币帮帱并干几库厕厢厩厦庼荫厨厮𫷷庙厂庑废广廪庐厅弑吊弪张强𫸩别弹弥弯录汇彟彦雕彨佛后径从徕复征彻恒耻悦悮怅闷凄恶恼恽恻爱惬悫怆恺忾栗态愠惨惭恸惯悫怄怂虑悭庆㥪戚欲忧惫怜凭愦慭惮愤悯怃宪忆恳应怿懔蒙怼懑㤽恹惩懒怀悬忏惧慑恋戆戋戗戬战戯戏户捍抛拼捝挲挟舍扪挨卷扫抡㧏挜挣挂采拣扬换挥搄损摇捣扇揾抢掴掼搂挚抠抟折掺捞'
    '挦撑挠㧑挢掸拨抚扑揿挞挝捡拥掳择击挡㧟担据挤抬捣拟摈拧搁掷扩撷摆擞撸㧰扰摅撵拢拦撄搀撺携摄攒挛摊搅揽教敚败叙敌数敛毙敩斓斩断于旗既升时晋𬀪昼晕晖𬀩旸畅暂晔历昙晓向暧旷𣆐昽晒书会𦛨胧术东拐栅拐查𣐕杆栀枧𬂩条枭棁弃棋枨枣栋㭎栈栖梾桠㭏杨枫桢业极矩干杩荣榅桤构枪杠梿椠椁椮桨椢椝桩乐枞梁楼标枢㭤样榝㭴桪朴树桦椫桡桥机椭横𣓿檩柽档桧槚检樯梼台槟柠槛柜𬃊橹榈栉椟橼栎橱槠栌枥橥榇蘖栊榉樱栏榉权椤栾𣗋榄棂钦叹欧欤'
    '欢岁历归殁残殒殇㱮殚僵殓殡㱩歼杀壳壳毁殴毵牦毡氇气氢氩氲泛泛污决没冲况溯泄汹浃𬇙泾涚凉凄泪渌净凌沦渊涞浅涣减沨涡测浑凑𣲗浈涌汤沩准沟温浉涢湿沧灭涤荥汇沪滞渗卤浒浐滚满渔溇𬇹沤汉涟渍涨溆渐浆颍泼洁𣲘沩㴋潜润浔溃滗涠涩浇涝沄涧渑泽滪泶𬇕浍淀㳠浊浓㳡𣸣湿泞溁蒙浕济涛㳔滥潍滨溅泺滤澛滢渎㲿泻沈浏濒泸沥潇潆潴泷濑弥潋澜沣滠洒𪷽漓滩𣺼灏㳕湾滦滟滟灾为乌烃无炼炜烟茕焕烦炀㶽煴荧炝𬉼热颎炽𬊤烨灯炖烧𬊈烫焖营灿毁烛'
    '烩㶶熏烬焘烁炉烂争为爷尔床墙牍抵牵荦牦犊牺状狭狈狰犹狲犸呆狱狮奖独狯猃狝狞㺍获猎犷兽獭献猕猡现雕珐珲玮玚琐瑶莹玛玱琏𫞩𬍤𬍡琎玑瑷珰㻅环玙瑸玺璇𬍛琼珑璎瓒𤩽瓯瓮产产亩毕画异画当畴叠痉酸疴痖疯疡痪瘗疮疟瘆疭瘘瘘疗痨痫瘅愈疠瘪痴痒疖症疬癞癣瘿瘾痈瘫癫发皂皑疱皲皱杯盗盏尽监盘卢荡真眦众𪾢困睁睐眍䁖瞒瞆睑蒙眬瞩矫朱硁硖砗砚埼硕砀砜确码䂵硙砖硵碜碛矶硗䃅硚础𬒈碍矿砺砾矾砻秘禄祸祯祎祃御禅礼祢祷秃籼税秆䅉棱禀种'
    '称谷䅟稣积颖秾穑秽稳获穞窝洼穷窑窎窭窥窜窍窦灶窃竖竞笔笋笕䇲个笺筝札节范筑箧筼筿𬕂笃筛筚𥮾箦篓蓑箪简篑箫筜签帘篮𥫣筹䉤箓篯箨籁笼签笾簖篱箩吁粤粽糁粪粮团粝籴粜纟纠纪纣𬘓约红纡纥纨纫纹纳纽纾纯纰纼纱纮纸级纷纭纴𬘘纺䌷扎细绂绁绅纻绍绀绋绐绌终弦组䌹绊绗结绝绦绔绞络绚给绒𬘡绖统丝绛绝绢𫄨绑绡𬘫绠绨绣绤𬘩绥䌼捆经𫄧综𬘭缍绿𫟅绸绻𬘯𬘬线绶维绹绾纲网绷缀彩纶绺绮绽绰绫绵绲缁紧绯绿绪绬绱缃缄缂线缉缎缔缗缘缌编缓'
    '缅纬缑缈练缏缇致缊萦缙缢缒绉缣缊缞缚缜缟缛县绦缝缡缩𬙂纵缧䌸纤缦絷缕缥总绩绷缫缪缯织缮缭绕绣缋绳绘系茧缰缳缲缴𫄷䍁绎𦈡继缤缱䍀𫄸𬙊颣缬纩续累缠缨才𬙋纤缵缆钵䓨坛罂坛罚骂罢罗罴羁芈群羟羡义膻习玩翚翘翙耧耢圣闻联聪声耸聩聂职聍听聋肃胁脉胫唇修脱胀肾胨脶脑肿脚肠腽腘肤䏝胶𦝼腻胆脍脓脸脐膑腊胪脏脔臜卧临台与兴举旧铺馆舱舣舰舻艰艳刍苎兹荆庄茎荚苋华庵烟苌莱万荝莴叶荭荮苇药荤𫇭搜莼莳蒀莅苍荪席盖莲苁莼荜𬜬卜参'
    '蒌蒋葱茑荫𫈟𫇭荨蒇荞荬芸莸荛蒉荡芜萧蓣蕰荟蓟芗姜蔷荙莶荐萨苧䓓苔荠蓝荩艺药薮䓖蕴苈蔼蔺萚蕲芦苏蕴苹藓蔹𦻕茏兰蓠萝蔂𬟁处虚虏号亏虬蛱蜕蚬𬟽蚀猬虾虱蜗蛳蚂萤䗖蝼螀蛰蝈螨虮蝉蛲虫𫊻蛏蚁蚃蝇虿蝎蛴蝾蚝蜡蛎蟏蛊蚕蛮众蔑术同胡卫冲衮夹袅里补装里制复裈袆裤裢褛亵𫌀裥裥袯袄裣裆褴袜摆衬袭襕核见觃规觅视觇觋觍觎亲觊觏觐觑觉览觌观觞觯触讠订讣计讯讧讨𬣙讦讱训讪讫托记讹讶讼䜣诀讷讻访设许诉诃诊注证𧮪诂诋讵诈诒诏评诐诇诎'
    '诅𬣞词咏诩询诣试诗𬣳诧诟诡诠诘话该详诜𫍣诙诖诔诛诓夸志认诳诶诞诱诮语诚诫诬误诰诵诲说说谁课谇诽谊訚调谄谆谈诿请诤诹诼谅𬣡论谂谀谍谞谝𬤊谥诨谔谛谐谏谕咨讳𬤇谙𫍯谌讽诸谚谖诺谋谒谓誊诌谎谜𫍲谧谑谡谤谦谥讲谢谣谣谟谪谬谫讴谨谩哗证谲讥𬤝谮识谯谭谱𫍽噪谵毁译议谴护诪誉谫读谉变詟䜩雠谗让谰谶赞谠谳溪岂竖丰艳猪豮狸猫䝙贝贞贠负财贡贫货贩贪贯责贮贳赀贰贵贬买贷贶费贴贻贸贺贲赂赁贿赅资贾贼赈赊宾赇赒赉赐赏赔赓贤卖'
    '贱赋赕质赍账赌䞐赖赗赚赙购赛赜贽赘赟赠赞赝赡赢赆赃赑赎赝赣赃赪赶赵趋趱迹践逾踊跄跸迹跖蹒踪跷跶趸踌跻跃䟢踯跞踬蹰跹蹑蹿躜躏躯车轧轨军𫐄轪轩轫轭𬨂软轷轸轱轴轵轺轲轶轼较𨐈辂辁辀载轾𪨶辄挽辅轻𫐐辆辎辉辋辍辊辇辈轮辌𫐓辑辏𬨎输辐辒辗舆辒毂辖辕辘转辙轿辚轰辔轹轳办辞辫辩农回径这连周进游运过达违遥逊递远溯适迟绕迁选遗辽迈还迩边逻逦郏邮郓乡邹邬郧邓𬩽郑邻郸𫑡邺郐邝酂郦腌酝丑酝蒏糖医酱酦𬪩酿衅酾酽释厘钅钆钇钌钊'
    '钉钋针钓钐扣钏钒𬬩钗钍钕钎䥺𬬱钯钫钘钭钥𫓧钚钠钝钩钤钣钑钞钮钧钟钙钬钛钪铌铈钶铃钴钹铍钰钸铀钿钾巨钻铊铉𬬿铇铋铂钷钳铆铅𫟷钺钵钩𬬸钲𬭁钼钽𬬹锫铏𫟹铰铒铬铪银铳铜𫓯铚铣铨铢铭铫铦衔铑铷铱铟铵铥铕铯铐铞锐𨱇销锈锑锉铝锒锌钡铤铗𬭎锋𫓶铻锊锓铘锄锃锔锇铓铺锐铖锆锂铽锍锯𬬮钢𬬭锞录锖锫锩铔锥锕锟锤锱铮锛𬭚锬锭锜钱𫓹锦锚锠锡锢错录锰表铼镎锝锨锪钫钔锴锳炼锅镀锷铡钖锻锽锸锲锘锹𬭤锾键锶锗针钟镁锿镅镑镰𬭩镕锁镉锤'
    '镈𨱏镃钨蓥镏铠铩锼镐镇镇镒镋镍镓鿔镌镎镞旋链镆镙𬭬镠镝铿锵镗镘镛铲镜镖镂錾镚铧镤镪䥽𬭸锈铙𨱑𫔍铴𫔎𨱔镣铹镦镡钟镫镢镨䦅锎锏镄𬭼镌镰䦃镯镭铁镮铎铛𫟼镱铸镬镔鉴鉴镲锧镴铄镳镥𬬻镧钥镵镶镊镩锣钻銮凿镢镋长门闩闪闫闬闭开闶闳闰闲闲间闵闸阂阁合阀闺闽阃阆闾阅阅阊阉阎阏阍阈阌阒板暗闱𬮱阔阕阑阇阗𫔶阘闿阖阙闯关阚阓阐辟阛闼陉陕升阵阴陈陆阳陧队阶𬮿陨际𬯎随险𬯀陦隐陇隶只隽虽双雏杂鸡离难云电沾霡雾霁雳霭叇灵叆靓静靔'
    '腼靥巩绱秋鞒缰鞑千鞯韦韧韨韩韪韬鞲韫韵响页顶顷项顺顸须顼颂𫠆颀颃预顽颁顿𬱖颇领颌𬱟颉颐颏𫖯头颒颊颋颕𫖳颔颈颓频颓颗题额颚颜颙颛颜𫖮愿颡颠类颟颢顾颤颥显颦颅颞颧风飐飑飒台刮飓飔飏飖飕飗飘飙飚飞饣饥饤饦饨饪饫饬饭飧饮饴饲饱饰饳饺饸饼糍饷养饵饹饻饽馁饿馂饾𫗧余肴馄馃饯馅馆糊糇饧喂馉馇𩠌馎饩馏馊馌馍馒馐馑馓馈馔饥饶飨𫗴餍馋馕马驭冯驮驰驯驲𫘜驳𫘝𬳶驻驽驹𬳵驵驾骀驸驶驼驷骂骈𬳽骇骃骆骎𬳿骏骋骍𫘧骓𫘦骔骒骑骐𬴂'
    '骛骗𬴃𫘨骙䯄骞骘骝腾𫘬𫘪驺骚骟骡蓦骜骖骠骢驱骅骕骁𬴊骣骄验惊驿骤驴骧骥骦骊骉肮髅脏体髌髋发松胡须鬓斗闹哄阋阄郁鬶魉魇鱼鱽𫚉鱾鲀鲁鲂鱿鲄𬶍鲅鲆𫚖𬶋鲌鲉鲏鲇鲐鲍鲋鲊鲒鲘鲞鲕𩽾𬶏𬶐䲟鲖鲔鲛鲑鲜鲓鲪𩾃鲝鲧鲠鲩鲤鲨鲬鲻鲯鲭鲞鲷鲴鲱鲵鲲鲳鲸鲮鲰鲶鲺鳀𬶟鲫鳊鳈鲗鳂䲠鲽鳇𬶠䲡鳅鲾鳄鳆鳃鳁鳒鳑鳋鲥𫚕鳏䲢鳎鳐鳍鳁鲢鳌鳓鳘𬶭鲦鲣鲹鳗鳛鳔𬶨鳉鳙𩾌鳕鳖鳟鳝鳜鳞鲟𬶮鲼鲎鲙鳣鳡鳢鲿鲚鳠𫚭鳄鲈鲡鸟凫鸠凫鸤凤鸣鸢䴓鸩鸨鸦鸰鸵鸳鸲鸮'
    '鸱鸪鸯鸭鸸鸹鸻䴕鸿鸽䴔鸺鸼𬷕鹀鹃鹆鹁鹈鹅𫛭鹄鹉鹌鹏鹐鹎雕鹊鹓鹍䴖鸫鹑鹒鹋鹙鹕鹗𬸘鹖鹛鹜䴗鸧莺𬸣鹟鹤鹠鹡鹘鹣鹚鹚鹢鹞鸡䴘鹝鹧鹥鸥鸷鹨𬸦鸶鹪鹔𬸪鹩鹫鹇鹇鹬鹰鹭鸴㶉鹯䴙鹱鹲𬸚鸬鹴鹦鹳鹂鸾卤咸鹾碱盐丽麦麸面面𤿲曲𪎌曲面么么黄黉点党黪霉黡黩黾鼋鼌鼍冬鼹齐斋赍齑齿龀龁龂𬹼龅龇龃龆龄出龈啮龊龉𬺈𫠜龋腭龌𬺓龙厐庞䶮龚龛龟䜤鿒𠀾㓆𠴛𠲥𫭼𡋗𡋀𡍣㛟㛿㛠𡭜𡭬𡳃岁㟜𢘝𢫞𢬦暅㭣𣘓𣞎𣑶毶㳢𣺽𣷷𤊰㻘㻏𤳄𥅿𥅘𥐰𥐯𬒗䅪𥮋𥹥𡳒𦟗䑽䘞䙊'
    '䘛𧝧䜥䞌䞎䢀䢁䢂𨤰䦀𬭊䦁𬭛𬭶𬭳䥿䭪𩠠䯃䲞𰻝'
)
_ZH_HANS_TABLE: dict[int, str] | None = None


def to_simplified_zh(text: str) -> str:
    """把展示文本中的繁体/日文汉字归一为简体中文（字符级，不改动非汉字）。"""
    global _ZH_HANS_TABLE
    if not text:
        return text
    if _ZH_HANS_TABLE is None:
        _ZH_HANS_TABLE = str.maketrans(_ZH_HANS_TRAD, _ZH_HANS_SIMP)
    return text.translate(_ZH_HANS_TABLE)


def _lookup_public_region(ip: str) -> str:
    """公开 IP 归属地：ipwho.is，短超时 + 进程内缓存；失败返回未知地区。"""
    cached = _IP_REGION_CACHE.get(ip)
    if cached:
        return cached
    try:
        url = f"https://ipwho.is/{quote(ip)}?lang=zh-CN"
        request = urllib.request.Request(url, headers={"User-Agent": "CloudJian/1.0"})
        with urllib.request.urlopen(request, timeout=_IP_REGION_TIMEOUT) as response:
            data = json.loads(response.read(4096).decode("utf-8", "replace"))
        if not isinstance(data, dict) or not data.get("success"):
            return "未知地区"
        country = to_simplified_zh(str(data.get("country") or "").strip())
        region = to_simplified_zh(str(data.get("region") or "").strip())
        city = to_simplified_zh(str(data.get("city") or "").strip())
        if not country:
            return "未知地区"
        detail = city or region
        location = f"{country} · {detail}" if detail and detail != country else country
    except Exception:  # noqa: BLE001 - 归属地只作展示，网络失败不影响主流程
        return "未知地区"
    if len(_IP_REGION_CACHE) >= 256:
        _IP_REGION_CACHE.clear()
    _IP_REGION_CACHE[ip] = location
    return location


def _local_region_of_ip(value: str) -> str:
    """仅本地可判定的归属地（规则段 / 本机 / 内网）；公开 IP 返回「未知地区」，不发起外网请求。"""
    for prefix, region in _IP_REGION_RULES:
        if value.startswith(prefix):
            return region
    local_kind = _local_ip_kind(value)
    if local_kind:
        return local_kind
    return "未知地区"


def region_of_ip(ip: str | None) -> str:
    """IP 归属地：本机/内网即时判断，公开 IP 调 ipwho.is 查询。

    结果只作展示，不能用于安全判定；查询失败返回「未知地区」。
    仅用于后台异步回填/显式查询；请求鉴权与访问记录路径使用本地判定，不阻塞请求。
    """
    value = str(ip or "").strip()
    if not value:
        return "未知地区"
    local = _local_region_of_ip(value)
    if local != "未知地区":
        return local
    return _lookup_public_region(value)


def client_app(event: Mapping[str, Any]) -> str:
    """按 User-Agent 归类访问端。"""
    ua = str(header(event, "User-Agent") or "").lower()
    if "cloudjian-desktop" in ua:
        return "桌面端"
    if "android" in ua:
        return "Android"
    if "iphone" in ua or "ipad" in ua or "ios" in ua:
        return "iOS"
    return "Web"


def _access_log_entry(event: Mapping[str, Any], iat_ms: int, ip: str | None) -> dict[str, Any]:
    return {
        "log_id": new_ulid(),
        "app": client_app(event),
        "accessed_at": int(iat_ms),
        "ip": ip,
        "location": _local_region_of_ip(str(ip or "").strip()),
    }


def _access_log_location(ip: str | None, previous: Any = None) -> str:
    """请求路径只做本地归属地判定；已有回填结果不被「未知地区」覆盖。"""
    local = _local_region_of_ip(str(ip or "").strip())
    if local != "未知地区":
        return local
    previous_text = to_simplified_zh(str(previous or "").strip())
    if previous_text and previous_text != "未知地区":
        return previous_text
    return "未知地区"


def _upsert_access_log(
    logs: list[dict[str, Any]], event: Mapping[str, Any], iat_ms: int, ip: str | None
) -> None:
    """同一 IP 只保留一条访问记录，更新时间与访问端后移到最前。"""
    if ip:
        for index, entry in enumerate(logs):
            if entry.get("ip") == ip:
                updated = dict(entry)
                updated["app"] = client_app(event)
                updated["accessed_at"] = int(iat_ms)
                updated["location"] = _access_log_location(ip, entry.get("location"))
                logs.pop(index)
                logs.insert(0, updated)
                return
    logs.insert(0, _access_log_entry(event, iat_ms, ip))


def record_last_login(event: Mapping[str, Any], user_uuid: str, iat_ms: int, ip: str | None = None) -> None:
    """把 AccessToken 的 iat 与来源 IP 记为最近登录，并追加一条访问记录。

    iat 前进时写一次；同一 iat 但注册表里还没有 IP 时补写一次。
    同一会话的后续请求 iat 不变且已有 IP，不再写。写失败只记日志，不阻断本次请求。
    写入只更新 last_login_at/last_login_ip/access_logs，并以读取到的 last_login_at
    为条件；并发冲突时重读重试，绝不整行覆盖 status/role/password_changed_at。
    """
    try:
        for _ in range(3):
            item = ddbx.get_registry_item(user_uuid)
            if not item:
                return
            last = int(item.get("last_login_at") or 0)
            logs = [entry for entry in (item.get("access_logs") or []) if isinstance(entry, dict)]
            if last < iat_ms:
                new_last = iat_ms
                new_ip = ip
                _upsert_access_log(logs, event, iat_ms, ip)
            elif last == iat_ms and ip and not item.get("last_login_ip"):
                new_last = last
                new_ip = ip
                if logs and int(logs[0].get("accessed_at") or 0) == iat_ms:
                    logs[0]["ip"] = ip
                    logs[0]["location"] = _access_log_location(ip, logs[0].get("location"))
                else:
                    _upsert_access_log(logs, event, iat_ms, ip)
            else:
                return
            new_logs = logs[: const.ACCESS_LOG_LIMIT]
            if ddbx.update_registry_last_login(user_uuid, last, new_last, new_ip, new_logs):
                attach_log(event, last_login_at=new_last, last_login_ip=new_ip, access_logs=len(new_logs))
                return
        attach_log(event, last_login_conflict=True)
    except Exception as exc:  # 最近登录只是展示信息
        attach_log(event, last_login_error=type(exc).__name__)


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
    if row.get("auth_pending"):
        raise ApiError(401, "AUTH_TOKEN_STALE")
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


def attach_log(event: Mapping[str, Any], **fields: Any) -> None:
    if isinstance(event, dict):
        event.setdefault("_cloudjian", {}).setdefault("log", {}).update(fields)


# ---------------------------------------------------------------------------
# API Key 与 MCP 接入
# ---------------------------------------------------------------------------

API_KEY_ID_RE = re.compile(r"^[0-9a-f]{16}$")


def is_api_key_id(value: Any) -> bool:
    return isinstance(value, str) and bool(API_KEY_ID_RE.match(value))


def new_api_key_material() -> dict[str, str]:
    """生成新 API Key：key_id（16 位小写十六进制）+ 随机 secret，只返回一次明文。"""

    key_id = secrets.token_hex(const.API_KEY_ID_LEN // 2)
    secret = secrets.token_urlsafe(const.API_KEY_SECRET_BYTES)
    return {
        "key_id": key_id,
        "secret": secret,
        "key": f"{const.API_KEY_PREFIX}{key_id}_{secret}",
        "prefix": f"{const.API_KEY_PREFIX}{key_id[:8]}",
        "secret_hash": sha256_text(secret),
    }


def api_key_view(record: Mapping[str, Any]) -> dict[str, Any]:
    """API Key 对外展示字段（不含明文与哈希）。"""

    expires_at = record.get("expires_at")
    last_used_at = record.get("last_used_at")
    return {
        "key_id": str(record.get("key_id") or ""),
        "name": str(record.get("name") or ""),
        "prefix": str(record.get("prefix") or ""),
        "scopes": [str(scope) for scope in (record.get("scopes") or [])],
        "created_at": int(record.get("created_at") or 0),
        "expires_at": None if expires_at is None else int(expires_at),
        "last_used_at": None if last_used_at is None else int(last_used_at),
    }


def validate_api_key_name(value: Any) -> str:
    if not isinstance(value, str):
        raise ApiError(400, "API_KEY_FIELD_INVALID")
    name = normalize_text(value).strip()
    if not name or len(name) > const.API_KEY_NAME_MAX_LEN or has_control(name):
        raise ApiError(400, "API_KEY_FIELD_INVALID")
    return name


def validate_api_key_scopes(value: Any) -> list[str]:
    if not isinstance(value, list):
        raise ApiError(400, "API_KEY_FIELD_INVALID")
    if value == [const.API_KEY_SCOPE_READ]:
        return [const.API_KEY_SCOPE_READ]
    if value == [const.API_KEY_SCOPE_READ, const.API_KEY_SCOPE_WRITE]:
        return [const.API_KEY_SCOPE_READ, const.API_KEY_SCOPE_WRITE]
    raise ApiError(400, "API_KEY_FIELD_INVALID")


def validate_api_key_expires_in(value: Any) -> str:
    if not isinstance(value, str):
        raise ApiError(400, "API_KEY_FIELD_INVALID")
    if value == const.API_KEY_EXPIRY_NEVER or value in const.API_KEY_EXPIRY_DAYS:
        return value
    raise ApiError(400, "API_KEY_FIELD_INVALID")


def api_key_expires_at(expires_in: str, now: int, current_expires_at: int | None = None) -> int | None:
    """按续期规则计算 expires_at：从 max(now, 当前 expires_at) 起算；never 返回 None。"""

    if expires_in == const.API_KEY_EXPIRY_NEVER:
        return None
    days = const.API_KEY_EXPIRY_DAYS[expires_in]
    base = int(current_expires_at) if current_expires_at is not None and int(current_expires_at) > now else now
    return base + days * const.MS_PER_DAY


def _parse_api_key_authorization(event: Mapping[str, Any]) -> tuple[str, str]:
    raw = (header(event, "Authorization") or "").strip()
    if not raw:
        raise ApiError(401, "API_KEY_INVALID")
    parts = raw.split(" ", 1)
    if len(parts) != 2 or parts[0].lower() != "bearer":
        raise ApiError(401, "API_KEY_INVALID")
    token = parts[1].strip()
    if not token.startswith(const.API_KEY_PREFIX):
        raise ApiError(401, "API_KEY_INVALID")
    key_id, sep, secret = token[len(const.API_KEY_PREFIX) :].partition("_")
    if not sep or not is_api_key_id(key_id) or not secret:
        raise ApiError(401, "API_KEY_INVALID")
    return key_id, secret


def api_key_guard(event: Mapping[str, Any]) -> dict[str, Any]:
    """POST /mcp 鉴权：格式/存在/哈希 → 过期 → 注册表状态 → 每 Key 限流。

    通过后写入 event._cloudjian.caller 供访问日志使用，并尽力更新 last_used_at（至多 60 秒一次）。
    """

    key_id, secret = _parse_api_key_authorization(event)
    record = ddbx.get_api_key(key_id)
    if not record:
        raise ApiError(401, "API_KEY_INVALID")
    expected_hash = str(record.get("secret_hash") or "")
    if not expected_hash or not hmac.compare_digest(expected_hash, sha256_text(secret)):
        raise ApiError(401, "API_KEY_INVALID")

    now = now_ms()
    expires_at = record.get("expires_at")
    if expires_at is not None and int(expires_at) <= now:
        raise ApiError(401, "API_KEY_EXPIRED")

    owner_uuid = str(record.get("owner_uuid") or "")
    row = registry_row(owner_uuid) if owner_uuid else None
    if row is None:
        raise ApiError(401, "API_KEY_INVALID")
    if str(row.get("status") or "") in (const.USER_STATUS_DISABLED, const.USER_STATUS_DELETING):
        raise ApiError(403, "ACCOUNT_DISABLED")
    if row.get("auth_pending"):
        raise ApiError(401, "API_KEY_INVALID")

    try:
        allowed, count = consume_rate_limit(
            f"apikey:{key_id}",
            const.API_KEY_RATE_LIMIT,
            const.API_KEY_RATE_WINDOW_SEC,
            now,
        )
    except Exception as exc:  # noqa: BLE001 - 限流存储异常失败关闭
        record_soft_log(rate_limit_failed=type(exc).__name__)
        raise ApiError(500, "INTERNAL_ERROR", log_code=const.LOG_CODE_RATE_LIMIT_FAILED) from exc
    if not allowed:
        retry_after = rate_limit_retry_after(const.API_KEY_RATE_WINDOW_SEC, now)
        attach_log(event, rate_limited="key", rate_key_count=count)
        raise ApiError(429, "API_KEY_RATE_LIMITED", headers={"Retry-After": str(retry_after)})

    try:
        ddbx.touch_api_key_last_used(key_id, now)
    except Exception as exc:  # noqa: BLE001 - 使用时间只作展示，失败不影响调用
        record_soft_log(last_used_update_failed=type(exc).__name__)

    caller = {
        "user_uuid": owner_uuid,
        "role": "api_key",
        "key_id": key_id,
        "scopes": [str(scope) for scope in (record.get("scopes") or [])],
    }
    if isinstance(event, dict):
        event.setdefault("_cloudjian", {})["caller"] = {"user_uuid": owner_uuid, "key_id": key_id}
    attach_log(event, key_id=key_id)
    return caller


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


WIKI_LINK_RE = re.compile(r"\[\[([^\[\]\n]{1,300})\]\]")
# 正文里指向文件库的引用：Markdown 链接 `[..](/files/{id})` 或 HTML `src|href="/files/{id}"`
_FILE_REF_RE = re.compile(
    r"""(?:\]\(\s*|(?:src|href)\s*=\s*["']\s*)/files/([0-9A-Za-z]{26})(?![0-9A-Za-z])""",
    re.IGNORECASE,
)


def parse_file_refs(text: str) -> list[str]:
    """提取正文引用的附件 file_id，去重保序、统一大写，最多 200 个。"""
    refs: list[str] = []
    seen: set[str] = set()
    for match in _FILE_REF_RE.finditer(text or ""):
        file_id = match.group(1).upper()
        if file_id in seen:
            continue
        seen.add(file_id)
        refs.append(file_id)
        if len(refs) >= 200:
            break
    return refs


def parse_wiki_links(text: str) -> list[str]:
    """提取 [[标题]] / [[标题|显示]] / [[笔记本/标题]] 的目标，去重保序。"""
    links: list[str] = []
    seen: set[str] = set()
    for match in WIKI_LINK_RE.finditer(text or ""):
        target = match.group(1).split("|", 1)[0].split("#", 1)[0].strip()
        if not target:
            continue
        target = unicodedata.normalize("NFC", target)
        key = target.casefold()
        if key in seen:
            continue
        seen.add(key)
        links.append(target)
        if len(links) >= 200:
            break
    return links


def build_frontmatter(
    note_id: str,
    title: str,
    slug: str,
    category_path: str,
    tags: Sequence[str],
    lang: str,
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


def get_note_map(owner_uuid: str, note_id: str, generation: str | None = None) -> dict[str, Any] | None:
    item = ddb.get_note_item(note_id, owner_uuid=owner_uuid, generation=generation)
    return ddb.note_pointer_from_item(item) if item else None


def put_note_map(
    owner_uuid: str,
    note_id: str,
    pointer: Mapping[str, Any],
    if_match: str | None = None,
    if_none_match: bool = False,
) -> None:
    """Deprecated no-op：note_map 由 DynamoDB 笔记项承载，不单独写。

    仅为兼容滚动发布期间尚未升级的 src 调用方保留；调用点已移除，
    下一次 Layer 变更可删除本函数。
    """


def delete_note_map(owner_uuid: str, note_id: str) -> None:
    ddb.delete_note_item(note_id)


def get_note(
    owner_uuid: str,
    note_id: str,
    missing_ok: bool = True,
    generation: str | None = None,
) -> tuple[dict[str, Any], dict[str, Any], str, str, str | None] | None:
    """读指针与正文：返回 (pointer, frontmatter, body, raw_text, etag)。"""

    pointer = get_note_map(owner_uuid, note_id, generation=generation)
    if not pointer or pointer.get("state") != const.TARGET_ACTIVE:
        return None
    obj = get_object(str(pointer.get("key") or ""), missing_ok=True)
    if obj is None:
        return None
    frontmatter, body = document_from_bytes(obj["body"])
    if not frontmatter.get("note_id"):
        frontmatter["note_id"] = note_id
    return pointer, frontmatter, body, obj["body"].decode("utf-8"), obj.get("etag")


def note_index_row(owner_uuid: str, pointer: Mapping[str, Any], frontmatter: Mapping[str, Any], size_bytes: int, active_share_count: int = 0, state: str | None = None, trashed_at: int | None = None, has_public_token: bool | None = None, links: Sequence[str] | None = None, files: Sequence[str] | None = None) -> dict[str, Any]:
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
        "links": None if links is None else [str(target) for target in links],
        "files": None if files is None else [str(file_id) for file_id in files],
        "lang": str(frontmatter.get("lang") or "unknown"),
        "state": state or const.TARGET_ACTIVE,
        "version": int(frontmatter.get("version") or 1),
        "created_at": int(frontmatter.get("created_at") or 0),
        "updated_at": int(frontmatter.get("updated_at") or 0),
        "trashed_at": trashed_at,
        "purge_after": (int(trashed_at) + const.TRASH_RETENTION_MS) if trashed_at else None,
        "size_bytes": int(size_bytes),
        "content_sha256": str(frontmatter.get("content_sha256") or ""),
        "has_public_token": bool(token) if has_public_token is None else has_public_token,
        "active_share_count": int(active_share_count),
    }


def list_incoming_shares(grantee_uuid: str) -> list[dict[str, Any]]:
    return ddbx.query_shares_by_grantee(grantee_uuid)


def list_outgoing_shares(owner_uuid: str) -> list[dict[str, Any]]:
    return ddbx.query_shares_by_owner(owner_uuid)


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
    return ddbx.get_share_record(share_id)


def find_share(share_id: str) -> dict[str, Any] | None:
    return ddbx.get_share_record(share_id)


def _adjust_note_share_count(note_id: str, delta: int) -> None:
    """单篇共享计数增减；计数可由索引重建重算，失败不阻断共享主流程。"""
    if not note_id:
        return
    try:
        ddb.add_note_share_count(note_id, delta)
    except Exception:  # noqa: BLE001
        pass


def write_share_record(
    record: Mapping[str, Any],
    if_none_match: bool = False,
    ttl: int | None = None,
) -> bool:
    """写共享记录；if_none_match=True 时条件新建（attribute_not_exists(pk)），返回是否写入成功。"""
    if if_none_match:
        created = ddbx.create_share_record(record, ttl)
    else:
        ddbx.put_share_record(record, ttl)
        created = True
    if created and record.get("status") == const.TARGET_ACTIVE and record.get("target_type") == "note":
        _adjust_note_share_count(str(record.get("target_note_id") or ""), 1)
    return created


def revoke_share_record(record: Mapping[str, Any], revoked_by: str, now: int) -> bool:
    """条件撤销共享（status=active）；返回 True 表示本次成功把 active 置为 revoked。"""
    ttl = const.epoch_sec(now + const.RETENTION_MS)
    revoked = ddbx.revoke_share_doc(str(record.get("share_id") or ""), revoked_by, now, ttl)
    if revoked and record.get("target_type") == "note":
        _adjust_note_share_count(str(record.get("target_note_id") or ""), -1)
    return revoked


def find_incoming_shares(caller_uuid: str) -> list[dict[str, Any]]:
    """收到的共享记录，剔除来源 owner 账号不存在或 status=deleting 的项（读侧即时失效）。"""
    cache: dict[str, bool] = {}
    rows: list[dict[str, Any]] = []
    for record in list_incoming_shares(caller_uuid):
        owner_uuid = str(record.get("owner_uuid") or "")
        if not owner_uuid or not account_readable(owner_uuid, cache):
            continue
        rows.append(record)
    return rows


def find_note_owner(caller_uuid: str, note_id: str) -> str | None:
    owner_uuid = ddb.get_note_owner(note_id)
    return str(owner_uuid) if owner_uuid else None


def share_access_detail(
    caller_uuid: str,
    owner_uuid: str,
    note_id: str,
    category_path: str,
    cache: dict[str, bool] | None = None,
) -> dict[str, Any]:
    """返回命中的共享详情：level / share_id / revoked / target_type / target_dir。

    level=owner 表示笔记归当前用户所有；None 表示无授权。revoked=True 表示存在匹配但已撤销的共享。
    cache 可选，透传给 account_readable（由调用方按请求创建以复用注册表读取）。
    """
    if caller_uuid == owner_uuid:
        return {"level": "owner", "share_id": None, "revoked": False, "target_type": None, "target_dir": None}
    if not account_readable(owner_uuid, cache):
        return {"level": None, "share_id": None, "revoked": False, "target_type": None, "target_dir": None}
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
    """共享笔记本写入：返回 (owner_uuid, share_id)；owner 账号不存在或 deleting 时视为未命中。"""

    cache: dict[str, bool] = {}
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
        owner_uuid = str(record.get("owner_uuid") or "")
        if not account_readable(owner_uuid, cache):
            continue
        return owner_uuid, str(record.get("share_id") or "")
    return None, None


# ---------------------------------------------------------------------------
# 笔记本
# ---------------------------------------------------------------------------


def dir_exists(owner_uuid: str, category_path: str) -> bool:
    if not category_path:
        return True
    item = ddbx.get_dir_item(owner_uuid, category_path)
    return bool(item and item.get("state") == const.TARGET_ACTIVE)


def dir_meta(owner_uuid: str, category_path: str) -> tuple[dict[str, Any] | None, str | None]:
    item = ddbx.get_dir_item(owner_uuid, category_path)
    if not item:
        return None, None
    meta = ddbx.dir_meta_from_item(item)
    # ETag/条件写版本统一使用数值字符串，0 也是合法版本，不能用空串表示
    return meta, str(int(meta.get("updated_at") or 0))


def list_dir_metas(owner_uuid: str, category_path: str = "") -> list[dict[str, Any]]:
    return ddbx.query_child_dirs(owner_uuid, category_path)


def list_dir_meta_paths(owner_uuid: str, category_path: str = "") -> dict[str, int]:
    """只列本层目录的路径与最后修改时间，不逐个 GET。"""
    return {
        str(meta.get("path") or ""): int(meta.get("updated_at") or 0)
        for meta in ddbx.query_child_dirs(owner_uuid, category_path)
        if meta.get("path")
    }


def list_all_dir_paths(owner_uuid: str) -> list[str]:
    """一次查询返回 owner 全部 active 目录路径（用于 has_children / 共享根一次聚合，避免 N+1）。"""
    return [
        str(meta.get("path") or "")
        for meta in ddbx.query_all_active_dir_metas(owner_uuid)
        if meta.get("path")
    ]


def write_dir_meta(
    owner_uuid: str,
    category_path: str,
    meta: Mapping[str, Any],
    if_none_match: bool = False,
    if_match: str | None = None,
    state: str = const.TARGET_ACTIVE,
    trashed_at: int | None = None,
    purge_after: int | None = None,
    generation: str | None = None,
) -> str | None:
    normalized = str(if_match).strip().strip('"') if if_match is not None else ""
    expected = int(normalized) if normalized.isdigit() else None
    ok = ddbx.put_dir_meta(
        owner_uuid,
        meta,
        state=state,
        trashed_at=trashed_at,
        purge_after=purge_after,
        if_none_match=if_none_match,
        expected_updated_at=expected,
        generation=generation,
    )
    if not ok:
        raise S3Conflict("dir meta conflict")
    return str(meta.get("updated_at") or "")


def delete_dir_meta(owner_uuid: str, category_path: str) -> None:
    ddbx.delete_dir_item(owner_uuid, category_path)


def delete_trashed_dir_meta(owner_uuid: str, category_path: str, generation: str | None = None) -> None:
    ddbx.delete_trashed_dir_item(owner_uuid, category_path, generation)


def ensure_ancestor_dirs(owner_uuid: str, category_path: str, created_by: str | None = None) -> None:
    if not category_path:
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
    raise ApiError(409, "JOB_RUNNING", "同名笔记过多，请稍后再试", log_code=const.LOG_CODE_SLUG_EXHAUSTED)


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


def read_index_rows(
    user_uuid: str,
    columns: Sequence[str] | None = None,
    missing_ok: bool = False,
    generation: str | None = None,
) -> dict[str, dict[str, Any]]:
    gen = generation if generation is not None else active_index_generation(user_uuid)
    rows: dict[str, dict[str, Any]] = {}
    for item in ddb.query_all_notes(user_uuid, gen):
        note_id = str(item.get("note_id") or "")
        if note_id:
            rows[note_id] = ddb.note_row_from_item(item)
    return rows


def create_index_row(user_uuid: str, row: Mapping[str, Any], generation: str | None = None) -> bool:
    """条件新建笔记索引行（PutItem 条件 attribute_not_exists(pk)）；已存在返回 False。"""
    return ddb.create_note_item(row, generation)


def update_index_row(
    user_uuid: str,
    row: Mapping[str, Any],
    expected_version: int | None = None,
    expected_state: str | None = None,
    expected_key: str | None = None,
    generation: str | None = None,
) -> bool:
    """单行条件更新笔记索引行；条件含 generation / version / state / key（给出时），不覆盖 active_share_count。"""
    return ddb.update_note_item(
        row,
        expected_version,
        expected_state,
        expected_key,
        generation=generation,
        expected_generation=generation,
    )


def append_index_row(user_uuid: str, row: Mapping[str, Any], generation: str | None = None) -> None:
    """整行覆盖写 DynamoDB 笔记索引行（仅索引重建/修复使用；在线写路径用 create_index_row / update_index_row）。"""
    ddb.put_note_row(row, generation)


def write_index_rows_to_ddb(rows: Iterable[Mapping[str, Any]], generation: str | None = None) -> None:
    for row in rows:
        ddb.put_note_row(row, generation)


def clear_ddb_notes(owner_uuid: str, generation: str | None = None) -> None:
    ddb.delete_notes_for_owner(owner_uuid, generation)


def get_note_row(owner_uuid: str, note_id: str, generation: str | None = None) -> dict[str, Any]:
    """单篇索引行；DynamoDB 模式走 GetItem，避免为一行读整份索引。"""
    item = ddb.get_note_item(note_id, owner_uuid=owner_uuid, generation=generation)
    if not item or str(item.get("owner_uuid") or "") != owner_uuid:
        return {}
    return ddb.note_row_from_item(item)


def list_note_page(
    owner_uuid: str,
    category_path: str,
    all_flag: bool,
    sort: str,
    tag: str | None,
    page: int,
    page_size: int,
    generation: str | None = None,
) -> tuple[list[dict[str, Any]], bool, int] | None:
    """DynamoDB 默认 updated 分页：Query Limit，第 1 页只读 page_size 条（全分页耗尽）。

    其它排序/标签过滤返回 None，由 handler 回退到原有读全量路径。
    """
    if sort != "updated" or tag is not None:
        return None
    gen = generation if generation is not None else active_index_generation(owner_uuid)
    target = page * page_size + 1
    rows: list[dict[str, Any]] = []
    start: Mapping[str, Any] | None = None
    while True:
        remaining = target - len(rows)
        if remaining <= 0:
            break
        items, start = ddb.query_notes(
            owner_uuid,
            None if all_flag else category_path,
            remaining,
            start,
            gen,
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


def mark_index_deleted(user_uuid: str, note_id: str, generation: str | None = None) -> None:
    row = {"note_id": note_id, "owner_uuid": user_uuid, "state": const.TARGET_DELETED, "updated_at": now_ms()}
    append_index_row(user_uuid, row, generation)


# ---------------------------------------------------------------------------
# 任务与锁
# ---------------------------------------------------------------------------


def create_job(
    owner_uuid: str,
    job_type: str,
    scope: Mapping[str, Any],
    total: int,
    result: Mapping[str, Any] | None = None,
    job_id: str | None = None,
) -> dict[str, Any]:
    for _ in range(3):
        candidate_id = str(job_id) if job_id else new_ulid()
        created = now_ms()
        job = {
            "schema_version": const.SCHEMA_VERSION,
            "job_id": candidate_id,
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
        if ddbx.create_job_doc(job):
            return job
        if job_id:
            raise RuntimeError("job create conflict")
    raise RuntimeError("job create conflict")


def get_job(owner_uuid: str, job_id: str) -> dict[str, Any] | None:
    return ddbx.get_job_doc(job_id)


def update_job_fields(
    job: Mapping[str, Any],
    fields: Mapping[str, Any],
    *,
    removes: Sequence[str] = (),
    require_running: bool = True,
) -> dict[str, Any] | None:
    """以读到的 job 快照为条件，单行更新任务项指定字段。

    条件：记录存在、status=running（require_running）、updated_at 与 progress 与快照一致；
    updated_at 自动严格递增（max(now_ms, expected + 1)）。值 None 表示 REMOVE 该字段。
    成功返回合并后的新快照；条件未命中返回 None（其他事件已推进或任务已终结），
    调用方不得整行覆盖，应退出本次推进。
    """
    job_id = str(job.get("job_id") or "")
    if not job_id:
        return None
    expected_updated = int(job.get("updated_at") or 0)
    expected_progress = int(job.get("progress") or 0)
    new_updated = max(now_ms(), expected_updated + 1)
    sets: dict[str, Any] = {}
    remove_fields = list(dict.fromkeys(removes))
    for name, value in fields.items():
        if name == "updated_at":
            continue
        if value is None:
            if name not in remove_fields:
                remove_fields.append(name)
            continue
        sets[name] = value
    sets["updated_at"] = new_updated
    ok = ddbx.update_job_doc(
        job_id,
        sets,
        remove_fields,
        expected_updated_at=expected_updated,
        expected_progress=expected_progress,
        require_running=require_running,
    )
    if not ok:
        return None
    updated = dict(job)
    updated.update(sets)
    for name in remove_fields:
        updated.pop(name, None)
    return updated


def update_job(owner_uuid: str, job: Mapping[str, Any], **fields: Any) -> dict[str, Any]:
    """兼容旧函数包：按快照单行条件更新；冲突时返回最新任务或原快照（不覆盖）。"""
    updated = update_job_fields(job, fields)
    if updated is not None:
        return updated
    current = get_job(owner_uuid, str(job.get("job_id") or ""))
    return current if current is not None else dict(job)


def delete_job(owner_uuid: str, job_id: str) -> None:
    ddbx.delete_job_doc(job_id)


def write_job(job: Mapping[str, Any]) -> None:
    """兼容旧函数包：无条件整行覆盖；在线写入一律用 update_job_fields。"""
    ddbx.put_job_doc(job)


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


def invoke_pdf_worker(job_id: str, owner_uuid: str) -> None:
    payload = json.dumps({"job_id": job_id, "user_uuid": owner_uuid}, ensure_ascii=False).encode("utf-8")
    lambda_client().invoke(
        FunctionName=pdf_worker_function(),
        InvocationType="Event",
        Payload=payload,
        Qualifier=lambda_alias(),
    )


def invoke_pdf_renderer(payload: Mapping[str, Any]) -> dict[str, Any]:
    """同步调用渲染函数；失败统一抛 EXPORT_JOB_FAILED，由调用方写 job。"""
    response = render_lambda_client().invoke(
        FunctionName=pdf_render_function(),
        InvocationType="RequestResponse",
        Payload=json.dumps(dict(payload), ensure_ascii=False).encode("utf-8"),
        Qualifier=lambda_alias(),
    )
    if response.get("FunctionError"):
        raise ApiError(500, "EXPORT_JOB_FAILED", log_code=const.LOG_CODE_PDF_RENDER_FAILED)
    stream = response.get("Payload")
    raw = stream.read() if stream is not None else b""
    if not raw:
        return {}
    try:
        data = json.loads(raw)
    except (TypeError, ValueError) as exc:
        raise ApiError(500, "EXPORT_JOB_FAILED", log_code=const.LOG_CODE_PDF_RENDER_BAD_RESPONSE) from exc
    return data if isinstance(data, dict) else {}


def acquire_lock(
    owner_uuid: str,
    lock_key_value: str,
    job_id: str,
    job_fields: Mapping[str, Any] | None = None,
    ttl_sec: int | None = None,
) -> str | None:
    """成功获取返回 None；已被占用返回现有 job_id。"""

    payload: dict[str, Any] = {"job_id": job_id}
    for key, value in dict(job_fields or {}).items():
        if value is not None:
            payload[key] = value
    existing = ddbx.acquire_lock(
        f"{owner_uuid}:{lock_key_value}",
        payload,
        int(ttl_sec or const.LOCK_TTL_SEC),
    )
    if existing is None:
        return None
    job = existing.get("job") if isinstance(existing.get("job"), dict) else {}
    return str(job.get("job_id") or "unknown")


def acquire_or_renew_lock(
    owner_uuid: str,
    lock_key_value: str,
    job_id: str,
    job_fields: Mapping[str, Any] | None = None,
    ttl_sec: int | None = None,
) -> str | None:
    """获取锁；若锁已由同一 job_id 持有则续期并返回 None；被其它 job 占用返回其 job_id。"""
    payload: dict[str, Any] = {"job_id": job_id}
    for key, value in dict(job_fields or {}).items():
        if value is not None:
            payload[key] = value
    existing = ddbx.acquire_lock(
        f"{owner_uuid}:{lock_key_value}",
        payload,
        int(ttl_sec or const.LOCK_TTL_SEC),
    )
    if existing is None:
        return None
    job = existing.get("job") if isinstance(existing.get("job"), dict) else {}
    existing_id = str(job.get("job_id") or "unknown")
    if existing_id == str(job_id):
        ddbx.renew_lock(f"{owner_uuid}:{lock_key_value}", str(job_id), int(ttl_sec or const.LOCK_TTL_SEC))
        return None
    return existing_id


def renew_lock(owner_uuid: str, lock_key_value: str, job_id: str, ttl_sec: int | None = None) -> bool:
    return ddbx.renew_lock(
        f"{owner_uuid}:{lock_key_value}",
        str(job_id or ""),
        int(ttl_sec or const.LOCK_TTL_SEC),
    )


def release_lock(owner_uuid: str, lock_key_value: str, job_id: str | None = None) -> None:
    ddbx.release_lock(f"{owner_uuid}:{lock_key_value}", str(job_id or ""))


def note_lock_key(note_id: str) -> str:
    return f"note:{note_id}"


def acquire_note_lock(owner_uuid: str, note_id: str) -> str | None:
    """获取单篇笔记写互斥锁；成功返回 token，占用中返回 None。"""
    token = new_ulid()
    existing = ddbx.acquire_lock(
        f"{owner_uuid}:{note_lock_key(note_id)}",
        {"job_id": token, "type": "note_write"},
        const.NOTE_LOCK_TTL_SEC,
    )
    return None if existing is not None else token


def release_note_lock(owner_uuid: str, note_id: str, token: str) -> None:
    ddbx.release_lock(f"{owner_uuid}:{note_lock_key(note_id)}", token)


@contextlib.contextmanager
def rebuild_write_guard(
    owner_uuid: str,
    wait_sec: float = 2.0,
):
    """在线写路径短暂持有目标用户重建互斥锁，与索引重建 worker 原子互斥。

    - 若重建 worker 持有 `rebuild_index` 目标锁，立即 409 `JOB_RUNNING`；
    - 若其他同用户在线写短暂持有 `online_write` 锁，短暂等待后重试；
    - 释放失败由短 TTL 兜底，避免锁泄漏。
    """
    holder = f"online:{new_ulid()}"
    lock_key = f"{owner_uuid}:{const.REBUILD_TARGET_LOCK}"
    deadline = time.monotonic() + max(0.0, float(wait_sec))
    while True:
        existing = ddbx.acquire_lock(
            lock_key,
            {"job_id": holder, "type": const.ONLINE_WRITE_LOCK_TYPE},
            const.ONLINE_WRITE_LOCK_TTL_SEC,
        )
        if existing is None:
            break
        lock_job = existing.get("job") if isinstance(existing.get("job"), Mapping) else {}
        lock_type = str(lock_job.get("type") or "")
        if lock_type != const.ONLINE_WRITE_LOCK_TYPE or time.monotonic() >= deadline:
            raise job_running_error({"lock": existing, "job": lock_job})
        time.sleep(0.05)
    try:
        yield holder
    finally:
        try:
            release_lock(owner_uuid, const.REBUILD_TARGET_LOCK, holder)
        except Exception:  # noqa: BLE001 - 释放失败由 TTL 过期兜底
            pass


@contextlib.contextmanager
def note_write_lock(
    owner_uuid: str,
    note_id: str,
    conflict_error: Callable[[], Exception] | None = None,
):
    """同一篇笔记的正文 / 元数据 / 状态写路径统一互斥（锁 TTL 兜底异常退出）。"""
    with rebuild_write_guard(owner_uuid):
        token = acquire_note_lock(owner_uuid, note_id)
        if token is None:
            raise conflict_error() if conflict_error is not None else ApiError(412, "NOTE_CONFLICT")
        try:
            yield token
        finally:
            try:
                release_note_lock(owner_uuid, note_id, token)
            except Exception:  # noqa: BLE001 - 释放失败由 TTL 过期兜底
                pass


def restore_object_document(key: str, document_text: str, expected_etag: str | None) -> bool:
    """S3 正文已写入但索引条件更新失败时，按新 ETag 条件写回旧文档；失败返回 False。"""
    if not key or expected_etag is None:
        return False
    data = document_text.encode("utf-8")
    for _attempt in range(2):
        try:
            put_bytes(
                key,
                data,
                const.MARKDOWN_CONTENT_TYPE,
                if_match=expected_etag,
                cache_control="private, no-store",
            )
            return True
        except S3Conflict:
            return False
        except Exception:  # noqa: BLE001 - 重试一次
            continue
    return False


def find_lock(owner_uuid: str, lock_key_value: str) -> dict[str, Any] | None:
    lock = ddbx.get_lock(f"{owner_uuid}:{lock_key_value}")
    if not lock:
        return None
    if int(lock.get("expires_at") or 0) <= now_ms():
        return None
    lock_job = lock.get("job") if isinstance(lock.get("job"), dict) else {}
    job_id = str(lock_job.get("job_id") or "")
    job = get_job(owner_uuid, job_id) if job_id else None
    # 目标用户锁归属管理员任务时，owner 下查不到 job，回退到锁内嵌的任务元数据。
    if not isinstance(job, dict):
        job = dict(lock_job) if lock_job else {"job_id": job_id}
    return {"lock": lock, "job": job}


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
        for job_type in ("move_dir", "delete_dir"):
            found = find_lock(owner_uuid, lock_key(job_type, path))
            if found:
                return found
    return None


def rebuild_conflict(owner_uuid: str) -> dict[str, Any] | None:
    """目标用户重建互斥状态：重建构建/切换期间阻止该用户在线写路径。"""
    found = find_lock(owner_uuid, const.REBUILD_TARGET_LOCK)
    if not found:
        return None
    job = found.get("job") if isinstance(found.get("job"), Mapping) else {}
    if str(job.get("type") or "") == const.ONLINE_WRITE_LOCK_TYPE:
        # 同用户在线写短暂持有的在线写锁不等同于重建锁；写路径由 rebuild_write_guard 串行。
        return None
    return found


def note_job_conflict(owner_uuid: str, note_id: str) -> dict[str, Any] | None:
    rebuild = rebuild_conflict(owner_uuid)
    if rebuild:
        return rebuild
    purge = find_lock(owner_uuid, "trash_ops")
    if purge:
        job = purge.get("job") or {}
        note_ids = ((job.get("scope") or {}).get("note_ids") or [])
        if note_id in note_ids or job.get("type") == "purge_dir":
            return purge
        if job.get("type") in ("purge_note", "purge_notes"):
            return purge
    return None


def consume_rate_limit(
    bucket: str,
    limit: int,
    window_sec: int,
    now: int | None = None,
) -> tuple[bool, int]:
    """共享 DynamoDB 固定窗口限流：返回 (是否放行, 当前窗口计数)。"""

    current = now_ms() if now is None else int(now)
    window_ms = max(1, int(window_sec)) * 1000
    window_id = current // window_ms
    count = ddbx.increment_counter(
        f"{bucket}:{window_id}",
        int(window_sec) + 60,
        now_ms=current,
    )
    return count <= int(limit), count


def refund_rate_limit(bucket: str, window_sec: int, now: int | None = None) -> int:
    """按扣减时的 now 重算窗口键并原子退还 1 次计数（失败由调用方记软字段）。"""

    current = now_ms() if now is None else int(now)
    window_ms = max(1, int(window_sec)) * 1000
    window_id = current // window_ms
    return ddbx.decrement_counter(
        f"{bucket}:{window_id}",
        int(window_sec) + 60,
        now_ms=current,
    )


def rate_limit_retry_after(window_sec: int, now: int | None = None) -> int:
    current = now_ms() if now is None else int(now)
    window_ms = max(1, int(window_sec)) * 1000
    remaining_ms = window_ms - (current % window_ms)
    return max(1, (remaining_ms + 999) // 1000)


def acquire_pdf_export_slot(job_id: str) -> int | None:
    """占用一个全局 PDF 导出槽位；无空闲槽位返回 None。"""

    for index in range(1, int(const.EXPORT_PDF_MAX_GLOBAL_CONCURRENCY) + 1):
        scope = f"{const.EXPORT_PDF_SLOT_PREFIX}{index}"
        if acquire_global_lock(
            scope,
            job_id,
            const.EXPORT_PDF_LOCK_TTL_SEC,
            {"type": "export_pdf"},
        ) is None:
            return index
    return None


def release_pdf_export_reservation(owner_uuid: str, job_id: str, slot: int | None = None) -> None:
    """释放 PDF 导出占用的全局槽位与用户并发锁（幂等，失败记软字段）。"""

    if slot is not None:
        try:
            release_global_lock(f"{const.EXPORT_PDF_SLOT_PREFIX}{slot}", job_id)
        except Exception as exc:  # noqa: BLE001 - 释放失败由 TTL 兜底
            record_soft_log(pdf_export_slot_release_failed=type(exc).__name__)
    try:
        release_lock(owner_uuid, const.EXPORT_PDF_USER_LOCK, job_id)
    except Exception as exc:  # noqa: BLE001 - 释放失败由 TTL 兜底
        record_soft_log(pdf_export_lock_release_failed=type(exc).__name__)


def job_running_error(found: Mapping[str, Any]) -> ApiError:
    job = found.get("job") if isinstance(found.get("job"), Mapping) else {}
    if not job:
        lock = found.get("lock") if isinstance(found.get("lock"), Mapping) else {}
        job = lock.get("job") if isinstance(lock.get("job"), Mapping) else {}
    message = const.ERRORS["JOB_RUNNING"][1]
    return ApiError(409, "JOB_RUNNING", message, headers={"X-Job-Id": str(job.get("job_id") or "")}, log_code=const.LOG_CODE_JOB_RUNNING)


# ---------------------------------------------------------------------------
# 版本
# ---------------------------------------------------------------------------


def list_versions(owner_uuid: str, note_id: str) -> list[dict[str, Any]]:
    prefix = versions_prefix(owner_uuid, note_id)
    items: list[dict[str, Any]] = []
    # 全分页读取版本对象，不因历史版本数超过保留上限而静默截断
    for item in list_all(prefix):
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


def _plan_version_snapshot(owner_uuid: str, note_id: str, now: int) -> tuple[str, bool, list[dict[str, Any]]]:
    """返回 (ts, 是否新增, 现有版本列表)。10 分钟窗口内复用最新 ts。"""
    versions = list_versions(owner_uuid, note_id)
    if versions:
        latest = versions[0]["ts"]
        latest_ms = int(latest)
        if now - latest_ms < const.VERSION_MERGE_WINDOW_MS:
            return latest, False, versions
        candidate = max(now, latest_ms + 1)
        return ts13(candidate), True, versions
    return ts13(now), True, versions


def version_snapshot_key(owner_uuid: str, note_id: str, now: int) -> tuple[str | None, bool]:
    """返回 (ts, 是否新增)。10 分钟窗口内复用最新 ts；达到 50 条上限不再跳过新快照，超出部分由 save_version_snapshot 删最旧。"""
    ts, is_new, _versions = _plan_version_snapshot(owner_uuid, note_id, now)
    return ts, is_new


def _trim_old_versions(owner_uuid: str, note_id: str, obsolete: Sequence[Mapping[str, Any]]) -> None:
    for item in obsolete:
        delete(version_key(owner_uuid, note_id, str(item["ts"])))


def _latest_version_body(owner_uuid: str, note_id: str, versions: Sequence[Mapping[str, Any]]) -> str | None:
    if not versions:
        return None
    latest_ts = str(versions[0].get("ts") or "")
    if not latest_ts:
        return None
    latest_obj = get_object(version_key(owner_uuid, note_id, latest_ts), missing_ok=True)
    if latest_obj is None:
        return None
    _frontmatter, body = document_from_bytes(latest_obj["body"])
    return body


def save_version_snapshot(owner_uuid: str, note_id: str, document_text: str, now: int | None = None) -> tuple[bool, str | None]:
    """写保存前快照；读取最新版本只比对正文（排除 Frontmatter），一致则跳过；10 分钟窗口复用首次 ts，新增后超过 50 条时删除最旧版本对象。"""
    _frontmatter, body = parse_document(document_text)
    ts, is_new, versions = _plan_version_snapshot(owner_uuid, note_id, now or now_ms())
    latest_body = _latest_version_body(owner_uuid, note_id, versions)
    if latest_body is not None and latest_body == body:
        return False, None
    put_bytes(
        version_key(owner_uuid, note_id, ts),
        document_text.encode("utf-8"),
        const.MARKDOWN_CONTENT_TYPE,
        tags={const.TAG_RETENTION_KEY: const.TAG_RETENTION_30D},
        cache_control="private, no-store",
        if_none_match=is_new,
    )
    if is_new and len(versions) >= const.MAX_VERSIONS:
        _trim_old_versions(owner_uuid, note_id, versions[const.MAX_VERSIONS - 1:])
    return True, ts


# ---------------------------------------------------------------------------
# 图片
# ---------------------------------------------------------------------------


def read_refs(owner_uuid: str, generation: str | None = None) -> dict[str, Any]:
    gen = generation if generation is not None else active_index_generation(owner_uuid)
    value, _ = get_doc(refs_key(owner_uuid, gen), missing_ok=True)
    if isinstance(value, dict) and isinstance(value.get("refs"), dict):
        return value
    return {"schema_version": const.SCHEMA_VERSION, "updated_at": now_ms(), "refs": {}}


def write_refs(owner_uuid: str, refs: Mapping[str, Any], generation: str | None = None) -> None:
    gen = generation if generation is not None else active_index_generation(owner_uuid)
    put_doc(refs_key(owner_uuid, gen), dict(refs))


def update_refs(
    owner_uuid: str,
    mutate: Callable[[dict[str, Any]], bool],
    max_attempts: int = 3,
    generation: str | None = None,
) -> bool:
    """以 S3 ETag 条件写读改写 assets/_refs.msgpack。

    mutate(refs) 原地修改 refs 映射并返回是否有变更；有变更时按读到的最新 ETag
    条件写回，冲突（S3Conflict）时重读最新文档并重试，最多 max_attempts 次。
    mutate 可能在冲突重试中被多次调用（每次基于最新文档），不应有不可重放的副作用。
    返回 True 表示已写入变更，False 表示无变更。
    """
    gen = generation if generation is not None else active_index_generation(owner_uuid)
    key = refs_key(owner_uuid, gen)
    attempts = max(1, int(max_attempts))
    for attempt in range(attempts):
        value, etag = get_doc(key, missing_ok=True)
        if isinstance(value, dict) and isinstance(value.get("refs"), dict):
            doc = dict(value)
            refs = dict(doc["refs"])
        else:
            doc = {"schema_version": const.SCHEMA_VERSION, "updated_at": now_ms(), "refs": {}}
            refs = {}
        if not mutate(refs):
            return False
        doc["refs"] = refs
        doc["updated_at"] = now_ms()
        try:
            if etag:
                put_doc(key, doc, if_match=etag)
            else:
                put_doc(key, doc, if_none_match=True)
            return True
        except S3Conflict:
            if attempt + 1 >= attempts:
                raise
    raise S3Conflict(key)


def sync_note_asset_refs(
    owner_uuid: str,
    note_id: str,
    content: str,
    max_attempts: int = 3,
    generation: str | None = None,
) -> bool:
    """按正文里的图片引用校正 assets/_refs.msgpack 中本篇的引用（条件写 + 冲突重试）。"""
    referenced = set(asset_placeholders(content))

    def _mutate(refs: dict[str, Any]) -> bool:
        changed = False
        for asset_id, raw in list(refs.items()):
            ids = [str(v) for v in raw] if isinstance(raw, list) else []
            if asset_id in referenced:
                if note_id not in ids:
                    ids.append(note_id)
                    refs[asset_id] = ids
                    changed = True
            elif note_id in ids:
                ids = [v for v in ids if v != note_id]
                if ids:
                    refs[asset_id] = ids
                else:
                    refs.pop(asset_id, None)
                changed = True
        return changed

    return update_refs(owner_uuid, _mutate, max_attempts=max_attempts, generation=generation)


def ref_note_ids(
    owner_uuid: str,
    asset_id: str,
    refs: Mapping[str, Any] | None = None,
    generation: str | None = None,
) -> list[str]:
    data = refs if refs is not None else read_refs(owner_uuid, generation)
    value = (data.get("refs") or {}).get(asset_id)
    return [str(v) for v in value] if isinstance(value, list) else []


def merge_note_asset_refs(
    owner_uuid: str,
    note_id: str,
    asset_ids: Iterable[str],
    max_attempts: int = 3,
    generation: str | None = None,
) -> None:
    """把 note_id 合并进 assets/_refs.msgpack 的 asset 引用列表（条件写 + 冲突重试）。"""
    wanted = list(dict.fromkeys(str(value).upper() for value in asset_ids if value))
    if not wanted:
        return

    def _mutate(refs: dict[str, Any]) -> bool:
        changed = False
        for asset_id in wanted:
            raw = refs.get(asset_id)
            ids = [str(v) for v in raw] if isinstance(raw, list) else []
            if note_id not in ids:
                ids.append(note_id)
                refs[asset_id] = ids
                changed = True
        return changed

    update_refs(owner_uuid, _mutate, max_attempts=max_attempts, generation=generation)


def _note_ref_count(refs: Mapping[str, Any], note_id: str) -> int:
    return sum(1 for note_ids in refs.values() if isinstance(note_ids, list) and note_id in note_ids)


def count_note_assets(
    owner_uuid: str,
    note_id: str,
    refs: Mapping[str, Any] | None = None,
    generation: str | None = None,
) -> int:
    """统计 assets/_refs.msgpack 中关联该笔记的图片数（与 GET /assets?note_id 同口径）。"""
    data = refs if refs is not None else read_refs(owner_uuid, generation)
    values = data.get("refs") if isinstance(data, Mapping) else None
    if not isinstance(values, Mapping):
        return 0
    return _note_ref_count(values, note_id)


def add_note_asset_ref(
    owner_uuid: str,
    note_id: str,
    asset_id: str,
    max_note_assets: int | None = None,
    max_attempts: int = 3,
    generation: str | None = None,
) -> list[str]:
    """把 note_id 关联到 asset_id（条件写 + 冲突重试）；达到单篇上限时抛 400 ASSET_NOTE_LIMIT。"""
    gen = generation if generation is not None else active_index_generation(owner_uuid)
    key = refs_key(owner_uuid, gen)
    attempts = max(1, int(max_attempts))
    for attempt in range(attempts):
        value, etag = get_doc(key, missing_ok=True)
        if isinstance(value, dict) and isinstance(value.get("refs"), dict):
            doc = dict(value)
            refs = dict(doc["refs"])
        else:
            doc = {"schema_version": const.SCHEMA_VERSION, "updated_at": now_ms(), "refs": {}}
            refs = {}
        raw = refs.get(asset_id)
        ids = [str(v) for v in raw] if isinstance(raw, list) else []
        if note_id in ids:
            return ids
        if max_note_assets is not None and _note_ref_count(refs, note_id) >= max_note_assets:
            raise ApiError(400, "ASSET_NOTE_LIMIT")
        ids.append(note_id)
        refs[asset_id] = ids
        doc["refs"] = refs
        doc["updated_at"] = now_ms()
        try:
            if etag:
                put_doc(key, doc, if_match=etag)
            else:
                put_doc(key, doc, if_none_match=True)
            return ids
        except S3Conflict:
            if attempt + 1 >= attempts:
                raise
    raise S3Conflict(key)


# 公开图片在正文里直接是 CDN 地址：/users/{uuid}/assets/public/{note_id}/{asset_id}/{filename}
_ASSET_CDN_RE = re.compile(r"/assets/(?:public|private)/[^/\s\"')]+/([0-9A-HJKMNP-TV-Z]{26})/")
# 完整 CDN URL（不含 #width= 等片段后缀），用于把正文里的 CDN 引用重写为目标地址
_ASSET_CDN_URL_RE = re.compile(
    r"https?://[^\s\"'()#<>]+/assets/(?:public|private)/[^\s\"'()#<>/]+/([0-9A-HJKMNP-TV-Z]{26})/[^\s\"'()#<>]*"
)


def asset_placeholders(content: str) -> list[str]:
    return list(dict.fromkeys(_ASSET_CDN_RE.findall(content or "")))


def replace_asset_placeholders(content: str, resolver: Callable[[str], str | None]) -> str:
    def _replace(match: re.Match[str]) -> str:
        asset_id = match.group(1)
        url = resolver(asset_id)
        return url if url else match.group(0)

    return _ASSET_CDN_URL_RE.sub(_replace, content or "")


# 正文音频/视频嵌入中指向文件库的 src：<video|audio|source src="/files/{file_id}">
_MEDIA_FILE_SRC_RE = re.compile(
    r"""(<(?:video|audio|source)\b[^>]*?\bsrc\s*=\s*["'])/files/([0-9A-Za-z]{26})(["'])""",
    re.IGNORECASE,
)


def media_file_ids(source: str) -> list[str]:
    return list(dict.fromkeys(match.group(2).upper() for match in _MEDIA_FILE_SRC_RE.finditer(source or "")))


def replace_media_file_srcs(source: str, url_by_file: Mapping[str, str]) -> str:
    def _replace(match: re.Match[str]) -> str:
        url = url_by_file.get(match.group(2).upper())
        if not url:
            return match.group(0)
        return f"{match.group(1)}{url}{match.group(3)}"

    return _MEDIA_FILE_SRC_RE.sub(_replace, source or "")


def asset_meta(owner_uuid: str, asset_id: str) -> tuple[dict[str, Any] | None, str | None]:
    value, etag = get_json(asset_meta_key(owner_uuid, asset_id), missing_ok=True)
    return (value if isinstance(value, dict) else None), etag


def asset_public_url(owner_uuid: str, meta: Mapping[str, Any]) -> str | None:
    storage_key = str(meta.get("storage_key") or "")
    if not storage_key.startswith(user_key(owner_uuid, const.ASSETS_PUBLIC)):
        return None
    return cdn_url(storage_key)


def asset_url_for_meta(owner_uuid: str, meta: Mapping[str, Any]) -> str:
    return asset_public_url(owner_uuid, meta) or ""


def asset_key_matches(owner_uuid: str, note_id: str, asset_id: str, filename: str, key: str) -> bool:
    expected = asset_object_key(owner_uuid, note_id, asset_id, filename)
    return key == expected


# ---------------------------------------------------------------------------
# 个人设置
# ---------------------------------------------------------------------------


def get_profile(owner_uuid: str) -> tuple[dict[str, Any] | None, str | None]:
    profile = ddbx.get_profile_item(owner_uuid)
    etag = str(profile.get("version")) if profile and profile.get("version") is not None else None
    return profile, etag


def write_profile(
    owner_uuid: str,
    profile: Mapping[str, Any],
    if_match: str | None = None,
    if_none_match: bool = False,
    expected_version: int | None = None,
) -> str | None:
    ok = ddbx.put_profile_item(owner_uuid, profile, expected_version)
    if not ok:
        raise S3Conflict("profile version conflict")
    if profile.get("version") is not None:
        return str(profile.get("version"))
    return None


def profile_defaults() -> dict[str, Any]:
    return dict(const.PROFILE_DEFAULTS)


# ---------------------------------------------------------------------------
# 日志
# ---------------------------------------------------------------------------


def metric_fields(
    metrics: Mapping[str, Any],
    dimensions: Mapping[str, Any] | None = None,
    namespace: str | None = None,
) -> dict[str, Any]:
    """构造 CloudWatch EMF 字段，供访问日志行内嵌（不额外写日志行）。

    metrics 的值为标量（默认单位 Count）或 ``(value, unit)``；dimensions 非空时
    同时作为顶层字段与 EMF 维度列表输出。
    """
    if not metrics:
        return {}
    dims = dict(dimensions or {})
    metric_defs: list[dict[str, str]] = []
    values: dict[str, Any] = {}
    for name, spec in metrics.items():
        if isinstance(spec, (tuple, list)) and len(spec) == 2:
            value, unit = spec
        else:
            value, unit = spec, "Count"
        metric_defs.append({"Name": name, "Unit": str(unit)})
        values[name] = value
    fields: dict[str, Any] = dict(dims)
    fields.update(values)
    fields["_aws"] = {
        "Timestamp": int(time.time() * 1000),
        "CloudWatchMetrics": [
            {
                "Namespace": namespace or const.METRIC_NAMESPACE,
                "Dimensions": [list(dims.keys())] if dims else [[]],
                "Metrics": metric_defs,
            }
        ],
    }
    return fields


def lambda_request_id(context: Any) -> str:
    """非网关函数取 Lambda 运行时的 aws_request_id 作为日志 request_id。"""

    value = getattr(context, "aws_request_id", None)
    if value is None and isinstance(context, Mapping):
        value = context.get("aws_request_id")
    return str(value or "")


def _log_level_for_status(status: int | str) -> str:
    if isinstance(status, int):
        return "ERROR" if status >= 500 else ("WARN" if status >= 400 else "INFO")
    if status in ("failed", "error", "rejected"):
        return "ERROR"
    if status in ("partial", "conflict", "retrying", "expired"):
        return "WARN"
    return "INFO"


def log_event(
    route_key: str,
    *,
    status: int | str,
    context: Any = None,
    level: str | None = None,
    error_code: str | None = None,
    elapsed_ms: int = 0,
    request_id: str | None = None,
    user_uuid: str | None = None,
    job_id: str | None = None,
    extra: Mapping[str, Any] | None = None,
    metrics: Mapping[str, Any] | None = None,
    metric_dimensions: Mapping[str, Any] | None = None,
) -> None:
    """非网关函数输出单行 JSON 日志，固定带 level/route_key/status/error_code/request_id/ms。

    `request_id` 缺省取 Lambda 运行时的 `aws_request_id`；有用户上下文时 `user_uuid`
    记前 8 位，有任务上下文时写 `job_id`。`metrics` 以 EMF 合并进同一行。
    """

    status_value: int | str = int(status) if isinstance(status, int) else str(status)
    resolved_level = level or _log_level_for_status(status_value)
    resolved_error = None if isinstance(status_value, int) and status_value < 400 else error_code
    line: dict[str, Any] = {
        "level": resolved_level,
        "route_key": route_key,
        "status": status_value,
        "error_code": resolved_error,
        "request_id": request_id if request_id is not None else lambda_request_id(context),
        "ms": int(elapsed_ms),
    }
    if user_uuid:
        line["user_uuid"] = str(user_uuid)[:8]
    if job_id:
        line["job_id"] = str(job_id)
    if extra:
        for key, value in extra.items():
            if key not in line and value is not None:
                line[key] = value
    if metrics:
        line.update(metric_fields(metrics, metric_dimensions))
    log_json(line)


def attach_metric(
    event: Mapping[str, Any],
    metrics: Mapping[str, Any],
    dimensions: Mapping[str, Any] | None = None,
) -> None:
    """把 EMF 指标挂到本次请求访问日志行（不额外写日志行）。"""
    fields = metric_fields(metrics, dimensions)
    if fields:
        attach_log(event, **fields)


def log_access(
    route_key: str,
    status: int,
    error_code: str | None = None,
    caller: Mapping[str, Any] | None = None,
    request_id: str | None = None,
    elapsed_ms: int = 0,
    extra: Mapping[str, Any] | None = None,
    metrics: Mapping[str, Any] | None = None,
    metric_dimensions: Mapping[str, Any] | None = None,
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
    if metrics:
        line.update(metric_fields(metrics, metric_dimensions))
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
# 索引行 schema：base 只允许前四列，段另有 op；摘要不落索引（查询回读正文生成）
SEARCH_INDEX_COLUMNS = ("term", "note_id", "field", "tf")
SEARCH_SEGMENT_COLUMNS = ("term", "note_id", "field", "tf", "op")
# 查询期列裁剪：只读取打分与删除所需的列，不读取历史文件里的 snippet 列
SEARCH_READ_COLUMNS = ("term", "note_id", "field", "op", "tf")
PUBLIC_SEARCH_READ_COLUMNS = ("term", "note_id", "field", "op", "tf")
SEARCH_BASE_SHARDS = 64
SEARCH_SNIPPET_LEN = 160
_CJK_RUN_RE = re.compile(r"[぀-ヿ㐀-鿿豈-﫿가-힯]+")
_ASCII_RUN_RE = re.compile(r"[a-z0-9]+")


def search_shard(term: str) -> int:
    return int(hashlib.sha1(term.encode("utf-8")).hexdigest()[:2], 16) % SEARCH_BASE_SHARDS


def search_base_key(user_uuid: str, shard: int, generation: str | None = None) -> str:
    gen = generation if generation is not None else active_index_generation(user_uuid)
    if _generation_value(gen) == const.DEFAULT_INDEX_GENERATION:
        return user_key(user_uuid, f"{const.SEARCH_BASE}{shard:02d}.parquet")
    return f"{search_base_prefix(user_uuid, gen)}{shard:02d}.parquet"


def search_segment_key(user_uuid: str, generation: str | None = None) -> str:
    gen = generation if generation is not None else active_index_generation(user_uuid)
    if _generation_value(gen) == const.DEFAULT_INDEX_GENERATION:
        return user_key(user_uuid, f"{const.SEARCH_SEGMENTS}{new_ulid()}.parquet")
    return f"{search_segments_prefix(user_uuid, gen)}{new_ulid()}.parquet"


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
    return [
        {"term": term, "note_id": note_id, "field": field, "tf": tf, "op": op}
        for (term, field), tf in counts.items()
    ]


def _segment_rows(rows: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """段行统一裁剪为允许列（term/note_id/field/tf/op），丢弃历史或调用方多余字段。"""

    return [
        {
            "term": row.get("term"),
            "note_id": row.get("note_id"),
            "field": row.get("field"),
            "tf": row.get("tf"),
            "op": row.get("op") or "upsert",
        }
        for row in rows
    ]


def write_search_segment(
    user_uuid: str,
    rows: Sequence[Mapping[str, Any]],
    generation: str | None = None,
    strict: bool = False,
) -> None:
    if not rows:
        return
    gen = generation if generation is not None else active_index_generation(user_uuid)
    try:
        write_parquet(
            search_segment_key(user_uuid, gen),
            _segment_rows(rows),
            tags={const.TAG_RETENTION_KEY: const.TAG_RETENTION_1D},
        )
    except Exception as exc:  # noqa: BLE001 - 重建 shadow 写失败必须中断；在线写可 soft-log 由维护重建
        if strict:
            raise
        record_soft_log(search_segment_write_failed=type(exc).__name__)


def search_postings_rows(
    note_id: str, op: str, title: str, tags: Sequence[str], body: str, snippet: str | None = None
) -> list[dict[str, Any]]:
    """供重建任务按批组装段行（与写接口同一分词口径）；snippet 参数仅为兼容旧函数包保留，不落索引。"""

    _ = snippet
    return _postings_rows(note_id, op, title, tags, body)


def write_search_upsert(
    user_uuid: str,
    note_id: str,
    title: str,
    tags: Sequence[str],
    body: str,
    generation: str | None = None,
    strict: bool = False,
) -> None:
    gen = generation if generation is not None else active_index_generation(user_uuid)
    write_search_segment(user_uuid, _postings_rows(note_id, "upsert", title, tags, body), gen, strict=strict)


def write_search_delete(
    user_uuid: str,
    note_id: str,
    title: str,
    tags: Sequence[str],
    body: str,
    generation: str | None = None,
    strict: bool = False,
) -> None:
    gen = generation if generation is not None else active_index_generation(user_uuid)
    write_search_segment(user_uuid, _postings_rows(note_id, "delete", title, tags, body), gen, strict=strict)


def write_search_update(
    user_uuid: str,
    note_id: str,
    old_title: str,
    old_tags: Sequence[str],
    old_body: str,
    new_title: str,
    new_tags: Sequence[str],
    new_body: str,
    generation: str | None = None,
    strict: bool = False,
) -> None:
    gen = generation if generation is not None else active_index_generation(user_uuid)
    old_keys = {(row["term"], row["field"]) for row in _postings_rows(note_id, "upsert", old_title, old_tags, old_body)}
    new_rows = _postings_rows(note_id, "upsert", new_title, new_tags, new_body)
    new_keys = {(row["term"], row["field"]) for row in new_rows}
    removed = old_keys - new_keys
    delete_rows = [
        {"term": term, "note_id": note_id, "field": field, "tf": 0, "op": "delete"}
        for term, field in sorted(removed)
    ]
    write_search_segment(user_uuid, delete_rows + new_rows, gen, strict=strict)


def read_search_postings(
    user_uuid: str,
    terms: Sequence[str],
    generation: str | None = None,
) -> tuple[dict[str, dict[tuple[str, str], int]], dict[str, str], int]:
    """合并 base 分片与增量段，返回 {note_id: {(term, field): tf}}、空摘要字典（兼容旧调用方）、扫描段数。"""

    wanted = set(terms)
    postings: dict[str, dict[tuple[str, str], int]] = {}
    if not wanted:
        return postings, {}, 0
    gen = generation if generation is not None else active_index_generation(user_uuid)
    scanned = 0
    for shard in sorted({search_shard(term) for term in wanted}):
        rows = read_parquet(search_base_key(user_uuid, shard, gen), columns=SEARCH_READ_COLUMNS, missing_ok=True)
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

    segments = list_all(search_segments_prefix(user_uuid, gen))
    segments.sort(key=lambda item: item["key"])
    if len(segments) > const.SEARCH_COMPACTION_ALERT_THRESHOLD:
        # 不截断候选段；超过阈值时记录未合并段数告警，由查询路由转成 EMF 指标
        record_soft_log(search_segments_uncompacted=len(segments))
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
    return postings, {}, scanned


def search_score(fields: Mapping[tuple[str, str], int]) -> int:
    return sum(SEARCH_FIELD_WEIGHTS.get(field, 1) for _term, field in fields)


# ---------------------------------------------------------------------------
# 全局公开索引 public_index/（只收有公开链接 token 的笔记倒排）
# ---------------------------------------------------------------------------


def _public_index_prefix(generation: str) -> str:
    gen = _generation_value(generation)
    if gen == const.DEFAULT_INDEX_GENERATION:
        return const.PUBLIC_INDEX
    return f"{const.PUBLIC_INDEX_GENERATIONS}{gen}/"


def public_index_base_prefix(generation: str | None = None) -> str:
    gen = generation if generation is not None else public_index_active_generation()
    return f"{_public_index_prefix(gen)}base/"


def public_index_base_key(shard: int, generation: str | None = None) -> str:
    gen = generation if generation is not None else public_index_active_generation()
    return f"{_public_index_prefix(gen)}base/{shard:02d}.parquet"


def public_index_segments_prefix(generation: str | None = None) -> str:
    gen = generation if generation is not None else public_index_active_generation()
    return f"{_public_index_prefix(gen)}segments/"


def public_index_segment_key(generation: str | None = None) -> str:
    gen = generation if generation is not None else public_index_write_generation()
    return f"{_public_index_prefix(gen)}segments/{new_ulid()}.parquet"


def public_index_compaction_key(generation: str | None = None) -> str:
    gen = generation if generation is not None else public_index_active_generation()
    return f"{_public_index_prefix(gen)}compaction.json"


def public_index_compaction_pending_key(generation: str | None = None) -> str:
    gen = generation if generation is not None else public_index_active_generation()
    return f"{_public_index_prefix(gen)}compaction.pending.json"


def write_public_search_segment(
    rows: Sequence[Mapping[str, Any]],
    generation: str | None = None,
    strict: bool = False,
) -> None:
    if not rows:
        return
    gen = generation if generation is not None else public_index_write_generation()
    try:
        write_parquet(public_index_segment_key(gen), _segment_rows(rows), tags={const.TAG_RETENTION_KEY: const.TAG_RETENTION_1D})
    except Exception as exc:  # noqa: BLE001 - 重建 shadow 写失败必须中断；在线写可 soft-log
        if strict:
            raise
        record_soft_log(public_index_write_failed=type(exc).__name__)


def write_public_search_upsert(
    note_id: str,
    title: str,
    tags: Sequence[str],
    body: str,
    generation: str | None = None,
    strict: bool = False,
) -> None:
    gen = generation if generation is not None else public_index_write_generation()
    write_public_search_segment(_postings_rows(note_id, "upsert", title, tags, body), gen, strict=strict)


def write_public_search_delete(
    note_id: str,
    title: str,
    tags: Sequence[str],
    body: str,
    generation: str | None = None,
    strict: bool = False,
) -> None:
    gen = generation if generation is not None else public_index_write_generation()
    write_public_search_segment(_postings_rows(note_id, "delete", title, tags, body), gen, strict=strict)


def write_public_search_update(
    note_id: str,
    old_title: str,
    old_tags: Sequence[str],
    old_body: str,
    new_title: str,
    new_tags: Sequence[str],
    new_body: str,
    generation: str | None = None,
    strict: bool = False,
) -> None:
    gen = generation if generation is not None else public_index_write_generation()
    old_keys = {(row["term"], row["field"]) for row in _postings_rows(note_id, "upsert", old_title, old_tags, old_body)}
    new_rows = _postings_rows(note_id, "upsert", new_title, new_tags, new_body)
    new_keys = {(row["term"], row["field"]) for row in new_rows}
    delete_rows = [
        {"term": term, "note_id": note_id, "field": field, "tf": 0, "op": "delete"}
        for term, field in sorted(old_keys - new_keys)
    ]
    write_public_search_segment(delete_rows + new_rows, gen, strict=strict)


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


def read_public_search_postings(
    terms: Sequence[str],
    generation: str | None = None,
) -> tuple[dict[str, dict[tuple[str, str], int]], int]:
    """读 public_index base 分片 + 增量段；返回 ({note_id: {(term, field): tf}}, 扫描段数)。"""

    wanted = set(terms)
    postings: dict[str, dict[tuple[str, str], int]] = {}
    if not wanted:
        return postings, 0
    gen = generation if generation is not None else public_index_active_generation()
    for shard in sorted({search_shard(term) for term in wanted}):
        for row in read_parquet(public_index_base_key(shard, gen), columns=PUBLIC_SEARCH_READ_COLUMNS, missing_ok=True):
            _apply_posting(postings, row, wanted)
    segments = list_all(public_index_segments_prefix(gen))
    segments.sort(key=lambda item: item["key"])
    if len(segments) > const.SEARCH_COMPACTION_ALERT_THRESHOLD:
        record_soft_log(public_search_segments_uncompacted=len(segments))
    for item in segments:
        for row in read_parquet(item["key"], columns=PUBLIC_SEARCH_READ_COLUMNS, missing_ok=True):
            _apply_posting(postings, row, wanted)
    return postings, len(segments)
