"""云笺后端常量。

值的唯一来源是共同文档 04 与 backend 共同设计 01/02/03：
- 分页档位、上限来自 04-接口文档；
- 路径前缀、锁 key 模板来自 01-存储Schema §3.13；
- 错误码名称与文案来自 04-接口文档对应路由。
文档改了，本文件同 PR 跟着改；函数里不写魔法值。
"""

from __future__ import annotations

# ---------------------------------------------------------------------------
# 通用
# ---------------------------------------------------------------------------
SCHEMA_VERSION = 1
DEFAULT_INDEX_GENERATION = "0"
PUBLIC_INDEX_OWNER = "__public__"
JSON_CONTENT_TYPE = "application/json; charset=utf-8"
MARKDOWN_CONTENT_TYPE = "text/markdown; charset=utf-8"
PDF_CONTENT_TYPE = "application/pdf"
NO_STORE = {"Cache-Control": "private, no-store"}
PUBLIC_SHORT_CACHE = {"Cache-Control": "public, max-age=60"}

# CloudWatch 自定义指标
METRIC_NAMESPACE = "cloudjian"
METRIC_AUTH_STATE_FAILED = "AuthStateFailed"
METRIC_S3_CONFIG_ERROR = "S3ConfigError"
METRIC_EXPORT_PDF_REJECTED = "ExportPdfRejected"
METRIC_SEARCH_SEGMENTS_UNCOMPACTED = "SearchSegmentsUncompacted"
METRIC_MAINTENANCE_FAILED = "MaintenanceFailed"
METRIC_JOB_FAILED = "JobFailed"
METRIC_EXPORT_PDF_FAILED = "ExportPdfFailed"
METRIC_PDF_RENDER_FAILED = "PdfRenderFailed"
# 对外错误码 -> 自动 EMF 指标名（common.dispatch 写入，口径见 03 §7.6）
ERROR_METRICS = {
    "JOB_RUNNING": "JobRunning",
    "SHARE_REVOKED": "ShareRevoked",
    "PUBLIC_RATE_LIMITED": "PublicRateLimited",
    "API_KEY_RATE_LIMITED": "ApiKeyRateLimited",
}

# 时间
MS_PER_SEC = 1000
MS_PER_DAY = 86_400_000
TTL_LEGACY_MS_THRESHOLD = 100_000_000_000


def epoch_sec(ms: int) -> int:
    """毫秒时间戳 → DynamoDB TTL 使用的 epoch 秒（向下取整）。"""
    return int(ms) // MS_PER_SEC


TRASH_RETENTION_DAYS = 14
TRASH_RETENTION_MS = TRASH_RETENTION_DAYS * MS_PER_DAY
RETENTION_DAYS = 30
RETENTION_MS = RETENTION_DAYS * MS_PER_DAY
VERSION_MERGE_WINDOW_MS = 10 * 60 * 1000
JOB_EXPIRES_MS = 7 * MS_PER_DAY
EXPORT_PRESIGN_SEC = 300
ASSET_PRESIGN_SEC = 300
FILE_PRESIGN_SEC = 300
# 音频/视频附件内联播放的预签名有效期（需要支持拖动进度条等长时请求）
FILE_MEDIA_PRESIGN_SEC = 3600

# 分页
DEFAULT_PAGE_SIZE = 20
PAGE_SIZES = (20, 50, 100)
SHARE_CANDIDATE_PAGE_SIZE_MAX = 50

# 文本与路径上限
MAX_TITLE_LEN = 200
MAX_TAGS = 20
MAX_TAG_LEN = 24
MAX_NICKNAME_LEN = 24
ACCESS_LOG_LIMIT = 20
MAX_PATH_DEPTH = 8
MAX_SEGMENT_LEN = 64
MAX_PATH_BYTES = 512
MAX_FILENAME_LEN = 120
MAX_BODY_BYTES = 2 * 1024 * 1024
MAX_ASSET_BYTES = 10 * 1024 * 1024
MAX_FILE_BYTES = 50 * 1024 * 1024
MAX_FILE_COUNT_PER_USER = 200
MAX_FILE_TOTAL_BYTES_PER_USER = 1024 * 1024 * 1024
MAX_ASSET_BATCH = 50
MAX_ASSET_PER_NOTE = 50
MAX_VERSIONS = 50
MAX_SLUG_RETRIES = 10
MAX_LIST_PREFIX = 1000
DEFAULT_SLUG = "未命名笔记"

# ---------------------------------------------------------------------------
# 对象 key 前缀（相对 users/{user_uuid}/）
# ---------------------------------------------------------------------------
USERS = "users/"
PUBLINKS = "publinks/"
PUBLINK_OWNERS = "publinks/_owners/"
PUBLINK_OWNERS_GENERATIONS = "publinks/_owners/generations/"
PUBLINK_BY_NOTE = "publinks/_by_note/"
PUBLINK_BY_NOTE_META = "publinks/_by_note/_meta.json"
PUBLIC_INDEX = "public_index/"
PUBLIC_INDEX_GENERATIONS = "public_index/generations/"
PUBLIC_INDEX_STAGING = "public_index/staging/"
EXPORTS = "exports/"

NOTES = "notes/"
TRASH = "trash/"
VERSIONS = "versions/"
FILES = "files/"
ASSETS_PUBLIC = "assets/public/"
ASSETS_BY_ASSET = "assets/by_asset/"
ASSETS_REFS = "assets/_refs.msgpack"
ASSETS_REFS_GENERATIONS = "assets/_refs.generations/"
ASSETS_TRASH = "assets/_trash/"
JOBS = "jobs/"
LOCKS = "jobs/_locks/"
SEARCH = "search/"
SEARCH_GENERATIONS = "search/generations/"
SEARCH_BASE = "search/base/"
SEARCH_SEGMENTS = "search/segments/"
SEARCH_COMPACTION = "search/compaction.json"
SEARCH_COMPACTION_PENDING = "search/compaction.pending.json"

# 对象标签
TAG_RETENTION_KEY = "cj:retention"
TAG_RETENTION_30D = "30d"
TAG_RETENTION_1D = "1d"

# ---------------------------------------------------------------------------
# 任务
# ---------------------------------------------------------------------------
PURGE_JOB_TYPES = ("purge_note", "purge_notes", "purge_dir")
JOB_BATCH_SIZE = 100
LOCK_TTL_SEC = 900
REBUILD_TARGET_LOCK = "rebuild_target"
REBUILD_TARGET_LOCK_TTL_SEC = 900
# 在线写路径短暂持有同一目标用户重建锁的类型与 TTL（秒），与重建 worker 互斥
ONLINE_WRITE_LOCK_TYPE = "online_write"
ONLINE_WRITE_LOCK_TTL_SEC = 60
ADMIN_CHANGE_LOCK_TTL_SEC = 60
GLOBAL_LOCK_PREFIX = "global:"
ADMIN_CHANGE_LOCK = "admin_change"
REBUILD_GLOBAL_LOCK = "rebuild_index"
# 单篇笔记写互斥锁 TTL（秒）：覆盖同步写请求超时，异常退出后自动过期
NOTE_LOCK_TTL_SEC = 60
# 匿名公开读取限流（共享 DynamoDB 原子计数，按 IP / token 分窗口）
PUBLIC_RATE_WINDOW_SEC = 60
PUBLIC_RATE_IP_LIMIT = 120
PUBLIC_RATE_TOKEN_LIMIT = 600
# PDF 导出配额与并发（共享 DynamoDB 锁/计数器；全局槽位数即最大同时导出数）
EXPORT_PDF_USER_LOCK = "export_pdf"
EXPORT_PDF_SLOT_PREFIX = "export_pdf_slot:"
EXPORT_PDF_MAX_GLOBAL_CONCURRENCY = 3
EXPORT_PDF_LOCK_TTL_SEC = 300
EXPORT_PDF_RATE_LIMIT = 10
EXPORT_PDF_RATE_WINDOW_SEC = 600
EXPORT_PDF_DAILY_LIMIT = 50
EXPORT_PDF_DAILY_WINDOW_SEC = 86400

# API Key 与 MCP 接入（04-接口文档 v1.2）
API_KEY_PREFIX = "cjmcp_"
API_KEY_ID_LEN = 16
API_KEY_SECRET_BYTES = 24
API_KEY_MAX_PER_USER = 20
API_KEY_NAME_MAX_LEN = 64
API_KEY_SCOPES = ("read", "write")
API_KEY_SCOPE_READ = "read"
API_KEY_SCOPE_WRITE = "write"
API_KEY_SCOPE_ORDER = {"read": 0, "write": 1}
API_KEY_EXPIRY_DAYS = {"7d": 7, "30d": 30, "90d": 90, "180d": 180, "365d": 365}
API_KEY_EXPIRY_NEVER = "never"
API_KEY_RATE_LIMIT = 120
API_KEY_RATE_WINDOW_SEC = 60
API_KEY_LAST_USED_UPDATE_MS = 60_000

MCP_PROTOCOL_VERSIONS = ("2024-11-05", "2025-03-26", "2025-06-18")
MCP_PROTOCOL_LATEST = "2025-06-18"
MCP_SERVER_NAME = "cloudjian"
MCP_SERVER_VERSION = "1.0.0"
MCP_SERVER_INSTRUCTIONS = (
    "Access the current user's CloudJian notes. Use get_note before update_note "
    "and pass the returned version as expected_version."
)
MCP_PAGE_SIZE_DEFAULT = 20
MCP_PAGE_SIZE_MAX = 100
MCP_SEARCH_LIMIT_DEFAULT = 10
MCP_SEARCH_LIMIT_MAX = 20
MCP_JSONRPC_PARSE_ERROR = -32700
MCP_JSONRPC_INVALID_REQUEST = -32600
MCP_JSONRPC_METHOD_NOT_FOUND = -32601
MCP_JSONRPC_INVALID_PARAMS = -32602
MCP_JSONRPC_INTERNAL_ERROR = -32603
# 搜索：段数超过阈值不截断，记录告警指标；由维护任务合并
SEARCH_COMPACTION_ALERT_THRESHOLD = 500
# 维护任务游标与轮转预算（持久化游标，跨轮覆盖全部用户/笔记）
MAINTENANCE_INDEX_CURSOR = "maintenance/index_check_cursor.json"
DAILY_INDEX_SAMPLE_BUDGET = 200
DAILY_INDEX_PER_USER_SAMPLE = 20
DAILY_SCHEMA_USER_BUDGET = 100
JOB_STATUS_RUNNING = "running"
JOB_STATUS_DONE = "done"
JOB_STATUS_FAILED = "failed"
JOB_STATUS_PARTIAL = "partial"

# ---------------------------------------------------------------------------
# 环境变量（全集）
# ---------------------------------------------------------------------------
ENV_DATA_BUCKET = "DATA_BUCKET"
ENV_CDN_DOMAIN = "CDN_DOMAIN"
ENV_USER_POOL_ID = "USER_POOL_ID"
ENV_CLIENT_ID = "CLIENT_ID"
ENV_API_ID = "API_ID"
ENV_LAMBDA_ALIAS = "LAMBDA_ALIAS"
ENV_JOBS_WORKER_FUNCTION = "JOBS_WORKER_FUNCTION"
ENV_PDF_WORKER_FUNCTION = "PDF_WORKER_FUNCTION"
ENV_PDF_RENDER_FUNCTION = "PDF_RENDER_FUNCTION"
ENV_NOTES_TABLE = "NOTES_TABLE"
ENV_DIRS_TABLE = "DIRS_TABLE"
ENV_SHARES_TABLE = "SHARES_TABLE"
ENV_JOBS_TABLE = "JOBS_TABLE"
ENV_USERS_TABLE = "USERS_TABLE"

# ---------------------------------------------------------------------------
# 枚举
# ---------------------------------------------------------------------------
LANGS = ("zh-CN", "en", "ja", "unknown")
SORTS = ("updated", "created", "title")
LOCALES = ("zh-CN", "en", "ja")
THEMES = ("system", "light", "dark")
EDITOR_MODES = ("ir", "wysiwyg", "sv")
LIST_SORTS = ("updated", "created", "title")
ASSET_TYPES = {
    "image/png": "png",
    "image/jpeg": "jpg",
    "image/jpg": "jpg",
    "image/gif": "gif",
    "image/webp": "webp",
}
SHARE_LEVELS = ("read", "edit")
SHARE_TARGET_TYPES = ("note", "dir")
USER_ROLES = ("admin", "user")
USER_STATUS_ACTIVE = "active"
USER_STATUS_DISABLED = "disabled"
USER_STATUS_DELETING = "deleting"
# 注册表授权状态转换 pending 标记（01-存储Schema §3.7）
AUTH_PENDING_PASSWORD_CHANGE = "password_change"
AUTH_PENDING_PASSWORD_RESET = "password_reset"
AUTH_PENDING_USER_UPDATE = "user_update"
# 个人偏好默认值（01-存储Schema §3.11）
PROFILE_DEFAULTS = {
    "ui_lang": "zh-CN",
    "nickname": None,
    "tz": "Asia/Shanghai",
    "theme": "system",
    "editor_mode": "wysiwyg",
    "list_sort": "updated",
    "page_size": DEFAULT_PAGE_SIZE,
    "avatar": None,
}
TARGET_ACTIVE = "active"
TARGET_TRASHED = "trashed"
TARGET_DELETED = "deleted"
# 公开链接记录状态（01-存储Schema §3.10）
PUBLINK_STATUS_PENDING = "pending"
PUBLINK_STATUS_ACTIVE = "active"
PUBLINK_STATUS_REVOKED = "revoked"

# ---------------------------------------------------------------------------
# 错误码与默认文案
# ---------------------------------------------------------------------------
# 日志内部码：只进日志与指标，不改变对外响应码（见 03-命名与日志规范 §8）
LOG_CODE_CONFIG_MISSING = "CONFIG_MISSING"
LOG_CODE_INDEX_DAMAGED = "INDEX_DAMAGED"
LOG_CODE_SLUG_EXHAUSTED = "SLUG_EXHAUSTED"
LOG_CODE_PDF_RENDER_FAILED = "PDF_RENDER_FAILED"
LOG_CODE_PDF_RENDER_BAD_RESPONSE = "PDF_RENDER_BAD_RESPONSE"
LOG_CODE_ASSET_MOVE_FAILED = "ASSET_MOVE_FAILED"
LOG_CODE_JOB_RUNNING = "JOB_RUNNING"
LOG_CODE_EVENT_INVALID = "EVENT_INVALID"
LOG_CODE_JOB_INVALID = "JOB_INVALID"
LOG_CODE_JOB_NOT_FOUND = "JOB_NOT_FOUND"
LOG_CODE_JOB_EXPIRED = "JOB_EXPIRED"
LOG_CODE_JOB_FAILED = "JOB_FAILED"
LOG_CODE_JOB_PARTIAL = "JOB_PARTIAL"
LOG_CODE_JOB_CONFLICT = "JOB_CONFLICT"
LOG_CODE_JOB_DELETE_FAILED = "JOB_DELETE_FAILED"
LOG_CODE_MAINTENANCE_DIFF = "MAINTENANCE_DIFF"
LOG_CODE_MAINTENANCE_FAILED = "MAINTENANCE_FAILED"
LOG_CODE_EXPORT_JOB_FAILED = "EXPORT_JOB_FAILED"
LOG_CODE_RATE_LIMIT_FAILED = "RATE_LIMIT_FAILED"
LOG_CODE_S3_CONFIG_ERROR = "S3_CONFIG_ERROR"

# 映射：code -> (http status, default message)
# 文案逐字来自 04-接口文档；同一码在不同路由文案不同时，调用处显式传 message。
# 修改或新增文案时需同步 cloudjian_frontend 的 i18n 字典与
# src/lib/__tests__/backendErrorMessages.ts 快照（前端 i18n 完整性测试会校验）。
ERRORS: dict[str, tuple[int, str]] = {
    # 认证
    # 两条 401 文案还被前端精确匹配以识别账号状态变更（响应不下发 error_code，见 04-接口文档），
    # 修改时需同步 cloudjian_frontend/src/lib/errors.ts 的 AUTH_SESSION_STALE_MESSAGE。
    "AUTH_WRONG_TOKEN_TYPE": (401, "会话无效或已过期，请重新登录"),
    "AUTH_TOKEN_STALE": (401, "会话无效或已过期，请重新登录"),
    "ACCOUNT_DISABLED": (403, "账号已禁用"),
    "AUTH_FORBIDDEN": (403, "无权执行此操作"),
    "PASSWORD_CHANGE_REQUIRED": (428, "请先修改密码"),
    # 笔记
    "NOTE_QUERY_INVALID": (400, "查询参数不合法"),
    "NOTE_PATH_INVALID": (400, "参数不合法"),
    "NOTE_TAG_LIMIT": (400, "标签数量超限（≤20）"),
    "NOTE_TAG_TOO_LONG": (400, "单个标签过长（≤24 字符）"),
    "NOTE_IF_MATCH_REQUIRED": (400, "缺少 If-Match，请刷新后重试"),
    "NOTE_TOO_LARGE": (413, "笔记正文超过大小限制（≤2MB）"),
    "NOTE_FORBIDDEN": (403, "没有该笔记的写权限"),
    "NOTE_NOT_FOUND": (404, "笔记不存在或已删除"),
    "NOTE_CONFLICT": (412, "笔记已被他人修改，请处理冲突后再保存"),
    "NOTE_MOVE_SAME_DIR": (400, "笔记已在该笔记本中"),
    "NOTE_ROLLBACK_FORBIDDEN": (403, "没有回滚权限"),
    "DELETE_CONFLICT": (409, "笔记已被删除，无法继续操作"),
    "PUBLIC_NOTE_NOT_FOUND": (404, "链接无效或已失效"),
    "PUBLIC_RATE_LIMITED": (429, "请求过于频繁，请稍后再试"),
    "PUBLIC_LINK_RECONCILE_PENDING": (500, "分享链接状态待对账，请稍后重试"),
    # 回收站
    "TRASH_PARAM_INVALID": (400, "参数不合法"),
    "TRASH_PATH_NOT_FOUND": (404, "回收站路径不存在"),
    "TRASH_PURGE_SCOPE_INVALID": (400, "删除范围参数不合法"),
    "TRASH_ITEM_NOT_FOUND": (404, "目标不在回收站"),
    "TRASH_PURGE_FAILED": (500, "彻底删除失败"),
    "TRASH_RESTORE_SCOPE_INVALID": (400, "恢复范围不合法"),
    # 版本
    "VERSION_NOT_FOUND": (404, "版本不存在"),
    "VERSION_DELETE_FORBIDDEN": (403, "只有笔记所有者可删除版本"),
    # 搜索
    "SEARCH_QUERY_TOO_SHORT": (400, "关键词太短"),
    "SEARCH_PARAM_INVALID": (400, "参数不合法"),
    # 笔记本
    "DIR_PATH_INVALID": (400, "笔记本路径不合法"),
    "DIR_PARAM_INVALID": (400, "参数不合法"),
    "DIR_NAME_INVALID": (400, "笔记本名不合法"),
    "DIR_DESCRIPTION_INVALID": (400, "笔记本描述不合法"),
    "DIR_ICON_INVALID": (400, "笔记本图标不合法"),
    "DIR_NOT_FOUND": (404, "笔记本不存在"),
    "DIR_EXISTS": (409, "笔记本已存在"),
    "DIR_FORBIDDEN": (403, "没有该笔记本的操作权限"),
    "DIR_CONFLICT": (412, "笔记本已被他人修改，请刷新后重试"),
    "DIR_MOVE_INTO_SELF": (400, "不能移动到自身子笔记本"),
    "DIR_NESTING_NOT_ALLOWED": (400, "笔记本不支持嵌套"),
    # 共享
    "SHARE_PARAM_INVALID": (400, "参数不合法"),
    "SHARE_FORBIDDEN": (403, "没有该共享的访问权限"),
    "SHARE_REVOKED": (403, "共享已被撤销"),
    "SHARE_SELF": (400, "不能共享给自己"),
    "SHARE_TARGET_INVALID": (400, "共享目标不合法"),
    "SHARE_ID_INVALID": (400, "共享 ID 不合法"),
    "SHARE_NOT_FOUND": (404, "共享不存在"),
    "USER_QUERY_INVALID": (400, "搜索关键词不合法"),
    # 图床
    "ASSET_TYPE_UNSUPPORTED": (400, "不支持的图片类型"),
    "ASSET_TOO_LARGE": (400, "图片超过大小限制（10MB）"),
    "ASSET_NOTE_LIMIT": (400, "单篇图片数量超限（≤50）"),
    "ASSET_NOT_UPLOADED": (400, "图片尚未上传完成"),
    "ASSET_KEY_MISMATCH": (400, "图片登记信息不匹配"),
    "ASSET_ALREADY_REGISTERED": (409, "图片已登记"),
    "ASSET_NOTE_FORBIDDEN": (403, "没有该笔记的编辑权限"),
    "ASSET_FORBIDDEN": (403, "没有该图片的访问权限"),
    "ASSET_NOTE_REQUIRED": (400, "缺少 note_id"),
    "ASSET_NOT_FOUND": (404, "图片不存在"),
    "ASSET_BATCH_TOO_LARGE": (400, "批量超过上限（≤50）"),
    "ASSET_IN_USE": (409, "图片仍被笔记引用，无法删除"),
    "ASSET_PARAM_INVALID": (400, "参数不合法"),
    "FILE_PARAM_INVALID": (400, "文件参数不合法"),
    "FILE_TOO_LARGE": (413, "文件超过大小限制（50MB）"),
    "FILE_QUOTA_EXCEEDED": (400, "文件库数量或总容量超限（≤200 个 / 1 GiB）"),
    "FILE_NOT_UPLOADED": (400, "文件尚未上传完成"),
    "FILE_KEY_MISMATCH": (400, "文件登记信息不匹配"),
    "FILE_ALREADY_REGISTERED": (409, "文件已登记"),
    "FILE_NOT_FOUND": (404, "文件不存在"),
    # 管理后台
    "USER_PARAM_INVALID": (400, "参数不合法"),
    "USER_INVALID": (400, "用户信息不合法"),
    "USER_NOT_FOUND": (404, "用户不存在"),
    "USER_DISABLED": (400, "用户已禁用"),
    "USER_LAST_ADMIN": (409, "不能停用最后一个管理员"),
    "USER_EXISTS": (409, "用户名已存在"),
    "USER_CONFIRM_MISMATCH": (400, "确认词与用户名不一致"),
    "USER_FORBIDDEN": (403, "无权执行此操作"),
    "PASSWORD_POLICY": (400, "密码不符合要求"),
    "PASSWORD_UNCHANGED": (400, "新密码不能与旧密码相同"),
    "PREVIOUS_PASSWORD_WRONG": (400, "旧密码不正确"),
    "COGNITO_ERROR": (500, "账号服务异常，请重试"),
    # 导出与任务
    "EXPORT_SCOPE_INVALID": (400, "导出范围不合法"),
    "EXPORT_SCOPE_AMBIGUOUS": (400, "导出范围不明确"),
    "EXPORT_FORMAT_INVALID": (400, "导出格式不支持"),
    "EXPORT_FORBIDDEN": (403, "不能导出共享内容"),
    "EXPORT_NOT_FOUND": (404, "导出任务不存在"),
    "EXPORT_EXPIRED": (410, "下载链接已过期"),
    "EXPORT_JOB_FAILED": (500, "导出失败"),
    "EXPORT_QUOTA_EXCEEDED": (429, "导出请求过于频繁或已达上限，请稍后再试"),
    "EXPORT_PARAM_INVALID": (400, "参数不合法"),
    "JOB_ID_INVALID": (400, "参数不合法"),
    "JOB_FORBIDDEN": (403, "无权查看该任务"),
    "JOB_NOT_FOUND": (404, "任务不存在"),
    "JOB_EXPIRED": (410, "任务记录已过期"),
    "JOB_RUNNING": (409, "相关任务进行中，请稍后再试"),
    # 个人设置
    "PROFILE_FIELD_INVALID": (400, "设置项不合法"),
    "PROFILE_CONFLICT": (412, "设置已被修改，请刷新"),
    # API Key / MCP
    "API_KEY_INVALID": (401, "API Key 无效"),
    "API_KEY_EXPIRED": (401, "API Key 已过期"),
    "API_KEY_FORBIDDEN": (403, "API Key 权限不足"),
    "API_KEY_NOT_FOUND": (404, "API Key 不存在"),
    "API_KEY_FIELD_INVALID": (400, "API Key 设置不合法"),
    "API_KEY_LIMIT_EXCEEDED": (409, "API Key 数量已达上限"),
    "API_KEY_RATE_LIMITED": (429, "请求过于频繁，请稍后再试"),
    "VERSION_CONFLICT": (412, "笔记已被修改，请重新读取后再保存"),
    # 通用
    "INTERNAL_ERROR": (500, "服务器内部错误"),
    # 内部码：只进日志与指标，响应统一 INTERNAL_ERROR
    "INDEX_DAMAGED": (500, "服务器内部错误"),
    "CONFIG_MISSING": (500, "服务器内部错误"),
}
