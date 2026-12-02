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
JSON_CONTENT_TYPE = "application/json; charset=utf-8"
MARKDOWN_CONTENT_TYPE = "text/markdown; charset=utf-8"
NO_STORE = {"Cache-Control": "private, no-store"}
PUBLIC_SHORT_CACHE = {"Cache-Control": "public, max-age=60"}
MAX_RESP_BYTES = 6 * 1024 * 1024

# 时间
MS_PER_SEC = 1000
MS_PER_DAY = 86_400_000
RETENTION_DAYS = 30
RETENTION_MS = RETENTION_DAYS * MS_PER_DAY
VERSION_MERGE_WINDOW_MS = 10 * 60 * 1000
JOB_EXPIRES_MS = 7 * MS_PER_DAY
EXPORT_PRESIGN_SEC = 300
EXPORT_ZIP_PRESIGN_SEC = 600
ASSET_PRESIGN_SEC = 300

# 分页
DEFAULT_PAGE_SIZE = 20
PAGE_SIZES = (20, 50, 100)
SEARCH_PAGE_SIZE_MAX = 20
SHARE_CANDIDATE_PAGE_SIZE_MAX = 50

# 文本与路径上限
MAX_TITLE_LEN = 200
MAX_TAGS = 20
MAX_TAG_LEN = 24
MAX_PATH_DEPTH = 8
MAX_SEGMENT_LEN = 64
MAX_PATH_BYTES = 512
MAX_FILENAME_LEN = 120
MAX_BODY_BYTES = 2 * 1024 * 1024
MAX_ASSET_BYTES = 10 * 1024 * 1024
MAX_ASSET_BATCH = 50
MAX_PURGE_BATCH = 200
MAX_VERSIONS = 50
MAX_SLUG_RETRIES = 10
MAX_LIST_PREFIX = 1000
DEFAULT_SLUG = "未命名笔记"

# ---------------------------------------------------------------------------
# 对象 key 前缀（相对 users/{user_uuid}/）
# ---------------------------------------------------------------------------
USERS = "users/"
REGISTRY = "users/_registry.msgpack"
SHARE_INBOX = "users/_share_inbox.msgpack"
TEAM_CONFIG = "users/_team_config.json"
WEB = "web/"
PUBLINKS = "publinks/"
PUBLINK_OWNERS = "publinks/_owners/"
PUBLIC_INDEX = "public_index/"
EXPORTS = "exports/"

PROFILE = "profile.json"
NOTE_MAP = "note_map/"
NOTES = "notes/"
TRASH = "trash/"
TRASH_DIRS = "trash/_dirs.json"
VERSIONS = "versions/"
SHARES = "shares/"
SHARES_INDEX = "shares/_index.msgpack"
ASSETS = "assets/"
ASSETS_PUBLIC = "assets/public/"
ASSETS_PRIVATE = "assets/private/"
ASSETS_BY_ASSET = "assets/by_asset/"
ASSETS_REFS = "assets/_refs.msgpack"
ASSETS_TRASH = "assets/_trash/"
JOBS = "jobs/"
LOCKS = "jobs/_locks/"
INDEX = "index.msgpack"
INDEX_DELTA = "index.delta.msgpack"
INDEX_JOURNALS = "index.journals/"
SEARCH = "search/"
SEARCH_BASE = "search/base/"
SEARCH_SEGMENTS = "search/segments/"
SEARCH_COMPACTION = "search/compaction.json"

DIR_META = ".dir_meta.json"
SHARE_INDEX_ITEM_LIMIT = 500

# 对象标签
TAG_RETENTION_KEY = "cj:retention"
TAG_RETENTION_30D = "30d"
TAG_RETENTION_1D = "1d"

# ---------------------------------------------------------------------------
# 任务
# ---------------------------------------------------------------------------
JOB_TYPES = (
    "move_dir",
    "trash_dir",
    "restore_dir",
    "visibility_migrate",
    "purge_note",
    "purge_notes",
    "purge_dir",
    "purge_all",
    "delete_user",
    "export_dir",
    "rebuild_index",
)
PURGE_JOB_TYPES = ("purge_note", "purge_notes", "purge_dir", "purge_all")
JOBS_CONCURRENCY = 2
JOB_BATCH_SIZE = 100
LOCK_TTL_SEC = 900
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
ENV_STORAGE_MODE = "STORAGE_MODE"
ENV_NOTES_TABLE = "NOTES_TABLE"
ENV_DIRS_TABLE = "DIRS_TABLE"
ENV_SHARES_TABLE = "SHARES_TABLE"
ENV_JOBS_TABLE = "JOBS_TABLE"
ENV_USERS_TABLE = "USERS_TABLE"

# 存储读写开关：s3（现状）/ dual（双写，读 S3）/ ddb（读 DynamoDB）
STORAGE_MODE_S3 = "s3"
STORAGE_MODE_DUAL = "dual"
STORAGE_MODE_DDB = "ddb"
STORAGE_MODES = (STORAGE_MODE_S3, STORAGE_MODE_DUAL, STORAGE_MODE_DDB)

# ---------------------------------------------------------------------------
# 枚举
# ---------------------------------------------------------------------------
VISIBILITIES = ("private", "public")
LANGS = ("zh-CN", "en", "ja", "unknown")
SORTS = ("updated", "created", "title")
LOCALES = ("zh-CN", "en", "ja")
THEMES = ("light", "dark")
EDITOR_MODES = ("ir", "wysiwyg", "sv")
UI_LANGS = ("zh-CN", "en", "ja")
LIST_SORTS = ("updated", "created", "title")
ASSET_TYPES = {
    "image/png": "png",
    "image/jpeg": "jpg",
    "image/jpg": "jpg",
    "image/gif": "gif",
    "image/webp": "webp",
}
ASSET_EXTENSIONS = ("png", "jpg", "jpeg", "gif", "webp")
SHARE_LEVELS = ("read", "edit")
SHARE_TARGET_TYPES = ("note", "dir")
USER_ROLES = ("admin", "user")
USER_STATUS_ACTIVE = "active"
USER_STATUS_DISABLED = "disabled"
USER_STATUS_DELETING = "deleting"
TARGET_ACTIVE = "active"
TARGET_TRASHED = "trashed"
TARGET_DELETED = "deleted"

# ---------------------------------------------------------------------------
# 错误码与默认文案
# ---------------------------------------------------------------------------
# 映射：code -> (http status, default message)
# 文案逐字来自 04-接口文档；同一码在不同路由文案不同时，调用处显式传 message。
ERRORS: dict[str, tuple[int, str]] = {
    # 认证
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
    "NOTE_VISIBILITY_FORBIDDEN": (400, "团队已开启强制私有，无法公开"),
    "NOTE_ROLLBACK_FORBIDDEN": (403, "没有回滚权限"),
    "DELETE_CONFLICT": (409, "笔记已被删除，无法继续操作"),
    "PUBLIC_NOTE_NOT_FOUND": (404, "链接无效或已失效"),
    "PUBLIC_RATE_LIMITED": (429, "请求过于频繁，请稍后再试"),
    # 回收站
    "TRASH_PARAM_INVALID": (400, "参数不合法"),
    "TRASH_PATH_NOT_FOUND": (404, "回收站路径不存在"),
    "TRASH_PURGE_SCOPE_INVALID": (400, "删除范围参数不合法"),
    "TRASH_BATCH_EMPTY": (400, "未选择要删除的笔记"),
    "TRASH_BATCH_TOO_LARGE": (400, "单次删除超过上限（≤200 篇）"),
    "TRASH_FORBIDDEN": (403, "没有删除权限"),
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
    "DIR_DESCRIPTION_INVALID": (400, "笔记本备注不合法"),
    "DIR_NOT_FOUND": (404, "笔记本不存在"),
    "DIR_EXISTS": (409, "笔记本已存在"),
    "DIR_FORBIDDEN": (403, "没有该笔记本的操作权限"),
    "DIR_MOVE_INTO_SELF": (400, "不能移动到自身子笔记本"),
    # 共享
    "SHARE_PARAM_INVALID": (400, "参数不合法"),
    "SHARE_FORBIDDEN": (403, "没有该共享的访问权限"),
    "SHARE_REVOKED": (403, "共享已被撤销"),
    "SHARE_SELF": (400, "不能共享给自己"),
    "SHARE_TARGET_INVALID": (400, "共享目标不合法"),
    "SHARE_ID_INVALID": (400, "共享 ID 不合法"),
    "SHARE_NOT_FOUND": (404, "共享不存在"),
    "SHARE_INBOX_CONFLICT": (409, "共享写入冲突，请重试"),
    "SHARE_CANDIDATE_INVALID": (400, "搜索关键词不合法"),
    "USER_QUERY_INVALID": (400, "搜索关键词不合法"),
    # 图床
    "ASSET_TYPE_UNSUPPORTED": (400, "不支持的图片类型"),
    "ASSET_TOO_LARGE": (400, "图片超过大小限制（10MB）"),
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
    "TEAM_CONFIG_NOT_FOUND": (404, "团队配置不存在"),
    "TEAM_CONFIG_FIELD_INVALID": (400, "团队配置项不合法"),
    "TEAM_CONFIG_CONFLICT": (409, "团队配置已被修改，请刷新"),
    # 导出与任务
    "EXPORT_SCOPE_INVALID": (400, "导出范围不合法"),
    "EXPORT_SCOPE_AMBIGUOUS": (400, "导出范围不明确"),
    "EXPORT_FORBIDDEN": (403, "不能导出共享内容"),
    "EXPORT_NOT_FOUND": (404, "导出任务不存在"),
    "EXPORT_EXPIRED": (410, "下载链接已过期"),
    "EXPORT_JOB_FAILED": (500, "导出失败"),
    "EXPORT_PARAM_INVALID": (400, "参数不合法"),
    "JOB_ID_INVALID": (400, "参数不合法"),
    "JOB_FORBIDDEN": (403, "无权查看该任务"),
    "JOB_NOT_FOUND": (404, "任务不存在"),
    "JOB_EXPIRED": (410, "任务记录已过期"),
    "JOB_RUNNING": (409, "相关任务进行中，请稍后再试"),
    # 个人设置
    "PROFILE_FIELD_INVALID": (400, "设置项不合法"),
    "PROFILE_CONFLICT": (412, "设置已被修改，请刷新"),
    "PROFILE_NOT_FOUND": (404, "个人设置不存在"),
    # 通用
    "INTERNAL_ERROR": (500, "服务器内部错误"),
    # 内部码：只进日志与指标，响应统一 INTERNAL_ERROR
    "INDEX_MISSING": (500, "服务器内部错误"),
    "INDEX_DAMAGED": (500, "服务器内部错误"),
    "INDEX_DELTA_LARGE": (500, "服务器内部错误"),
    "CONFIG_MISSING": (500, "服务器内部错误"),
}

INTERNAL_CODES = ("INDEX_MISSING", "INDEX_DAMAGED", "INDEX_DELTA_LARGE", "CONFIG_MISSING")

# 常用组合文案（04 有声明的路由直接复用）
MSG_PARAM_INVALID = "参数不合法"
MSG_DIR_NOT_FOUND = "笔记本不存在"
MSG_NOTE_NOT_FOUND = "笔记不存在或已删除"
MSG_JOB_RUNNING = "相关任务进行中，请稍后再试"
MSG_SHARE_FORBIDDEN = "没有该共享的访问权限"
MSG_SHARE_REVOKED = "共享已被撤销"
MSG_USER_NOT_FOUND = "用户不存在"
