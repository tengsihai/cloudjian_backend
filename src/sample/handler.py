"""示例函数：证明流水线能发布，真实 handler 由后端团队写。

成功返回 {"statuscode": 200, "body": {...}}，失败返回
{"statuscode": 412, "error_message": "..."}，HTTP 状态与信封 statuscode 一致。
"""

from __future__ import annotations

import json
import os
from typing import Any


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    cfg = {
        key: os.environ.get(key)
        for key in (
            "DATA_BUCKET",
            "CDN_DOMAIN",
            "USER_POOL_ID",
            "CLIENT_ID",
            "API_ID",
            "LAMBDA_ALIAS",
            "JOBS_WORKER_FUNCTION",
        )
    }
    print(json.dumps({"level": "INFO", "event": "sample", "config": cfg}, ensure_ascii=False))
    return {"statuscode": 200, "body": {"ok": True, "config_keys": sorted(cfg)}}
