"""POST /mcp —— 无状态远程 MCP 端点（cloudjian-mcp-invoke-api）。

网关授权为 NONE，由 api_key_guard 校验 API Key；成功响应为裸 JSON-RPC 2.0 对象
（不套 {statuscode, body} 信封），鉴权 / 限流失败仍走统一错误信封。
"""

from __future__ import annotations

import json
from typing import Any, Mapping

from cloudjian_common import common, const
import mcp_tools


class _JsonRpcError(Exception):
    def __init__(self, code: int, message: str) -> None:
        self.code = code
        self.message = message
        super().__init__(message)


def _rpc_result(msg_id: Any, result: Any) -> dict[str, Any]:
    return {"jsonrpc": "2.0", "id": msg_id, "result": result}


def _rpc_error(msg_id: Any, code: int, message: str) -> dict[str, Any]:
    return {"jsonrpc": "2.0", "id": msg_id, "error": {"code": code, "message": message}}


def _valid_id(value: Any) -> bool:
    if value is None:
        return True
    if isinstance(value, bool):
        return False
    return isinstance(value, (str, int, float))


def _dispatch_method(
    method: str,
    params: Any,
    caller: Mapping[str, Any],
    event: Mapping[str, Any],
) -> Any:
    if method == "initialize":
        if params is not None and not isinstance(params, dict):
            raise _JsonRpcError(const.MCP_JSONRPC_INVALID_PARAMS, "Invalid params")
        requested = params.get("protocolVersion") if isinstance(params, dict) else None
        if isinstance(requested, str) and requested in const.MCP_PROTOCOL_VERSIONS:
            version = requested
        else:
            version = const.MCP_PROTOCOL_LATEST
        common.attach_log(event, mcp_method=method, protocol_version=version)
        return {
            "protocolVersion": version,
            "capabilities": {"tools": {"listChanged": False}},
            "serverInfo": {"name": const.MCP_SERVER_NAME, "version": const.MCP_SERVER_VERSION},
            "instructions": const.MCP_SERVER_INSTRUCTIONS,
        }
    if method == "ping":
        common.attach_log(event, mcp_method=method)
        return {}
    if method == "tools/list":
        tools = mcp_tools.tool_definitions(caller.get("scopes") or [])
        common.attach_log(event, mcp_method=method, tools=len(tools))
        return {"tools": tools}
    if method == "tools/call":
        if not isinstance(params, dict):
            raise _JsonRpcError(const.MCP_JSONRPC_INVALID_PARAMS, "Invalid params")
        name = params.get("name")
        if not isinstance(name, str) or not name:
            raise _JsonRpcError(const.MCP_JSONRPC_INVALID_PARAMS, "Invalid params: name is required")
        arguments = params.get("arguments")
        if arguments is None:
            arguments = {}
        if not isinstance(arguments, dict):
            raise _JsonRpcError(const.MCP_JSONRPC_INVALID_PARAMS, "Invalid params: arguments must be an object")
        if not mcp_tools.is_known_tool(name):
            raise _JsonRpcError(const.MCP_JSONRPC_INVALID_PARAMS, "Unknown tool")
        try:
            result = mcp_tools.invoke(name, arguments, caller)
        except mcp_tools.McpInvalidParams as exc:
            raise _JsonRpcError(const.MCP_JSONRPC_INVALID_PARAMS, f"Invalid params: {exc}") from exc
        common.attach_log(event, mcp_method=method, tool=name, tool_error=bool(result.get("isError")))
        return result
    raise _JsonRpcError(const.MCP_JSONRPC_METHOD_NOT_FOUND, "Method not found")


def logic(event: Mapping[str, Any]) -> common.Response:
    # 鉴权 / 过期 / 账号状态 / 每 Key 限流失败：抛 ApiError，由 dispatch 输出统一错误信封（非 2xx）。
    caller = common.api_key_guard(event)

    try:
        text = common.read_body_text(event)
        payload = json.loads(text) if text.strip() else None
    except Exception:  # noqa: BLE001 - 解析失败统一 JSON-RPC -32700（HTTP 200）
        common.attach_log(event, jsonrpc_error=const.MCP_JSONRPC_PARSE_ERROR)
        return common.raw_response(
            _rpc_error(None, const.MCP_JSONRPC_PARSE_ERROR, "Parse error")
        )

    if not isinstance(payload, dict):
        common.attach_log(event, jsonrpc_error=const.MCP_JSONRPC_INVALID_REQUEST)
        return common.raw_response(
            _rpc_error(None, const.MCP_JSONRPC_INVALID_REQUEST, "Invalid Request")
        )

    msg_id = payload.get("id")
    has_id = "id" in payload
    if has_id and not _valid_id(msg_id):
        common.attach_log(event, jsonrpc_error=const.MCP_JSONRPC_INVALID_REQUEST)
        return common.raw_response(
            _rpc_error(None, const.MCP_JSONRPC_INVALID_REQUEST, "Invalid Request")
        )

    method = payload.get("method")
    if payload.get("jsonrpc") != "2.0" or not isinstance(method, str) or not method:
        common.attach_log(event, jsonrpc_error=const.MCP_JSONRPC_INVALID_REQUEST)
        return common.raw_response(
            _rpc_error(msg_id if has_id else None, const.MCP_JSONRPC_INVALID_REQUEST, "Invalid Request")
        )

    if not has_id:
        # 通知（如 notifications/initialized）：202 空响应体。
        common.attach_log(event, mcp_method=method)
        return common.raw_response(None, status=202)

    try:
        result = _dispatch_method(method, payload.get("params"), caller, event)
    except _JsonRpcError as exc:
        common.attach_log(event, mcp_method=method, jsonrpc_error=exc.code)
        return common.raw_response(_rpc_error(msg_id, exc.code, exc.message))
    except Exception as exc:  # noqa: BLE001 - 内部错误按 JSON-RPC -32603 返回，HTTP 200
        common.record_soft_log(mcp_internal_error=type(exc).__name__)
        common.attach_log(event, mcp_method=method, jsonrpc_error=const.MCP_JSONRPC_INTERNAL_ERROR)
        return common.raw_response(
            _rpc_error(msg_id, const.MCP_JSONRPC_INTERNAL_ERROR, "Internal error")
        )
    return common.raw_response(_rpc_result(msg_id, result))


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return common.dispatch("POST /mcp", event, context, logic)
