"""从路由表生成 template.yaml、routes.json 与 maintenance 契约清单。

路由与函数清单以 docs/backend/共同设计/02-Lambda与API-Gateway映射.md 为准。
改路由时先改这里，再运行：python scripts/generate_template.py
"""

from __future__ import annotations

import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

# (文件夹, 函数名, RouteKey, 授权, job types)
ROUTES = [
    ("cloudjian-get-notes_list", "cloudjian-notes-list-api", "GET /notes", "JWT", []),
    ("cloudjian-post-notes_create", "cloudjian-notes-create-api", "POST /notes", "JWT", []),
    ("cloudjian-get-notes_get", "cloudjian-notes-get-api", "GET /notes/{note_id}", "JWT", []),
    ("cloudjian-put-notes_save", "cloudjian-notes-save-api", "PUT /notes/{note_id}", "JWT", []),
    ("cloudjian-delete-notes_delete", "cloudjian-notes-delete-api", "DELETE /notes/{note_id}", "JWT", []),
    ("cloudjian-post-notes_move", "cloudjian-notes-move-api", "POST /notes/{note_id}/move", "JWT", []),
    ("cloudjian-post-notes_copy", "cloudjian-notes-copy-api", "POST /notes/{note_id}/copy", "JWT", []),
    ("cloudjian-get-trash_list", "cloudjian-trash-list-api", "GET /trash", "JWT", []),
    ("cloudjian-post-trash_purge", "cloudjian-trash-purge-api", "POST /trash/purge", "JWT", ["purge_note", "purge_dir"]),
    ("cloudjian-post-notes_public_link", "cloudjian-notes-public-link-api", "POST /notes/{note_id}/public-link", "JWT", []),
    ("cloudjian-get-public_note_get", "cloudjian-public-note-get-api", "GET /public/notes/{public_token}", "NONE", []),
    ("cloudjian-get-versions_list", "cloudjian-versions-list-api", "GET /notes/{note_id}/versions", "JWT", []),
    ("cloudjian-get-versions_get", "cloudjian-versions-get-api", "GET /notes/{note_id}/versions/{ts}", "JWT", []),
    ("cloudjian-post-versions_restore", "cloudjian-versions-restore-api", "POST /notes/{note_id}/versions/{ts}/restore", "JWT", []),
    ("cloudjian-delete-versions_delete", "cloudjian-versions-delete-api", "DELETE /notes/{note_id}/versions/{ts}", "JWT", []),
    ("cloudjian-get-search_query", "cloudjian-search-query-api", "GET /search", "JWT", []),
    ("cloudjian-get-graph_get", "cloudjian-graph-api", "GET /graph", "JWT", []),
    ("cloudjian-get-dirs_list", "cloudjian-dirs-list-api", "GET /dirs", "JWT", []),
    ("cloudjian-post-dirs_create", "cloudjian-dirs-create-api", "POST /dirs", "JWT", []),
    ("cloudjian-patch-dirs_update", "cloudjian-dirs-update-api", "PATCH /dirs", "JWT", []),
    ("cloudjian-delete-dirs_delete", "cloudjian-dirs-delete-api", "DELETE /dirs", "JWT", ["delete_dir"]),
    ("cloudjian-post-dirs_move", "cloudjian-dirs-move-api", "POST /dirs/move", "JWT", ["move_dir"]),
    ("cloudjian-post-dirs_restore", "cloudjian-dirs-restore-api", "POST /dirs/restore", "JWT", ["restore_dir"]),
    ("cloudjian-get-share_candidates", "cloudjian-share-candidates-api", "GET /share-candidates", "JWT", []),
    ("cloudjian-get-shares_list", "cloudjian-shares-list-api", "GET /shares", "JWT", []),
    ("cloudjian-post-shares_create", "cloudjian-shares-create-api", "POST /shares", "JWT", []),
    ("cloudjian-delete-shares_revoke", "cloudjian-shares-revoke-api", "DELETE /shares/{share_id}", "JWT", []),
    ("cloudjian-post-assets_presign", "cloudjian-assets-presign-api", "POST /assets/presign", "JWT", []),
    ("cloudjian-post-assets_register", "cloudjian-assets-register-api", "POST /assets/register", "JWT", []),
    ("cloudjian-get-assets_url", "cloudjian-assets-url-api", "GET /assets/{asset_id}/url", "JWT", []),
    ("cloudjian-post-assets_batch_url", "cloudjian-assets-batch-url-api", "POST /assets/urls", "JWT", []),
    ("cloudjian-get-assets_list", "cloudjian-assets-list-api", "GET /assets", "JWT", []),
    ("cloudjian-delete-assets_delete", "cloudjian-assets-delete-api", "DELETE /assets/{asset_id}", "JWT", []),
    ("cloudjian-post-files_presign", "cloudjian-files-presign-api", "POST /files/presign", "JWT", []),
    ("cloudjian-post-files_register", "cloudjian-files-register-api", "POST /files/register", "JWT", []),
    ("cloudjian-get-files_list", "cloudjian-files-list-api", "GET /files", "JWT", []),
    ("cloudjian-get-files_url", "cloudjian-files-url-api", "GET /files/{file_id}/url", "JWT", []),
    ("cloudjian-delete-files_delete", "cloudjian-files-delete-api", "DELETE /files/{file_id}", "JWT", []),
    ("cloudjian-get-admin_users_list", "cloudjian-admin-users-list-api", "GET /admin/users", "JWT", []),
    ("cloudjian-post-admin_users_create", "cloudjian-admin-users-create-api", "POST /admin/users", "JWT", []),
    ("cloudjian-patch-admin_users_update", "cloudjian-admin-users-update-api", "PATCH /admin/users/{sub}", "JWT", []),
    ("cloudjian-delete-admin_users_delete", "cloudjian-admin-users-delete-api", "DELETE /admin/users/{sub}", "JWT", ["delete_user"]),
    ("cloudjian-post-admin_users_reset", "cloudjian-admin-users-reset-api", "POST /admin/users/{sub}/reset", "JWT", []),
    ("cloudjian-post-admin_index_rebuild", "cloudjian-admin-index-rebuild-api", "POST /admin/index-rebuild", "JWT", ["rebuild_index"]),
    ("cloudjian-post-exports_create", "cloudjian-exports-create-api", "POST /exports", "JWT", ["export_dir", "export_pdf"]),
    ("cloudjian-get-exports_get", "cloudjian-exports-get-api", "GET /exports/{job_id}", "JWT", []),
    ("cloudjian-get-jobs_get", "cloudjian-jobs-get-api", "GET /jobs/{job_id}", "JWT", []),
    ("cloudjian-get-profile_get", "cloudjian-profile-get-api", "GET /profile", "JWT", []),
    ("cloudjian-put-profile_update", "cloudjian-profile-update-api", "PUT /profile", "JWT", []),
    ("cloudjian-post-profile_password", "cloudjian-profile-password-api", "POST /profile/password", "JWT", []),
    ("cloudjian-get-profile_access_logs", "cloudjian-profile-access-logs-api", "GET /profile/access-logs", "JWT", []),
    ("cloudjian-get-profile_api_keys", "cloudjian-profile-api-keys-list-api", "GET /profile/api-keys", "JWT", []),
    ("cloudjian-post-profile_api_keys", "cloudjian-profile-api-keys-create-api", "POST /profile/api-keys", "JWT", []),
    ("cloudjian-patch-profile_api_keys", "cloudjian-profile-api-keys-update-api", "PATCH /profile/api-keys/{key_id}", "JWT", []),
    ("cloudjian-delete-profile_api_keys", "cloudjian-profile-api-keys-delete-api", "DELETE /profile/api-keys/{key_id}", "JWT", []),
    ("cloudjian-post-mcp", "cloudjian-mcp-invoke-api", "POST /mcp", "NONE", []),
]

# template.yaml 中 Layer 逻辑 ID -> Lambda Layer 名
LAYER_NAMES = {
    "CommonLayer": "cloudjian-common",
    "LibLayer": "cloudjian-lib",
    "PdfLayer": "cloudjian-pdf",
}

WORKERS = [
    # 保留并发由模板参数 WorkerReservedConcurrency 控制（默认 0 = 不设置，避免账号并发配额
    # 不足时 UnreservedConcurrentExecution < 10 部署失败；配额满足后由部署流水线传入 2）。
    # (文件夹, 函数名, 内存, 超时, 保留并发, 是否维护角色, 运行时, 层, Handler, 临时存储)
    ("cloudjian-jobs_run", "cloudjian-jobs-run-api", 1024, 900, "WorkerReservedConcurrency", False, None, None, None, None),
    ("cloudjian-maintenance", "cloudjian-maintenance-api", 1024, 900, "WorkerReservedConcurrency", True, None, None, None, None),
    ("cloudjian-export-pdf_run", "cloudjian-export-pdf-run-api", 2048, 90, "WorkerReservedConcurrency", False, None, None, None, None),
    ("cloudjian-pdf-render", "cloudjian-pdf-render-api", 2048, 60, "WorkerReservedConcurrency", False, "nodejs24.x", ["PdfLayer"], "index.handler", 1024),
]



def logical_id(function_name: str) -> str:
    stripped = function_name.removeprefix("cloudjian-").removesuffix("-api")
    return "".join(part.capitalize() for part in stripped.split("-"))


def function_layers(layers: list[str] | None) -> tuple[str, ...]:
    """函数实际引用的 Layer 名集合。

    未单独声明 Layers 的 Python 函数继承 Globals 的 CommonLayer + LibLayer；
    声明了 Layers 的函数会 IgnoreGlobals.Layers，只保留自身列表（pdf-render）。
    """
    if layers:
        return tuple(LAYER_NAMES[layer] for layer in layers)
    return ("cloudjian-common", "cloudjian-lib")


def _py_str(value: str) -> str:
    return json.dumps(value, ensure_ascii=False)


def main() -> None:
    lines: list[str] = []
    add = lines.append
    add('AWSTemplateFormatVersion: "2010-09-09"')
    add("Transform: AWS::Serverless-2016-10-31")
    add("Description: >")
    add("  cloudjian_backend —— 云笺后端 Lambda 工程。")
    add(f"  {len(ROUTES) + 4} 个函数（{len(ROUTES)} 条路由 + jobs-run + export-pdf-run + pdf-render + maintenance），三个层；路由、别名、日志组、")
    add("  调用权限均在本模板内声明。桶、CDN、Cognito、API 壳体由 cloudjian_infra 创建。")
    add("")
    add("Parameters:")
    params = [
        ("LambdaRoleArn", "业务函数执行角色，取 SSM /cloudjian/lambda-exec-role-arn"),
        ("MaintenanceRoleArn", "维护函数专用角色，取 SSM /cloudjian/maintenance-role-arn"),
        ("PdfRenderRoleArn", "PDF 渲染函数专用最小权限角色，取 SSM /cloudjian/pdf-render-role-arn"),
        ("DataBucket", "数据桶，取 SSM /cloudjian/bucket"),
        ("CdnDomain", "CDN 域名，取 SSM /cloudjian/cdn-domain"),
        ("UserPoolId", "Cognito 用户池，取 SSM /cloudjian/user-pool-id"),
        ("ClientId", "App Client ID，取 SSM /cloudjian/client-id"),
        ("ApiId", "已有 HTTP API ID，取 SSM /cloudjian/api-id"),
        ("ApiStage", "HTTP API Stage 名（调用权限 SourceArn 收窄用），取 SSM /cloudjian/api-stage"),
        ("JwtAuthorizerId", "JWT 授权器 ID，取 SSM /cloudjian/jwt-authorizer-id"),
        ("NotesTable", "笔记元数据表，取 SSM /cloudjian/dynamodb-notes-table"),
        ("DirsTable", "笔记本元数据表，取 SSM /cloudjian/dynamodb-dirs-table"),
        ("SharesTable", "共享表，取 SSM /cloudjian/dynamodb-shares-table"),
        ("JobsTable", "任务与锁表，取 SSM /cloudjian/dynamodb-jobs-table"),
        ("UsersTable", "用户/偏好/团队配置表，取 SSM /cloudjian/dynamodb-users-table"),
    ]
    for name, desc in params:
        add(f"  {name}:")
        add("    Type: String")
        add(f"    Description: {desc}")
    add("  LambdaAlias:")
    add("    Type: String")
    add("    Default: live")
    add("  CodeVersion:")
    add("    Type: String")
    add("    Default: local")
    add("    Description: 发布标识（CI 传 commit sha）；进 Lambda::Version 的 Description，驱动版本与别名跟随每次发布")
    add("  JobsWorkerFunction:")
    add("    Type: String")
    add("    Default: cloudjian-jobs-run-api")
    add("  PdfWorkerFunction:")
    add("    Type: String")
    add("    Default: cloudjian-export-pdf-run-api")
    add("  PdfRenderFunction:")
    add("    Type: String")
    add("    Default: cloudjian-pdf-render-api")
    add("  WorkerReservedConcurrency:")
    add("    Type: Number")
    add("    Default: 0")
    add("    MinValue: 0")
    add("    Description: 任务/渲染/维护函数的保留并发；0 = 不设置（账号并发配额需 >= 10 + 4×N）")
    add("")
    add("Conditions:")
    add("  HasWorkerReservedConcurrency: !Not [!Equals [!Ref WorkerReservedConcurrency, 0]]")
    add("")
    add("Globals:")
    add("  Function:")
    add("    Runtime: python3.14")
    add("    Architectures:")
    add("      - x86_64")
    add("    MemorySize: 1024")
    add("    Timeout: 25")
    add("    Handler: lambda_funtion.handler")
    add("    Layers:")
    add("      - !Ref CommonLayer")
    add("      - !Ref LibLayer")
    add("    Environment:")
    add("      Variables:")
    add("        DATA_BUCKET: !Ref DataBucket")
    add("        CDN_DOMAIN: !Ref CdnDomain")
    add("        USER_POOL_ID: !Ref UserPoolId")
    add("        CLIENT_ID: !Ref ClientId")
    add("        API_ID: !Ref ApiId")
    add("        LAMBDA_ALIAS: !Ref LambdaAlias")
    add("        JOBS_WORKER_FUNCTION: !Ref JobsWorkerFunction")
    add("        PDF_WORKER_FUNCTION: !Ref PdfWorkerFunction")
    add("        PDF_RENDER_FUNCTION: !Ref PdfRenderFunction")
    add("        NOTES_TABLE: !Ref NotesTable")
    add("        DIRS_TABLE: !Ref DirsTable")
    add("        SHARES_TABLE: !Ref SharesTable")
    add("        JOBS_TABLE: !Ref JobsTable")
    add("        USERS_TABLE: !Ref UsersTable")
    add("")
    add("Resources:")
    add("  CommonLayer:")
    add("    Type: AWS::Serverless::LayerVersion")
    add("    Properties:")
    add("      LayerName: cloudjian-common")
    add("      Description: 常量与公共方法")
    add("      ContentUri: layers/cloudjian-common/")
    add("      CompatibleRuntimes:")
    add("        - python3.14")
    add("      RetentionPolicy: Retain")
    add("")
    add("  LibLayer:")
    add("    Type: AWS::Serverless::LayerVersion")
    add("    Properties:")
    add("      LayerName: cloudjian-lib")
    add("      Description: pyarrow（固定版本，见 layers/cloudjian-lib/requirements.txt）")
    add("      ContentUri: layers/cloudjian-lib/build/")
    add("      CompatibleRuntimes:")
    add("        - python3.14")
    add("      RetentionPolicy: Retain")
    add("")
    add("  PdfLayer:")
    add("    Type: AWS::Serverless::LayerVersion")
    add("    Properties:")
    add("      LayerName: cloudjian-pdf")
    add("      Description: Puppeteer + 无头 Chromium + 字体与图表资产（只挂 pdf-render）")
    add("      ContentUri: layers/cloudjian-pdf/build/")
    add("      CompatibleRuntimes:")
    add("        - nodejs24.x")
    add("      RetentionPolicy: Retain")
    add("")

    def function_block(
        logical: str,
        folder: str,
        function: str,
        role: str,
        memory: int | None = None,
        timeout: int | None = None,
        concurrency: int | None = None,
        runtime: str | None = None,
        layers: list[str] | None = None,
        handler: str | None = None,
        ephemeral: int | None = None,
    ) -> None:
        add(f"  {logical}:")
        add("    Type: AWS::Serverless::Function")
        if layers:
            # SAM Globals 的列表属性是「全局 + 局部」拼接，不是覆盖；不忽略 Layers 会把
            # CommonLayer/LibLayer（约 155MB）一起挂上，PdfRender 超过 Lambda 250MB 上限。
            add("    IgnoreGlobals:")
            add("      - Layers")
        add("    Properties:")
        add(f"      FunctionName: {function}")
        add(f"      CodeUri: src/{folder}/")
        add(f"      Role: !Ref {role}")
        if runtime:
            add(f"      Runtime: {runtime}")
        if handler:
            add(f"      Handler: {handler}")
        if layers:
            add("      Layers:")
            for layer in layers:
                add(f"        - !Ref {layer}")
        if memory:
            add(f"      MemorySize: {memory}")
        if timeout:
            add(f"      Timeout: {timeout}")
        if ephemeral:
            add("      EphemeralStorage:")
            add(f"        Size: {ephemeral}")
        if concurrency:
            if isinstance(concurrency, str):
                add("      ReservedConcurrentExecutions: !If")
                add("        - HasWorkerReservedConcurrency")
                add(f"        - !Ref {concurrency}")
                add("        - !Ref AWS::NoValue")
            else:
                add(f"      ReservedConcurrentExecutions: {concurrency}")
        add("")
        add(f"  {logical}LogGroup:")
        add("    Type: AWS::Logs::LogGroup")
        add("    Properties:")
        add(f"      LogGroupName: !Sub \"/aws/lambda/${{{logical}}}\"")
        add("      RetentionInDays: 30")
        add("")
        # 显式 Version + Alias：让 Lambda::Permission 能通过别名 ARN 建立依赖（AutoPublishAlias 生成的别名逻辑 ID 不可引用）。
        # Version 的属性里只有 Description 能随发布变化（SAM 函数不暴露 CodeSha256 属性）：
        # 放 CodeVersion + 层 ARN，缺了它 CFN 认为 Version 没变，别名 live 会一直停在
        # 首个版本，后续发布只更新 $LATEST（线上实际跑旧代码）。
        version_layers = layers or ["CommonLayer", "LibLayer"]
        layers_refs = " ".join(f"${{{layer}}}" for layer in version_layers)
        add(f"  {logical}Version:")
        add("    Type: AWS::Lambda::Version")
        add("    Properties:")
        add(f"      FunctionName: !Ref {logical}")
        add(f'      Description: !Sub "code=${{CodeVersion}} layers={layers_refs}"')
        add("")
        add(f"  {logical}Alias:")
        add("    Type: AWS::Lambda::Alias")
        add("    Properties:")
        add(f"      FunctionName: !Ref {logical}")
        add(f"      FunctionVersion: !GetAtt {logical}Version.Version")
        add("      Name: !Ref LambdaAlias")
        add("")

    for folder, function, route_key, auth, _jobs in ROUTES:
        logical = logical_id(function)
        function_block(logical, folder, function, "LambdaRoleArn")
        add(f"  {logical}Integration:")
        add("    Type: AWS::ApiGatewayV2::Integration")
        add("    Properties:")
        add("      ApiId: !Ref ApiId")
        add("      IntegrationType: AWS_PROXY")
        add(f"      IntegrationUri: !Sub \"arn:${{AWS::Partition}}:lambda:${{AWS::Region}}:${{AWS::AccountId}}:function:{function}:${{LambdaAlias}}\"")
        add("      PayloadFormatVersion: \"2.0\"")
        add("      TimeoutInMillis: 30000")
        add("      IntegrationMethod: POST")
        add("")
        add(f"  {logical}Route:")
        add("    Type: AWS::ApiGatewayV2::Route")
        add("    Properties:")
        add("      ApiId: !Ref ApiId")
        add(f"      RouteKey: \"{route_key}\"")
        add(f"      Target: !Sub \"integrations/${{{logical}Integration}}\"")
        add(f"      AuthorizationType: {auth}")
        if auth == "JWT":
            add("      AuthorizerId: !Ref JwtAuthorizerId")
        add("")
        add(f"  {logical}Permission:")
        add("    Type: AWS::Lambda::Permission")
        add("    Properties:")
        # 用逻辑 ID 引用，建立「先建函数/别名、再建权限」的依赖；只写函数名字符串会并发创建而报 Function not found
        add(f"      FunctionName: !Ref {logical}Alias")
        add("      Action: lambda:InvokeFunction")
        add("      Principal: apigateway.amazonaws.com")
        method, _, path = route_key.partition(" ")
        resource_path = re.sub(r"\{[^}]+\}", "*", path.lstrip("/"))
        add(
            "      SourceArn: !Sub "
            f"\"arn:${{AWS::Partition}}:execute-api:${{AWS::Region}}:${{AWS::AccountId}}:${{ApiId}}/${{ApiStage}}/{method}/{resource_path}\""
        )
        add("")

    for folder, function, memory, timeout, concurrency, is_maintenance, runtime, layers, handler, ephemeral in WORKERS:
        logical = logical_id(function)
        if is_maintenance:
            role = "MaintenanceRoleArn"
        elif folder == "cloudjian-pdf-render":
            role = "PdfRenderRoleArn"
        else:
            role = "LambdaRoleArn"
        function_block(logical, folder, function, role, memory, timeout, concurrency, runtime, layers, handler, ephemeral)

    add("Outputs:")
    add("  CommonLayerVersion:")
    add("    Value: !Ref CommonLayer")
    add("  LibLayerVersion:")
    add("    Value: !Ref LibLayer")
    add("  PdfLayerVersion:")
    add("    Value: !Ref PdfLayer")
    add("")

    (ROOT / "template.yaml").write_text("\n".join(lines), encoding="utf-8")

    routes = [
        {
            "route_key": route_key,
            "function": function,
            "folder": folder,
            "auth": auth,
            "job_types": jobs,
            "worker": False,
        }
        for folder, function, route_key, auth, jobs in ROUTES
    ]
    routes.append({"route_key": None, "function": "cloudjian-jobs-run-api", "folder": "cloudjian-jobs_run", "auth": "NONE", "job_types": [], "worker": True})
    routes.append({"route_key": None, "function": "cloudjian-export-pdf-run-api", "folder": "cloudjian-export-pdf_run", "auth": "NONE", "job_types": [], "worker": True})
    routes.append({"route_key": None, "function": "cloudjian-pdf-render-api", "folder": "cloudjian-pdf-render", "auth": "NONE", "job_types": [], "worker": False})
    routes.append({"route_key": None, "function": "cloudjian-maintenance-api", "folder": "cloudjian-maintenance", "auth": "NONE", "job_types": [], "worker": False})
    (ROOT / "routes.json").write_text(json.dumps({"routes": routes}, ensure_ascii=False, indent=2), encoding="utf-8")

    manifest_routes = tuple(route_key for _, _, route_key, _, _ in ROUTES)
    function_layers_map: dict[str, tuple[str, ...]] = {
        function: function_layers(None) for _, function, _, _, _ in ROUTES
    }
    for (
        _folder,
        function,
        _memory,
        _timeout,
        _concurrency,
        _is_maintenance,
        _runtime,
        layers,
        _handler,
        _ephemeral,
    ) in WORKERS:
        function_layers_map[function] = function_layers(layers)
    manifest_functions = tuple(function_layers_map.keys())

    manifest: list[str] = [
        '"""部署契约清单（由 scripts/generate_template.py 生成，请勿手改）。',
        "",
        "与 template.yaml / routes.json 同源，供 cloudjian-maintenance-api 的",
        "weekly_contract 校验路由、函数、别名与 Layer 版本。",
        '"""',
        "",
        "from __future__ import annotations",
        "",
        "ROUTES = (",
    ]
    for route_key in manifest_routes:
        manifest.append(f"    {_py_str(route_key)},")
    manifest.extend([
        ")",
        "",
        "FUNCTIONS = (",
    ])
    for function in manifest_functions:
        manifest.append(f"    {_py_str(function)},")
    manifest.extend([
        ")",
        "",
        "FUNCTION_LAYERS = {",
    ])
    for function, layers in function_layers_map.items():
        if len(layers) == 1:
            layers_literal = f"({_py_str(layers[0])},)"
        else:
            layers_literal = "(" + ", ".join(_py_str(layer) for layer in layers) + ")"
        manifest.append(f"    {_py_str(function)}: {layers_literal},")
    manifest.extend([
        "}",
        "",
    ])
    manifest_path = ROOT / "src" / "cloudjian-maintenance" / "contract_manifest.py"
    manifest_path.write_text("\n".join(manifest), encoding="utf-8")


if __name__ == "__main__":
    main()
