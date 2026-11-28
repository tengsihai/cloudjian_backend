# cloudjian_backend

CloudJian 后端 Lambda 工程。本仓库提供**发布流水线骨架**：凭证怎么拿、部署契约从哪读、
发布后怎么校验。具体函数与 SAM 模板由后端团队自己写。

基础设施（桶、CloudFront、Cognito、API Gateway、IAM 角色）在
[cloudjian_infra](https://github.com/tengsihai/cloudjian_infra)，本仓库**只引用不创建**。

## 流水线

| 工作流 | 触发 | 干什么 | 凭证 |
| --- | --- | --- | --- |
| `ci.yml` | PR → `release`、push `release` | `compileall` + `sam validate --lint` + `sam build` | 无 |
| `deploy.yml` | push `release` | 校验「commit 来自已合并 PR」→ OIDC → 读 SSM → `sam build/deploy` → 发布后校验 | `environment: release` |

分支模型与 infra 一致：在 `feat/*` 上开发 → PR 到 **`release`**（合并即发布）→ `main` 只归档。
`release` 上的直推会被第一条校验拦下（必须能查到已合并 PR）。

首次使用需在仓库 Settings → Environments 建 `release`，加变量：

| 变量 | 值 |
| --- | --- |
| `AWS_ROLE_ARN` | `arn:aws:iam::790354569983:role/cloudjian-gha-backend-role` |

角色的信任策略只认 `repo:tengsihai/cloudjian_backend:environment:release`，
所以 job 必须声明 `environment: release`，否则 OIDC 换不到凭证。

## 部署契约（从 SSM 读，不写死）

`deploy.yml` 每次从 `/cloudjian/*` 读出来传给 SAM 参数：

| SSM 参数 | SAM 参数 | 用途 |
| --- | --- | --- |
| `/cloudjian/bucket` | `DataBucket` | 数据桶，也是 SAM 产物桶（`deploy/sam` 前缀） |
| `/cloudjian/cdn-domain` | `CdnDomain` | CDN 域名 |
| `/cloudjian/user-pool-id` | `UserPoolId` | Cognito 用户池 |
| `/cloudjian/client-id` | `ClientId` | Cognito 客户端 |
| `/cloudjian/api-id` | `ApiId` | 已有 HTTP API（网关基础配置在 infra） |
| `/cloudjian/lambda-exec-role-arn` | `LambdaRoleArn` | 函数执行角色 |
| `/cloudjian/maintenance-role-arn` | `MaintenanceRoleArn` | `cloudjian-maintenance-api` 专用角色（只读元数据 + 只写收件箱） |
| `/cloudjian/lambda-alias` | `LambdaAlias` | 别名，固定 `live` |

函数运行时可见的环境变量**全集只有 7 个**（`DATA_BUCKET`、`CDN_DOMAIN`、`USER_POOL_ID`、
`CLIENT_ID`、`API_ID`、`LAMBDA_ALIAS`、`JOBS_WORKER_FUNCTION`），`AWS_REGION` 由运行时提供。
必填、不设默认值、冷启动不读 SSM。

## 加一个函数

1. 新建 `src/<域>_<动作>/handler.py`，暴露 `handler(event, context)`。
2. `template.yaml` 里复制 `SampleFunction` 块，改 `FunctionName`（`cloudjian-<域>-<动作>-api`）
   和 `CodeUri`；日志组块照抄，保留 30 天。
3. 需要挂路由时，按 `template.yaml` 里注释的 `SampleIntegration` / `SampleRoute`
   接**已有** API（`ApiId` 参数，不要新建 API），JWT 路由用
   `/cloudjian/jwt-authorizer-id` 的授权器；公开路由（仅 `GET /public/notes/{public_token}`）
   才允许 `AuthorizationType: NONE`。
4. 给函数加调用权限，`SourceArn` 收窄到本 API 的 execute-api ARN。
5. PR → 合并 → 快进 `release` 发布。

命名、日志、错误码口径见 [docs 仓的 backend/共同设计](https://github.com/tengsihai/cloudjian_docs/tree/main/backend/共同设计)（私有仓 `cloudjian_docs`）：
一条路由一个函数、`handler.handler`、成功信封 `{"statuscode":200,"body":…}`、
失败信封 `{"statuscode":412,"error_message":…}`、每次调用一行 JSON 日志。

## Layer

Layer（`cloudjian-common` / `cloudjian-lib`）由后端团队自己的流程发布，
在 `template.yaml` 里用版本 ARN 引用（不要 `$LATEST`）。发布后把新版本 ARN 更新到模板参数即可。

## 本地

```bash
python -m compileall -q src
sam validate --lint --region ap-northeast-1
sam build
```

本地**不要** `sam deploy`：线上资源只能由 `deploy.yml` 写。
