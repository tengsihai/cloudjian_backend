# cloudjian_backend

云笺 CloudJian 后端：**60 个 Lambda 函数**——56 条 HTTP 路由各一个函数，另有 4 个无路由函数（`cloudjian-jobs-run-api` 异步任务 worker、`cloudjian-export-pdf-run-api` PDF 导出任务、`cloudjian-pdf-render-api` Node.js 24 PDF 渲染、`cloudjian-maintenance-api` 定时维护）；**3 个共享 Layer**（`cloudjian-common`、`cloudjian-lib`、`cloudjian-pdf`），以及在既有 HTTP API 上注册的路由与调用权限。

> 项目状态：**准备上线**。`release` 分支合并即上线。

设计依据是 `cloudjian_docs` 的 `共同文档` 与 `backend`（共同设计 + 功能设计）。接口字段、错误码、任务类型以共同文档 04 为准。

## 约定

| 项 | 规则 |
|-|-|
| Lambda 文件夹 | 路由函数 `src/cloudjian-<请求方法>-<动作>`（如 `src/cloudjian-post-notes_create`）；无路由函数 `src/cloudjian-jobs_run`、`src/cloudjian-export-pdf_run`、`src/cloudjian-pdf-render`、`src/cloudjian-maintenance` |
| 入口文件 | Python 函数 `lambda_funtion.py`（历史拼写，保留），暴露 `handler(event, context)`；PDF 渲染为 `src/cloudjian-pdf-render/index.mjs`（`index.handler`） |
| 函数名 | `cloudjian-<域>-<动作>-api`，别名固定 `live` |
| 成功信封 | `{"statuscode": 200, "body": {…}}` |
| 失败信封 | `{"statuscode": 412, "error_message": "…"}`（HTTP 状态与 `statuscode` 一致） |
| 日志 | 每次调用一行 JSON（成功也写），字段见 `cloudjian_docs/backend/共同设计/03-命名与日志规范.md` |
| 条件写 | 单资源响应带 `ETag`；写请求读 `If-Match`，缺失 400、不匹配 412 |
| 共享代码 | 3 个 Layer；函数包内只放本路由的 `lambda_funtion.py`（PDF 渲染为 `index.mjs`） |
| 运行时 | Python 3.14（x86_64）；`cloudjian-pdf-render-api` 为 Node.js 24；`cloudjian-pdf` 层只挂渲染函数 |

## 目录

```text
cloudjian_backend/
├── layers/
│   ├── cloudjian-common/python/cloudjian_common/   # const.py、common.py、ddb.py、ddb_domains.py
│   ├── cloudjian-lib/                              # pyarrow、msgpack、markdown、pygments、bleach、defusedxml（固定版本）
│   └── cloudjian-pdf/                              # Puppeteer + 无头 Chromium + 字体与图表资产（Node 24，仅挂 pdf-render）
├── src/cloudjian-<method>-<action>/lambda_funtion.py   # 56 条路由各一个函数
├── src/cloudjian-jobs_run/                          # 异步任务 worker
├── src/cloudjian-export-pdf_run/                    # PDF 导出任务（Markdown → HTML）
├── src/cloudjian-pdf-render/index.mjs               # PDF 渲染（Node.js 24）
├── src/cloudjian-maintenance/                       # 定时维护（无 HTTP 路由）+ 生成的 contract_manifest.py
├── routes.json                                      # 60 个函数：56 条路由 + 4 个无路由函数（由生成器产出）
├── template.yaml                                    # 由 scripts/generate_template.py 生成，勿手改
├── scripts/
│   ├── generate_template.py                         # ROUTES / WORKERS → template.yaml + routes.json + maintenance/contract_manifest.py
│   ├── build_layers.sh                              # 构建全部 3 个 Layer
│   ├── build_pdf_layer.sh                           # 构建 cloudjian-pdf 层
│   └── bootstrap_admin.py                           # 首个管理员 bootstrap
└── .github/workflows/                               # ci.yml（PR 校验）、deploy.yml（发布）
```

## 函数清单

60 个函数见 `routes.json`，编号与 `cloudjian_docs/backend/功能设计/00-功能设计文档清单.md` 一致：

| 类型 | 数量 | 说明 |
|-|-|-|
| HTTP 路由 | 56 条 | 一条路由一个函数；54 条挂 JWT 授权器，2 条为 `AuthorizationType=NONE`：`GET /public/notes/{public_token}` 与 `POST /mcp`（后者函数内校验 API Key） |
| 无路由函数 | 4 个 | `cloudjian-jobs-run-api`（Event 异步 worker，每批约 100 条并自续调）、`cloudjian-export-pdf-run-api`（PDF 导出任务，同步调用渲染函数）、`cloudjian-pdf-render-api`（Node.js 24 + Puppeteer）、`cloudjian-maintenance-api`（EventBridge Scheduler：`daily_reconcile` / `daily_index_check` / `weekly_contract`；一次性手动任务 `repair_ttl`） |

模板中的 IntegrationUri 使用 `<函数名>:live`；每个函数有独立的 `AWS::Lambda::Version` + `live` 别名（`CodeVersion`=commit sha 驱动版本替换）、30 天日志保留与调用权限。异步任务通过 DynamoDB 锁避免并发写（冲突返回 409 `JOB_RUNNING`）；`export-pdf-run` 同步调用 `cloudjian-pdf-render-api` 生成 PDF。

## GitHub 配置

首次使用需在仓库 Settings → Environments 建 `release`，加 Variable：

| 变量 | 值 |
| --- | --- |
| `AWS_ROLE_ARN` | `arn:aws:iam::<account-id>:role/cloudjian-gha-backend-role`（实际账户以 infra 输出为准） |

角色的信任策略只认 `repo:tengsihai/cloudjian_backend:environment:release`，所以带凭证的 job 必须声明 `environment: release`，否则 OIDC 换不到凭证。

## 部署契约（从 SSM 读，不写死）

`deploy.yml` 每次从 `/cloudjian/*` 读出来传给 SAM 参数：

| SSM 参数 | SAM 参数 / 用途 |
| --- | --- |
| `/cloudjian/bucket` | `DataBucket`：数据桶（笔记正文、图片、文件、搜索分片、导出等业务对象） |
| `/cloudjian/artifacts-bucket` | SAM 制品桶（`sam deploy --s3-bucket`，前缀 `deploy/sam`；不是模板参数） |
| `/cloudjian/cdn-domain` | `CdnDomain`：CDN 域名 |
| `/cloudjian/user-pool-id` | `UserPoolId`：Cognito 用户池 |
| `/cloudjian/client-id` | `ClientId`：Cognito 客户端 |
| `/cloudjian/api-id` | `ApiId`：已有 HTTP API（网关基础配置在 infra） |
| `/cloudjian/api-stage` | `ApiStage`：HTTP API Stage 名，用于把每函数 `add-permission` 的 `SourceArn` 收窄到 `/{stage}/{METHOD}/{path}` |
| `/cloudjian/jwt-authorizer-id` | `JwtAuthorizerId`：JWT 授权器 ID |
| `/cloudjian/lambda-exec-role-arn` | `LambdaRoleArn`：业务函数执行角色 |
| `/cloudjian/maintenance-role-arn` | `MaintenanceRoleArn`：`cloudjian-maintenance-api` 专用角色（只读网关/Lambda 元数据与业务数据；写搜索索引合并产物、任务与锁、修复 shares/jobs TTL；可调用 jobs-run；不写笔记、图片与共享收件箱） |
| `/cloudjian/pdf-render-role-arn` | `PdfRenderRoleArn`：`cloudjian-pdf-render-api` 专用最小权限角色（只读 `exports/*/tmp/*.html`、写 `exports/*/*.pdf` 并打 `cj:retention=1d` 标签、写自身日志组；无 DynamoDB / Cognito / 其他 S3 前缀权限） |
| `/cloudjian/lambda-alias` | `LambdaAlias`：别名，固定 `live` |
| `/cloudjian/dynamodb-notes-table` | `NotesTable`：笔记元数据表 |
| `/cloudjian/dynamodb-dirs-table` | `DirsTable`：笔记本元数据表 |
| `/cloudjian/dynamodb-shares-table` | `SharesTable`：共享表 |
| `/cloudjian/dynamodb-jobs-table` | `JobsTable`：任务与锁表 |
| `/cloudjian/dynamodb-users-table` | `UsersTable`：用户/偏好/团队配置表 |

`CodeVersion` 由 CI 传 `GITHUB_SHA`，写入每个 Lambda Version 的 Description，确保每次发布别名 `live` 跟随新版本。`WorkerReservedConcurrency` 由仓库 Variable `WORKER_RESERVED_CONCURRENCY` 传入（默认 0 = 不设置保留并发；账号并发配额满足 `>= 10 + 4×N` 后设为 2，作用于 jobs-run / maintenance / export-pdf-run / pdf-render 四个 worker 函数）。

函数运行时可见的环境变量**全集为 14 个**：`DATA_BUCKET`、`CDN_DOMAIN`、`USER_POOL_ID`、`CLIENT_ID`、`API_ID`、`LAMBDA_ALIAS`、`JOBS_WORKER_FUNCTION`、`PDF_WORKER_FUNCTION`、`PDF_RENDER_FUNCTION`、`NOTES_TABLE`、`DIRS_TABLE`、`SHARES_TABLE`、`JOBS_TABLE`、`USERS_TABLE`；`AWS_REGION` 由运行时提供。业务必填项不设默认值（worker / render 函数名在模板中有默认值）、冷启动不读 SSM。元数据固定走 5 张 DynamoDB 表；笔记正文、图片、搜索分片、导出仍在 S3。密钥类信息走执行角色。

## 首个管理员（bootstrap）

系统没有自助注册，`POST /admin/users` 又需要 admin JWT，所以第一个管理员必须直接写 Cognito + 用户表：

```bash
python scripts/bootstrap_admin.py --username admin
# 可选：--credentials-file /secure/admin-credentials.txt（文件必须不存在）
# 可选：--show-credentials（仅交互终端且输入 yes 确认后显示一次）
```

脚本会创建 Cognito 用户、加入 `admin` 组，并通过 `TransactWriteItems` 写入 DynamoDB 注册表、用户名唯一项与默认个人设置（`PROFILE`，`version=1`）；首次登录强制改密。默认把 `username` / 初始 `password` / `user_uuid` 写入权限 `0600` 的临时文件（终端只打印文件路径），请立即登录改密并删除该文件；仅 `--show-credentials` 在交互终端明确确认后才输出一次，避免凭据留在 CI/终端日志。已有 admin 行时脚本拒绝重复执行。这是除 infra 状态桶 bootstrap 外，唯一需要直接写生产数据的入口，其余仍走 PR + CI。

## 本地校验

```bash
python -m compileall -q src layers
python -m pyflakes layers src
python -m unittest discover -s tests -v   # 授权/公开链接/账号删除/S3 批删失败关闭回归测试（无需 AWS / boto3）

bash scripts/build_layers.sh       # 需要 Linux x86_64 + Python 3.14 + Node 24（CI 中执行；cloudjian-lib 按 requirements.lock --require-hashes 安装）
python scripts/generate_template.py   # 生成 template.yaml / routes.json / src/cloudjian-maintenance/contract_manifest.py
sam validate --lint --region ap-northeast-1
sam build
```

## 发布

分支模型：`feat/*` → PR 到 `release`（合并即上线）→ PR `release` → `main`（只归档）。禁止直推 `release`，`deploy.yml` 会拒绝未关联已合并 PR 的 commit。

1. PR 阶段 `ci.yml`：生成物一致性检查（`template.yaml` / `routes.json` / `contract_manifest.py`）→ `compileall` → 构建 3 个 Layer → `sam validate --lint` → `sam build`（不带 AWS 凭证）；同时改动 `layers/` 与 `src/` 会提示分 PR（Layer 升级与功能改动解耦，见 `cloudjian_docs/backend/共同设计/04-Layer设计.md §5`）。
2. 合并 `release` 后 `deploy.yml`：校验 commit 来自已合并 PR → OIDC 取临时凭证 → 从 SSM 读部署契约 → 构建 Layer → `sam validate` / `sam build` / `sam deploy`（栈名 `cloudjian-backend`）→ 发布后校验每个函数的 `live` 别名指向最新已发布版本、日志保留 30 天 → 写 `/cloudjian/release/backend`；部署失败时 `publish-failed` job 写 `cloudjian/PublishFailed=1`。
3. 本地禁止 `sam deploy`；仓库与流水线不写死账号、桶名、域名、ARN（契约见 `cloudjian_docs/infra/05-SSM参数总线.md`）。
4. 上线顺序：**infra 先发布**（SSM 参数就绪）→ backend → frontend。回滚：revert 对应 PR 并重新合入 `release`。

## 新增一个接口

1. 先改文档：`cloudjian_docs/共同文档/04-接口文档.md` 与 `cloudjian_docs/backend/共同设计/02-Lambda与API-Gateway映射.md`（路由、字段、错误码），文档 PR 合并后再改代码；
2. 在 `scripts/generate_template.py` 的 `ROUTES` 表登记函数名、RouteKey、授权方式、`job_types`；
3. 新建 `src/cloudjian-<method>-<action>/lambda_funtion.py`；
4. 运行 `python scripts/generate_template.py`；
5. 生成器会同步更新 `src/cloudjian-maintenance/contract_manifest.py`（`weekly_contract` 周检用，禁止手改）；CI 校验生成物一致。另行同步 `cloudjian_infra/scripts/verify_routes_live.sh` 与 `cloudjian_docs/infra/02-网关基础配置与路由规则.md` 的路由清单；
6. 提 PR；合并 `release` 即发布。
