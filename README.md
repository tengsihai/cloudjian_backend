# cloudjian_backend

云笺后端：46 个 Lambda 函数（44 条路由 + `cloudjian-jobs-run-api` 异步任务执行 + `cloudjian-maintenance-api` 定时维护），
两个 Layer（`cloudjian-common`、`cloudjian-lib`），以及在既有 HTTP API 上注册的路由与调用权限。

设计依据是 `docs/共同文档` 与 `docs/backend`（共同设计 + 功能设计）。接口字段、错误码、任务类型以共同文档 04 为准。

## 约定

| 项 | 规则 |
|-|-|
| Lambda 文件夹 | `src/cloudjian-<请求方法>-<动作>`，如 `src/cloudjian-post-notes_create` |
| 入口文件 | `lambda_funtion.py`，暴露 `handler(event, context)` |
| 函数名 | `cloudjian-<域>-<动作>-api`，别名固定 `live` |
| 成功信封 | `{"statuscode": 200, "body": {…}}` |
| 失败信封 | `{"statuscode": 412, "error_message": "…"}`（HTTP 状态与 `statuscode` 一致） |
| 日志 | 每次调用一行 JSON（成功也写），字段见 `docs/backend/共同设计/03-命名与日志规范.md` |
| 条件写 | 单资源响应带 `ETag`；写请求读 `If-Match`，缺失 400、不匹配 412 |
| 共享代码 | 两个 Layer；函数包内只有本路由的 `lambda_funtion.py` |

## 目录


```
cloudjian_backend/
├── layers/
│   ├── cloudjian-common/python/cloudjian_common/   # const.py + common.py（全部公共方法）
│   └── cloudjian-lib/                              # pyarrow（固定版本；PyICU 因 PyPI 无 wheel 不引入）
├── src/cloudjian-<method>-<action>/lambda_funtion.py
├── routes.json                                     # 44 条路由 + 2 个无路由函数
├── template.yaml                                   # 由 scripts/generate_template.py 生成
├── scripts/generate_template.py                    # 路由表 → template.yaml + routes.json
├── scripts/build_layers.sh                         # 构建两个 Layer
└── tests/                                          # 本地冒烟测试（moto）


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
| `/cloudjian/jwt-authorizer-id` | `JwtAuthorizerId` | JWT 授权器 ID |
| `/cloudjian/lambda-alias` | `LambdaAlias` | 别名，固定 `live` |
| `/cloudjian/dynamodb-notes-table` | `NotesTable` | 笔记元数据表 |
| `/cloudjian/dynamodb-dirs-table` | `DirsTable` | 笔记本元数据表 |
| `/cloudjian/dynamodb-shares-table` | `SharesTable` | 共享表 |
| `/cloudjian/dynamodb-jobs-table` | `JobsTable` | 任务与锁表 |
| `/cloudjian/dynamodb-users-table` | `UsersTable` | 用户/偏好/团队配置表 |
| `/cloudjian/storage-mode` | `StorageMode` | 存储读写开关 `s3` / `dual` / `ddb` |

函数运行时可见的环境变量**全集只有 13 个**（`DATA_BUCKET`、`CDN_DOMAIN`、`USER_POOL_ID`、
`CLIENT_ID`、`API_ID`、`LAMBDA_ALIAS`、`JOBS_WORKER_FUNCTION`、`NOTES_TABLE`、`DIRS_TABLE`、
`SHARES_TABLE`、`JOBS_TABLE`、`USERS_TABLE`、`STORAGE_MODE`），`AWS_REGION` 由运行时提供。
必填、不设默认值、冷启动不读 SSM。

```

## 函数清单

44 条路由与 2 个无路由函数见 `routes.json`，编号与 `docs/backend/功能设计/00-功能设计文档清单.md` 一致。
模板中的 IntegrationUri 使用 `<函数名>:live`；JWT 路由挂 `/cloudjian/jwt-authorizer-id` 授权器，
只有 `GET /public/notes/{public_token}` 是 `AuthorizationType=NONE`。

## 首个管理员（bootstrap）

系统没有自助注册，`POST /admin/users` 又需要 admin JWT，所以第一个管理员必须直接写 Cognito + 注册表：

```bash
python scripts/bootstrap_admin.py --username admin
```

脚本会创建 Cognito 用户（`FORCE_CHANGE_PASSWORD`）、加入 `admin` 组、写 `users/_registry.parquet`
与空的 `users/{uuid}/index.parquet`，并打印一次性临时密码；首次登录强制改密。
已有 admin 行时脚本拒绝重复执行。这是唯一需要直接写生产数据的入口，其余仍走 PR + CI。

## 本地校验

```bash
python -m compileall -q src layers
python -m pyflakes layers src
python -I tests/smoke_test.py      # 笔记 / 目录 / 共享 / 图床 / 导出 / 搜索 / 个人设置
python -I tests/worker_test.py     # 10 类异步任务的执行
python -I tests/admin_test.py      # 管理后台用户与团队配置
python -I tests/maintenance_test.py # 定时维护任务
bash scripts/build_layers.sh       # 需要 Linux x86_64 + Python 3.14（CI 中执行）
python scripts/generate_template.py
sam validate --lint --region ap-northeast-1
```

## 发布

1. `feat/*` 提 PR 到 `release`（合并即上线）；
2. `deploy.yml` 校验 commit 来自已合并 PR → OIDC 取临时凭证 → 从 SSM 读部署契约 → 构建 Layer → `sam deploy`；
3. `deploy.yml` 只接受 SSM `/cloudjian/*` 参数，不在仓库写死账号、桶名、域名；本地禁止 `sam deploy`。

SSM 契约（`docs/infra/05-SSM参数总线.md`）：

| SSM | 模板参数 |
|-|-|
| `/cloudjian/lambda-exec-role-arn` | `LambdaRoleArn` |
| `/cloudjian/maintenance-role-arn` | `MaintenanceRoleArn` |
| `/cloudjian/bucket` | `DataBucket` |
| `/cloudjian/cdn-domain` | `CdnDomain` |
| `/cloudjian/user-pool-id` | `UserPoolId` |
| `/cloudjian/client-id` | `ClientId` |
| `/cloudjian/api-id` | `ApiId` |
| `/cloudjian/jwt-authorizer-id` | `JwtAuthorizerId` |
| `/cloudjian/lambda-alias` | `LambdaAlias`（默认 `live`） |
| `/cloudjian/dynamodb-notes-table` | `NotesTable` |
| `/cloudjian/dynamodb-dirs-table` | `DirsTable` |
| `/cloudjian/dynamodb-shares-table` | `SharesTable` |
| `/cloudjian/dynamodb-jobs-table` | `JobsTable` |
| `/cloudjian/dynamodb-users-table` | `UsersTable` |
| `/cloudjian/storage-mode` | `StorageMode` |

函数运行时环境变量全集只有 13 个：`DATA_BUCKET`、`CDN_DOMAIN`、`USER_POOL_ID`、`CLIENT_ID`、`API_ID`、`LAMBDA_ALIAS`、`JOBS_WORKER_FUNCTION`、`NOTES_TABLE`、`DIRS_TABLE`、`SHARES_TABLE`、`JOBS_TABLE`、`USERS_TABLE`、`STORAGE_MODE`。
必填项不设默认值，缺失即初始化失败；密钥类信息走执行角色。

### 笔记 DynamoDB 迁移开关

`STORAGE_MODE` 控制 notes 的索引读写：

| 值 | 读 | 写 |
|-|-|-|
| `s3`（默认） | S3 `index.msgpack` / `note_map` | S3 |
| `dual` | S3 | S3 + DynamoDB `cloudjian-notes` |
| `ddb` | DynamoDB | DynamoDB（正文仍写 S3） |

回填脚本：
- `python scripts/backfill_notes_ddb.py`（notes → `cloudjian-notes`）
- `python scripts/backfill_metadata_ddb.py`（dirs/shares/users/jobs → 其余 4 张表）

两者都幂等，支持 `--dry-run`；先跑 dry-run 核对数量。

## 新增一个接口

1. 改 `docs/共同文档/04-接口文档.md` 与 `docs/backend/共同设计/02-Lambda与API-Gateway映射.md`（路由、字段、错误码）；
2. 在 `scripts/generate_template.py` 的 `ROUTES` 表登记函数名、RouteKey、授权方式、`job_types`；
3. 新建 `src/cloudjian-<method>-<action>/lambda_funtion.py`；
4. 运行 `python scripts/generate_template.py`，提 PR；合并 `release` 即发布。
