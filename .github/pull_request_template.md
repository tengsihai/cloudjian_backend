<!-- 提 PR 前逐项确认；不合规的 PR 不合入 release。 -->

## 变更

- 一句话说明：

## 文档先行（必须）

- [ ] 对应文档 PR 已合并：`cloudjian_docs` #___
- [ ] 路由 / 字段 / 错误码 / 任务类型有变化时，`共同文档/04-接口文档.md` 已同口径
- [ ] 或：本 PR 无契约变更（纯实现 / 修复）

## 契约自检

- [ ] `routes.json` 与 04 一致（51 条路由 = 50 JWT + 1 NONE）
- [ ] 函数数 55（51 路由 + `cloudjian-jobs-run-api` + `cloudjian-export-pdf-run-api` + `cloudjian-pdf-render-api` + `cloudjian-maintenance-api`）
- [ ] 新增 / 修改的错误码已在 04 与 `layers/cloudjian-common/.../const.py` 同步
- [ ] 涉及 Layer 时已确认与 `src/` 分 PR（04-Layer设计 §5）

## 验证

- [ ] `python -m compileall -q src layers`
- [ ] `python -m pyflakes layers src`
- [ ] 本地未执行任何 AWS 写操作（apply / deploy 只由 CI）

## 发布影响

- [ ] 合入 `release` 即上线；已确认影响面与回滚方式
- [ ] 需要 infra 配合（IAM / 参数 / 生命周期）时已链接 infra PR：___
