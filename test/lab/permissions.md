# 独立审计 Controller 有效授权

使用部署时的 Chart、版本、Release 名、命名空间和受控 values 渲染 `templates/rbac.yaml`。只向审计身份提供可信 kubeconfig，禁止给 Controller 增设审计权限。审计命令只提交 SubjectAccessReview 并读取账户与 RBAC 元数据，不读 Secret 内容，不执行被检查的动作。

```sh
umask 077
set -C
helm template "$RELEASE_NAME" deploy/charts/3fsrf --namespace "$NAMESPACE" \
  --kube-version 1.35.0 -f "$DEPLOYED_VALUES" --show-only templates/rbac.yaml > "$AUDIT_RBAC"
bin/3fsrctl lab permissions --kubeconfig "$AUDITOR_KUBECONFIG" \
  --namespace "$NAMESPACE" --service-account "$SERVICE_ACCOUNT" \
  --rbac "$AUDIT_RBAC" > "$AUDIT_REPORT"
```

- 审计方需要目标命名空间内指定 ServiceAccount 和同名 Role 的 get，所有命名空间 RoleBinding 和集群 ClusterRoleBinding 的 list，所涉共享 ClusterRole 的 get，以及 SubjectAccessReview 的 create。不要复用被检查的账户。输出含资源名、绑定 UID 与修订，限制报告的访问范围。
- 模板须仅含同名的 ServiceAccount、Role 和 RoleBinding，禁止自动挂载账户凭据。比对完整资源、子资源、动作及具名读取集合。若额外传 `--secret` 或 `--configmap`，须完整传入两种资源的预期名称，合计不超过 256。省略 `--rbac` 时仍需相同审计权限，按内置角色与显式名称比较，报告 `renderedRBAC=false`。
- 对命中的服务账户、用户及所属组绑定做两轮盘点。除预期的命名空间绑定外，仅接受内置发现与自检角色的有限规则。额外绑定、聚合角色、通配授权和额外名称均拒绝，见 `rbac.unexpected`。缺失项见 `rbac.missing`，规则键依次为 API 组、资源含子资源、动作、资源名，以竖线分隔。另用 `checks` 逐项核对有效授权，包括禁止创建 pods/binding 和更新 Pod。账户重建、两轮绑定或角色修订不一致、分页超限、访问失败均无法通过。
- 每类绑定最多 64 页，每页请求 128 条，命中绑定与角色合计最多 128 个。Role 展开上限 4,096 项，单次请求 10 秒，总计 3 分钟。退出 2 检查参数和渲染模板，5 检查权限、预算或盘点期间变化，10 根据授权差异调查。退出 0 只覆盖已核验的规则和请求，两轮读取不构成原子快照。详见 `unverified` 中未穷举的其他鉴权器请求、准入和外部 ACL。
- 本机用 `make integration` 在临时 API Server 对照 Helm 角色、漏报四个具名 Secret 和额外 list 授权。工具回滚可用配套旧版二进制，但旧版的抽样结果不能代替完整审计。若为此次审计临时授予外部身份读取权限，按现场审批在结束后回收。无 Controller RBAC、数据库或集群运行配置变更。
