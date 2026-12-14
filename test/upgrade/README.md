# 升级和回退的离线兼容矩阵

从仓库根目录运行。要求本机已有 Go 1.26.12、模块缓存、Python 3.9+、OpenSSL、Git、tar 和可执行临时目录。Git 对象库必须含完整的基线提交 `7af061bb5126630cead211f38ca3157d0f50b3ddbed25d7979429b78b1eb9def`。缺失对象、构建错误、未执行对应测试或判定不符均返回非零，脚本不获取远端历史。

```sh
make upgrade-matrix
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s deploy/fdb
```

归档副本可用 `--history "$BASE_REPOSITORY"` 指定含固定提交的本机 Git 工作区。候选始终使用脚本所在源码树。脚本在私有临时目录展开基线、编译两套 CLI、Controller 和 Go 测试二进制，退出时清理工件与临时密钥。Go 依赖代理关闭。整个矩阵不需要 Kubernetes 凭据、容器运行时、生产密钥或真实现场数据。

## 验证内容

通过 Go overlay 在两个版本各自的 `internal/controller` 中复用 `newPlanFixture`。每版使用自己的 Reconcile、模拟器和 Webhook 生成分析工件和已签发的审批请求。保留原始快照、分析摘要、对象修订和临时签名密钥。读取方使用独立的内存 Kubernetes 客户端，将测试时钟固定在签发时刻。

| 生产方 | 读取方 | `3fsrctl plan replay` | Controller 同一审批密钥 | 换用另一审批密钥 |
| --- | --- | --- | --- | --- |
| maintenance-v5 | maintenance-v5 | 退出 0，重算哈希相同 | Approved | Superseded / UntrustedApproval |
| maintenance-v5 | maintenance-v6 | 退出 3，拒绝模拟器版本 | Superseded / InputsChanged | Superseded / UntrustedApproval |
| maintenance-v6 | maintenance-v5 | 退出 3，拒绝模拟器版本 | Superseded / InputsChanged | Superseded / UntrustedApproval |
| maintenance-v6 | maintenance-v6 | 退出 0，重算哈希相同 | Approved | Superseded / UntrustedApproval |

- 核对两端三个 CRD 的原始字节、唯一的 served/storage 版本和 status 子资源。用 Kubernetes 结构化 Schema 和裁剪算法确认样本字段都能保留。此检查不运行 API Server、CEL、存储迁移和真实滚动升级。
- 审批键相同时，原签名仍可校验。模拟器变更会改变输入绑定，拒绝混用。审批只记录人工建议，不能表示执行、现场确认或性能通过。
- 用临时 ECDSA 密钥和合成归档内容验证三种[历史签名布局](../packaging/README.md#文件集合与旧版签名)。两个版本的验签器均核对签名，拒绝错误公钥，当前验签器还拒绝往签名集合直接加可选镜像。此测试不签发真实版本、生成 SBOM 或代替漏洞及许可证检查。
- 两版 Controller 均测试标准配置、客户端不存在、错误程序、解释器缺失、只接受 `--version` 的合成客户端和恢复标准配置。故意不提供 API 凭据，成功预检后必须停在凭据校验处。实际运行库、镜像和 FDB 访问须另按[可选镜像核验](../../deploy/fdb/README.md#离线核验可选镜像)检查。

## 升级和回退次序

1. 分别保存升级前后的程序、CRD、策略、审批密钥版本记录、快照、分析和已签名清单。保留独立只读副本，不要把唯一归档交给在线保留策略。用受信公钥逐份复核归档和预期发布身份。
2. 暂停审批，核对新旧 CRD 与配置。协调切换 Controller、Webhook 和 CLI，避免不同模型同时处理审批。保留原演练和审批历史。使用新观测和新工单重新推演、复核及审批。轮换审批密钥后，旧证明在新键下不能恢复授权。
3. 回退时先处理可选 FDB 引用和镜像依赖，再成套恢复上一版程序、配置与兼容的 CRD。矩阵最后一步用原有 v5 材料重放核验。真实集群仍需核对最新基线和有效期，禁止恢复已经过期的工单、已撤销的凭据或直接写回历史批准状态。该矩阵不执行删除 CRD、数据库恢复、发布或集群变更。
