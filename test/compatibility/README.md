# 管理采集兼容矩阵

| 3FS 版本 | Gateway 格式 | 源码核对 | 合成回归 | 真实脱敏输出 | 真实 100 表采集 |
|---|---|---|---|---|---|
| e23f2af | `3fs-main-e23f2af-table-v1` | 已核对四个查询与表格输出 | 通过 | 未提供，未运行 | 未运行 |
| 其他版本 | 待核对 | 未核对 | 未运行 | 未运行 | 未运行 |

基线来自 [ListNodes](https://github.com/deepseek-ai/3FS/blob/e23f2af/src/client/cli/admin/ListNodes.cc)、[ListTargets](https://github.com/deepseek-ai/3FS/blob/e23f2af/src/client/cli/admin/ListTargets.cc)、[ListChainTables](https://github.com/deepseek-ai/3FS/blob/e23f2af/src/client/cli/admin/ListChainTables.cc)、[ListChains](https://github.com/deepseek-ai/3FS/blob/e23f2af/src/client/cli/admin/ListChains.cc) 和 [Printer](https://github.com/deepseek-ai/3FS/blob/e23f2af/src/client/cli/common/Printer.cc)。输出使用按字节计宽的空格分列。全局链列表的 `ReferencedBy` 会截断，也没有版本。按表查询每次强制刷新路由，当前固定命令接口没有批量读取多张表的参数。Gateway 的 release 由运维声明，无法证明二进制来源。

拓扑指纹已包含 Target 的 DiskIndex。缺失值与索引 0 分开，双轮采集或重复记录出现索引冲突时拒绝完整观测。升级后重新核对脱敏夹具的预期摘要，保留旧工具及旧记录用于历史比对。

## 离线回归

在仓库根目录执行。第一条只读内置合成样本。第二条额外要求外部目录存在、非空且所有版本都通过。外部目录必须是已复核、只含脱敏样本的绝对路径。

```sh
go test -count=1 -v ./test/compatibility
THREEFS_SANITIZED_MATRIX="${MATRIX_ROOT:?}" go test -count=1 -v ./test/compatibility
```

每个 release 或 commit 一个子目录，目录名与 `expected.json` 的 release 相同。每个目录需要以下文件。

- `list-nodes.txt`、`list-targets.txt`、`list-chains.txt` 和 `list-chain-tables.txt` 保存同一稳定拓扑的标准输出。
- 每个表 ID 与版本组合对应一份 `list-chains-<ID>-<版本>.txt`，来自固定查询 `list-chains -t <ID> -v <版本>`。不可由全局列表推断或复制。
- [expected.json](testdata/e23f2af/expected.json) 给出字段格式。外部真实样本必须声明 `evidence` 为 `sanitized`，如实填写版本、格式、预期配置版本及 Unknown 数。首次将 `normalizedSHA256` 置空，测试会失败并打印候选摘要。独立复核实体、顺序、偏好、状态、版本、成员与脱敏结果后才可固定摘要并重跑。不要为消除回归差异直接更新摘要。

在管理环境内完成脱敏。替换主机名、标签、描述、标识及敏感时间，同时保持字节宽度、跨文件引用和相等关系。禁止夹带凭据、配置文件、stderr 或真实地址。不要将原始文件放进仓库。输出来源、采集时间、真实二进制摘要、授权和复核记录应单独受控保存。测试只校验证据类别与内容一致性，无法自动证明来源或脱敏充分性。

回归通过 Provider 两轮读取同一份文件，检查两个版本的拓扑指纹一致、完整性、原始状态、Unknown 数、引用关系与归一化 Fragment 摘要。哈希仅清零本次采集产生的观察时间，保留心跳、状态、顺序与链版本。内置样本包含表 7 的两个版本及人为构造的未知状态 PENDING。断流、版本漂移、取消和错误表成员由 `go test -race ./internal/provider/admin ./internal/parser/...` 覆盖。

## Gateway 负载与时限

```sh
go test -tags=integration -run '^TestGateway100Tables$' -count=1 -v ./test/integration
```

测试使用临时证书、环回 TCP、gRPC mTLS、真实 Gateway 服务与固定命令执行器。临时程序按 argv 返回预先生成的合成输出。100 个表版本各含 1,000 条三副本链，共 128 个节点、12,288 个 Target。计时从 Builder 开始到返回，包含两轮采集、子进程、传输、解析和一致性比较，不包含夹具生成、返回后验证或 Artifact 落盘。2026-12-14 在 Darwin arm64 和 Go 1.26.2 上最终复测构建用时 35.86 秒，低于 60 秒预算。该数字是单样本。没有测量生产 P95、实际路由刷新、管理节点负载或业务干扰。

两轮共用总超时，最多两个查表任务，按清单索引写入并保留链顺序。每轮只查一次全局链清单，每个表版本查询一次，重复选择器会被拒绝。失败取消同行任务。第二轮无法验证时禁止使用完整基线，调用方总预算耗尽则返回错误。含 T 个表版本时，正常路径需要 `2 × (T + 5)` 次 RPC，含两次 Capabilities。100 个表版本需要 210 次 RPC。满桶、无竞争下的理论限速下界是 `(210 - 4) / 6 ≈ 34.33` 秒。实际时限还要覆盖查询耗时、网络和故障切换。多端点时，非最后一次尝试最多可用当前剩余时间的一半。

| Gateway 参数 | systemd 环境变量 | 默认值 | 有效范围 |
|---|---|---:|---|
| `--global-rpc-rate` | `GLOBAL_RPC_RATE` | 6 | 每进程 1 至 32 RPC/s |
| `--client-rpc-rate` | `CLIENT_RPC_RATE` | 6 | 每证书 CN 1 至全局上限 RPC/s |
| `--rpc-burst` | `RPC_BURST` | 4 | 全局和每个 CN 各 1 至 8 |
| `--max-concurrent` | `MAX_CONCURRENT` | 2 | 每进程 1 至 4 条命令 |

等待准入的 RPC 上限为并发数加突发额度。排队已满或剩余时间不足时返回 ResourceExhausted。各 Gateway 独立限流，多进程上线前先汇总 mgmtd 负载。原默认每身份 2 RPC/s；保持原负载时将两个速率都设为 2，同时调大采集间隔和新鲜度预算，此时 100 个表版本仅限速就需要至少 103 秒。不要在未验证管理容量的情况下提高速率。升级、回滚时成对切换 systemd 单元和二进制，重载单元后重启服务。证书热重载不会更新限额。

真实验收需要在受控管理环境记录每个目标版本的脱敏回归结果、表及版本总量、配置、并发身份数和管理负载。使用相同时间边界连续采集至少 20 次，记录每次耗时、失败、重试和完整性，按升序第 `ceil(0.95 × N)` 个样本计算 P95。超时、缺失或不完整不得从验收记录中剔除。
