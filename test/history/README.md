# 复核维护前后的风险与作业影响

`3fsrctl history` 按输入顺序读取同一集群的不可变快照。适合复查多个维护窗口，也能只查一份快照中的作业。命令只读本地目录，无需连接集群或访问数据文件。

从仓库根目录运行，替换快照路径、节点和策略文件。每个 `--input` 目录应有独立的快照清单及对应分段，最早采集的排在最前。

```sh
go run ./cmd/3fsrctl history --policy test/lab/policy.yaml \
  --input ./before --input ./during --input ./after \
  --node storage-7 --affected-only --limit 20

go run ./cmd/3fsrctl history --policy test/lab/policy.yaml \
  --input ./during --workload checkpoint-42 --node storage-7
```

## 如何读报告

- `recomputed=true` 表示所有帧统一应用本次指定的策略。用 `policyHash` 和各帧 `snapshotHash` 重放，无法据此断定历史上采用过该策略。CLI 默认要求快照的 `clusterId` 等于策略的 `clusterRef`。若引用的是 Kubernetes StorageCluster 名称，需核实其 `spec.clusterId`，用 `--cluster-id` 指定实际 ID。报告保留两者。
- `frames` 按 `observedAt` 严格递增。每帧按快照创建时刻判断新鲜度。检查 `complete`、`missingReasons` 及 `versionChanges` 后再比较 `atRiskChains`、`criticalFindings`、`recoveryTasks`。缺证时这些数量仅涵盖已识别的记录，未再检测到的告警会进入 `unconfirmedFindings`。恢复计算超预算时仍保留可识别的拓扑风险。
- `remainingBytes` 仅在记录了恢复任务且可汇总时提供，`maxRecoverySeconds` 是各任务预计耗时上界的最大值。负载字段取各目标的投影上界最大值，`peakReadBps` 和 `peakWriteBps` 单位为字节每秒，`peakUtilization` 为比例。未知值省略。
- 仅当相邻两帧都完整，且配置、发行版、放置、链和链表版本及流量口径可比，且有关计数窗口起点和终点都向前推进，才输出 `delta`。相同或倒退的窗口会保留本次读数，在 `versionChanges` 中列出 `TrafficWindowNotAdvanced`。不据此认定上一帧的告警已解除。窗口可以滚动重叠，差值不代表独立样本。总量及对应位置的查询、来源、映射、聚合、Schema、窗长或 ClickHouse 实例清单摘要变化时列出 `TrafficContract`。用后一帧减前一帧，剩余字节差以带符号的十进制字符串保留精度。遇到已知版本变化，在下一张完整快照重新建立告警基线。此报告不用于当前现场批准。

## 核对设备映射

`deviceDifferences` 按 Target ID 排序，使用与作业相同的 offset 和 limit 独立取页，按 `deviceDifferenceCount` 判断是否还有下一页。输出前后节点、磁盘索引和设备 ID，区分新增、移除、槽位变化、设备标识变化、缺失映射和路径歧义。第一帧也检查缺失和冲突。多个 Target 共用同一槽位和同一设备是有效映射。同一设备出现在不同槽位或同一槽位指向多个设备时标记 `AmbiguousDevicePath`。该提示需对照节点挂载与 WWID 核实，不足以证明物理换盘或识别所有多路径布局。

## 作业归属和节点故障推演

快照中每条 `workloads` 记录应包含唯一作业 ID、类型、作业或检查点的实际时间窗口、SLO 状态、数据质量、明确的 `chainTableId` 和来自可信采集源的 `mappingTrusted`。若同一作业有多个窗口，在单帧内须以唯一的记录 ID 区分。不要用名称、路径或同时发生的异常猜测链表。

1. 作业证据必须新鲜，窗口结束时间不晚于记录观测时间，且快照中该链表只有一个版本。链表和关联链的观测时间均须落在窗口内，放置须可确认。否则返回 `MappingUnknown` 及具体原因。缺少作业记录时 `workloadStatus=Unavailable`，部分映射不明时为 `Partial`。独立查看这一状态，帧的 `complete` 只反映存储分析。
2. 采集端和快照中的 `sloBreached` 接收 JSON 布尔值、`null` 或缺省。历史行用 `sloStatus` 区分 `Breached`、`NotBreached`、`Null`、`Missing`，证据时间无效时为 `Unavailable`。后三种情形省略结果中的 `sloBreached`，`coOccurrence=Unknown`，保留独立可知的映射和暴露结果。只有明确的 `true` 可以触发违约关联。`coOccurrence=Observed` 表示 SLO 违约窗口与已关联的存储发现有交集。其他结果为 `NoBreach`、`NoOverlap`、`Unknown`。仅提供证据可用时的实测 P99 毫秒值。
3. 指定 `--node` 时，按当前帧的放置对单节点故障做推演。`exposure=Exposed` 和 `affectedChains` 说明作业对应的链表有多少条链受到波及，即使作业未违约也可能暴露。缺少节点对应关系时 `exposureStatus=NodeNotMapped`。未请求推演时为 `NotRequested`。以上均不能证明故障导致 SLO 违约，`causality` 始终为 `Unknown`。
4. `--workload` 按 ID 精确匹配。`--affected-only` 必须配合 `--node`，只返回明确暴露的作业。每帧按 ID 排序，`--offset` 取 0 至 2000000，`--limit` 取 1 至 100，默认 20。看各帧 `nextOffset` 继续翻页。`workloadTotal` 是筛选后总数，`workloadCount`、`unknownMappings`、`affectedWorkloads` 均按整帧计算。

## 边界与回退

CLI 一次接收 1 至 32 个不同快照，分析上下文限时 5 分钟。单份快照清单的各分段合计上限为 256 MiB 和 100 万行。每帧最多 5 万条作业，可信且已违约记录关联的链位置展开总计最多 200 万个。每次分析的关联发现访问最多 200 万次，同一发现被多次访问也计入。逐作业去重后的关联发现 ID 原始字节总计上限为 16 MiB，实际工件仍受序列化大小限制。共享分析器在历史查询、时间线、计划模拟和控制器采集分析中执行同一预算并响应取消。超限时 CLI 报 `WorkloadBudgetExceeded`，HTTP 返回 422 和 `workload_budget_exceeded`。控制器报告同名原因，采集失败时保留上一次快照并标记不可用于审批，计划模拟失败时不发布部分分析。跨帧跟踪的状态及告警总计最多 100 万项。查询标识和报告中的名称或版本标签最多 512 字节，禁止控制字符和首尾空白。

参数或策略错误退出码为 2，读入或完整性校验失败为 3，排序、集群、计算或预算错误为 4。上述失败不输出部分报告。若仅是分析证据不足，命令可成功返回带缺证标识的报告。旧的 `timeline` 命令及其 JSONL 格式保留。已有布尔值的快照按原字段读写。旧版若已将缺失写成 `false`，无法恢复原意，应回查生产方。回退前保存原始快照、分析和版本信息。旧版可能把缺省和 `null` 解释为未违约，禁止用该版本复核缺证作业。切换查询程序无需迁移快照或变更集群权限。

```sh
go test -mod=readonly -count=1 ./internal/analyzer/history ./internal/analyzer/workload ./internal/cli
go test -mod=readonly -count=1 -race ./internal/analyzer/history ./internal/analyzer/workload ./internal/cli
```

测试使用合成输入和临时目录，覆盖跨版本缺证、恢复预算与数值溢出、作业窗口错位、映射歧义、未违约作业的暴露、分页、跨集群拒绝和分段篡改。现场作业归属仍依赖采集方提供可审计的映射。
