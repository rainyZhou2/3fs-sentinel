# 分阶段维护评估

排批后按[逐批人工复核](batches.md)生成计划，复核实际批准的节点及额外故障。

所有命令只读取证据，输出维护建议。由运维人员在独立的变更流程管理实际操作。执行权限、调度、逐批自动推进均未开启。

## 选择基线和策略

在隔离环境按[运行手册](../../docs/operations.md)准备数据源并使用[在线诊断和导出](../lab/README.md)。管理网关单独生成的拓扑通常缺少设备、流量和端到端路径证据。使用与观测相同的策略文件。通过 `spec.observation.policyRef` 可以要求在线计划和观测绑定同一策略。

```sh
bin/3fsrctl doctor --input "$BEFORE" --policy "$POLICY"
bin/3fsrctl plan schedule --input "$BEFORE" --policy "$POLICY" \
  --node "$FIRST" --node "$SECOND" --max-batch 2 --max-evaluations 32 \
  --secondary-node "$EXTRA" >schedule.json
```

每个节点单独传一次 `--node`，最多 64 个。只输入 Node ID。批量上限默认 1，最大 64。默认允许模拟 128 次，最大 512 次，命令有 5 分钟模拟预算。可选的 `--secondary-node` 必须在维护清单之外，会再模拟一次本批离线期间该节点同时故障。未传该参数时不做额外故障推演。该结果只覆盖指定节点。

## 阅读判定

| 阶段 | 使用的证据和拒绝条件 |
|---|---|
| Preflight | 检查原始快照、角色和故障域、节点与磁盘、四条健康路径、既有热点、位置流量覆盖及在途恢复。 |
| DrainReadiness | 受影响的链须全员服务，同一批不能共享链。链头或链尾风险会阻断。合成的 Target 恢复或新位置不能通过此检查。 |
| OfflineProjection | 在副本上叠加离线场景，按策略指定顺序检查每个读重定向模型、剩余服务数、影响比例和负载。 |
| Rejoin | 始终要求新观测。只有后续核验可以确认恢复后的状态。 |

按节点 ID 排序，逐个尝试扩大当前批次。组合不满足约束时保留已验证的前缀，并单独评估后一个节点。该算法不保证最少批次。查看 `splits`、`blocked`、`budgetExhaustedNodes` 和每批的 `stages`。退出 10 或 `complete=false` 表示仍有阻塞或未评估节点。即使 `complete=true`，所有批次也只对应同一份历史基线。不得将其用作连续执行的依据。

排批使用快照创建时间作为 `assessedAt`，`validUntil` 取策略时限、快照及来源证据中最早的适用截止时间。旧快照可用于历史复盘。到达截止时刻前也需要重新核对当前状态。`scheduleHash` 是去掉自身字段的排批结果规范化摘要，覆盖分页内容、批次和已经执行的额外故障检查。该摘要能发现内容变化，不能证明身份或审批。保留完整输出供后续核查。

## 复核链头和链尾风险

```sh
bin/3fsrctl plan schedule --input "$BEFORE" --policy "$POLICY" \
  --node "$FIRST" --max-evaluations 8 --max-role-chains 4096 \
  --role-limit 32 --role-offset 0 > roles.json
```

有角色冲突时原节点仍在 `blocked`，退出 10。逐项查看 `roleAlternative`。

1. 按链所属的完整表版本集合、故障域和首尾角色分组，每组内按 Chain ID 排序。故障域使用策略优先分散层级，未配置时使用必需层级。无可靠归属时不填域 ID。同一链属于多张表只计一次。每个受阻节点的 `--role-offset` 从 0 开始，最大 1,000,000。`--role-limit` 为每个节点本页显示的冲突链数，默认 32，最多 128。把 `nextOffset` 用作下一页偏移，保留其余参数和快照不变。每页重新推演，分组的 `count` 包含该组跨页的全部冲突。切换页面不会改变候选及模拟摘要。
2. 全轮最多筛选 `--max-role-chains` 条角色冲突，默认 4,096，最高 8,192。每链最多 64 个位置，超过的链标记 `ReplicaWidthLimit`。逐链保留成员、版本及长度，校验服务状态、设备、故障域、节点角色和标签。`swap` 将离线节点与首个合法内部位置交换。`alternate` 优先使用另一个合法内部位置，否则在交换后再对调首尾并重新验证。没有第二种合法排列的链沿用 `swap`。两套排列完全相同时只评估一次。
3. `rejectedChains` 表示未找到有效交换的链，查看冲突行的 `reason` 与首个失败检查的 `detail`。`unevaluatedChains` 表示因预算或链宽未检查的链。只要有一条未处理或被拒绝，就不模拟片面的候选。筛选全部通过时，每个不同的完整排列都交给既有模拟器执行 `EvaluateChainCandidate` 和 `FailNode`。若指定额外故障，主投影通过后再叠加第二个 `FailNode` 单独推演。每次模拟都消耗全局的 `--max-evaluations` 额度。`incompleteProjections` 统计尚未推演或缺少所要求压力测试的候选数量。
4. `candidates` 可比较各排列的 `changedPositions` 和 `readChanges`。前者是改变的链位置数，无法据此推算迁移字节或时长。后者按每个读重定向模型，比较同一节点故障下原排列和候选排列的受影响目标峰值读负载，单位 B/s。`deltaPeakReadBps` 为候选峰值减原峰值，缺失时不填零。`ProjectionBlocked`、`SecondaryBlocked`、`BudgetExhausted` 分别表示主投影失败、额外故障失败、模拟额度不足。`RequiresObservedPlacement` 要求另行获得相应放置的新观测后重新排批。所有投影都不能解除原有阻断。
5. `roleAlternative.status`、`projectionHash`、`checks` 保留首选排列的结果。整份候选都在第一页时附带 `candidateChains`。跨页时按组和页顺序从每条冲突的 ID、版本、`swap` 或 `alternate` 重建候选，未列出 `alternate` 的链使用 `swap`。只有全部页齐备、未评估和被拒绝链均为零时才可复算。新旧版本的严格解码器可能无法互读输出，升级或回退时请用与快照、策略及模拟器相符的 CLI 重新生成。排批本身没有数据库、部署或授权变更。

## 复算模拟

将某批的 `actions` 数组单独保存到 `actions.json`，可用以下命令检查模型重放。若要复算额外故障，在数组末尾追加对应的 `FailNode`。模拟阻断时仍可以保留分析以供复核。

```sh
bin/3fsrctl plan simulate --input "$BEFORE" --policy "$POLICY" --actions actions.json -o "$ANALYSIS"
bin/3fsrctl plan replay --input "$BEFORE" --analysis "$ANALYSIS"
```

批次的 `simulationHash` 对应重放输出中的 `hash`，即规范化分析内容摘要。`secondary.hash` 和 `roleAlternative.projectionHash` 采用相同口径。在线审批只接受[经过复核的分析包摘要](../review/README.md)。

## 每批恢复后

```sh
bin/3fsrctl snapshot export --server "$SERVER" --cluster "$CLUSTER_ID" --token-file "$TOKEN_FILE" -o "$AFTER"
bin/3fsrctl plan verify-rejoin --input "$BEFORE" --after "$AFTER" --policy "$POLICY" --node "$FIRST"
bin/3fsrctl plan schedule --input "$AFTER" --policy "$POLICY" --node "$SECOND"
```

用本批全部节点重复传入 `--node`。检查快照严格先后、同集群、恢复后当前有效，核对配置、设备、故障域、链版本和表成员，检查所有 Target 为 Serving、无恢复任务、流量覆盖完整且重新满足策略。缺证或漂移时停止，调查后建立新基线。成功仅表明新快照符合复核条件。是否实际发生过下线、谁执行、何时完成仍要核对独立审计。离线命令不能确认控制面最新状态，每批重新在线诊断、模拟并履行审批流程。

## 十万链回归测试

```sh
go test -mod=readonly -count=1 ./internal/cli -run '^Test(RoleSchedule|MaintenanceSchedule)'
go test -mod=readonly -count=1 -timeout=5m ./test/scale -run '^$' -bench '^BenchmarkRoleCandidates$' -benchtime=1x
```

[独立基准](../scale/role_candidates_test.go)复用[全量位置夹具](../scale/README.md#全量位置采集)，固定 128 个节点、100,000 条三副本链、300,000 个位置、5,000 个工作负载，每个位置读 1 B/s、写 2 B/s。串行验证下列三份独立合成观测。

- 原始排列中，节点 0 有 1,563 个角色冲突，分为 50 组。原维护继续阻断。两种完整候选分别改变 3,126 和 4,689 个位置，按两个模型复算的读峰值变化都为零。此处各位置读流量完全相同。
- 仅将节点 0 和 64 排在各自所在链的内部，额外失效节点 32 仍有首尾冲突。两个维护节点的额外故障检查均拒绝。
- 三个节点都在各自的链内部且互不共享链，0 和 64 可组成一批，额外失效 32 的推演也通过。原始快照保持不变。

这是本机合成模型检查，未验证真实 3FS 放置、迁移代价、硬件性能、实际维护或现场恢复。基准的 `peakRSS-B` 采样只覆盖前置采集阶段。
