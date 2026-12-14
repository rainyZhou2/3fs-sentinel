# 分阶段维护评估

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

单节点有链头或链尾风险时，最多为 32 条链分别寻找第一个满足故障域、节点角色和标签限制的内部位置，保持成员不变。若能构造候选，使用独立的候选放置加节点故障模拟评估。查看 `roleAlternative`，`RequiresObservedPlacement` 仍需实际观测新放置。候选不包含迁移成本或额外节点故障，原批次继续阻断。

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
