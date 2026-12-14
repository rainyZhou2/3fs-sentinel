# 逐批人工复核

先确保所有消费者都已升级，安装新版 StorageMaintenancePlan CRD，给 StorageCluster 固定 observation.policyRef。启用原有的审批 Webhook、签名和审批者权限。新动作 EvaluateMaintenanceBatch 仅接受按字典序排列的 1 至 64 个不同 nodeIDs，secondaryNodeID 必须在本批之外。线上批次要求人工批准，不接收外置动作 ConfigMap。批准仅针对建议，不能执行实际维护。

从[排批输出](README.md)中选取一个可行批次。每一批都需最新观测。命令按 batches 数组从 1 开始选择，核对排批摘要、原始快照、策略与模拟版本，在输出待审批 CR 前重算主场景和可选的额外故障。排批摘要只用于发现内容变化，仍须核对来源和审批时的实际分析包。

```sh
bin/3fsrctl plan batch --input "$BEFORE" --policy "$POLICY" \
  --schedule schedule.json --batch 1 --name "$PLAN" --namespace "$NS" > plan.json
bin/3fsrctl plan simulate --input "$BEFORE" --policy "$POLICY" -f plan.json -o "$ANALYSIS"
```

由变更流程通过 Kubernetes 提交 plan.json。按[在线评审流程](../review/README.md)检查并批准该计划的 analysisArtifactHash。primaryHash 是主场景内容摘要，secondaryProjection.hash 是第二个场景摘要。实际审批绑定的是包含这两项检查结果、动作和输入修订的整份分析包。额外故障不会扩大批准的维护范围。任一场景阻断时禁止人工批准。控制台影响模拟中可选批次维护，逗号分隔节点 ID，单独填写额外故障节点。

维护由外部变更流程完成。在独立工单中记录执行人、实际变更和完成时间。保留计划、控制器签名密钥和引用的快照，通过 plan get 查询 UID 与批准的分析摘要。获取新观测后在维护计划页复核或运行以下命令。

```sh
bin/3fsrctl plan review-rejoin "$PLAN" --server "$SERVER" --token-file "$TOKEN_FILE" \
  --uid "$PLAN_UID" --analysis-hash "$APPROVED_HASH"
```

GET /api/v1/plans/{name}/rejoin 需明确 uid、hash。成功响应返回原批准批次的节点集合、前后快照、策略、有效期、检查结果及 rejoined。新快照会使旧建议进入 Superseded，仍可核验已生效的历史签名。策略修订、集群身份、绑定摘要或检查期间最新观测变化都会拒绝。恢复条件不满足时 CLI 退出 10。核验只证明当前条件，不能证明实际发生过下线。结果随观测变化，工单须保存当次核验输出。重新排批并为下一批创建新计划，禁止连续复用旧批次。

回退时先停用批次提交流程，保存审批与核验工件，归档或清理已处理的批次对象后再降级消费者与 CRD。旧版只支持单资源计划。保留对应版本的 CLI 用于回放。

### 资源身份

Node 的身份来自管理面节点清单，归属取自 Target.nodeID，SSD 只按实际设备映射解析。外部 failureDomains 可补充机架和网络分组，不能声明 Node、SSD、PhysicalDevice、Target 或其大小写变体。成员必须存在且不能重复。旧快照仍可读取原文，包含非法分组时拒绝构图、模拟、审批与复核。升级前移除采集源中的保留分组并重新观测，回退时保留原工件及匹配版本的程序。

### 证据期限和事件边界

有效期取节点、Target、链、链表、计数、路径与恢复进度的最早期限，包含策略最大年龄及显式过期时间。到期瞬间失效。离线排批和重放仍按采集时点评估，过期结果不能生成待审批 CR。在线审批与签发回执会在返回前再次检查。

恢复复核要求逐项观测以及计数窗口终点晚于基线创建时间，在线还须晚于批准时间。校准中的重新加入要求各项晚于最后完成时间。窗口均值仍可能含边界前的流量。旧证据缺少关键时间时请重新采集。历史检查请保留原程序，切勿沿用旧审批。

### maintenance-v6

各故障资源必须有可确认的链映射。额外故障缺少映射时，排批、角色候选和直接模拟都会拒绝以主场景的覆盖替代。每个额外场景给出联合场景相对主场景的新增 Target 和链数量，同一条链不重复计数。peaks 是各模型重定向范围内的读写峰值上界（B/s）和利用率上界（比例），未知时省略。重排同时提供调整前后的写峰值和利用率，不能推断迁移代价。

启用控制台或导出后，操作员可用 GET /api/v1/plans/{name}/assessment?uid=...&hash=... 查阅仍处于 Simulated 的受绑定计划，包括模型否决和额外故障检查。身份不符、已失效或输入改变返回 409。该入口没有导出完整分析工件的权限。更新时先暂停审批，同步升级 CLI 与 Controller，再重新生成计划和预测。旧版分析使用原版程序重放。回滚时停止签发新审批，保留新版证据。

### 审批后复核归档

在受控目录为每次复核选择新文件名，工单引用请勿包含敏感信息。把摘要单独写入可信工单，并独立保留批准记录、两份快照、策略、原程序与原始采集记录。

```bash
3fsrctl plan review-rejoin wave --server "$SERVER" --token-file "$TOKEN_FILE" --uid "$PLAN_UID" --analysis-hash "$ANALYSIS" --archive review.json --change-ref "$TICKET"
shasum -a 256 review.json
3fsrctl plan inspect-rejoin --input review.json --digest "sha256:$SAVED_SHA" --before baseline --after observation --policy policy.yaml
```

`3fsrf-rejoin/v1` 固定工单、计划名、UID、分析摘要、批次节点、策略、前后快照摘要、检查时间、有效期及每项结论。文件仅属主可读写，原子发布，不覆盖同名文件。无法建立硬链接的文件系统将返回错误。任何复核结果均可归档，条件未满足时退出 10，身份不匹配、冲突、过期或缺项时退出 4，写入失败退出 5。省略前后快照及策略只校验归档和外部摘要。提供两份快照时按核验时间重放，使用默认策略的计划可省略策略文件。

复核描述当时能确认的恢复条件。只有独立的离线观测才能证明曾离线，执行状态由外部变更系统确认，性能需要独立测量。摘要校验依赖外部保存的可信值，不能替代审批签名。归档不会续期、自动保留引用的服务端快照或授权下一批。回退时保留新版离线读取工具。
