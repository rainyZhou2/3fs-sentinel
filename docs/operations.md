# 只读控制面运行手册

## 版本与验收入口

- 使用 Go 1.26.12 或兼容的更新工具链。[兼容矩阵与管理采集压测](../test/compatibility/README.md) 列出双轮查询的预算、限流、合成及脱敏样本的区别。新 Gateway 的每身份默认值为 6 RPC/s，升级前按管理端实测能力配置，二进制与 systemd 单元须成对切换。
- [只读 Lab 配置](../test/lab/README.md) 包含 `3fsrctl doctor`、事件实测对照和恢复时间校准。建议前检查新鲜度、位置覆盖和检查结果。[共享 Target 和同步证据](../test/evidence/README.md) 规定了 tagChains、recoveryProgress 与 recoveryPaths 的口径。
- [计划复核](../test/review/README.md) 包含 inspect、diff、explain、export 和审批绑定。启用导出将同时开放快照与计划分析，升级前复查所有 Token 持有者。暂停审批，备份后先更新 StorageCluster 与 StorageMaintenancePlan CRD，再更新所有 Controller 和 CLI。新审批必须填写 spec.approval.reviewedAnalysisHash。新模型 maintenance-v6 绑定[批次与压力场景](../test/maintenance/batches.md)。需重新采集、模拟和复核。保留 recovery-v2、recovery-v3、maintenance-v4、maintenance-v5 对应版本的程序和数据供历史复核。回退时先停写并归档新对象，保留扩展 Schema，避免裁剪哈希或丢失历史凭证。
- 发布前分别执行[跨节点共享卷验收](../test/ha/README.md)、[规模与长稳检查](../test/scale/README.md)及[扫描、签名与验签](../test/packaging/README.md)。

- [Linux 采集器](../deploy/collector/README.md) 与 [分片采集](../test/evidence/README.md) 分别负责设备与指标。启用前确认管理面允许额外的双轮读取。磁盘索引已纳入拓扑指纹，旧指纹不能跨版本比较。
- [控制台和查询 API](../test/console/README.md) 可用 `api.enableConsole` 独立开启。启用 `api.enableExport` 后需审查整个命名空间的令牌持有人及导出权限。控制台读取当前策略，历史快照的分析结果应按原策略重放。[维护建议](../test/maintenance/README.md)不签发指令，审批不代表执行。

升级前执行 `make upgrade-matrix`，详见[兼容与回退矩阵](../test/upgrade/README.md)。本版使用 maintenance-v6，v5 分析仅允许保留盘点和按规则清理，不可作为当前审批依据。回退前暂停自动清理，保存两个版本的工具、原始观测、分析及独立签名记录，恢复对应的计量配置与策略后重新观测。自定义 FDB 客户端另按[可选镜像](../deploy/fdb/README.md)核验。默认镜像不含该客户端。

## 证据接入交接表

| 责任来源 | 空间与时间粒度 | 权限与版本切换 |
|---|---|---|
| 管理端 Gateway | 节点、Target、链、表，双轮采集时间与配置版本 | 限定只读 RPC 和客户端身份。升级时核对管理端版本、解析映射与两轮一致性 |
| 设备与拓扑采集 | 节点、NVMe、RDMA 端口，实际观测时间 | 只读设备和映射，核对设备、盘位、机架归属后切换遥测 v1。重新核对管理面指纹 |
| ClickHouse 计数发布方 | 每个位置和实例的读写计数，UTC 对齐的两端 | 固定查询权限，计量使用 target-io-v2。实例变化时与预期清单和分片一起切换 |
| 恢复进度、预算与读探针发布方 | 同步任务、路径、起止样本、预算实测时间和有效期、独立读取时刻 | 只读计量目录与探针文件，按 [采集契约](../deploy/collector/README.md) 成组替换并校验端点和时间，不能从可达性推断恢复完成 |
| 作业与 SLO 来源 | 作业窗口、表映射、违约字段 | 仅具名配置可读，更换映射后重核信任。缺失与 null 保留为未知，旧数据已固化的 false 无法还原 |
| 可选 FDB 状态来源 | 单次状态探测时间和客户端版本 | 具名 Secret、只读状态命令，同步更换兼容客户端及运行库 |

## 管理网络

为每个 3FS 集群准备至少两条独立的管理访问路径，在管理节点安装匹配版本的 admin_cli 和 3fsrf-admin-gateway。为 systemd 单元创建无登录权限的 3fsrf 用户和组，检查 [单元文件](../deploy/systemd/3fsrf-admin-gateway.service) 中的路径。在 /etc/3fsrf/gateway.env 中配置 CLUSTER_ID、LISTEN、RELEASE、ALLOWED_CLIENTS 和 ADMIN_CLI。监听地址必须限定在管理网络，ALLOWED_CLIENTS 是逗号分隔的客户端证书 CN 列表，ADMIN_CLI 是受信任的绝对路径。禁止在环境中放管理凭证。

在 /etc/3fsrf 下提供 admin.toml、tls.crt、tls.key、client-ca.crt 和 denied-serials。管理配置和私钥归服务账户所有，权限 0600，二进制不可由该账户改写。吊销文件按空白分隔十六进制序列号。SIGHUP 原子替换证书、客户端 CA 和拒绝列表，失败后保留旧配置。已有连接的新 RPC 会再次验证证书。变更 CN 白名单需重启，先在另一条路径确认采集成功。

解析器以 3FS e23f2af 的 [ListNodes](https://github.com/deepseek-ai/3FS/blob/e23f2af/src/client/cli/admin/ListNodes.cc)、[ListChains](https://github.com/deepseek-ai/3FS/blob/e23f2af/src/client/cli/admin/ListChains.cc) 和 [ListChainTables](https://github.com/deepseek-ai/3FS/blob/e23f2af/src/client/cli/admin/ListChainTables.cc) 为适配基线。更换版本前用脱敏输出核对列宽、心跳、配置状态和按表查询语义。当前夹具来自合成数据。节点原始标签不进入快照，按集群与排序后的标签集合保存 SHA-256 摘要，限制跨组替换。摘要用于相等性判断，不能当作加密凭据。配置版本由已确认更新的 Storage 节点一致值提供，双次采集比较成员、顺序、偏好、状态和版本，不能保证全局原子一致性。

## 控制面

1. 先审核 `kubectl kustomize config/crd` 的三个 CRD，再按变更流程单独安装。每个受信命名空间部署一个 [Helm Release](../deploy/charts/3fsrf/README.md)，独立配置 API TLS、Bearer Token 和镜像摘要。两个副本需分布在不同节点。共享卷必须支持跨节点文件锁、原子目录重命名与目录同步。禁止多个独立控制面共用同一目录。
2. 通过 `rbac.secretNames` 和 `rbac.configMapNames` 按名称授权读取采集配置。限制 StorageCluster、策略、数据源与状态子资源的写入权限。可编辑数据源配置的主体处于信任边界内。用集群网络策略限定 API Server、管理端和采集端的出站范围。
3. 在 StorageCluster.spec 设置唯一的 `clusterID`、`gateways` 和 `observation`。每个 Gateway 包含 name、endpoint、serverName、caSecretRef.name 和 clientCertificateSecretRef.name。CA Secret 读取 ca.crt，客户端 Secret 同一次读取 tls.crt 与 tls.key。interval 范围为 10 秒至 1 小时，maxSnapshotAge 为正且不超过 24 小时。按双次全量采集耗时和采样窗口设置两个时限。
4. HTTPS 服务端口 8443。/healthz、/readyz 和 /metrics 无需 Token，应将网络可达范围限于可信调用方。其余 GET 需 Bearer Token。通过 /capabilities?cluster=ID 检查实际 RPC 与最近一次采集完整性，通过 /snapshot/summary?cluster=ID 读取 Manifest 并检查 X-3fsrf-Leader、X-3fsrf-Age-Seconds 和 X-3fsrf-Stale。旧快照仍可能可读。导出默认关闭，启用后可用 `3fsrctl snapshot export --server "$HTTPS" --token-file "$TOKEN_FILE" --cluster "$CLUSTER_ID" -o "$DEST"`。客户端需信任服务证书。
5. 每个 Prometheus 规则组默认观察一个 Release。若共用 Prometheus，按采集 job 或命名空间隔离 [告警](../deploy/monitoring/alerts.yaml) 和 [Dashboard](../deploy/monitoring/dashboard.json)，并按实际 maxSnapshotAge 调整默认 180 秒阈值。每个 Pod 单独抓取。集群状态指标由 Leader 采集，计划指标来自每个副本的缓存，按副本取最大值避免重复计数。

## 可选证据来源

| StorageCluster.spec 字段 | 输入与约束 |
|---|---|
| clickHouse | dsnSecretRef 下的 dsn 仅授予固定 counters 查询权限，要求部署方开启服务端身份验证和加密。configMapRef 的 config.json 包含 readMetric、writeMetric。完整计量还需按 tag 绑定 [expectedInstanceHashes](../test/evidence/README.md#实例清单与兼容性)。内联 targetAliases 模式可用 targetChains 或 tagChains 映射位置，maxRows 上限 100 万。可改用 [tagShards](../test/evidence/README.md)，指定 maxTotalRows 总预算，最多 6,400 万行。仅按名称授权各个分片，先发布分片再切换根配置。实测按时间和 tag 裁剪能力、查询超时与分布式节点资源上限。window、timeout、maxGap 为纳秒整数。 |
| foundationDBSecretRef | Secret 键 fdb.cluster，需定制镜像并设置 fdbcli 绝对路径。仅执行 status json。按 [FoundationDB 状态字段](https://apple.github.io/foundationdb/mr-status.html) 汇总可用性、健康、退化进程、版本和探测延迟。不能证明各 Meta 请求均成功。 |
| topologyConfigMapRef | topology.json 使用 [hardware.Config](../internal/provider/hardware/provider.go)。拓扑仅补充机架、网络域、设备与额外证据，管理归属冲突时降级。observedAt 必须随真实观测刷新。 |
| aiWorkloadConfigMapRef | workloads.json 为 [WorkloadRecord](../internal/model/types.go) 数组。只有经确认的表映射才能同时填写 chainTableId 和 mappingTrusted=true。 |
| telemetrySecretRef | Secret 键 endpoint、ca.crt、tls.crt、tls.key。对固定 HTTPS 地址发起 mTLS GET，超时 10 秒，拒绝重定向。由现有采集系统按下述格式提供数据。 |

遥测使用 [v1 JSON](../internal/provider/telemetry/telemetry.go)，响应上限 16 MiB。version 为 v1，clusterId 需匹配，observedAt 使用 RFC3339。nodes 记录 id、rack、networkDomain，targets 记录 id、nodeId、physicalDevice。devices 记录 id、kind、healthy 与可选的磨损百分数、延迟毫秒、每秒字节数、重传率、错误率、拥塞比例。kind 限 NVMe 或 RDMA。只有显式确认 dataPathHealthy 时才可将数据路径判为健康。可附加 failureDomains、metrics、recoveries、workloads。不要上传凭证、业务路径、训练数据或原始客户端标签。新聚合采集器携带 topologyFingerprint，合并时必须与当前管理快照一致。若不一致，整份遥测丢弃并标记快照降级。旧版第三方 v1 输入可不携带此字段。训练指标仍需另行接入。

速率单位为 B/s。ClickHouse 窗口终点按 UTC 向下对齐到 min(1 分钟, maxGap)，起点为终点减 window。固定查询要求每个预期实例的读写都具备两个端点，下一对齐时刻即失效。旧版 target-io-v1 只能保留作历史诊断。补充容量或背景流量时使用完全相同的窗口、Target、Chain、aggregation=counter_delta_per_second_sum 和 schemaVersion=3fs-counters-v1。不同统计口径不可合并，缺失不填零。没有完整来源时仍可查询部分证据，模拟不得据此宣称可行。超出并发恢复预算时保留降级快照。

未设置 `spec.observation.policyRef` 时，观测使用默认策略，在线计划可另行绑定策略。设置后，Controller 检查同命名空间策略的 clusterRef、Ready、代次和有效摘要。采集后记录 `status.observationPolicyHash`。指定策略不可用时采集失败并退避。计划、在线 doctor 和 lab prepare 拒绝与已固定策略不一致的结果。更改策略后等候下一个成功采集周期。观测按规范化内容摘要判定等价，同名同内容重建策略不改变该摘要。计划另行绑定 UID 和代次，旧审批不能跨对象复用。离线快照仍需提供受控的策略副本。

## 建议与审批

为 StorageReliabilityPolicy 和 StorageMaintenancePlan 的 clusterRef 填写 StorageCluster 的资源名。策略模式为 observe 或 recommend。推荐需要 Recommend 权限。计划的 snapshot.hash、configVersion 和 observedAt 分别取最新 Manifest 中的 contentHash、configVersion 和 sourceStart，时间截断到秒。动作可以内联，也可引用同命名空间 ConfigMap 中的 action.json。查询 /plans/{name} 或 `3fsrctl plan get "$PLAN" --namespace "$NS"`。

审批默认关闭。开启前按 Helm 说明单独配置 API Server 客户端 CA、Webhook 服务证书、共享审批密钥和访问范围。审批者须具有计划更新权限和 3fsrf:approvers 组身份。复核分析结果后，使用 `3fsrctl plan approve "$PLAN" --namespace "$NS" --analysis-hash "$REVIEWED_HASH"`。再检查状态、审批人及基线。输入漂移、过期或乐观锁冲突时重新读取并复核，禁止盲目重试。Approved 仅代表建议已获批准，后续基线变化会使计划失效。保留 Kubernetes 审计与 Gateway 结构化日志，限制审计载荷中的敏感字段。

## 故障处理、升级与回滚

- 先升级 CRD 与所有消费者，再切换新聚合端和分片配置。旧的严格 JSON 消费者可能拒绝新增的拓扑指纹。新采集器需要独立的系统账户、只读文件和 mTLS 身份。无需 Pod 特权或额外 3FS 写权限。使用分片时按名称增加 ConfigMap 读取权限。
- 降级前暂停审批和新采集，归档证据，关闭导出，恢复旧遥测源和内联配置或停用对应来源。移除不再使用的分片授权。旧控制器不会执行策略绑定，回退期间保持审批关闭。策略、版本或设备身份发生变化后，重新验证观测和推荐。

- 主副本丢失时检查 Lease、API 可用性和新副本采集时间。共享卷不可用时停止审批，确认两个节点读取同一哈希，恢复后等待新基线。多 Gateway 连续失败时检查证书、拒绝列表、固定命令与版本。不要为了恢复就绪而清空历史状态。
- [容量预检与证据保留](capacity.md) 说明工件用量、告警和外部引用清单。保留期默认 168 小时。最新快照和计划引用受保护。清理失败时检查卷容量、锁与分页读取权限。删除计划前按审计要求归档。Artifact 哈希用于检测损坏，核对可信渠道记录的预期哈希才能建立来源信任。
- 升级前暂停审批，备份 CR、CRD、凭证引用、共享卷和当前镜像摘要。旧格式未覆盖 cluster.json 或缺失策略时间字段时，应保留旧工具离线查阅，用新版本重新采集、模拟并复核。不要在同一卷混跑不兼容的写入版本。密钥轮换需所有副本一致且滚动重启。
- 回滚时停止新版本写入，按兼容矩阵恢复原镜像、Chart 值和原卷。若新对象包含旧 Schema 不支持的字段，先导出并按版本转换，禁止直接删除 CRD 或 PVC。没有 SQL 表迁移。恢复后验证只读采集、快照导出、过期拒绝和选主，再恢复审批。
- 发布前用隔离 3FS Lab、真实 ClickHouse 和 FoundationDB、设备及 AI 指标校准估算。另需验证跨节点 RWX、准入证书、网络策略和有效 RBAC，执行 24 小时长稳、不同负载分布下的候选评估与安全合规检查。本机 envtest 不覆盖这些条件。

## 接入与回退检查

1. [本机验收](../test/lab/README.md)包含临时 Kubernetes 控制面、独立 [ClickHouse SQL 测试](../test/clickhouse/README.md)、回环副本故障和短时规模验证。[本地候选](../test/packaging/README.md)独立出包，禁止直接当作签名发布版本。
2. 接入时先升级 Controller 和 CLI，再启用[实测接口与只读探针](../deploy/collector/README.md)。设备、探针与测量预算各自限制新鲜度。过期会缩短快照可用期，需重新采集，不能复用旧计划。只向采集身份授权读取固定文件与实测计数。由独立审计身份运行 lab permissions，Controller 不增加权限。在线 lab verify 和 v2 预测要求固定观测策略。
3. 另行验收[跨节点锁、双向回执、主副本接管与 24 小时连续观测](../test/ha/README.md)，执行[隔离校准](../test/lab/README.md)并保留原始审计记录。缺少现场证据时不签发上线结论。
4. 回退时先停用新增遥测输入或恢复旧聚合配置，回收独立计量与探针权限，再回退不支持新增 v1 可选字段的消费者。保留 v2 预测、清单及对应 CLI 用于历史核验。版本切换后重新采集、验证权限和计划。以上验收工具不增加 CRD、SQL 表或运行时写权限。

## 策略绑定与直接读证据升级

所有副本同步集群、计划与策略缓存后才就绪。策略读取暂时不可用时，最新查询返回 HTTP 503，客户端应在超时预算内重试。计划查询保留未模拟、模型否决和通过三种状态。观测固定策略内容摘要，新计划允许同名同内容的策略重建，已有计划仍校验策略 UID 和代次。

新版模拟器为 `maintenance-v6`。从遥测获取数据路径状态时，诊断、计划与恢复复核都要求与拓扑绑定的有效 direct 读探针。buffered 成功只能作为本机诊断信息，无法单独证明数据路径健康。在线核验不接受 `--allow-buffered-probe`。计划有效期还受指标、探针和路径的最早到期时间限制。升级前先配置直接读并保存旧版 CLI 用于旧分析重放。升级或回退时同步切换 CLI 和 Controller，再采集并重新评估，禁止复用跨版本审批。此调整不需要新增授权。

## ClickHouse 原生表

使用 e23f2af 布局时先按[上游原表预检与切换](../test/evidence/README.md#上游原表预检与切换)核实计数方向和预算，分片配置显式选择 `queryMode=upstream`。独立设置 `maxReadRows`，包含外部 tag 表。回退旧版前恢复旧根配置和对应的查询布局，撤销不再需要的具名分片读取权限。无需数据库迁移。
