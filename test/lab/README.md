# 只读推荐与校准

## 参考环境

只在获批的隔离命名空间使用这组配置。先核对 [Gateway 版本及负载](../compatibility/README.md)、[证据字段](../evidence/README.md) 和 [共享存储](../ha/README.md)。[values.yaml](values.yaml) 仅供实验。它启用导出，持有 API Token 者可读取该命名空间的快照和分析包。审批仍关闭。生产 Chart 默认不启用两者。

1. 按[运行手册](../../docs/operations.md)单独准备 CRD、API 证书、专用 Token、两个独立 Gateway 和经过验证的 RWX 卷。替换 [cluster.yaml](cluster.yaml) 的保留域名、集群 ID 与同命名空间的 Secret 和 ConfigMap 名称，同步修改值文件的具名授权。不要提交凭证或真实地址。准备包含匹配版 fdbcli 及运行库的自有镜像，固定摘要并重新扫描。默认 scratch 镜像缺少该工具。
2. 配置只读 ClickHouse、FDB 状态文件和 mTLS 遥测。核实物理设备、机架、网络域、数据路径健康、各位置读写和各 Target 总量、背景流量与安全容量。恢复中还须提供同次采样的任务和路径。不能用假零值补齐数据。30 分钟计数窗口需要真实连续采样，每分钟采集须包含两个端点共 31 次。参考[计数器配置](counters-config.yaml)，按独立可信来源替换所有合成标识和[预期实例摘要](../evidence/README.md#实例清单与兼容性)。默认采集总期限取 interval、maxSnapshotAge、5 分钟中的最小值。此处 2 分钟为演练参数，须实测两轮读取和故障切换能否在预算内完成。计量结果在下一对齐边界失效，60 秒对齐时演练配置会出现无有效证据的空档。现场需在两端样本到齐后启动采集，为查询、聚合与复核留足时间。若缩短采集间隔，同时复验负载和存储容量。
3. 检查 [policy.yaml](policy.yaml) 的推荐权限和阈值。clusterRef 指向 StorageCluster 资源名，在线查询传实际 clusterID。CLI 使用本地策略文件，未传入时使用程序默认策略，不自动下载集群策略。使用与计划一致的受控副本并核对来源。离线快照不能证明集群此刻仍然健康。

在仓库根目录执行以下只读检查。渲染不会部署。使用受信 HTTPS 和仅所有者可读写的 Token 文件，导出目录须不存在。

```sh
umask 077
helm template lab deploy/charts/3fsrf --namespace reliability --kube-version 1.35.0 \
  -f test/lab/values.yaml --set image.repository="$REPOSITORY" --set-string image.digest="$DIGEST"
bin/3fsrctl doctor --server "$SERVER" --cluster "$CLUSTER_ID" --token-file "$TOKEN_FILE" --policy test/lab/policy.yaml
bin/3fsrctl snapshot export --server "$SERVER" --cluster "$CLUSTER_ID" --token-file "$TOKEN_FILE" -o "$BEFORE"
bin/3fsrctl doctor --input "$BEFORE" --policy test/lab/policy.yaml
```

对照两次的 snapshotHash、有效期、缺失项、可用位置数和全部检查。在线诊断导出后会重查最后一次采集结果、配置版本和哈希。退出码 10 表示检查未通过，按报告中的 remediation 处理。成功仅说明基线满足所给策略的诊断条件。任何具体动作仍须单独模拟并[复核分析哈希](../review/README.md)。

## 与实测事件对照

工具只读取证据。事件须来自单独授权的隔离演练或历史记录，不会触发掉盘、断网、迁移或写 3FS。对 Node、SSD、Rack、NetworkDomain 分别保留事件时间、准确 ID、负载、版本、故障前后的完整快照和恢复记录。统一 UTC，检查时钟偏差。一次只评估一个事件，基线应在事件发生时有效，事后采样窗口需完全位于事件之后。

```sh
bin/3fsrctl lab compare Node "$NODE_ID" --input "$BEFORE" --observed "$AFTER" \
  --event-at "$EVENT_RFC3339" --policy test/lab/policy.yaml
bin/3fsrctl lab recovery --input "$DURING" --trace "$TRACE" --policy test/lab/policy.yaml
```

- compare 核对从 Serving 转出的 Target、受影响链和命中数，单列链版本变化。分别报告 uniform、proportional 的可比样本数和预测读流量上界相对实测读流量（含后台）的平均绝对误差，单位 B/s。拓扑变化、并发恢复、故障集合不符和窗口不足会产生限制及退出码 10。结果不能证明因果关系。退出 0 表示完成对照，误差是否可接受由事前确定的验收标准判断。
- recovery 需要含在途任务的快照和独立完成记录。下列字段为格式示意，替换为实际值。snapshotHash 来自该快照的 contentHash。sampledAt 须在采集区间内，有在线进度时须等于证据采样时间。一个任务一条记录，最多 1,024 条，文件上限 1 MiB。缺失、估计未知或实测耗时在非退化区间外返回 10。点预测只输出误差，单独运行 recovery 没有事前容差，退出 0 只表示完成测量。

```json
{"version":"v1","snapshotHash":"sha256:<64 hex>","completed":[{"taskId":"<task>","sampledAt":"<RFC3339>","completedAt":"<RFC3339>"}]}
```

每次留存退出码、两个输入摘要、策略版本、输出及所有未覆盖样本。按故障域和负载分组汇总覆盖率、误差分布和区间命中率。另需用真实硬件计数器、训练作业映射和 Checkpoint 记录独立核对设备健康、业务影响与 SLO。[Linux 采集器](../../deploy/collector/README.md)可提供设备和同步证据，验收阈值由现场事前确定。

## 事前预测与批量回放

新演练的正式验收请使用下文的 [v3 事前回执](#v3-事前回执)。本节 v1 和下文 v2 仅用于兼容回放。

先准备一个可恢复、有独立管理入口的隔离集群，使用可丢弃的副本数据。事前登记值班人、变更审批、目标与故障域、负载、时钟偏差上限、可接受的读流量误差、恢复区间命中率及中止条件。记录版本、策略文件、基线、预测摘要和外部审计时间。生产环境和唯一数据副本不得用于故障演练。停止条件、故障解除、数据一致性核查和清理由独立的演练流程负责。

1. 在稳定负载下执行下列命令。命令从启用导出的 Controller 拉取最新基线，验证当前策略、位置覆盖、健康路径和恢复任务，保存预测前复查最新哈希与有效期。支持 Node、SSD、Rack、NetworkDomain。令牌只从受保护文件读取。输出目录必须是新路径。
2. 将 `prediction.json`、分析包摘要和验收条件保存到独立审计记录。退出 10 可能已有被阻断的预测，不能据此放行。只有另行授权的演练负责人可以安排实际事件。按实际日志登记准确的 UTC 时间。超过 `validUntil` 或任何输入变化时重新取证。
3. 收集事件后完整、稳定的观测窗口，核对故障集合和窗口期间的工作负载。若恢复已经混入窗口或必须提前解除故障，将样本标为不可比。禁止为了凑足窗口延长故障。独立采集恢复中的快照和任务完成记录，确认无残留故障、同步任务和异常数据后，按[恢复复核](../maintenance/README.md)重新判断。
4. 在每个负载等级下分别验证四种故障类型。按实际事件安排重复次数，保留所有异常和未覆盖场景。只使用独立留出的演练数据检验修订后的模型，不要根据同一批结果调节验收门槛再宣称通过。

```sh
umask 077
bin/3fsrctl lab prepare Node "$NODE_ID" --policy "$POLICY" \
  --server "$SERVER" --cluster "$CLUSTER_ID" --token-file "$TOKEN_FILE" -o "$DRILL"
bin/3fsrctl plan replay --input "$DRILL/baseline" --analysis "$DRILL/analysis"

# 在事件后的有效窗口执行。恢复快照和完成时间另行留存。
bin/3fsrctl snapshot export --server "$SERVER" --cluster "$CLUSTER_ID" \
  --token-file "$TOKEN_FILE" -o "$DRILL/observed"
bin/3fsrctl snapshot verify --input "$DRILL/observed"
bin/3fsrctl lab calibrate --manifest "$MANIFEST" --policy "$POLICY" >"$REPORT"
```

清单采用严格 JSON。以下数字和路径仅用于说明格式。将阈值替换为事前约定值，摘要分别来自 `prediction.json` 的 `analysisHash` 和事后快照的 `contentHash`。文件路径相对清单目录解析。只打开可信本地清单。

```json
{
  "version": "v1",
  "maxReadMAEBps": 1000000,
  "minRecoveryHitRate": 0.9,
  "cases": [{
    "id": "isolation-01",
    "workload": "checkpoint",
    "eventAt": "<RFC3339>",
    "baseline": "run-01/baseline",
    "analysis": "run-01/analysis",
    "prediction": "run-01/prediction.json",
    "analysisHash": "sha256:<64 hex>",
    "observed": "run-01/observed",
    "observedHash": "sha256:<64 hex>",
    "recovery": "run-01/during",
    "trace": "run-01/completed.json"
  }]
}
```

- 清单上限 1 MiB，每次 1 至 64 个事件，处理预算 10 分钟。每次只评估一个集群、同一策略修订。拒绝重复事件 ID、时间和快照。预测必须绑定基线并能逐字节复现规范化内容，支持一次单资源故障或一次 EvaluateMaintenance。历史数据允许省略 `prediction`，报告中不含 `preparedAt`，不能证明预测先于事件。即便有记录，本地哈希和时间也不能替代独立审计。
- 每组按故障类型和负载分别报告每种模型的可比 Target 窗口数与加权绝对误差均值，单位 B/s。按可比窗口计权。故障集合不匹配、位置漂移、窗口不足等情况保留逐次原因并拒绝通过。链版本变化单列。不得把结果解读为根因准确率。
- `recovery` 与 `trace` 同时提供或同时省略。恢复观测须在故障观测结束后，位置一致，任务目的 Target 须属于预测失败集合。使用上文的实际完成时间格式。设置 `minRecoveryHitRate` 时每个事件都须提供恢复证据。区间命中率仅以可比区间任务为分母，点预测单独统计。证据不全阻断，无区间时显示 null。只考核读流量时可省略该阈值。
- 退出 0 表示所给样本满足所选门槛。退出 10 保留报告和未通过原因。退出 2、3、4、5 分别排查参数、证据完整性、分析条件和在线请求。结果用于调整测量与策略并安排复测。系统不会自动覆盖策略、向 3FS 注入故障或改变训练流量。

## 本机复测

先按[构建说明](../../README.md)准备 Go、Helm 和 Kubernetes 1.35 envtest 二进制。以下命令均在仓库根目录运行，无需现有集群的 kubeconfig 或 3FS 凭据。

```sh
make verify
make integration KUBEBUILDER_ASSETS="$KUBEBUILDER_ASSETS" HELM="$HELM"
make clickhouse-integration
make scale-full
make scale
```

- `make integration` 只在本地启动临时 API Server、etcd、回环服务和临时存储。它用 Helm 渲染的 RBAC 验证正常权限和额外授予 Secret 列举权时的拒绝。它还覆盖选主、存储失联与恢复、mTLS 采集、在线证据导出和策略复核。
- 单独运行 `go test -race -tags=integration -count=1 ./internal/cli -run 'Test(OnlineLabEvidence|LoopbackReplicaLoss)$'` 可复测故障路径。测试关闭三个本机 HTTP 测试副本之一，用实际返回字节数核对负载转移，重新复制并校验数据，再重放 v2。设备、计数窗口、时间轴和恢复速率来自测试夹具。该用例不能衡量物理盘恢复耗时。
- `make clickhouse-integration` 需要本地 Docker 及[指定摘要的镜像](../clickhouse/README.md)，包括兼容性、异常路径与 30 万位置的真实 SQL 采集。规模测试和[双副本监测](../ha/README.md)各自独立。短测不签发跨节点或 24 小时结论。
- 使用 [make candidate](../packaging/README.md) 在新目录生成未发布的本地镜像和扫描结果。已存在的产物保持原状。

## 现场证据与有效权限

接入[实测计数和独立探针](../../deploy/collector/README.md)后，先等到可计算速率的连续采样和完整的 ClickHouse 观测窗口。下面的 RELEASE 必须与获批的 Gateway 发布标识完全一致。在线检查需要显式固定 `spec.observation.policyRef`、开启快照导出，并传入与 Controller 相同的本地策略。CLI 下载到私有临时目录，复查最新采集哈希、配置版本、完整性和策略摘要后删除临时副本。

```sh
bin/3fsrctl lab verify --server "$SERVER" --cluster "$CLUSTER_ID" \
  --token-file "$TOKEN_FILE" --release "$RELEASE" --policy "$POLICY"
bin/3fsrctl lab verify --input "$DURING" --release "$RELEASE" \
  --policy "$POLICY" --require-recovery
```

检查管理 RPC、拓扑指纹、各存储节点的 RDMA 吞吐和接收错误计数、每个 Target 的 NVMe 归属、独立读探针、四条健康路径、每个 Serving 位置的 ClickHouse 来源和对齐窗口、Target 生产及背景流量和安全容量。恢复时额外检查同步目标、字节进度、路径预算和有效带宽估算。`--require-recovery` 要求存在活动任务。缺失、冲突、过期或没有覆盖时退出 10 并输出 reasons。允许零吞吐，不把未知计数填成零。快照有效期受当前预算最早失效时间约束。

只在本地检查时可用 `--allow-buffered-probe` 接受缓冲读。现场应核对实际挂载与集群身份，使用 Linux FUSE direct 模式。离线校验仍检查当前新鲜度，但不确认快照是否为线上最新版本。报告依赖受信采集源，不能独立证明硬件存在或授予执行许可。

权限检查使用[独立审计流程](permissions.md)。审计身份需读取指定的 ServiceAccount、命名空间 Role 和关联的 ClusterRole，列举所有 RoleBinding、ClusterRoleBinding，并可创建 SubjectAccessReview。不要为 Controller 增设这些权限。按实际版本和 values 渲染 Role 与绑定，使用受信的 kubeconfig 传入 `--rbac` 核对完整集合。遗漏具名资源、额外绑定、盘点期间发生修订变化或权限不足均不能通过。报告中的 `unverified` 需由现场另行核验。

可选的 FoundationDB 依赖见[离线组装与预检](../../deploy/fdb/README.md)。基础镜像不会自动安装 fdbcli。

## v2 演练闭环

需要完整恢复核验时，事前准备受控 criteria 文件。以下阈值仅说明单位和格式，现场根据事前约定填写。此流程不会执行 3FS 管理动作。

```json
{"version":"v2","id":"isolation-01","workload":"checkpoint","release":"e23f2af","maxReadMAEBps":1000000,"minRecoveryHitRate":0.9}
```

```sh
bin/3fsrctl lab prepare Node "$NODE_ID" --criteria "$CRITERIA" --policy "$POLICY" \
  --server "$SERVER" --cluster "$CLUSTER_ID" --token-file "$TOKEN_FILE" -o "$DRILL"
```

预测结果和 criteria 一起写入 prediction.json。先在独立审计系统留存结果，核对允许范围、外部审批和有效期。仅在授权的隔离环境由现场系统管理事件。分别用上文的 snapshot export 保存故障稳定窗口、后续同步中和同步完成后的三次观测。无法取得可比窗口时保留失败记录，不延长故障。完成时间来自独立计量记录，不能由任务消失推断。

将上方 v1 清单升级为下列格式。快照取 manifest 中的 contentHash，traceHash 取 completed.json 原始文件的 SHA-256，包含末尾换行。以 `shasum -a 256 "$DRILL/completed.json"` 计算，再添加 `sha256:` 前缀。用同一条 `lab calibrate` 命令重放。该操作按采集当时的时间点检查历史证据。

```json
{
  "version":"v2","release":"e23f2af","maxReadMAEBps":1000000,"minRecoveryHitRate":0.9,
  "cases":[{
    "id":"isolation-01","workload":"checkpoint","eventAt":"<RFC3339>",
    "baseline":"run-01/baseline","analysis":"run-01/analysis","analysisHash":"sha256:<64 hex>",
    "prediction":"run-01/prediction.json","observed":"run-01/observed","observedHash":"sha256:<64 hex>",
    "recovery":"run-01/during","recoveryHash":"sha256:<64 hex>",
    "trace":"run-01/completed.json","traceHash":"sha256:<64 hex>",
    "rejoined":"run-01/rejoined","rejoinedHash":"sha256:<64 hex>"
  }]
}
```

v2 要求阈值、版本、负载、事件 ID 与事前记录一致，预测通过模型约束，故障期保留可比的存活位置流量。恢复快照须有实测进度和可估算的任务。最后一次观测必须晚于所有完成记录，物理位置一致、全部 Target 恢复 Serving、无遗留恢复任务、探针和诊断通过。链版本变化单独统计，不允许使用校准结果继续执行后续维护。报告的命中率只覆盖所提交的任务和事件。跨事件存在选择偏差或无法取得完整样本时，须另外记录。v1 和 v2 即使本地门槛通过也没有经核验的事前回执。

### 故障观测的来源核验

`lab compare` 与 v2/v3 清单逐张检查基线和故障快照。即使计数完整，也要求健康的管理路径、拓扑指纹、管理网关五项拓扑 RPC、匹配的配置版本和管理面采集的存储节点、Target、链及链表。故障期管理观测必须晚于 `eventAt`。Target 的节点归属和盘位必须与基线一致。管理面指纹包含状态，离线时可以变化，每份快照中的遥测引用必须与本次指纹一致。

只有管理面确认离线的 Target 可以有已注明的计数缺口。停报存储节点的全部 Target 均须确认离线，才允许在对应的超时或不可达记录下缺少设备映射。幸存位置仍要求对齐的 ClickHouse 数据和预算。来源无法确认时保留 `comparison.limitations`，不计算读误差，退出 10。签名回执仅证明事前登记，无法补齐故障证据。v1 清单继续兼容缺少管理来源字段的完整快照，仅供历史回放。部分缺数仍须核验管理来源。回滚时使用原版 CLI 和原始工件。旧报告须重新核验。

## v3 事前回执

在审批演练方案时按计量系统的分辨率与误差确定点预测容差。以下示意值为 1 毫秒，单位为纳秒，须填非负 int64 整数。用受控副本分别向演练方和独立审计方提供同一份 criteria。

```json
{"version":"v3","id":"isolation-01","workload":"checkpoint","release":"e23f2af","maxReadMAEBps":1000000,"minRecoveryHitRate":0.9,"pointToleranceNanos":1000000}
```

1. 演练方按 v2 的 `lab prepare --criteria` 命令使用上述 v3 文件，保存新目录。发布和核验都取基线、测量预算、探针与现场检查中最早的有效期。禁止使用过期目录或重写旧预测的时间。
2. 独立审计方在可信时钟环境中核对集群、目标、动作、事件 ID、负载、外部审批和版本。从密钥管理系统取得仅限本人读取的独立 Ed25519 PKCS#8 PEM 私钥文件，权限 0400 或 0600。不得把私钥拷入演练目录、日志、代码或 Controller。签发命令按独立的策略与 criteria 重算预测，拒绝已阻断、已过期或不一致的结果。保存回执及签发日志到受控审计存储。
3. 仅在外部授权和所有现场条件满足后由现场系统管理事件。把 v2 清单升级为 `"version":"v3"`，顶层加 `"pointToleranceNanos":1000000`，每项 case 加 `"receipt":"run-01/receipt.json"`。其余字段和四阶段观测要求沿用 v2。按独立现场日志填写实际 `eventAt`。
4. 复核方从独立信任渠道取得审计方 Ed25519 公钥文件，采用 PKIX PEM 格式。明确指定该文件，禁止用演练材料附送的任意公钥替代信任配置。每批验证同一签发公钥，轮换密钥时按密钥拆批，保留受信历史公钥和撤销记录。

```sh
# 事件前，独立审计身份执行。回执使用新文件。
umask 077
bin/3fsrctl lab receipt --drill "$DRILL" --criteria "$APPROVED_CRITERIA" \
  --policy "$POLICY" --signing-key "$AUDITOR_KEY" > "$RECEIPT"

# 事件与恢复结束后，复核方执行。
bin/3fsrctl lab calibrate --manifest "$MANIFEST" --policy "$POLICY" \
  --receipt-key "$AUDITOR_PUBLIC_KEY" > "$REPORT"
```

签名覆盖版本、`prediction.json` 原始字节 SHA-256（含换行）、Ed25519 原始公钥 SHA-256 和签发时刻，绑定预测中的事件 ID、负载、发布版本、集群、故障动作、基线、模型、策略、分析包摘要、全部阈值和时间窗。时间须满足 `preparedAt ≤ issuedAt < eventAt < validUntil`。实测事件时间、恢复结果和任务完成记录需独立留存及核对。签名无法证明现场事件发生、时钟正确、审计人独立或样本齐全。

- 只有 v3 的 `acceptancePassed=true` 表示本批样本满足独立登记和校准条件。不能据此审批、执行变更或宣称性能通过。回执或信任公钥未提供时保留误差及 `MissingReceipt` 或 `MissingTrustRoot`，`precommitVerified=false`，退出 10。摘要、签名或公钥不符退出 3，签发时序不符退出 4。已提供文件但无法读取时退出 2。
- `pointErrors` 按任务记录预测减实测、绝对误差及绝对误差除以实测秒数。实测必须严格为正。每组 `pointSummary` 按任务汇总样本量、平均绝对误差、平均绝对相对误差（小数）、平均有符号偏差和绝对误差 P50/P95（升序第 ⌈样本数 × 分位⌉ 项）。时间误差以秒表示。绝对误差四舍五入到纳秒后不超过约定容差计为合格。2 秒预测、2.001 秒实测在 1 毫秒容差内，不计入任何区间。
- 只有模型给出已知方法、置信度和不同上下界的秒数估计，才进入区间统计。各组区间覆盖率 `recoveryHitRate` 和点预测合格率 `withinToleranceRate` 分别与 `minRecoveryHitRate` 比较。两类均有样本时必须分别达标。缺项见 `unscoredTasks`，不允许跳过缺项验收。
- 已发生事故可用 `lab calibrate --backtest --manifest "$MANIFEST" --policy "$POLICY"`。模型受阻和未受阻样本按 `blockedByModel` 分组，报告 `blockedReasons`、可评分次数 `scored`、不可评分次数 `incomplete` 和逐例 `comparison.limitations`。仍须核验故障集合、位置、窗口和幸存位置数据。正常完成回测也退出 10，`backtestOnly=true`，`passed=false`、`acceptancePassed=false`。常规模式拒绝受阻预测。

### v3 样本独立性

报告用 `scoringVersion=calibration-v2` 标识当前评分规则。清单、预测及回执格式保持不变。命令先核对文件摘要和签名，再按 `eventAt` 从早到晚检查同一清单内的观测。只有同一集群和策略可以同批比较。更换事件 ID、资源名、工作负载、任务名或重写打包时间都不能证明独立。

| `trials[].exclusion.reasons` | 判定依据 |
| --- | --- |
| `ReusedSnapshot` | 与已保留事件复用了任一阶段快照摘要 |
| `ReusedRecoveryObservation` | 恢复源和目的 Target、链及链版本、进度采样和完成时刻相同 |
| `OverlappingCounterWindows` | 故障 Target 有交集，且实测的幸存位置计数窗口存在正时长的重叠。共享单一端点不算窗口重叠 |
| `OverlappingFaultEvents` | 故障 Target 有交集，后一次事件没有严格晚于前一次受影响 Target 的最后一次重入观测。即使计数窗口不同也缺少独立证明 |
| `MissingIndependenceEvidence` | 缺少可核对的窗口、重入或逐任务记录，或同一事件内无法区分重复进度 |

每个冲突剔除后一个事件的全部读窗口和恢复任务，`conflictsWith` 给出首个冲突的已保留事件 ID。互不相交的故障目标和跨时段复用任务 ID 的新演练仍可独立计入。此检查限定在一份清单内，无法证明清单没有遗漏、现场观测真实或抽样在统计上独立。

`independence` 分列事件和任务的原始、独立与剔除数量。`trials` 保留逐例结果，`groups` 只汇总保留事件，有剔除时另列 `rawGroups` 供复核门槛变化。剔除也会中断 `qualitySeries` 中的连续误差比较。即使剔除后门槛达标，只要存在剔除，正式验收仍退出 10，`passed=false` 且 `acceptancePassed=false`。回测也执行相同检查，始终无验收资格。`precommitVerified` 单独反映事前登记。v1/v2 沿用跨事件重复摘要退出 4 的规则。

**升级与回滚**　v1/v2 的 `passed` 和退出 0 只表达本地门槛结果，`receiptStatus=LegacyUnverified`、`acceptancePassed=false`。旧清单指定恢复门槛时单独用零容差回放点预测。消费报告时核对 `evidenceVersion=v3`、`scoringVersion=calibration-v2` 和 `acceptancePassed=true`。无评分版本的旧报告必须用原始工件重新核验。回滚时保留原始材料、公钥与配套的模拟器和 CLI，在匹配版本上只读重放。旧版 CLI 不识别 v3，不能通过删字段把历史样本升级为正式验收。无需数据库、集群权限或部署变更。

## 跨事件预测质量

`lab calibrate` 的 `qualitySeries` 将同一份清单内的事件按故障类型、目标、负载、配置版本、拓扑指纹、物理放置摘要、测量契约摘要、模型阻断和事前回执核验状态分组，再按事件时间排序。每组单列可比较和不可比较的次数。未固定拓扑或缺少可比读窗口时，保留原因并中断差值计算。相邻可评分事件的 `maeChangeBps` 是同一模型读误差的后值减前值，`maeSpreadBps` 为本事件各模型平均绝对误差的极差，单位均为字节每秒。两者仅用于复盘，不能替代原始验收门槛或证明某个模型具有统计优势。

`trials` 和 `qualitySeries` 增加两个可选 SHA-256 摘要。管理面 `topologyFingerprint`、已有预测及签名的表示不变。

- `placementHash` 固定基线中的节点、主机、标签、机架、网络域、Target 归属、盘位、物理设备以及故障域成员与网络路径。故障后可能无法采到停机节点的设备信息，故按事前放置分组。摘要只能比较已记录的内容，空字段不能证明未知设备相同。
- `measurementHash` 按基线、事后顺序绑定两次计量中生效的目标总量和链位置口径，包含来源、查询、映射、Schema、聚合方式、窗长及 ClickHouse 实例清单摘要。计数值和绝对采样时刻不进入分组。
- 旧报告缺少摘要时，重新汇总将相关趋势标为 `UnknownPhysicalPlacement` 或 `UnknownMeasurementContract`，不计算跨事件差值。应使用原始工件和相应版本重新生成报告。回退查询工具时保留新报告，旧版本不能隔离这些差异。
