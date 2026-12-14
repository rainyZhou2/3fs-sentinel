# 3FS 只读采集器

`3fsrf-collector` 有三种互斥角色。每个受监控的 Linux 存储节点运行一个节点进程。独立计量进程可从受控文件读取累计字节和实测容量。管理网上的聚合进程定时拉取节点和计量数据，使用现有 Admin Gateway 双轮采集 3FS 拓扑，向控制器提供 [v1 遥测](../../internal/provider/telemetry/telemetry.go)。节点和计量进程无需 3FS 凭证。控制器无需宿主机挂载、设备文件或新增 Kubernetes 权限。

```text
Linux sysfs ── 节点 /v1/node ─┐
3FS Admin Gateway ────────────┼─ 聚合 /v1/telemetry ── telemetrySecretRef
只读 FUSE 校验文件（可选）────┤
累计字节与预算 → 计量 /v1/recovery-counters（可选）──┘
3FS ClickHouse 同步计数（可选）── 聚合 /metrics
```

聚合端附上 Admin 双轮查询得到的 `topologyFingerprint`，其中包含每个 Target 的磁盘索引。Controller 还会直接采集同一集群的拓扑。两者指纹不同时不合并任何设备、路径和恢复信息，快照降级。先升级所有 Controller 再启用新采集器。回退到旧的严格 v1 消费者前先切回旧遥测来源。

需要实测恢复预算和端到端文件读取时，使用 [aggregate-live.json](aggregate-live.json)。该配置依赖下文的计量进程或兼容服务以及现场挂载。仅聚合端需要访问指定的探针文件。所有样例地址、时间戳和摘要均需替换。部署方应逐一配置所有 Storage 节点，示例仅列出一个。聚合端把节点 ID 和实际采样时间写入每个设备的 `nodeId` 和 `observedAt`，控制器在设备和读取探针的 `Quality.RawReference` 中保留管理拓扑指纹。

## 安装和接入

1. 从仓库根目录运行 `make linux ARCH=amd64` 或 `make linux ARCH=arm64`。在隔离的管理机和各存储节点安装对应架构的 `dist/linux-<arch>/3fsrf-collector` 到 `/usr/local/bin`，二进制和配置目录均由管理员控制。使用无登录权限的独立账号和组 `3fsrf-collector`，无需 root、裸盘、RDMA 设备访问或额外 capability。按部署规范安装 [systemd 单元](3fsrf-collector.service)。进程只读本机文件。
2. 根据角色将 [node.json](node.json)、[meter.json](meter.json) 或 [aggregate.json](aggregate.json) 配置到 `/etc/3fsrf/collector/config.json`。样例默认只监听回环，跨机使用时替换为管理网的具体 IP 和端口。替换集群标识、设备摘要、位置、节点、证书和 Gateway 地址。配置不接受任意 URL、附加参数、未知或重复字段，不能同时启用多个角色。配置上限 1 MiB。
3. 所有 HTTP 入口仅允许 TLS 1.3 双向认证的 GET，禁止请求体和查询参数。服务端 `serverTLS.caFile` 只信任授权客户端 CA，`allowedClientCN` 精确匹配单个客户端证书 CN。出站 `nodeTLS`、Gateway 的 `tls` 与可选 ClickHouse 的 `tls` 各使用独立的客户端身份和对应服务端 CA，证书 SAN 需覆盖校验名称。Gateway 将聚合身份加入当前集群的只读白名单。文件路径均为绝对路径，每个证书或密钥文件上限 1 MiB，私钥和口令文件仅服务账户可读，权限 0400 或 0600。其他输入禁止组或其他用户写。用防火墙限制访问方向。配置、证书轮换后逐台重启。
4. 先启动节点再启动聚合。用对应的授权客户端检查 `/healthz`、`/readyz` 和角色数据接口。例如 `curl --fail --cacert "$CA" --cert "$CERT" --key "$KEY" "https://$COLLECTOR/readyz"`。不要跳过证书校验。控制器的 `StorageCluster.spec.telemetrySecretRef` 绑定同命名空间 Secret，键为 `endpoint`（聚合的 `https://<host>:<port>/v1/telemetry`）、`ca.crt`、`tls.crt` 和 `tls.key`。控制器的 Gateway 采集保持独立。ClusterID、Gateway 目标和时间同步必须一致。控制器对遥测 GET 的超时为 10 秒，响应上限 16 MiB。

## 设备和放置

- `node.placement.id` 使用 3FS Storage Node ID，至少配置 `rack` 或 `networkDomain` 之一。设备 `id` 为全局稳定别名，不能写入真实序列号。所有标识符使用 1 至 128 字节 ASCII 字母、数字及 `_.:-`，首字符为字母或数字。每节点配置 1 至 128 个设备。采样前后均校验 `identitySHA256`，计算时去除 sysfs 首尾空白，使用小写十六进制。可在受控节点运行以下命令获得示例路径的摘要。

```sh
printf '%s' "$(cat /sys/block/nvme0n1/wwid)" | sha256sum
printf '%s' "$(cat /sys/class/infiniband/mlx5_0/node_guid)" | sha256sum
```

- NVMe 要求直接映射单盘的完整命名空间（如 `nvme0n1`）。在存储节点逐项核实 3FS `target_paths` 挂载来源与 WWID 后配置 `diskIndex`，允许 0 到 4294967295。它是 [3FS 存储路径索引](https://github.com/deepseek-ai/3FS/blob/e23f2af/src/storage/store/StorageTargets.cc)，与 Linux 设备名的序号无关。聚合按 [ListTargets 的 NodeId、DiskIndex](https://github.com/deepseek-ai/3FS/blob/e23f2af/src/client/cli/admin/ListTargets.cc) 关联，多 Target 可以共享同一索引。配置 NVMe 的节点必须覆盖该节点全部在用索引。仅监控端口的节点不提供物理盘映射。节点对挂载来源的初始核实和变更控制由部署方负责。多路径、同盘多命名空间、RAID、逻辑卷和共享盘需要另行验证物理映射，不能按不同命名空间推断独立故障域。
- NVMe 的 `healthy` 仅表示 [控制器状态](https://github.com/torvalds/linux/blob/master/drivers/nvme/host/sysfs.c) 为 live 且块设备 `ro=0`。读写合计吞吐使用 [Linux 块统计](https://docs.kernel.org/5.18/block/stat.html) 的第 3、7 列增量乘 512。缺少 `device/state` 的命名空间不支持。未读取 SMART、磨损和延迟分位数。
- RDMA 指定 HCA 名称和 1 到 255 的端口。仅 `4: ACTIVE` 表示端口活动。[InfiniBand sysfs](https://docs.kernel.org/6.10/admin-guide/abi-stable.html) 的 `port_rcv_data` 和 `port_xmit_data` 增量之和乘 4 得到双向字节量，`port_rcv_errors` 增量单独计算接收错误率。未把错误数解释为重传或拥塞。缺少这些计数器的驱动需另行适配。
- 速率按相邻成功采样实际间隔换算为 B/s 或次/s。首样本、间隔过长或计数回退时省略对应速率。设备总流量包含非 3FS 流量，不能用作生产流量或恢复预算。设备异常可使 DataPath 降级，全部活动时端到端健康仍未知。

## 节点停报与故障复盘

某一节点明确发生连接被拒、连接重置、断管、主机或网络不可达或请求超时，聚合仍会发布本轮其他节点和独立计量源的有效数据。不会补用前一轮设备、机架、盘符或计数器。报告的可选 `nodeGaps` 列出 `nodeId`、`observedAt` 和 `reason`，表示聚合端发现失联的时刻和原因。该时刻不能代替实际故障时间。聚合端以最多八个并发请求分批轮询，给每批预留相同的超时预算，全部批次合计最多使用当时剩余预算的一半。双向 TLS 身份校验失败、远端 TLS 告警、HTTP 拒绝、意外 EOF、未知传输错误、响应与管理面冲突、整轮取消及过期仍撤销发布。

可读取的部分报告保持 `/readyz` 可用。应同时监控 `threefsrf_collector_missing_nodes`。快照在 `missingData` 记录来源、节点、`nodeReport`、时间和原因，保持 `complete=false`。这种观测不能作在线建议、审批、恢复或重新加入的完整证据。严格解码的旧版消费者可能拒绝带 `nodeGaps` 或 `missingData[].observedAt` 的输入，先升级读取端，回退后重新采集。

仅离线读流量比较可以接受已证实的局部缺失。两次独立的管理面观测必须能核实目标从 Serving 转为 Offline，实际失效的目标、链集合与预测完全一致。必须维持相同版本的配置、表成员、链路顺序、目标所在节点和磁盘索引。仅在停报节点上全部目标已离线时，允许该节点缺少机架、网络域和物理盘别名，故障期间无法核实硬件序列号。其他放置变化、故障范围不明、活跃恢复、幸存位置缺少同窗读写或安全预算均阻止评分。新计数器来源只允许失效目标的标签完全无样本。旧版混合缺失原因只能在对应位置读写均缺失且窗口与本轮一致时用于历史比较，无法进一步区分该标签是停报还是计数器异常。

## 恢复观测

聚合在 `/metrics` 暴露管理端处于 Syncing 状态的 Target 数量。可选 `syncCounters` 提供操作数；`recoveryEndpoint` 和 `recoveryFile` 为互斥的字节与预算来源。两者均省略时，采集器不构造恢复流量。

### 上游 3FS 同步计数

```json
{
  "syncCounters": {
    "address": "clickhouse.example.org:9440",
    "tls": {
      "caFile": "/etc/3fsrf/collector/database-ca.crt",
      "certFile": "/etc/3fsrf/collector/database.crt",
      "keyFile": "/etc/3fsrf/collector/database.key"
    },
    "user": "sync_reader",
    "passwordFile": "/etc/3fsrf/collector/database.password"
  }
}
```

口令为单行文件，最多 4096 字节。只授权读取隔离集群的 [3fs.counters](https://github.com/deepseek-ai/3FS/blob/e23f2af/deploy/sql/3fs-monitor.sql) 表中固定查询需要的列，使用原生 TLS 端口。按 [ResyncWorker](https://github.com/deepseek-ai/3FS/blob/e23f2af/src/storage/sync/ResyncWorker.cc) 和 [StrongType 格式](https://github.com/deepseek-ai/3FS/blob/e23f2af/src/common/utils/StrongType.h) 读取 `storage.syncing.remaining_chunks_count`，实例格式为 `TargetId(101)-ChainVersion(6)`。只纳入唯一对应到含 Syncing 成员的链、且该 Target 为 Serving 的最新记录。相同时间重复值、同实例跨 host 或 pod、负值或溢出使该次指标失效。查询时间窗为最近 `maxAgeSeconds`，至多 5 秒，最多 65536 行、8 MiB 结果。

`threefsrf_collector_sync_query_success` 标识查询结果。只在有新鲜且可绑定的样本时提供 `threefsrf_collector_sync_sources_observed` 和 `threefsrf_collector_remaining_chunk_operations`。后者是匹配实例的待写入和删除操作数之和，退出时可能清零，无法证明任务成功或推断剩余字节。此可选查询失败不使可用的 v1 遥测失效。

### 从本地累计计数器提供恢复计量

在有可信计数器和容量来源的主机上，以独立服务账户运行 `3fsrf-collector -config /etc/3fsrf/collector/meter.json`。参考 [meter.json](meter.json)，只授予读取指定目录和服务端证书的权限。将 `allowedClientCN` 绑定到聚合端专用计量客户端证书的 CN，在聚合端配置 `recoveryEndpoint`。两端使用相同的集群、窗口和对齐间隔。先检查计量进程的 `/readyz` 和 `/v1/recovery-counters`，再接入聚合端。

计量进程每轮计算窗口终点 E，将当前 UTC Unix 秒向下对齐至 `alignmentSeconds` 的整数倍，起点 S 等于 E 减 `windowSeconds`。按文件名只读取 `meter.sourceDirectory` 下的三个输入，不扫描目录。下表链接是可运行契约测试的合成输入，现场需由可信采样器提供真实值。

| 文件 | 版本 | 内容 |
| --- | --- | --- |
| [S.json](meter-samples/1799998200.json) | `meter-v1` | 起点所有 Target 和路径的累计字节 |
| [E.json](meter-samples/1800000000.json) | `meter-v1` | 终点相同范围的累计字节 |
| [E.budget.json](meter-samples/1800000000.budget.json) | `meter-budget-v1` | 终点同步进度、路径成员、实测安全容量、测量时间和到期时间 |

- 文件名中的 S 和 E 是十进制 Unix 秒，`observedAt` 是与文件名精确对应的 RFC3339 时间。三份输入的 `clusterId`、`scopeRevision` 及 Target 和路径 ID 集合必须一致。采样器须在路径成员、设备归属或计量口径变化时更换 `scopeRevision`。若窗口不能整除对齐间隔，采样器还需提供每个所需起点的样本。预算文件可附加当前 `topologyFingerprint`，随后由聚合端核对 Gateway 观测。
- 每个 Target、路径各有 `id` 和 `epoch`。这些字段与 `scopeRevision` 遵循设备标识符规则。字节数用 uint64 十进制整数，Target 必填 `backgroundReadBytes`、`backgroundWriteBytes`，生产 `readBytes`、`writeBytes` 在两端同时提供或同时省略。路径必填 `productionBytes`。任何子计数器重置、回绕或计量进程重启都要更换该实体的 `epoch`。代次变化或数值倒退将拒绝窗口。两端观察本身无法识别未更换代次且回升至原值以上的重置。
- 预算由独立容量测试提供。同步进度、成员和容量沿用下表约束。目标数为 1 至 16384，路径和任务各最多 1024 个。无任务时 `recoveryProgress` 必须是空数组，无路径时三份 `paths` 均为空数组。计量进程按 ID 排序配对，保留原始整数边界向聚合端提供 [v1 计数器报告](recovery-counters.json)。它无法从 3FS 剩余操作数、设备总吞吐或本机系统文件推断这些上游业务字节和安全容量。
- 输入目录须为绝对路径，禁止符号链接、非普通文件、组或其他用户可写的目录和文件。每份输入和最终响应上限均为 8 MiB。由来源在同一文件系统内先完整写入临时文件，再原子更名并保持已发布文件不可变，最后发布预算文件。来源负责保留所需窗口起点及清理过期文件。计量端不写入文件，重启后直接重读两个边界。进程内拒绝时间倒退、同一时刻数据冲突和已知任务进度倒退，跨重启的历史一致性依赖来源。
- 计量端与聚合端在下一对齐时刻立即撤销旧报告，即使下一次轮询尚未完成也不沿用。聚合端拒收跨界响应，遥测消费者在读取完整响应后复验期限。限时内缺失边界、预算过期或校验失败会使数据接口和就绪检查返回 503。样例聚合轮询等待 10 秒，单轮上限 45 秒。现场根据实测设置短于对齐间隔的轮询周期，给上游留出原子发布的时间。跨界时从同一新窗口整轮重新采集。观察 `threefsrf_collector_window_end_timestamp_seconds`、`threefsrf_collector_budget_expiry_timestamp_seconds` 与采集失败计数。

回退时先将聚合端切回已有兼容来源，或移除 `recoveryEndpoint` 并重启聚合，再停用计量实例、撤回证书和目录读取权限。缺少计量时恢复估计可能为未知。无需数据库迁移、3FS 写入或 Kubernetes RBAC 变更。

### 实时字节与带宽

`aggregate.recoveryEndpoint` 对配置的 `address`（主机和端口）执行固定的 `GET /v1/recovery-counters`。现场计量服务需实现 [3FSRF 输入格式](recovery-counters.json)，这是一份回环测试使用的合成样本。3FS 上游的同步操作计数无法直接生成这个响应。使用独立的 `tls` 信任链和客户端证书，授权仅限目标集群的读取。聚合端要求双向 TLS 1.3，禁用重定向、代理和自动解压，单次请求上限 5 秒、响应头 16 KiB、正文 8 MiB。每轮拉取完整 JSON，接收失败不沿用旧缓存，也不切换到文件。

| 输入 | 约束和计算 |
| --- | --- |
| `version`、`clusterId`、`observedAt` | 版本为 `v1`，必须匹配本集群，时间采用 RFC3339。可附加 `topologyFingerprint`，填写时必须与本轮 Gateway 一致。禁止传入健康结论。 |
| `windowStart`、`windowEnd` | 所有路径和 Target 共用同一个窗口。跨度等于 `windowSeconds`（1 到 86400 秒），终点为整秒且 Unix 秒数能被 `alignmentSeconds` 整除，后者为 1 到窗口秒数。窗口终点不得晚于观测时间，两者都须新鲜。接收和输出时必须仍早于窗口终点加对齐间隔。对接现有 ClickHouse 时使用同一 UTC 窗口，终点按 `min(60 秒, maxGap)` 对齐。 |
| `recoveryProgress` | 必填数组，最多 1024 项。稳定任务 ID 绑定单次同步，重新开始使用新 ID。总字节和完成字节来自同一观测，JSON 必须输出无损 uint64 十进制整数，禁止先转浮点。剩余量按整数相减。可选限速单位为 B/s。 |
| `paths` | 必填数组，最多 1024 项。同一个共享瓶颈只给一行，含唯一 ID、2 到 4096 个不同 Target 端点、排除恢复流量的生产字节计数 `production` 和独立实测 `safeCapacityBps`。必须覆盖任务引用的路径和两端。 |
| `targets` | 必填数组，1 至 16384 项。每个任务的源和目的都要有独立行，提供 `backgroundRead`、`backgroundWrite` 和实测 `safeReadBps`、`safeWriteBps`。生产 `read`、`write` 必须成对提供或成对省略。三类流量（生产、后台、恢复）各计一次。 |
| 字节计数器 | 每个计数器都提供窗口边界的 `startBytes`、`endBytes` 和计数器世代 `startEpoch`、`endEpoch`。发生重启、清零或回绕时，发布方必须改变世代。世代变化或数值回退会拒绝报告。先用 uint64 计算差值，再除以窗口秒数得到 B/s。首轮和重启后都只使用同一响应内的两次测量。 |
| 安全容量 | 每条路径和每个 Target 分别提供 `measuredAt`、`validUntil`。读写安全容量共用该 Target 的有效期，单位均为 B/s。测量必须来自独立的负载验证。禁止填写设备标称带宽或直接用生产流量推断。有效期取源端截止时间和测量时间加本地 `maxCapacityAgeSeconds`（1 到 31536000 秒）的较早者。全部预算按最早截止时间、窗口终点加最大年龄和下一对齐时刻中的最早者失效，写入每个 Target 的 `quality.staleAfter`。到期时不再有效。 |

同一个 Target 的生产总量只允许一个来源。使用 ClickHouse 时先绑定[预期实例清单与精确窗口](../../test/evidence/README.md#实例清单与兼容性)。当 ClickHouse 已提交 Target 总量时，省略对应 `read` 和 `write`。若 ClickHouse 只提供每个 Chain 的计数，则可同时提供独立实测的 Target 总量用于核对。只传 Target 总量无法替代共享位置的独立实测。上游负责保留原始计量记录并确保工况和身份可信。异常、缺项和过期按不可用处理，实测零值保留为零。

### 既有文件接入

配置 `"recoveryFile": "/run/3fsrf-measurements/current.json"` 时，由可信测量进程写入独立受控目录，完整写入临时文件后在同一文件系统原子更名。采集器每轮重新读取，拒绝空文件、非普通文件和超过 8 MiB 的文件。采用 [v1 同步进度样例](../../test/evidence/README.md#在线发现正在同步的任务)，仅允许 `version`、`clusterId`、`observedAt`、`recoveryProgress` 及可选的 `recoveryPaths`、`metrics` 和 `dataPathHealthy`。前四项必填。没有任务时进度为 `[]`。样例时间仅供解释格式，输入必须来自实时测量。

- `dataPathHealthy` 必须由现场独立的 3FS 客户端端到端探针提供。运维方负责核实其测量范围、授权和时效，例如在受控测试文件上做只读访问并校验预期内容。仅当该集群的探针在同一 `observedAt` 确认健康时才可提供布尔真值。确认异常提供假值，未测量、过期、覆盖不足时省略，禁止沿用历史结果或更新时间冒充新测量。设备异常始终优先使结果降级。采集器不访问业务文件，自身无法独立验证上游探针的真实性。

- 上游需独立核实任务 ID、源端、目标端、Chain、版本、路径和实际字节计数，重新开始的同步使用新 ID。聚合要求相同链版本下的 Serving 源和 Syncing 目标，检查成员归属和路径端点，保留原始观测时间。字节量使用 uint64，缺失时保留未知。仅在已有安全带宽、生产负载和完整进度等证据时才可能得到恢复估计。路径与目标指标应使用同一窗口。禁止将设备流量当成可用容量。
- 在同一进程内，连续报告时间倒退、同一时间内容冲突、同一在途任务改绑端点或链版本、完成量回退都会被拒绝。重启后无历史水位，依靠可信发布方、新鲜度和本轮管理面重新校验。没有实测来源可以省略 `recoveryFile`，此时不会构造字节任务。
- 两种接入共用同一套任务绑定、重复与乱序检查。v1 报告使用测量文件或远端的观测时间，其余情况使用最早的管理或节点时间。设备和读取探针另带采样时间。聚合对所有输入和窗口终点独立检查时效，缓存按最早时间过期。管理面、物理盘、进度和控制器采集之间存在时间差，不保证原子快照。移动设备、变更挂载或路由时应暂停依赖该证据的建议，重新核实映射再采集。

## 独立只读探针

在运行聚合进程的 Linux 主机上提供可信的、已挂载的 3FS FUSE 客户端。由部署方预先准备专用的非稀疏小文件，内容非敏感且针对该集群唯一。确认挂载归属和文件内容后，使用受信任的初始副本记录大小和 SHA-256。不要在故障发生后根据被测文件自动更新期望摘要。仅向服务账号授予路径遍历和文件读取权限。采集器不创建、修改或清理探针文件。

- `aggregate.dataPathProbe.file` 必须为固定绝对路径，逐段拒绝符号链接。只读打开普通文件，禁止组或其他用户写。校验 `sizeBytes`（1 字节到 1 MiB）、完整读取、`sha256`（64 位小写十六进制）及前后文件元数据。结果和日志不包含文件路径、内容或摘要。
- `mode` 必填。现场采用 `direct`，大小必须是 4096 字节整数倍。仅 Linux 支持，检查 FUSE 文件系统类型并使用对齐缓冲区和 [O_DIRECT](https://man7.org/linux/man-pages/man2/open.2.html)。[3FS e23f2af FuseOps](https://github.com/deepseek-ai/3FS/blob/e23f2af/src/fuse/FuseOps.cc#L1461-L1469) 在该标志下设置直接读。不支持时不会退回缓存读。文件系统类型无法证明该挂载一定属于指定 3FS 集群。单个文件读取也不能证明所有副本可用。显式 `buffered` 可以命中页缓存，仅供本地验证，`lab verify` 默认不接受。
- `timeoutMs` 为 10 到 10000 毫秒且小于整轮超时。每次最多使用剩余轮询时间的一半。内核调用阻塞时只保留一个在途读取，超时后不复用旧成功结果，后续轮询不会无限创建读取。文件缺失、读取失败、摘要错误、超时或上次读取仍在阻塞均使数据路径降级，其他证据仍可读取。
- `readProbe` 独立记录时间、模式和结果，控制器生成 `ReadProbe` 路径，详情只含模式。旧文件的 `dataPathHealthy` 不能覆盖设备异常或独立探针失败，旧文件显式降级也不能被探针恢复。未配置探针时保留旧文件语义，但不会生成独立读取记录。新计数器来源禁止提交探针状态。
- 查看 `threefsrf_collector_read_probe_success`、`threefsrf_collector_budget_expiry_timestamp_seconds` 及就绪状态。预算过期立即停止提供该报告。分析快照仅反映采集时刻，作出新决策前应重新采集有效预算。

## 预算、验证和回滚

- `intervalSeconds` 是每轮完成后的等待时间（1 至 3600），`timeoutSeconds` 为单轮预算（1 至 300），`maxAgeSeconds` 须大于前两项之和，最多 7200。还应考虑节点轮询偏差、测量窗口对齐和控制器策略。网关 1 至 8 个，每连接各命令共享 128 MiB 输入上限。节点 1 至 256 个，最多并行 8 个，单次超时 5 秒、响应上限 128 KiB。全局最多输出 10 万条 Target 映射，仍受 v1 响应大小限制。大集群部署前验证双轮采集时间、Gateway 的 RPC 限流、内存和传输大小。
- 每个实例只运行一个采集循环，HTTP 仅读取已发布结果，最大连接数 32。关键输入失败时撤销缓存，数据接口和 `/readyz` 返回 503，`/healthz` 仅检查服务存活。查看结构化日志及 `threefsrf_collector_attempts_total`、`threefsrf_collector_failures_total`、`threefsrf_collector_duration_seconds` 和 `threefsrf_collector_age_seconds`。内核阻塞读取无法由 Go 强行中断，过期缓存仍失效，异常时检查驱动并由服务管理器限时重启。
- 在仓库根运行下列验证。集成测试在本机回环网络启临时 TLS 服务，使用动态证书、Gateway 夹具和临时 sysfs 文件。测试结束自动关闭服务并清理文件。真实 Linux 驱动、3FS CLI、ClickHouse、硬件和生产流量需单独验证。参见[隔离 Lab 流程](../../test/lab/README.md)。

```sh
go test -count=1 ./internal/collector ./internal/provider/{admin,telemetry} ./internal/parser/targets
go test -race -tags=integration -count=1 ./internal/collector
```

集成测试使用缓冲模式、临时探针文件和本机 mTLS 计量服务，覆盖重启、错误摘要、权限拒绝、重定向、计数器重置、链版本冲突和恢复后重新采集。没有执行真实 Linux 3FS FUSE 直接读。现场运行 `3fsrctl lab verify --input "$SNAPSHOT" --release "$RELEASE" --require-recovery` 前应确认存在正在进行的实测同步和至少两轮节点速率采样。

升级先更新控制器和 CLI，再部署聚合进程。旧严格解码器可能拒绝设备 `nodeId`、`observedAt` 和 `readProbe`。回退时先恢复原 `telemetrySecretRef` 或停用该可选来源，再停用聚合和节点服务并回收探针文件访问权、独立证书和数据库只读授权。仅回退实测接入时删除 `recoveryEndpoint`、`dataPathProbe`，按需恢复 `recoveryFile` 后重启。没有新增数据库表、CRD、控制器 RBAC 或 3FS 写接口。新版管理采集将 DiskIndex 纳入拓扑指纹，拒绝负值、超出 uint32 或同一 Target 的冲突映射。旧快照格式未变，升级或回退后请重新采集并复核计划，避免跨版本直接比较指纹。
