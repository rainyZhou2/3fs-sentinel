# 共享 Target 流量和恢复进度

这两项能力沿用现有只读采集入口。先在隔离集群运行观察模式，核对采集器的原始记录、快照中的 `metricWindows` 与 `recoveryTasks`、模拟结果中的 `limitations`。下文的 ID、指标名、时间与数值是合成测试输入。已在[单机 ClickHouse 25.8.16.34](../clickhouse/README.md) 上验证合成计数器。目标集群的标签、恢复记录、服务端版本兼容性与预估精度仍需实测。

## 同一 Target 上的多条 Chain

在 `StorageCluster.spec.clickHouse.configMapRef` 指向的 ConfigMap 中设置 `config.json`。继续使用现有只读 DSN Secret。数据源和标签命名空间必须限定到当前集群，不能跨集群复用同一个 tag。

```json
{
  "readMetric": "read_bytes",
  "writeMetric": "write_bytes",
  "targetAliases": {"io-a-0":"a","io-a-1":"a","io-a-total":"a"},
  "expectedInstanceHashes": {
    "io-a-0":["b1b045f84794a7081f91052c68744c717b27018bf07bbce32fc1f4eb1e58aa91"],
    "io-a-1":["b1b045f84794a7081f91052c68744c717b27018bf07bbce32fc1f4eb1e58aa91"],
    "io-a-total":["b1b045f84794a7081f91052c68744c717b27018bf07bbce32fc1f4eb1e58aa91"]
  },
  "tagChains": {"io-a-0":"0","io-a-1":"1"},
  "window": 1800000000000,
  "maxGap": 60000000000,
  "maxRows": 1000000,
  "timeout": 20000000000
}
```

- 只有已核实的累积读写字节计数器可用。每个 tag 先映射到 Target，再按可选的 `tagChains[tag]` 映射到 Chain。未指定 Chain 的 tag 提供**独立实测总量**。多个 tag 或实例归到同一范围时，其计数必须互不重叠。旧的 `targetChains[targetId]` 仍可绑定单链。同一个 Target 禁止混用两种映射。
- 固定只读 SQL 绑定指标、tag 集合和 UTC 时间窗。时长配置单位为纳秒。`target-io-v2` 查询包含起点和终点，窗口长度必须为整秒，对齐间隔取 `min(60, floor(maxGap / 1 秒))` 秒，终点为 Unix 秒向下对齐到该间隔的 UTC 时刻。与恢复采集端使用相同的 `alignmentSeconds` 和窗口长度。单轮查询固定同一窗口，整轮重试跨界时重新采集全部来源，禁止沿用上一窗口的部分结果。每个实例的两个方向都必须准确命中两个端点，增量除以完整窗口秒数得到 B/s。相邻不重叠区间共享一个端点，前窗的终值即后窗的初值。只有近似覆盖时，缺失记录给出同一 tag、同一方向各实例采样跨度的交集长度和首尾缺口。缺口内字节误差未知，不插值、不放宽对账容差。实例键由 host、instance、mount_name、io、uid、pod、thread、statusCode 组成，每个 tag 下的每个实例都应同时提供读写。一个实例缺写时，其他实例的写不能补齐。方向分别上报且实例键不同的数据源需先在上游按真实身份配对。负数、回退、重复时间、缺少读或写、采样不足和超过最大间隔都会使该范围不可用。内联配置最多 10 万个映射、100 万行、512 MiB 读取、128 MiB 结果、120 秒超时，超限采集失败。tag 排序后分批以标量参数绑定，每批最多 2,048 个 tag，转义长度预算 128 KiB，最多 128 批。各批均分行数和字节上限，共用一个总超时。热点批次超限会使采集失败，需根据真实计数器分布预先验证容量。
- 可在 `telemetrySecretRef` 的 v1 响应或 `topologyConfigMapRef` 的 `topology.json` 中提供下列 `metrics` 行。容量与后台流量归物理 Target，每个字段只允许一个来源。生产读写、独立后台读写和恢复负载必须互斥。零值只在实测为零时提供。

```json
{
  "targetId":"a",
  "windowStart":"2027-01-15T07:30:00Z",
  "windowEnd":"2027-01-15T08:00:00Z",
  "schemaVersion":"3fs-counters-v1",
  "aggregation":"counter_delta_per_second_sum",
  "backgroundReadBps":0,
  "backgroundWriteBps":0,
  "safeReadBps":100,
  "safeWriteBps":100
}
```

### 实例清单与兼容性

`expectedInstanceHashes` 需要覆盖每个 tag，每项是按字典序升序排列、去重且非空的小写十六进制 SHA-256 列表。输入字节是只读查询中 `toJSONString([host, instance, mount_name, io, uid, pod, thread, statusCode])` 的原始输出，不含换行。示例摘要对应 UTF-8 字符串 `["","one","","","","","",""]`。生产清单必须按独立可信的预期实例来源建立，在隔离环境核对序列化结果，禁止根据本轮返回结果反推全集。不要在配置中写入真实凭据或敏感原始标识。

每轮比较两个方向各自的完整实例集合。漏报、增加或替换实例都会使相关范围降级。系统将查询版本、读写指标名及按 tag 排序的 Target、Chain 和清单内容计算为 SHA-256 版本，保存在位置及可观测路径的 `quality.rawReference` 中。分片方式不影响版本。合法缩容时先核实新清单、更新配置并等待新拓扑下的完整窗口。保留对应版本和原始记录供复核，系统无法发现清单本身遗漏的未上报实例。

升级时先部署新读取端，再更新具名配置。未提供实例清单的旧配置仍可读取，采集结果会标记 `unverified instance inventory`，位置读写未知，禁止推导精确总量。旧快照可读取并用于历史诊断，`target-io-v1` 缺少精确边界和清单证明，无法参与新版精确评分、位置覆盖和现场验收。重放旧算法需保留匹配版本的离线工具。回滚前恢复旧配置和分片，停用依赖完整计量的建议和审批。无需数据库迁移。

快照按管理面确认的成员核对各位置的最新窗口。窗口、聚合方式和 Schema 必须相同。覆盖全部 Chain 时可省去独立总量，系统按 Chain ID 排序累加，派生行标记 `sum-chain-io-v1`。提供总量时读、写分别核对，允许相对浮点舍入差 `1e-12`。只有部分位置时必须另有独立总量，分项之和不得超过总量。缺少的共享位置保持未知，不按链数均摊。将同一份 Target 写流量复制到每个位置、在多个位置重复声明容量等输入会阻止可行性结论。

## 全量位置的 ClickHouse 分片采集

单个 ConfigMap 容不下映射，或计数器超过旧版总行数时，可以显式启用分片。继续读取同一集群的 `3fs.counters`。本功能依赖上游已经能分辨 Chain 和 Target 的计数器。只有物理设备总量时，无法推算各位置流量。先核对路由、指标意义、采样频率、实例全集和 tag 的有效期，尤其要避免迁移后复用旧 tag。

### 离线生成配置

准备 UTF-8 文件 `inventory.json`，只提供已核实的映射。以下输入仅用于验证格式。把内联配置中的 `maxRows` 换成显式的 `maxTotalRows`，沿用原来的计数器名、纳秒时长和映射。不要包含 DSN、凭证或其他私密标签。

```json
{
  "readMetric": "read_bytes",
  "writeMetric": "write_bytes",
  "targetAliases": {"io-a-0":"a","io-a-1":"a"},
  "expectedInstanceHashes": {
    "io-a-0":["b1b045f84794a7081f91052c68744c717b27018bf07bbce32fc1f4eb1e58aa91"],
    "io-a-1":["b1b045f84794a7081f91052c68744c717b27018bf07bbce32fc1f4eb1e58aa91"]
  },
  "tagChains": {"io-a-0":"0","io-a-1":"1"},
  "window": 1800000000000,
  "maxGap": 60000000000,
  "queryMode": "upstream",
  "maxReadRows": 24000000,
  "maxTotalRows": 18600000,
  "maxConcurrent": 4,
  "timeout": 90000000000
}
```

在仓库根目录运行以下命令。输出目录必须尚未存在。工具只写本地文件，失败时丢弃不完整的输出目录。

```sh
go run ./test/evidence ./counter-config < inventory.json
```

1. 工具按 tag 排序、验证映射和查询分批上限，输出 `3fsrf-tags-*.json`，最后写 `config.json`。每个分片接近 768 KiB 时切分。分片的键是 tag，值包含 `targetId`、可选的 `chainId` 和该 tag 的 `expectedInstanceHashes` 数组。省略 `chainId` 只用于独立实测总量。根配置中的 `tagShards` 列出同命名空间 ConfigMap 的 `name` 和小写十六进制 `sha256`。根配置禁止混入内联映射和旧行数预算。
2. 先更新所有读取端，再按正常发布流程将每个分片文件原样作为独立 ConfigMap 的 `tags.json`，对象名取文件名去掉 `.json`。不要重新排版或追加换行。建议使用不可变 ConfigMap。单片最多 1 MiB，1 至 128 片，合计最多 64 MiB、50 万个唯一 tag。离线输入也最多 64 MiB。跨片重复 tag、缺片、摘要错误、非法字段、越界或无读取权限都会阻止该轮采集。
3. 在 Helm `rbac.configMapNames` 中按名称允许读取根配置与所有分片，保留其他必需对象，核对 Chart 的总数限制。沿用只读 DSN Secret。最后更新 `spec.clickHouse.configMapRef` 指向的根配置 `config.json`。控制器只按名称 Get，按配置顺序读取并校验分片，无需 List 或 Watch 权限。摘要防止混读不同内容，根配置的写权限仍需受控。
4. 在隔离集群观察一次完整周期，导出快照后运行 `3fsrctl doctor --input "$SNAPSHOT"`，核对 `PositionCoverage`、窗口、总量与设备容量。检查 `missingData` 的配置来源和字段。核对清单版本，确认每个预期实例、窗口和方向都能覆盖。
5. 回滚时先恢复旧根配置及其读取授权，确认新一轮采集成功后再撤销未使用的分片授权，最后按需回退读取端。旧版严格解码器会拒绝分片字段。没有新增 3FS 写操作、数据库迁移或 CRD 字段。

### 上游原表预检与切换

[3FS e23f2af](https://github.com/deepseek-ai/3FS/blob/e23f2af/deploy/sql/3fs-monitor.sql#L3-L22) 的 MergeTree 以指标、host、pod、instance 和时间排序。tag 不在索引中。对这种布局，在分片清单中显式设置 `queryMode: upstream`。运行前用受控配置文件中的只读账号执行[固定预检 SQL](preflight.sql)，传入实际的指标名和同一 UTC 窗口的 Unix 秒。以下参数对应[全量夹具](../clickhouse/scale.sql)，仅在隔离实例中使用。

```sh
clickhouse-client --config-file "$CH_READER_CONFIG" --param_read_metric=reads --param_write_metric=writes \
  --param_start=1767223860 --param_end=1767225660 < test/evidence/preflight.sql > estimate.tsv
go run ./test/evidence -preflight estimate.tsv < inventory.json
```

[EXPLAIN ESTIMATE](https://clickhouse.com/docs/sql-reference/statements/explain#explain-estimate) 按指标和时间估算待读取的分区部件、行数、索引块，不假定 tag 能裁剪索引。第二条命令只在本地校验清单和单行 TSV。估算为空、表名不符或表行数加 tag 数超过读取预算时返回非零。预检只检查读取行数，不能校验输入 TSV 的来源、窗口、实际数据分布或结果完整性。保留同轮参数和输出，分别用高峰窗口、跨日窗口和回填期复测。读取量过大时，缩短所有来源的共同窗口，或由管理员准备可按 tag 裁剪的投影并验证分批查询。采集器不自动切换模式、扩容预算或创建数据库对象。

`upstream` 将已验证的 tag 作为单次查询的外部表传递，在服务端限定选择范围，以原生排序流式读取整个窗口。只需对 `3fs.counters` 的查询列有 SELECT 权限。实测使用原生协议。每轮一条数据查询，最多两个服务端线程，单查询内存上限 512 MiB，tag 集合最多 50 万条、128 MiB。单轮服务端读取上限 16 GiB，结果和客户端解码各限 8 GiB。客户端最多保留 1,048,576 个实例序列，键的合计字节数上限 128 MiB，每个实例键最多 2,048 字节。读写两方向分别占一个序列。多个实例或长标签可能先触发序列或字节限制。

`maxTotalRows` 限制返回行数，`maxReadRows` 限制扫描行数。分片配置各自最多 64,000,000 行。未设置或为 0 的 `maxReadRows` 继承 `maxTotalRows`，内联配置继承 `maxRows` 且最多 1,000,000 行。30 万个位置、单实例、30 分钟窗口、每分钟各采一次读写，预计返回 1,860 万行。上游原表预算还需包含 30 万行外部表开销。额外实例、无关 tag、索引粒度和迟到回填会增加实际读取。用只读试采核对采样数、读取与结果字节、服务端资源、最慢耗时及缺失情况。

先升级所有读取端，保留原有分片和凭证，最后切换根配置。回退读取端前先恢复旧根配置，移除 `queryMode` 和 `maxReadRows`，并确认旧版所需的 tag 索引和预算仍满足采集要求。旧配置如对上游原表无法裁剪，回退期间保留降级状态，暂停依赖完整证据的建议。无需数据库迁移、DDL 或新增授权。

### 旧分批模式预算

未设置 `queryMode` 或显式使用 `batched` 时保留既有分批模式。映射分片和 SQL 批次相互独立。查询按全局 tag 排序切分，沿用每批 2,048 个 tag 和 128 KiB 转义长度的限制。最多 512 批，按批数向下取整均分下表预算，再取单批上限。所有批次共享一个窗口与总超时，受上层采集截止时间约束。`maxConcurrent` 省略或为 0 时串行，最多 16 个并发查询。建议在隔离环境从较低并发开始验证。

| 分片模式 | 每次采集的预算 | 单批上限 |
|---|---:|---:|
| 返回行数与扫描行数 | `maxTotalRows` 和 `maxReadRows` 各 1 至 64,000,000 | 各 1,000,000 |
| 服务端读取字节设置 | 16 GiB | 512 MiB |
| 服务端结果与客户端解码字节 | 8 GiB | 128 MiB |
| 实例序列 | 按批次释放 | 65,536 个唯一的 tag、实例、指标组合，实例键最多 2,048 字节 |

30 万个短 tag、每个位置一个实例、每分钟一次读写采样、30 分钟窗口，预计返回 1,860 万行。147 批时，2,400 万行预算分到每批为 163,265 行，满批预计返回 126,976 行。服务端可能读取更多行。上线前确认服务端能按指标、tag 和时间裁剪读取范围，检查实际读行数、结果字节、最慢批次及总体截止时间。无法裁剪时，反复全表扫描会超预算。按实际行宽、实例数、采样密度和最热批次校准，不能依靠均值推断可行性。

两种模式都指定读取、排序、结果和超时溢出时抛错。服务端设置按各查询分配，[ClickHouse 的查询限制](https://clickhouse.com/docs/concepts/features/configuration/settings/query-complexity)可能按服务器生效且在处理数据块后检查。分布式查询需另行核实底层节点的限制与失败策略。客户端逐批检查返回行数和解码量，每行按三个字符串的字节数加 16 字节计。查询失败或超预算时取消同轮其余查询，丢弃该次 ClickHouse 结果。正常返回但缺少样本、计数器重置或窗口断档时，对应范围的读写保持未知，并标记不完整。仅当已绑定实例清单且该 tag 在本窗口内完全没有样本时，缺失原因标记为 `no counter samples for tag in window`。单实例缺一个方向、负数或重置均不会获得这个标记。缺失项的 `observedAt` 绑定窗口终点。跨批同一位置按 tag 和实例顺序求和，所有批次完成后再发布。固定窗口不保证数据库跨查询原子一致，需核对迟到数据和历史回填。

[独立全量基准](../scale/README.md#全量位置采集)覆盖配置分片、采集器、快照写入回读及位置覆盖检查。[单机 SQL 集成测试](../clickhouse/README.md)使用真实服务端核对按 tag 索引的 147 批与上游原表单次读取，两者各验证 1,860 万行计数器、逐位置结果和故障拒绝。部署环境的扫描范围、网络吞吐、权限和时间预算需单独验证。

## 在线发现正在同步的任务

在现有 mTLS GET 返回的 v1 报告中增加 `recoveryProgress` 和 `recoveryPaths`。它们是 **3FSRF 归一化输入契约**，需由接入方从经过核实的同步进度和路径测量中导出。[聚合采集器](../../deploy/collector/README.md)可以读取受控的恢复记录，另将 e23f2af 原生剩余操作数输出为独立指标。该计数不能替代剩余字节测量。现有 `admin_cli` 的 Syncing 状态只足以确认同步活动，无法证明源端、剩余字节和路径。

```json
{
  "version":"v1",
  "clusterId":"lab",
  "observedAt":"2027-01-15T08:00:00Z",
  "recoveryProgress":[{
    "id":"job",
    "chainId":"0",
    "chainVersion":"1",
    "sourceTargetId":"a",
    "destinationTargetId":"b",
    "networkPathId":"p",
    "totalBytes":100,
    "completedBytes":90
  }],
  "recoveryPaths":[{
    "id":"p",
    "targetIds":["a","b"],
    "windowStart":"2027-01-15T07:30:00Z",
    "windowEnd":"2027-01-15T08:00:00Z",
    "productionBps":20,
    "safeCapacityBps":100
  }]
}
```

1. 每次报告列出全部在途任务。使用稳定唯一的任务 ID，重新开始的同步使用新 ID。两个无符号 64 位字节计数必须来自同一次同步、同一次观测。已完成字节不能大于总量。两者齐全时以整数相减，不使用 SSD 容量或已用空间推断。可选 `policyLimitBps` 以 B/s 限制该任务。不要在同一报告混用旧的 `recoveries` 与进度列表。
2. 每个共享瓶颈仅提供一个路径 ID 和一份测量。路径须包含两端 Target，生产用量不含恢复流量。窗口与端点生产流量窗口一致。路径单独测量的安全容量只计一次。旧任务仍支持容量上下界。缺失、过期、预算耗尽、同一路径预算冲突或其他同步活动无法测量时，不输出确定的联合恢复时间。
3. 管理面必须确认同一版本 Chain 中存在 Serving 源端和 Syncing 目标端。快照保存来源、版本、观测时间、窗口和原始字节计数。模拟和离线分析重新验证绑定。拓扑冲突或缺少任务时查看 `missingData`。手工添加的模拟负载与静态配置不能声明在线采集的 `evidence`。
4. 响应上限 16 MiB、超时 10 秒。进度和路径各最多 1024 条，每条路径 2 到 4096 个不同端点。进度及路径 ID 限 128 字节。分析还受策略并发上限约束。报告不合法时遥测源整体降级，保留其他可用管理证据。

## 回归与回滚

```sh
go test -count=1 ./internal/provider/{clickhouse,telemetry,hardware} ./internal/model ./internal/snapshot ./internal/simulator ./internal/optimizer ./test/scale
go test -race -count=1 ./internal/provider/{clickhouse,telemetry,hardware} ./internal/model ./internal/snapshot ./internal/simulator ./internal/optimizer ./test/scale
```

真实联调时核对同一观测窗口内不同 Chain 的计数、独立 Target 总量和路径用量。导出快照后执行 `3fsrctl recovery estimate target b --input "$SNAPSHOT"`，与同一次任务实际完成时间比较。仅通过本地夹具无法证明采集覆盖或模型准确度。

遥测进度字段均为可选项，无数据库、CRD、权限或 3FS 写操作变更。升级时先部署支持新字段的读取端，再启用标签映射和新报告。模拟器版本变化后重新采集、模拟和审批。回滚前停用新报告字段，恢复旧映射并保留旧版可读的快照。严格解码器可能拒绝带新字段的配置、报告和快照，避免新旧版本共用写入目录。
