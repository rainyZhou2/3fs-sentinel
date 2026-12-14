# 共享 Target 流量和恢复进度

这两项能力沿用现有只读采集入口。先在隔离集群运行观察模式，核对采集器的原始记录、快照中的 `metricWindows` 与 `recoveryTasks`、模拟结果中的 `limitations`。下文的 ID、指标名、时间与数值是合成测试输入。未验证真实集群的标签、恢复记录、ClickHouse 服务器版本或预估精度。

## 同一 Target 上的多条 Chain

在 `StorageCluster.spec.clickHouse.configMapRef` 指向的 ConfigMap 中设置 `config.json`。继续使用现有只读 DSN Secret。数据源和标签命名空间必须限定到当前集群，不能跨集群复用同一个 tag。

```json
{
  "readMetric": "read_bytes",
  "writeMetric": "write_bytes",
  "targetAliases": {"io-a-0":"a","io-a-1":"a","io-a-total":"a"},
  "tagChains": {"io-a-0":"0","io-a-1":"1"},
  "window": 1800000000000,
  "maxGap": 60000000000,
  "maxRows": 1000000,
  "timeout": 20000000000
}
```

- 只有已核实的累积读写字节计数器可用。每个 tag 先映射到 Target，再按可选的 `tagChains[tag]` 映射到 Chain。未指定 Chain 的 tag 提供**独立实测总量**。多个 tag 或实例归到同一范围时，其计数必须互不重叠。旧的 `targetChains[targetId]` 仍可绑定单链。同一个 Target 禁止混用两种映射。
- 固定只读 SQL 绑定指标、tag 集合和 UTC 时间窗。时长配置单位为纳秒。查询窗口左闭右开，终点按 `min(1 分钟, maxGap)` 向下取整。每个实例按有效采样跨度将增量换算为 B/s。负数、回退、重复时间、缺少读或写、采样不足和超过最大间隔都会使该范围不可用。最多 10 万个映射、100 万行、512 MiB 读取、128 MiB 结果、120 秒超时，超限采集失败。tag 排序后分批以标量参数绑定，每批最多 2,048 个 tag，转义长度预算 128 KiB，最多 128 批。各批均分行数和字节上限，共用一个总超时。热点批次超限会使采集失败，需根据真实计数器分布预先验证容量。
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

快照按管理面确认的成员核对各位置的最新窗口。窗口、聚合方式和 Schema 必须相同。覆盖全部 Chain 时可省去独立总量，系统按 Chain ID 排序累加，派生行标记 `sum-chain-io-v1`。提供总量时读、写分别核对，允许相对浮点舍入差 `1e-12`。只有部分位置时必须另有独立总量，分项之和不得超过总量。缺少的共享位置保持未知，不按链数均摊。将同一份 Target 写流量复制到每个位置、在多个位置重复声明容量等输入会阻止可行性结论。

## 在线发现正在同步的任务

在现有 mTLS GET 返回的 v1 报告中增加 `recoveryProgress` 和 `recoveryPaths`。它们是 **3FSRF 归一化输入契约**，需由接入方从经过核实的同步进度和路径测量中导出。系统未假设任何 3FS 原生计数器名称。现有 `admin_cli` 的 Syncing 状态只足以确认同步活动，无法证明源端、剩余字节和路径。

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

新增字段均为可选项，无数据库、CRD、权限或 3FS 写操作变更。升级时先部署支持新字段的读取端，再启用标签映射和新报告。模拟器版本变化后重新采集、模拟和审批。回滚前停用新报告字段，恢复旧映射并保留旧版可读的快照。严格解码器可能拒绝带新字段的配置、报告和快照，避免新旧版本共用写入目录。
