# Web Console 与只读查询 API v1

Controller 将页面、样式和脚本编入同一个二进制。使用浏览器信任的 HTTPS 地址打开 `/console/`，输入 `StorageCluster.spec.clusterID` 和 Controller 查询令牌。页面只向同源接口发送 Bearer 请求。页面不写入 Cookie 或浏览器存储，退出、离开或重新加载后需要再次连接。

**访问边界** 默认关闭。只有按 [Helm 安装说明](../../deploy/charts/3fsrf/README.md) 启用 `api.enableExport` 后才注册控制台和以下 v1 路由。启用时，无数据的登录页面及静态资源可以匿名读取。数据接口沿用已有 Bearer 权限和并发限制。该令牌同时允许导出快照与分析，访问范围覆盖服务命名空间内的集群，集群 ID 仅用于选择数据。请将网络访问与令牌发放限制在允许导出的人员范围内。关闭该开关并按既有流程更新 Controller 即可一并关闭控制台、新查询及两种导出。无数据库、CRD 或 RBAC 迁移。

![合成集群的控制台概览](overview.png)

## 一次排查

1. 从概览的风险分布进入链风险，按严重程度筛选。风险链数按链 ID 去重，风险项数逐条累计，一条链可有多项风险。
2. 点击复制链 ID 查看有序 Target 和链表版本。也可以从节点进入 Target 列表，再查看引用它的链。服务位置指标覆盖率以处于 Serving 状态的链位置为分母，分子要求位置指标与 Target 总量可用并且窗口对齐。
3. 查看恢复任务中的有效带宽、时间区间和限制。未知值保留为未知。缺少对应任务的同步目标另计。
4. 在节点行选择“模拟维护”，或在“影响模拟”输入故障资源 ID。页面展示阶段、策略检查、受影响的链与剩余服务数。重新加入需要后续实际观测。模拟只读取快照，不持久化分析、不创建或审批计划、不修改 3FS。
5. “维护计划”使用现有 `GET /plans/{name}`，按命名空间内资源名读取最新状态。其时间和集群范围独立于固定的快照，请核对分析哈希。使用 [复核流程](../review/README.md) 检查完整分析。

## 请求与响应

以下路径均为 `GET /api/v1/` 下的资源。只通过请求头提供 `Authorization: Bearer <token>`。首次请求 `overview?cluster=ID`，其余请求带上同一 `cluster` 和返回的 `meta.snapshotHash` 作为 `hash`。可传 `policyHash=meta.policyHash` 防止策略变更后混读。页面自动传这两个哈希。点击“刷新快照”时重新读取最新概览。历史快照用查询时的观测策略分析。

| 路径 | 附加参数 | 返回内容 |
|---|---|---|
| `overview` | 可选 `hash` | 节点、Target、链、链表计数，状态分布，服务位置覆盖率，路径、风险分组与恢复摘要 |
| `nodes` | 列表参数 | 节点 ID、角色、心跳、机架、网络域、Target 数、配置版本 |
| `targets` | `id`、`node`、`state` | 归属、物理设备、归一化状态、原始公开与本地状态、链数量、流量指标问题 |
| `chains` | `id`、`target`、`table=ID@版本` | 版本、有序成员和一一对应的状态、关联链表版本 |
| `tables` | 列表参数 | 链表 ID、版本、完整性和成员数 |
| `risks` | `chain`、`reason`、`severity=critical` 或 `warning` | 逐项链风险、证据与限制 |
| `recoveries` | 列表参数 | 源与目的 Target、网络路径、待同步字节数（十进制字符串或 null）、带宽和恢复时间估计，超预算时返回 `unavailable` |
| `simulate` | 必填 `action` 和 `id`，可选 `limit` 和 `offset` | 基线和候选风险链数、影响范围、检查结果、维护阶段及 `impacts` 分页 |

- 列表支持 `q`（区分大小写的 ID 子串）、`offset`（从 0 开始的非负整数）和 `limit`（默认 25，范围 1–100）。`id` 精确匹配，与 `q` 互斥。`state` 可取 Serving、Syncing、Offline、Unknown。筛选条件同时生效。禁止重复参数、空参数和未声明参数。
- 列表结果为 `data.items`、`data.total`、`data.offset` 和 `data.limit`。按照不可变快照中各节的键顺序或分析器的确定性链顺序分页。查找结束时返回空数组。每次查询重新校验快照清单、内容哈希和数据段，构建本次查询需要的索引。保留期结束后，原哈希可能不可读。
- 模拟支持单个动作 `EvaluateMaintenance`、`FailNode`、`FailSSD`、`FailRack` 或 `FailNetworkDomain`。节点维护使用节点 ID。仅对最新、完整、版本可确认且未过期的基线执行，结束时重新检查快照和策略。模拟结果翻页会重新计算。模拟结论限于模型，`chunkLevelVerified` 始终为 false。
- `meta` 含集群 ID、快照哈希、配置版本、策略名与哈希、观测时间、服务器时间、年龄（秒）、有效截止时间、采集完整性、当前版本和模拟可用性。时刻使用 RFC 3339。对照 `X-3fsrf-Leader`、`X-3fsrf-Age-Seconds` 和 `X-3fsrf-Stale` 查看服务副本和数据年龄。过期、历史或采集降级数据可供查看。控制器缓存反映各副本最后观察到的状态，不保证跨资源原子视图。
- 每副本与其他受保护接口共享两个并发名额。请求上下文预算 30 秒，同步文件读取与建图阶段结束后检查取消。查询串上限 4096 字节，单个值最多 512 字节，集群 ID 最长 128 个字符。在线查询快照的各节合计限 256 MiB 和 100 万行，响应上限 4 MiB。大规模分析请使用离线工具。

| HTTP 状态 | `error` 与处置 |
|---|---|
| 400 | `invalid_query`，检查参数格式与组合 |
| 401 / 403 | `unauthorized` 或 `forbidden`，重新确认凭据 |
| 404 | `cluster_unavailable` 或 `snapshot_unavailable`，检查集群、策略、快照保留与完整性。未启用时路由不存在 |
| 409 | `baseline_unavailable`、`baseline_changed`、`policy_changed` 或 `invalid_policy`，核对策略并刷新快照 |
| 413 | `query_too_large` 或 `response_too_large`，改用离线分析或缩小页大小 |
| 422 | `analysis_unavailable`，核对资源、证据和恢复预算 |
| 429 | `busy`，稍后再试 |
| 500 / 503 / 504 | `encoding_failed`、`cluster_unavailable` 或 `query_timeout`，检查 Controller 和存储状态 |

## 回归测试

```sh
go test -count=1 -race ./internal/httpserver
node --check internal/httpserver/console/console.js
go test -count=1 -tags=browser ./test/console
```

浏览器测试单独启用。需要本机允许回环监听、Node.js、可由 Node 加载的 Playwright 和 Chromium。可通过 `NODE_PATH` 指向现有依赖目录，`CHROMIUM_PATH` 指定已有浏览器可执行文件，`CONSOLE_SCREENSHOTS` 指定已有截图输出目录。浏览器和 Node 仅用于测试，不进入 Controller 构建或运行镜像。

测试使用临时 HTTPS 服务、临时 Artifact 目录、一次性随机凭据及 16 节点、480 条复制链的合成数据。仅测试浏览器上下文信任临时自签名证书。测试覆盖拒绝错误令牌、刷新中切页、移动端布局、拓扑查询、分页、风险筛选、恢复、维护模拟、安全显示计划字段及退出清理。计划状态由测试回调提供。测试结束时关闭浏览器和服务，Go 清理临时目录。该测试未连接 Kubernetes 或实际 3FS。
