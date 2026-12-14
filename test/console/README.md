# Web Console 与只读查询 API v1

Controller 将页面、样式和脚本编入同一个二进制。使用浏览器信任的 HTTPS 地址打开 `/console/`，输入 `StorageCluster.spec.clusterID` 和 Controller 查询令牌。页面只向同源接口发送 Bearer 请求。页面不写入 Cookie 或浏览器存储，退出、离开或重新加载后需要再次连接。

**访问边界** 默认关闭。[Helm](../../deploy/charts/3fsrf/README.md) 中设置 `api.enableConsole=true` 可单独开放查询。旧 `api.enableExport=true` 仍开启查询和导出。两个开关都关闭后移除控制台与列表。无数据的登录页面与静态资源允许匿名访问。

| 身份 | 授权范围 |
|---|---|
| `api.summaryTokenSecret` | 仅 `api.readCluster` 的概览 |
| `api.viewerTokenSecret` | 同一集群的概览、保留快照目录、趋势、详细拓扑和只读模拟，不能读取计划、排批或导出工件 |
| `api.tokenSecret` | 命名空间查询、计划、排批草案与复核。完整快照与分析的下载还需开启导出 |
| Kubernetes 提交与审批身份 | 独立权限与准入证明，任何 HTTP 令牌都不能批准或执行变更 |

两个受限令牌可独立启用，必须使用不同的 Secret，均需指定 `api.readCluster`。更改凭据后滚动重启，回退时先撤销受限令牌并移除相应配置。访问日志记录路由模板与角色，令牌不入日志。共享令牌无法区分持有它的具体人员。

![合成集群的控制台概览](overview.png)

## 一次排查

1. 从概览的风险分布进入链风险，按严重程度筛选。风险链数按链 ID 去重，风险项数逐条累计，一条链可有多项风险。
2. 点击复制链 ID 查看有序 Target 和链表版本。也可以从节点进入 Target 列表，再查看引用它的链。服务位置指标覆盖率以处于 Serving 状态的链位置为分母，分子要求位置指标与 Target 总量可用并且窗口对齐。
3. 查看恢复任务中的有效带宽、时间区间和限制。未知值保留为未知。缺少对应任务的同步目标另计。
4. 在节点行选择“模拟维护”，或在“影响模拟”输入故障资源 ID。页面展示阶段、策略检查、受影响的链与剩余服务数。重新加入需要后续实际观测。模拟只读取快照，不持久化分析、不创建或审批计划、不修改 3FS。
5. “维护计划”使用现有 `GET /plans/{name}`，按命名空间内资源名读取最新状态。其时间和集群范围独立于固定的快照，请核对分析哈希。使用 [复核流程](../review/README.md) 检查完整分析。

## 维护评审

在“趋势与作业”按采集完成时间浏览同集群保留快照，选择较早快照作为对照。从作业的链表、受影响的链或设备都可定位到 Target。点击节点进入维护评估，点击设备进入故障模拟。目录列出当前尚存的文件，不续期也不固定保留。单次读取最多扫描 16,384 个目录项，每份清单最多 64 KiB。条目按创建时间降序、同一时刻按摘要升序排列。目录只检查清单和分段长度，打开时另校验数据。并发清理可使后续读取失败。保留要求见[容量与引用](../../docs/capacity.md)。

在“影响模拟”选择批次维护，输入逗号分隔的节点，可附加一个额外故障节点。点击“排批与比较”查看拆分原因、不可行阶段、额外失效、角色候选、负载以及未评估的节点。在线最多 8 个节点、16 次排批推演、4,096 条角色冲突，详情仅展示每个受阻节点前 12 条。更大范围或后续分页用 [CLI](../maintenance/README.md) 的 `--role-limit` 与 `--role-offset`。重排只比较现有成员，不授权迁移。

从列表打开计划时核对命名空间、名称、UID 和分析摘要，变化时重新选择。审批前用 `GET /api/v1/plans/{name}/assessment?uid=...&hash=...` 查看绑定的阶段与检查。过期、输入变化或已经审批时返回 409。批准后用同一身份参数访问 `/rejoin` 复核新观测。新旧观测时间字段为 `beforeObservedAt`、`afterObservedAt`，早期响应没有时显示未记录。持久保存与重放使用 [review-rejoin 和 inspect-rejoin](../maintenance/batches.md)。

“按当前快照重新排批”刷新同集群基线，并列展示旧新快照、策略、节点及审批状态。生成草案要求已绑定就绪的观测策略，服务端重新排批、核对完整排批摘要并独立推演选中批次。草案使用 `metadata.generateName`，适用于创建新对象。下载后按组织权限单独提交，对新对象重新审批。策略或快照变化后请重新生成。浏览器不会更新 Kubernetes 或 3FS。

## 计划与性能检查

`GET /api/v1/plans` 使用独立的命名空间分页，参数 limit 为 1–100，默认 25，下一页原样传回 continue。列表直接读取 Kubernetes，返回 resourceVersion，继续令牌失效后从第一页重查。计划详情显示基线与当前快照、策略的差异及观测、审批和状态条件的时间。分批审批与恢复检查见[批次复核](../maintenance/batches.md)。

`go test -mod=readonly -run '^$' -bench '^BenchmarkConsolePages$' -benchtime=1x -count=1 -v ./test/scale` 使用本机文件、单并发、128 节点、10 万链、30 万位置、5000 个作业。记录冷读和连续 20 个热分页（各 25 条），P95 取第 19 个顺序统计值。累计分配为进程 TotalAlloc 差值，峰值 RSS 包含造数与冷加载。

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
| `trends` | 可选较早的 `before` 快照哈希、`node`、`workload`、`affectedOnly=true`、`offset`、`limit` | 同一查询策略下的[趋势、设备差异和作业投影](../history/README.md)，仅允许同集群且严格递增的采集时间 |
| `snapshots` | 可选 `limit`、`until`（含该时刻，RFC3339）或 `cursor`（与 until 互斥） | `items`、`next`，下一页将 next 原样作为 cursor 进行 URL 编码 |
| `schedule` | `id`、`maxBatch`（1 至 8）、`policyHash`、可选 `secondary` | 受限排批视图。附加完整视图对应的 `scheduleHash` 和从 1 开始计数的 `batch` 后返回该可行批次的未批准 CR |
| `simulate` | 必填 `action` 和 `id`，可选 `limit` 和 `offset` | 基线和候选风险链数、影响范围、检查结果、维护阶段及 `impacts` 分页 |

- 除快照目录外，普通资源列表支持 `q`（区分大小写的 ID 子串）、`offset`（从 0 开始的非负整数）和 `limit`（默认 25，范围 1–100）。`id` 精确匹配，与 `q` 互斥。`state` 可取 Serving、Syncing、Offline、Unknown。筛选条件同时生效。禁止重复参数、空参数和未声明参数。
- 列表结果为 `data.items`、`data.total`、`data.offset` 和 `data.limit`。按照不可变快照中各节的键顺序或分析器的确定性链顺序分页。查找结束时返回空数组。每次查询重新校验快照清单、内容哈希和数据段。主快照的索引复用状态见 `X-3fsrf-Index-Hit`。带 `before` 的趋势查询另返回 `X-3fsrf-Before-Index-Hit`，两者分别取 `true` 或 `false`，复用同一并发加载结果也计为命中。命中后仍逐段流式核验，避免返回已经丢失或改写的证据。保留期结束后，原哈希可能不可读。
- 模拟支持单个动作 `EvaluateMaintenance`、`FailNode`、`FailSSD`、`FailRack` 或 `FailNetworkDomain`。节点维护使用节点 ID。仅对最新、完整、版本可确认且未过期的基线执行，结束时重新检查快照和策略。同一模拟的结果可复用，仍重查最新观测。另支持 `EvaluateMaintenanceBatch`，id 为逗号分隔的节点，secondary 为可选的额外故障节点。模拟结论限于模型，`chunkLevelVerified` 始终为 false。
- `meta` 含集群 ID、快照哈希、配置版本、策略名与哈希、观测时间、服务器时间、年龄（秒）、有效截止时间、采集完整性、当前版本和模拟可用性。时刻使用 RFC 3339。对照 `X-3fsrf-Leader`、`X-3fsrf-Age-Seconds` 和 `X-3fsrf-Stale` 查看服务副本和数据年龄。过期、历史或采集降级数据可供查看。控制器缓存反映各副本最后观察到的状态，不保证跨资源原子视图。
- 每副本两个常规查询名额，模拟、排批、快照目录和趋势共用一个名额，导出另有一个名额。查询上下文预算 30 秒。等待加载、读取 JSONL 分块和解析每行前均检查取消。单次阻塞文件读取、单行解析以及同步建图仍需完成本次调用才能响应取消。查询串上限 4096 字节，单个值最多 512 字节，集群 ID 最长 128 个字符。在线查询快照的各节合计限 256 MiB 和 100 万行，响应上限 4 MiB。大规模分析请使用离线工具。

| HTTP 状态 | `error` 与处置 |
|---|---|
| 400 | `invalid_query`，检查参数格式与组合 |
| 401 / 403 | `unauthorized` 或 `forbidden`，重新确认凭据 |
| 404 | `cluster_unavailable` 或 `snapshot_unavailable`，检查集群、策略、快照保留与完整性。未启用时路由不存在 |
| 503 | `catalogue_unavailable`，检查清单、保留量和存储状态，可用可信摘要查询单份快照 |
| 409 | `baseline_unavailable`、`baseline_changed`、`policy_changed` 或 `invalid_policy`，核对策略并刷新快照 |
| 413 | `query_too_large` 或 `response_too_large`，改用离线分析或缩小页大小 |
| 422 | `analysis_unavailable`，核对资源、证据和恢复预算。`workload_budget_exceeded` 见[作业关联预算](../history/README.md) |
| 429 | `busy`，稍后再试 |
| 500 / 503 / 504 | `encoding_failed`、`cluster_unavailable` 或 `query_timeout`，检查 Controller 和存储状态 |

## 索引容量与指标

每个副本对当前和历史快照分别保留最多两份索引，每类最多 192 MiB。按已验清单的各分段字节之和计费。达到条目或容量上限时，在同类中按最近使用顺序淘汰。单份超过缓存预算但仍在在线查询限额内的快照仅供本次访问。索引从构建完成起有效 2 分钟，访问不续期，核验结束时再次检查期限。另保留一份按模拟输入摘要和索引期限绑定的模拟结果。每次请求仍检查集群、授权、策略和新鲜度。

并发请求可共享同一摘要的解码和建图。每副本至多一个冷加载，最多解码 256 MiB 的分段和 100 万行。命中后的校验独立进行。等待者取消不影响原请求，首次加载者取消时允许其他请求接手一次。预算约束的是已验分段规模。Go 堆、索引展开、模拟、分析中仍被引用的已淘汰数据及其他控制器任务均会影响实际 RSS。上线前须用现场数据测量峰值，不能据此保证 Pod 内存上限。

`/metrics` 复用 Controller 的指标入口。标签只取已知路由、角色、分区或结果，不携带集群、快照或节点 ID。

| 指标 | 含义 |
|---|---|
| `srf_console_request_duration_seconds`、`srf_console_rejections_total` | 按路由及角色统计已接收请求的耗时和名额耗尽时的 429 次数 |
| `srf_console_index_total` | 每份索引的结果，分为命中 `hit`、并发共享 `shared`、重建 `rebuilt`、超预算未缓存 `bypass` 和错误 `error` |
| `srf_console_index_build_duration_seconds` | 分段解码和建图耗时，不含等待加载名额的时间 |
| `srf_console_index_verified_bytes_total` | 完整核验成功的分段字节，含冷载入，不计校验中断的部分读量 |
| `srf_console_index_entries`、`srf_console_index_bytes` | 当前和历史分区内持有的条目与计费字节，过期条目于下次访问该分区时清理 |

缓存只驻留在单个进程内。切换回旧版 Controller 就会清空，旧版仅提供主快照命中标头。无需迁移工件、调整权限或新增配置。

### 混合查询基准

```sh
go test -mod=readonly -run '^$' -bench '^BenchmarkAuditTrendCache$' -benchtime=1x -count=1 -v ./test/scale
go test -mod=readonly -run '^$' -bench '^BenchmarkConcurrentTrendPages$' -benchtime=1x -count=1 -v ./test/scale
```

两条命令均直接调用本地 HTTP 处理器，使用 128 节点、10 万链、30 万位置和 5000 作业的合成数据。通过前移观测时间构造第二份不同摘要的快照，计数窗口相同。每页 25 条。第一条串行运行七次，按链、链、趋势、链、趋势、趋势、链的顺序记录每次请求的命中状态、延迟和进程累计分配增量。第二条同时请求链、Target 和趋势，首轮冷启动后各取 20 个热分页样本，按路由报告第 19 个顺序统计值作为 P95。全程核对主快照和早期快照各只冷载入一次。峰值 RSS 包含造数和准备阶段。两种测试均未覆盖真实共享卷和线上网络。

## 回归测试

```sh
go test -count=1 -race ./internal/httpserver
node --check internal/httpserver/console/console.js
go test -count=1 -tags=browser ./test/console
```

浏览器测试单独启用。需要本机允许回环监听、Node.js、可由 Node 加载的 Playwright 和 Chromium。可通过 `NODE_PATH` 指向现有依赖目录，`CHROMIUM_PATH` 指定已有浏览器可执行文件，`CONSOLE_SCREENSHOTS` 指定已有截图输出目录。浏览器和 Node 仅用于测试，不进入 Controller 构建或运行镜像。

测试使用临时 HTTPS 服务、临时 Artifact 目录、一次性随机凭据及 16 节点、480 条复制链的合成数据。仅测试浏览器上下文信任临时自签名证书。测试覆盖拒绝错误令牌、刷新中切页、移动端布局、拓扑查询、分页、风险筛选、恢复、维护模拟、安全显示计划字段及退出清理。另用 6 节点、2 条链的完整快照测试排批，覆盖同名替换、审批前明细、阻断、角色比较、基线漂移、草案生成和复核时效。计划状态由测试回调提供，排批和草案运行实际的服务端计算。测试结束时关闭浏览器和服务，Go 清理临时目录。该测试未连接 Kubernetes 或实际 3FS。
