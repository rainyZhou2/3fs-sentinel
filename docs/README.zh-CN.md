<h1 align="center">3FS Reliability Fabric</h1>

<p align="center">
  <strong>维护前，先看哪些 Chain 会损失副本、读流量会转向哪里、什么会拖慢恢复。</strong>
</p>

<p align="center">
  <a href="../go.mod"><img alt="Go 1.26" src="https://img.shields.io/badge/Go-1.26-007D9C?logo=go&amp;logoColor=white"></a>
  <a href="../api/v1alpha1"><img alt="Kubernetes API v1alpha1" src="https://img.shields.io/badge/Kubernetes_API-v1alpha1-326CE5?logo=kubernetes&amp;logoColor=white"></a>
  <a href="../deploy/charts/3fsrf"><img alt="Helm Chart 0.1.0" src="https://img.shields.io/badge/Helm_chart-0.1.0-0F1689?logo=helm&amp;logoColor=white"></a>
  <a href="../api/gateway/v1/gateway.proto"><img alt="只读访问 3FS" src="https://img.shields.io/badge/3FS_access-read--only-087F5B"></a>
</p>

<p align="center">
  <a href="../README.md">English</a> · <strong>简体中文</strong>
  <br>
  <a href="#快速上手">快速上手</a> · <a href="#维护演练">维护演练</a> · <a href="#部署">部署</a> · <a href="#验证">验证</a>
</p>

**3FS Reliability Fabric** 帮助存储团队评估 [DeepSeek 3FS](https://github.com/deepseek-ai/3FS) 的维护风险。采集一次集群快照，就可以离线模拟节点或设备故障，并把分析结果交给同事重放和复核。

本项目独立于 DeepSeek，**对 3FS 的访问全部只读**。审批只在 Kubernetes 中记录对建议的认可，不会上传 Chain Table、修改 Target 状态或重启 3FS 服务。

![模拟节点 0 离线后，10 万条链中有 2,344 条受影响，其中 1,563 条失去链头或链尾，781 条失去中间副本。](media/node-failure.zh-CN.png)

在这个[合成集群](../test/scale/synthetic.go)中，每条受影响的链仍有两个副本在提供服务。由于其中 1,563 条链失去了链头或链尾，维护计划未通过拓扑检查。

## 快速上手

准备 Go 1.26.12 和 Make，在仓库根目录执行以下命令。合成测试无需集群、凭证或 GPU。

```sh
make build
bin/3fsrctl --help
go run ./test/scale -iterations 1
```

测试会构建快照、写入磁盘并校验，再模拟节点 `0` 故障。可以用以下字段核对 JSON 输出。

| 字段 | 预期值 | 含义 |
|---|---:|---|
| `Nodes` | 128 | 合成集群的存储节点数 |
| `Targets` | 12,288 | 分布在 2,048 块 SSD 上的 Target 数 |
| `Chains` | 100,000 | 三副本 Chain 数 |
| `AffectedChains` | 2,344 | 至少有一个 Target 位于节点 `0` 的 Chain 数 |

受影响的 Chain 仍可能提供读取服务。判断可用性时，还要检查存活副本数量，以及链头和链尾是否正常。测试结束后会自动清理临时文件。[规模测试记录](../test/scale/README.md) 说明了负载模型、测量方法和适用范围。

## 维护演练

### 1. 采集基线快照

准备已配置的 [Admin Gateway](../cmd/admin-gateway)。设置集群 ID `CLUSTER_ID`、网关地址 `GATEWAY`（`host:port`）以及 CA、客户端证书和私钥的文件路径。私钥只允许所有者读写。每次采集和分析都需要新的输出目录。

```sh
RUN="$(mktemp -d)"
SNAPSHOT="$RUN/snapshot"
bin/3fsrctl snapshot capture --cluster "$CLUSTER_ID" --gateway "$GATEWAY" \
  --ca "$CA_FILE" --cert "$CERT_FILE" --key "$KEY_FILE" -o "$SNAPSHOT"
bin/3fsrctl snapshot verify --input "$SNAPSHOT"
```

已有快照时，将 `SNAPSHOT` 指向快照目录，另建一个工作目录作为 `RUN`。验证快照后，将内容哈希与可信渠道记录的值比对。完整性校验无法单独证明快照来源可信或数据仍然新鲜。

### 2. 查看故障影响

从快照中选取存储节点 ID，赋给 `NODE_ID`。先看 Chain 的健康状态，再查看受影响的 Target、Chain Table 及预计转移的读流量。

```sh
bin/3fsrctl chain risk --input "$SNAPSHOT"
bin/3fsrctl blast-radius Node "$NODE_ID" --input "$SNAPSHOT"
bin/3fsrctl redirection Node "$NODE_ID" --input "$SNAPSHOT"
```

影响范围和读重定向命令也支持 `SSD`、`Rack` 和 `NetworkDomain`。默认策略会比较均匀分配和按存活副本原有读流量比例分配两种情景。模拟与优化遵循 `spec.traffic.redistributionModels` 中选择的模型。缺少实测数据时，利用率可能显示为未知。

### 3. 模拟并重放

将以下内容保存为 `$RUN/plan.yaml`，把 `"0"` 替换为选定的节点 ID。

```yaml
action:
  type: FailNode
  resourceId: "0"
```

```sh
bin/3fsrctl plan simulate --input "$SNAPSHOT" -f "$RUN/plan.yaml" -o "$RUN/analysis"
bin/3fsrctl plan replay --input "$SNAPSHOT" --analysis "$RUN/analysis"
```

**先看判定原因，再决定是否维护。** 模拟返回退出码 `10` 时，仍可能写出可重放的分析结果。查看 `checks` 和 `limitations` 了解原因。重放返回 `"identical"` 表示已复现原分析结果，当前集群是否适合维护仍需重新判断。

![3fsrctl 显示 96 个 Target 离线，模拟因 HeadOrTailRoleRisk 返回退出码 10，重放结果与原分析一致。](media/maintenance-replay.gif)

*动图展示了合成集群中节点 `0` 故障时的 CLI 输出摘要。[查看静态图](media/maintenance-replay.png)。*

可用 `--policy` 指定 `StorageReliabilityPolicy`。组合模拟时，用 `--actions actions.json` 替换 `-f`，按顺序提供 1 至 256 个[动作](../internal/model/simulation.go)。离线模拟以快照创建时间为准，在线审批会重新检查最新基线、策略、版本和有效期。

<details>
<summary><strong>更多 CLI 用法与退出码</strong></summary>

```sh
bin/3fsrctl recovery estimate target "$TARGET_ID" --input "$SNAPSHOT"
bin/3fsrctl timeline --input "$OLDER_SNAPSHOT" --input "$SNAPSHOT"
bin/3fsrctl optimize-table "$TABLE_ID" --version "$TABLE_VERSION" \
  --input "$SNAPSHOT" --max-evaluations 100
```

- **恢复估算** 根据已观测的恢复任务和源端、目标端、网络带宽预算，估计恢复耗时和可用带宽。
- **时间线** 按观测时间从早到晚比较同一集群的快照。工作负载与存储事件之间的关联不能单独证明因果。
- **放置优化** 评估副本交换和替换方案，分别报告按评分下界提前排除的数量和完整模拟的数量。只有通过完整模拟且评分改善的可行方案才能入选。

| 退出码 | 含义 |
|---:|---|
| 0 | 命令成功 |
| 2 | 命令或输入无效 |
| 3 | 分析产物或哈希错误 |
| 4 | 分析或计划的前置条件不足 |
| 5 | 远端操作失败 |
| 10 | 检出风险、证据不足或未通过保护条件 |

</details>

### 4. 分批评估与恢复复核

准备包含物理位置、位置级指标、实测容量和独立路径健康的完整快照。仅采集管理拓扑通常会阻断维护建议。

```sh
bin/3fsrctl plan schedule --input "$SNAPSHOT" --policy "$POLICY" --node "$NODE_ID" --node "$NEXT_ID" --max-batch 2
bin/3fsrctl plan verify-rejoin --input "$SNAPSHOT" --after "$AFTER" --policy "$POLICY" --node "$NODE_ID"
```

[分批评估](../test/maintenance/README.md)会检查已有故障、共享链、链头链尾和下线后的负载。可加 `--secondary-node` 推演额外故障。每批都要重新观测并复核，用[批次审批与恢复复核](../test/maintenance/batches.md)绑定批准节点集合和额外故障。使用[历史趋势和作业影响](../test/history/README.md)按同一策略重算多份观测。[演练校准](../test/lab/README.md)使用 `lab prepare` 保存事件前预测，再用 `lab calibrate` 对照实测结果。

## Web 控制台

访问 Controller HTTPS 地址的 `/console/`，可从节点、Target、复制链逐层排查风险，查看恢复任务、模拟维护并查询已有计划。[控制台与 v1 查询](../test/console/README.md)默认关闭。可用 `api.enableConsole` 单独开放，按集群发放摘要或详情令牌。**开启 `api.enableExport` 后，操作员令牌可下载命名空间内的快照和分析包。** 页面不执行 3FS 变更。

升级前用[容量预检](capacity.md)估算保留空间，运行[离线兼容矩阵](../test/upgrade/README.md)检查版本。控制台可比较角色变化和拆分批次，下载重新校验的待审计划。提交与审批仍需独立的 Kubernetes 权限。

![使用合成数据的控制台概览](../test/console/overview.png)

## 部署

| 组件 | 职责 |
|---|---|
| [`3fsrf-admin-gateway`](../deploy/systemd/3fsrf-admin-gateway.service) | 运行在管理节点，通过 mTLS 验证客户端身份，仅允许白名单内的只读查询调用 `admin_cli`。 |
| [`3fsrf-collector`](../deploy/collector/README.md) | 只读采样 Linux NVMe、RDMA 指标，经 Gateway 核对物理设备映射，通过 mTLS 提供遥测。 |
| [`3fsrfd`](../cmd/controller) | 在每个命名空间通过 Kubernetes Lease 选出一个写入副本。就绪副本均可从共享存储读取已发布的快照。 |
| [`3fsrctl`](../internal/cli) | 采集或导出快照，执行离线分析，通过 Kubernetes 提交审批请求。 |

单独安装[三个 CRD](../config/crd)，再按 [Helm 安装指南](../deploy/charts/3fsrf/README.md) 配置镜像摘要、按名称授权访问 Secret、TLS 和存储。默认两个副本需要分布在不同节点，共享的 ReadWriteMany 卷必须支持跨节点文件锁和原子重命名。**快照导出和审批默认关闭。**

仅凭管理拓扑无法确认物理放置、容量或端到端健康状态。可选[数据源](../internal/provider)包括 ClickHouse 计数器、FoundationDB 状态、设备遥测和工作负载映射。大规模位置计数可使用[分片映射](../test/evidence/README.md)。恢复字节数、容量、端到端探针和训练指标仍需现场实测。配置 `StorageCluster.spec.observation.policyRef` 后，采集和在线计划须使用同一份已验证策略。标准镜像未包含 `fdbcli`。当前不执行 Chunk 级校验，分析结果保留 `chunkLevelVerified=false`。

[运行与回滚手册](operations.md) · [Prometheus 告警](../deploy/monitoring/alerts.yaml) · [Grafana 面板](../deploy/monitoring/dashboard.json)

通过 [doctor 与 Lab 对照](../test/lab/README.md) 检查推荐前提并比较实测结果。审批前[复核计划](../test/review/README.md)并绑定所读分析的哈希。导出开关同时控制快照与分析包。更新 CRD 和模拟器前请阅读[升级顺序](operations.md)。

## 验证

| 命令 | 范围 |
|---|---|
| `make verify` | Go 静态检查、测试、竞态检测、构建、模块检查和 Helm 渲染。含共享卷与签名本机测试。需要 Helm、Python 3 和 OpenSSL。 |
| `make integration KUBEBUILDER_ASSETS="$KUBEBUILDER_ASSETS"` | 在隔离的 API Server 和 etcd 环境验证 mTLS、主副本切换和 CLI 重放。需要 envtest 二进制和本机回环网络。 |
| `make scale` | 至少 20 轮合成快照构建和节点故障模拟。 |
| `make scale-full` | 全量采集 30 万个合成位置，模拟维护并校验重放。 |
| `make linux ARCH=amd64` | 构建 Linux 静态二进制，也支持 `arm64`。 |
| `make oci ARCH=arm64` | 构建本地 Controller 镜像归档并校验内容。需要 Docker Buildx 和 Python 3。 |

[兼容矩阵](../test/compatibility/README.md) · [流量与恢复证据](../test/evidence/README.md) · [共享卷](../test/ha/README.md) · [长稳](../test/scale/README.md) · [扫描与签名](../test/packaging/README.md)

本地测试使用合成的 3FS 管理输出和单机共享目录。生产上线前仍需用真实数据校准模型，验证跨节点存储及故障切换、准入和权限，并完成长稳测试和安全评审。

## 参与贡献

欢迎提供标明 3FS 版本的脱敏管理输出、包含预期 Chain 状态的回归用例，以及真实恢复过程的观测数据。分享前请移除凭证、内部主机名和工作负载标识。

**项目标签** · `3fs` `distributed-storage` `storage-reliability` `failure-simulation` `ai-infrastructure` `kubernetes` `sre` `golang`

### 本机与现场验收

[本机验收](../test/lab/README.md)覆盖临时 Kubernetes 控制面、[真实 ClickHouse SQL](../test/clickhouse/README.md)、回环副本故障与规模回放。[make candidate](../test/packaging/README.md)生成未签名的双架构镜像、二进制和扫描结果。[采集器](../deploy/collector/README.md)支持 mTLS 实测计数、带宽预算和独立只读探针。现场使用 `lab verify` 核查证据，[独立审计](../test/lab/permissions.md)核查有效授权。v3 演练增加独立签名回执与点预测容差，历史回测不能用于验收。可选 FDB 客户端需[单独组装并预检](../deploy/fdb/README.md)。[跨节点共享卷、切主与长稳监测](../test/ha/README.md)须单独在获批环境执行。
