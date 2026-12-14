# 只读推荐与校准

## 参考环境

只在获批的隔离命名空间使用这组配置。先核对 [Gateway 版本及负载](../compatibility/README.md)、[证据字段](../evidence/README.md) 和 [共享存储](../ha/README.md)。[values.yaml](values.yaml) 仅供实验。它启用导出，持有 API Token 者可读取该命名空间的快照和分析包。审批仍关闭。生产 Chart 默认不启用两者。

1. 按[运行手册](../../docs/operations.md)单独准备 CRD、API 证书、专用 Token、两个独立 Gateway 和经过验证的 RWX 卷。替换 [cluster.yaml](cluster.yaml) 的保留域名、集群 ID 与同命名空间的 Secret 和 ConfigMap 名称，同步修改值文件的具名授权。不要提交凭证或真实地址。准备包含匹配版 fdbcli 及运行库的自有镜像，固定摘要并重新扫描。默认 scratch 镜像缺少该工具。
2. 配置只读 ClickHouse、FDB 状态文件和 mTLS 遥测。核实物理设备、机架、网络域、数据路径健康、各位置读写和各 Target 总量、背景流量与安全容量。恢复中还须提供同次采样的任务和路径。不能用假零值补齐数据。30 分钟计数窗口需要真实连续采样。默认采集总期限取 interval、maxSnapshotAge、5 分钟中的最小值。此处 2 分钟为演练参数，须实测两轮读取和故障切换能否在预算内完成。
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
- recovery 需要含在途任务的快照和独立完成记录。下列字段为格式示意，替换为实际值。snapshotHash 来自该快照的 contentHash。sampledAt 须在采集区间内，有在线进度时须等于证据采样时间。一个任务一条记录，最多 1,024 条，文件上限 1 MiB。缺失、估计未知或实测耗时在区间外返回 10。

```json
{"version":"v1","snapshotHash":"sha256:<64 hex>","completed":[{"taskId":"<task>","sampledAt":"<RFC3339>","completedAt":"<RFC3339>"}]}
```

每次留存退出码、两个输入摘要、策略版本、输出及所有未覆盖样本。按故障域和负载分组汇总覆盖率、误差分布和区间命中率。另需用真实硬件计数器、训练作业映射和 Checkpoint 记录独立核对设备健康、业务影响与 SLO。仓库未内置现场采集器或验收阈值。
