# 跨节点共享卷、接管与连续观测

这套工具分别检查 RWX 卷语义和 Controller 的 HTTP 可观测行为。RWX 测试只写专用测试目录。HTTP 监测只读，不需要 Kubernetes 凭据，不启用导出或审批，不终止副本、断开卷或制造网络故障。真实接管证据来自已单独授权的隔离环境演练或实际发生的主副本更换。

## 本机回归

在仓库根目录使用 Python 3.9+、Go 1.26.12 和支持目录锁的本地文件系统。

```sh
python3 -m unittest discover -s test/ha
go test -count=1 -race ./test/ha
go test -count=1 -race -tags=integration ./test/ha
```

- Python 测试用两个本机进程进行双向握手，核对回执、同主机拒绝、旧会话保护和成功清理。离线的身份字段测试只验证规则。
- 普通 Go 测试验证输入、凭据、异常响应、快照校验、切换与恢复、时限和缺口。24 小时边界用逻辑时间推进，没有实际等待一天。
- 集成测试需要回环监听权限。两个临时 TLS 服务使用真实 Controller HTTP 处理器、临时 Artifact Store 和随机令牌。测试回调切换角色、模拟一次 HTTP 503 并发布新合成快照，持续采样数秒，断言 `covered24h=false`。测试结束自动关闭服务并清理目录。
- `make integration KUBEBUILDER_ASSETS="$KUBEBUILDER_ASSETS"` 另在本机独立 API Server 和 etcd 上验证进程选主。单机运行均无法证明跨节点挂载、真实节点故障或 24 小时稳定性。

## 两端验证同一 RWX 卷

在两个不同的 Linux 节点上以相同非特权 UID 挂载同一个候选 RWX 卷。使用测试用户独占的空目录，禁止使用在线 Artifact 目录。两端运行同一版脚本，用 `openssl rand -hex 16` 生成一次新的 `SESSION` 并在双方传入同一值。报告保存在卷外各自受控的目录中。每个会话仅允许一个 writer 和一个 reader。

`NODE_NAME` 必须来自可信调度信息。Kubernetes 容器可在 `env` 中配置以下条目。

```yaml
- name: NODE_NAME
  valueFrom:
    fieldRef:
      fieldPath: spec.nodeName
```

分别在两端执行下列命令，两端在同一超时窗口内相遇。第一端运行

```sh
umask 077
set -C
python3 test/ha/rwx.py "$ABSOLUTE_TEST_DIR" "$SESSION" writer \
  --require-cross-node --node-name "$NODE_NAME" --timeout 120 \
  > "$EVIDENCE/$SESSION-writer.json"
```

第二端运行

```sh
umask 077
set -C
python3 test/ha/rwx.py "$ABSOLUTE_TEST_DIR" "$SESSION" reader \
  --require-cross-node --node-name "$NODE_NAME" --timeout 120 \
  > "$EVIDENCE/$SESSION-reader.json"
```

两端退出码都必须是 0。将两份报告收集到同一受控目录并核对。

```sh
python3 test/ha/check_rwx.py "$SESSION" \
  "$EVIDENCE/$SESSION-writer.json" "$EVIDENCE/$SESSION-reader.json"
```

1. 脚本交换按会话计算的节点名和 `/proc/sys/kernel/random/boot_id` 摘要。两种标识均须不同。缺少其中一项即拒绝跨节点验收。原有不带跨节点选项的命令仍可做本机测试，输出改为 JSON，标记 `crossNode=false`，配对核验会拒绝这类报告。
2. 两个方向分别由发布方持有共享目录锁、写随机内容、同步文件与目录并原子重命名。对端验证独占锁冲突、读取发布内容、回传确认，在释放后重新取得独占锁。最终双方核对两次发布的摘要和身份。脚本只清理本次成功会话的已知文件。
3. 超时范围 1–300 秒，覆盖整次握手。内核阻塞的卷 I/O 还需外部作业期限。失败后等待两端退出，保留日志与 `probe-$SESSION` 现场，确认没有活动进程再清理本次专用会话，不要复用旧会话。
4. 报告没有硬件签名。另存 Pod 到 Node UID 的调度证据、内核、StorageClass、CSI、挂载参数与退出码，确认容器可见的启动标识对应实际宿主机。测试不证明断电持久性、底层设备独立性或线上卷故障时的写入安全。

## 双副本只读监测

准备两个固定、可独立寻址的 Controller HTTPS 端点，分别对应副本槽位 1 和 2。不能把同一负载均衡 Service 的两个别名当作两个副本。跨重启保持各槽位独立，另存探测地址与 Pod UID、Node UID 的映射和变化记录。端点仅允许 HTTPS 源地址，不携带路径、查询或凭据。客户端不使用环境代理、不跟随重定向；使用 TLS 1.3，验证主机名与证书链。通过固定地址连接共享证书的两个副本时，用 `-server-name` 指定证书中的共同 DNS 名。省略该参数时逐端点验证。私有 CA 用 `-ca-file` 指定 PEM，省略时使用系统信任根。

使用专用查询令牌文件，建议权限 0600。文件大小不超过 4096 字节，令牌至少 32 个可打印 ASCII 字符且不含空格，允许结尾换行。每轮重新读取，凭据缺失、权限不当或认证失败均终止。同步控制器、采集端和观察端时钟。启动前确认两副本就绪、最新采集完整，配置采集间隔和允许年龄时参考[运维手册](../../docs/operations.md)。

### 验证切换

使用新的输出路径。以下 15 分钟和各项预算仅是演练参数，按实际采集周期和已批准的恢复目标选择。若窗口内没有发生接管，要求切换的命令会失败。

```sh
umask 077
set -C
go run ./test/ha -a "$REPLICA_A" -b "$REPLICA_B" \
  -ca-file "$CA_FILE" -server-name "$TLS_NAME" \
  -cluster "$CLUSTER_ID" -token-file "$TOKEN_FILE" \
  -duration 15m -interval 10s -timeout 5s -max-gap 20s -max-age 3m \
  -recovery 3m -max-impaired 5m -require-failover \
  > "$EVIDENCE/failover.jsonl"
```

### 连续 24 小时

先构建再运行，保留构建版本和完整 JSONL。该命令不会自动触发接管。若要求在同一窗口同时验收切换，加上 `-require-failover`。不要将多段短测拼成 24 小时。

```sh
umask 077
set -C
go build -mod=readonly -trimpath -o "$EVIDENCE/ha-monitor" ./test/ha &&
"$EVIDENCE/ha-monitor" -a "$REPLICA_A" -b "$REPLICA_B" \
  -ca-file "$CA_FILE" -server-name "$TLS_NAME" \
  -cluster "$CLUSTER_ID" -token-file "$TOKEN_FILE" \
  -duration 24h -interval 10s -timeout 5s -max-gap 20s -max-age 3m \
  -recovery 3m -max-impaired 5m > "$EVIDENCE/soak.jsonl"
```

| 参数 | 验收含义 |
|---|---|
| `-duration` | 必填，首轮至末轮完成之间的实际时间，至少两个采样间隔且不超过 24 小时 |
| `-interval`、`-timeout` | 轮询间隔 1 秒至 5 分钟，单轮双端并行请求共享超时，至少 100 毫秒且短于间隔 |
| `-max-gap` | 两轮完成时间之间容许的最大监测间隔，大于一个、至多三个轮询间隔。超出即终止 |
| `-max-age` | 1 秒至 24 小时，服务端过期标志、报告年龄或观察端计算的年龄任一超限，该轮降级 |
| `-recovery` | 上一轮健康至重新健康的最大允许时间，至少一个间隔且不超过 1 小时 |
| `-max-impaired` | 所有至少一端为降级轮次的相邻采样区间合计时长上限，0 至 1 小时。设为 0 即拒绝任何降级轮次 |

### 如何读结果

- 每轮同时请求两个副本。各自先调用 `GET /capabilities?cluster=…`，再按该副本报告的哈希请求 `GET /snapshot/summary?cluster=…&hash=…`。Controller 会读取并校验快照。监测端独立核对清单内容哈希、集群、版本、时间、采集状态、Leader 字段和响应头。单次响应体上限 4 MiB。审计记录包含实际连接对端地址摘要；两个槽位连接到同一地址时拒绝验收。
- 首轮必须同时读到一致的新鲜快照、同一观测策略且恰有一端声明主角色。监测缺口超限、两端均声称主角色、快照回退、非法清单、认证失败或证书不可信等都会失败。短暂读取失败、缺少主副本、采集不完整、过期或版本尚未收敛计入降级预算。
- 副本不可读或角色缺失后，仅恢复读取旧快照不会恢复健康。主槽位更换后需要两端读到同一份**观测起点晚于检测到更换时刻**的新快照，才能增加 `confirmedChanges`。尚未确认就再次切换，或结束时仍未恢复，均拒绝通过。所有成功运行至少包含三轮采样和一次快照推进。
- 每行一个 `controller-http/v1` 对象。同一 `run` 应有一条 `start`、连续编号的 `sample` 和最后一条 `summary`。时间为 UTC，时长字段以 `Ns` 标识纳秒。检查 `state.maxPollGapNs`、`state.impairedNs`、`state.longestRecoveryNs`、`state.leaderChanges`、`state.confirmedChanges` 和每端状态、哈希、年龄、请求耗时。保留原始日志与退出码，限制证据访问。
- 只有命令退出 0 且最终 `passed=true` 才表示所选门槛通过。24 小时还须 `covered24h=true`。切换验收还须启用 `-require-failover` 并确认至少一次更换。中断、缺失尾记录或写入失败均不可用于验收。停止监测只需终止本机进程，无配置、权限或数据回滚。
- HTTP 观测无法独立证明 Kubernetes Lease 所有权、两次采样之间从未出现双主、真实节点身份或进程资源长期稳定。同步收集 Lease 变更、Pod 日志、采集失败与重试、进程 RSS、CPU、API 延迟、卷用量及恢复后的卷内校验。结合[准入与最小权限](../review/README.md)、[真实 Lab](../lab/README.md) 和[合成长稳](../scale/README.md) 分项验收。

### 同一观测窗口内的多次发布

监测保留清单创建时间 `createdAt` 和观测起点 `observedAt`。前者来自清单的 CreatedAt，作为发布顺序的依据，不能证明文件实际落盘时间。每个副本一旦取得已校验的清单，即使报告过期、采集不完整或轮询中发生角色切换，也检查两个时间是否回退。相同创建时间对应不同摘要视为冲突。

两端收敛到较晚创建的新摘要时增加 `newPublications`。只有观测起点也向前推进才增加 `newObservations`。同一计数窗口的多次发布可以保持健康，不会刷新数据年龄、确认接管或单独满足结束要求。验收至少需要一次新发布及一次新观测。旧日志缺少这些字段，不能补算新版结论。

RWX 脚本以会话目录持锁，两个方向分别同步 `forward`、`reverse` 中每次重命名涉及的直接父目录。同步失败须停止并保留会话排查。可运行 `python3 -m unittest discover -s test/ha` 在临时本机目录注入这类失败。回滚脚本无需修改共享卷格式，用新会话重新核验。
