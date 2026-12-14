# 可选的 FoundationDB 状态采集

默认控制器镜像只包含 `/3fsrfd`。仅使用其他数据源时保留 Helm 的 `fdbcli: ""`，并省略 `StorageCluster.spec.foundationDBSecretRef`。启用本采集需要额外的 FoundationDB 客户端及访问授权。

## 组装本地 OCI 归档

准备 Python 3、支持 OCI 导出的 Docker Buildx，以及两个经过审核、与目标架构相符的镜像。环境变量的值都使用 `registry/repository@sha256:<64 位小写十六进制>` 格式。

- `CONTROLLER_IMAGE` 包含本次发布的 `/3fsrfd`。
- `FDB_CLIENT_IMAGE` 提供与目标集群兼容的 `/usr/bin/fdbcli`、动态加载器、运行库和所需的信任根。采用无凭据、无额外启动钩子的最小镜像，确认客户端在只读根文件系统中能以 UID/GID 65532 运行。运行库需能通过默认加载路径定位。

```sh
mkdir -p dist
python3 deploy/fdb/assemble.py \
  --controller "$CONTROLLER_IMAGE" --client "$FDB_CLIENT_IMAGE" \
  --arch amd64 --output "$PWD/dist/3fsrfd-fdb-amd64.oci.tar"
```

仅支持 `amd64` 和 `arm64`。构建器需要能执行目标架构的二进制。脚本只把 Containerfile 从标准输入传给 Buildx，未传入仓库内容或现场配置。构建时以 65532 身份运行 [fdbcli --version](https://github.com/apple/foundationdb/blob/release-7.3/fdbcli/fdbcli.actor.cpp)，检查可执行权限与运行库。构建步骤禁用网络，解析基础镜像仍可能访问镜像仓库。构建上限为 600 秒，成功后在支持硬链接的目标目录创建全新文件，拒绝覆盖同名文件。脚本不推送镜像。

记录代码版本、两个镜像摘要、目标架构、构建器版本和产物摘要，另行审核 SBOM、许可证、漏洞和凭据扫描结果。镜像发布后取目标仓库的清单摘要填写 Helm `image.repository` 和 `image.digest`，不要使用 tar 文件摘要。

## 离线核验可选镜像

分别取得受信的 Controller 与客户端单平台 OCI 归档，镜像引用应固定对应平台的清单摘要。可选归档单独保存，不能直接加入标准版已签名的 dist。以下以 amd64 为例。

```sh
python3 deploy/fdb/verify.py --arch amd64 \
  --controller "$CONTROLLER_IMAGE" --controller-oci "$CONTROLLER_OCI" \
  --client "$FDB_CLIENT_IMAGE" --client-oci "$FDB_CLIENT_OCI" \
  --assembled-oci "$PWD/dist/3fsrfd-fdb-amd64.oci.tar"
```

工具只读取本地文件，检查来源清单摘要、平台、配置、层大小、压缩和解压后摘要。要求客户端基础层完整保留，核对 `/usr/bin/fdbcli` 的存在及可执行权限，限定新增层只能提供与标准镜像相同的 Controller，检查其入口和运行身份。输出三份清单摘要及两个程序摘要。请与构建记录、独立签名及授权的目标发布版本一并保管。升级和回退分别检查对应版本全套输入，混用另一版 Controller 或遗漏客户端层均失败。

当前只接受单平台 OCI 1.0 布局的普通 tar 归档，层使用 tar 或 gzip，最多 128 层。每份归档及各层解压后合计分别最多 2 GiB，要求本机有足够的私有临时空间。多平台索引、额外启动命令和影响客户端路径的删除标记会被拒绝。组装时与标准控制器一致，使用 `--provenance=false` 输出单平台内容，须另行保存和审核构建来源。此工具不执行归档内的程序。层一致性无法证明动态库与集群兼容，仍需目标平台的构建预检、实际启动和授权环境中的状态采集验证。

## 启用与故障定位

1. 设置 `fdbcli: /usr/bin/fdbcli`。保持只读根文件系统，保留私有可写临时目录。二进制须为非空的普通可执行文件，文件和直接父目录均不能是符号链接，不能带 setuid、setgid 或组及其他用户写权限。使用可信镜像固定父级路径和依赖。
2. 在集群对象所在命名空间提供 Secret，键名为 `fdb.cluster`，内容为目标集群的连接文件。只为该 Secret 名称添加 `rbac.secretNames` 授权，保留其他数据源已有权限。将 `spec.foundationDBSecretRef.name` 指向此名称。使用受控的客户端身份和必要的出站网络权限，避免赋予管理写入权限。
3. 需要 TLS 时，通过受控挂载和运行环境提供 [FoundationDB TLS 配置](https://apple.github.io/foundationdb/tls.html)。子进程只继承已配置的 `FDB_TLS_CERTIFICATE_FILE`、`FDB_TLS_KEY_FILE`、`FDB_TLS_CA_FILE`、`FDB_TLS_VERIFY_PEERS`、`FDB_TLS_PASSWORD`。不要将密钥、密码、连接文件写入镜像或 values 文件。

显式配置 `--fdbcli` 后，控制器在读取凭据前运行离线 `--version` 检查。此命令使用空环境，超时 3 秒，标准输出上限 4 KiB，要求 [FoundationDB CLI 版本标识](https://github.com/apple/foundationdb/blob/release-7.3/fdbcli/fdbcli.actor.cpp#L611-L615)。检查失败会阻止该副本启动。日志不会记录命令输出。

配置了集群引用时，控制器在读取 Secret 前重新检查二进制。连接内容须非空、无 NUL 且不超过 1 MiB，写入 0700 临时目录中的 0600 文件，在采集结束后清理。配置检查失败时控制器报告 `ProviderConfigurationFailed`。采集前再次校验文件权限，只允许固定的 [fdbcli --exec "status json" -C 文件](https://apple.github.io/foundationdb/command-line-interface.html)。状态命令受调用方取消及最长 10 秒超时约束，标准输出和错误输出上限分别为 16 MiB 和 64 KiB。超时、执行失败、超限或无法解析时无法取得可信 FDB 状态。状态结果只能补充元数据路径的健康证据。

回滚时先移除相关集群的 `foundationDBSecretRef`，再清空 Helm `fdbcli` 并恢复原控制器镜像摘要。确认无其他使用方后回收额外的 Secret 授权、挂载和证书。无需数据库或 CRD 迁移。移除 FDB 证据可能使元数据路径状态未知。

## 本地验证

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s deploy/fdb
go test -mod=readonly -race ./internal/provider/foundationdb ./internal/provider/factory ./cmd/controller
```

测试使用临时命令、内存 Kubernetes 客户端和替代的构建进程。真实镜像组装、运行库兼容性、集群身份和现场状态读取仍须用获批的输入独立验证。
