# 发布前验证

在隔离、受控的工作目录下执行。需要 Go 1.26.12、Docker Buildx、Python 3、OpenSSL、govulncheck v1.8.0 和 [Trivy 0.74.0](https://github.com/aquasecurity/trivy/releases/tag/v0.74.0)。从受信渠道核实工具摘要。CI 固定 Linux x86_64 包的 SHA-256。扫描需要可用的 Go 漏洞库和新鲜的 Trivy 数据库。详见 [文件系统扫描参数](https://trivy.dev/latest/docs/references/configuration/cli/trivy_filesystem/) 和 [镜像扫描参数](https://trivy.dev/latest/docs/references/configuration/cli/trivy_image/)。

```sh
make verify
make oci ARCH=arm64
make oci ARCH=amd64
make source-security
make sbom
make security
```

- `source-security` 检查 Go 可达漏洞、文件中的 Secret 和许可证。源码扫描排除 .git、bin 和 dist。许可证分类需由发布负责人复核。扫描不检查 Git 历史或未提供的私有依赖。
- `sbom` 校验 OCI 平台、摘要、用户、权限、入口与本地二进制内容，分别为两组 Linux 二进制和两个镜像生成 CycloneDX 清单。该命令不扫描漏洞。
- `security` 组合以上检查，并扫描二进制目录和解包后的 OCI 镜像中的漏洞及 Secret。任一 Secret 发现、未知或高危及以上漏洞或许可证、扫描器失败、空包清单、空源许可证清单、输入变化均阻断。只输出计数，未扫描的种类不计数。敏感原始报告不进入发布包。需要调查时在受限环境对相同输入复扫。
- 以上命令分别创建 dist/source-checks、dist/sbom 和 dist/security。每次使用新的输出目录，避免混用历史记录。检查退出码，只有完整成功的结果才会发布到目标目录。CI 不读取签名密钥。定制 fdbcli 镜像需按真实构建另做 SBOM、许可证和安全审核。

## 归档签名与回退

仅由授权发布流程从干净的 Git 工作树执行。SIGNING_KEY 指向仓库外仅所有者可读的受控 RSA 或 ECDSA 私钥文件，VERIFY_PUBLIC_KEY 指向通过独立可信渠道获得的公钥文件。不要将密钥内容放入环境变量。确保构建目录只允许该作业写入。

```sh
make sign-archives
make verify-signature
```

签名阶段重新构建两种架构、重新扫描，并将提交号、工具版本、扫描摘要、四份 SBOM、八个程序和两个镜像归档绑定到 dist/signed/SHA256SUMS。用 OpenSSL 对清单签名并立即验签。核验方需要相同的 dist 文件布局、公钥、Python 和 OpenSSL。独立核对预期提交号、公钥和部署镜像摘要，避免回放旧版本。此流程不推送镜像，不生成远程仓库签名。

回退时选择独立保管的前一版本归档，在隔离目录重新验签，核对 CRD、证据格式和配置兼容性后按[运行手册](../../docs/operations.md)恢复。签名失败、文件缺失或摘要不符时停止。单元测试使用临时 ECDSA 密钥覆盖签名、篡改拒绝和私钥权限，未使用实际发布密钥。

## 从当前工作树构建本地候选

```sh
make candidate
cd "$CANDIDATE_DIR"
shasum -a 256 -c SHA256SUMS
```

将 CANDIDATE_DIR 设置为上条命令成功后输出的绝对目录。需要本机支持 OCI 导出的 Docker Buildx builder。可通过 BUILDX_BUILDER 选择受信的本机构建器。构建上下文只含对应平台的静态二进制。两个 scratch 镜像各只包含非 root Controller，Gateway、Collector 和 CLI 另外提供 Linux 二进制。标准镜像不含 fdbcli。

命令取 Git 索引中的路径及未忽略的新文件，按工作树内容复制到私有临时目录。拒绝链接、非普通文件和输入变化。完成两种架构的 OCI 校验和完整扫描后，原子更名为 dist/candidate-随机标识，保留源码摘要清单 SOURCE、SHA256SUMS、两份 OCI、八个二进制、四份 SBOM 和 security 下的工具版本与检查计数。任何一步失败均不生成可用候选，不覆盖旧目录。没有签名或推送。仅可信的干净提交可进入上面的签名流程。

govulncheck 默认使用 [Go 公共漏洞库](https://go.dev/doc/security/vuln/database)。若直连中断，可以用 `GOVULNDB=https://storage.googleapis.com/go-vulndb make candidate` 指定 [Go 项目公布的存储地址](https://go.googlesource.com/vuln.git/+/ed8b8d54f3eaef31dc89ec8c104f41e765098e17/README.md)。禁止自定义其他来源，缺少数据库时间时拒绝出具候选。复核 security/toolchain 中的 Go 和 Trivy 数据时间，未发现可达漏洞并不代替生产安全复核。

## 文件集合与旧版签名

候选、构建、扫描与签名目标拒绝 `make -i`。内部构建清除继承的 make 控制参数和自动加载文件设置。发布前核对两个架构的完整程序、OCI、SBOM、扫描及工具信息集合。空文件、异常链接、缺项和增项均拒绝。失败时保留原有候选目录，使用新的临时目录重试。

签名和验签须使用独立的 `dist`，不要混放先前的检查报告、候选或其他制品。新签名包含 `reports/layout`，对应 `dist/signed/layout` 的内容为 `3fsrf-release/v2` 加换行。先用受信公钥验签，再按签名覆盖的完整文件名集合核对布局和各项摘要。兼容两种无版本标记的历史清单，分别为每架构三个程序（无 Collector）或四个程序。任何多余的程序、报告、目录或未签名文件都不能通过。回滚到旧验签器时须同时使用原版归档和原版文件布局，禁止删除新标记或重写签名清单。

## CI 隔离回归

`live-fixtures` 使用与 `test/clickhouse/run.py` 相同的固定镜像摘要，运行两种表布局和两种样本规模。浏览器测试仅使用同机 HTTPS、Node、运行器已有 Chrome 和 `test/packaging/browser/package-lock.json` 中锁定的 Playwright（Apache-2.0）。CI 记录浏览器版本。浏览器由运行环境提供，版本可能变化。依赖在临时目录安装，禁用安装脚本和可选包，测试依赖不进入运行镜像。本机复测可使用下列命令，另行设置 `CHROMIUM_PATH` 指向已核实的本机浏览器。

```sh
tools=$(mktemp -d)
cp test/packaging/browser/package*.json "$tools/"
npm ci --prefix "$tools" --ignore-scripts --omit=optional --no-audit --no-fund
NODE_PATH="$tools/node_modules" go test -mod=readonly -count=1 -tags=browser -timeout=2m ./test/console
```

## 升级和回退检查

[离线兼容矩阵](../upgrade/README.md)使用固定历史源码和当前代码各自的 CLI、Controller、Webhook、CRD 与归档验签器。可选 FDB 制品应在签名目录外按[独立清单核验](../../deploy/fdb/README.md#离线核验可选镜像)，保留配套版本。历史材料须使用对应模拟器重放。
