# 在另一台服务器运行 RouteLSM 五臂实验

基础 RocksDB 代码和迁移工具保存在 `mix-final`。未公开的实验客户端、旧轮次对照清单、原始模型、先导库及六个正式库单独保存在输入包。两者一起才能复现本轮 OD、N、T、P、C 实验。仅编译主仓库无需下载实验包。

## 搬到目标机

复制交付目录里的 `RouteLSM-mix-final.bundle`、`RouteLSM-quiet5-inputs.tar.zst`、同名的 `.sha256` 输入校验文件和 `SHA256SUMS`。Git bundle 包含 mix-final 可达的 Git 历史，历史中的旧论文仍可检出。输入包含未发表的实验材料，只在授权机器间传递。选择没有空格的新路径。

在放置上述文件的目录执行以下命令。克隆本地 bundle 不需要网络或远程分支写入权限。

```bash
sha256sum -c SHA256SUMS
git clone --single-branch -b mix-final ./RouteLSM-mix-final.bundle h-rocksdb
cd h-rocksdb
python3 -B tools/route_quiet5/server.py check
python3 -B tools/route_quiet5/server.py unpack ../RouteLSM-quiet5-inputs.tar.zst
python3 -B tools/route_quiet5/server.py build -j 4
```

上面只检查环境、校验快照和编译。准备在目标机正式运行时，在可保持登录的会话中执行下列命令，例如 tmux。此步骤开始回归和先导，全部通过才会重新冻结并进正式队列。

```bash
python3 -B tools/route_quiet5/server.py run
```

若远程仓库已包含迁移工具对应的提交，也可以直接克隆远程的 `mix-final`。如已用 bundle 克隆，新副本中的 origin 指向本地 bundle，后续需要同步远程时可再设置 origin。输入包及其同名校验文件仍需单独复制。

## 主机条件

- Linux x86-64，建议与源机一样使用 Ubuntu 24.04、GCC 13 和 CPython 3.12。需要 Python 3.11 或更高版本、Git、Bash、CMake、Ninja、g++、binutils、util-linux、tar、zstd、coreutils 及可用的 systemd 用户会话。Python 保留断言。请用同一解释器环境下的 `python3` 执行各步。
- CPU 条件为 16 个不同物理核，各有两个在线 SMT 线程，另有独立物理核运行采样器。程序按拓扑自动选组，优先单 NUMA 节点，固定前八个核读取。通过 `ROUTELSM_CPU_SET=A` 或 `B` 可选择原机的 0–15 或 20–35 及其 +40 兄弟线程。环境变量应在 check 和 build 前一致设置。机器不具备所需拓扑时会停止并说明。
- 每库使用独立的 cgroup v2 用户 scope，须能设置 `MemoryMax=768M` 和 `MemorySwapMax=0`，CPU 无额外 scope 限额，能读取 PSI、pgsteal_file 和进程资源指标。缺少附加 io.stat 时留 NA。准入使用 MemAvailable ≥8192 MiB，整机总内存变化不会改变单库 768 MiB 限额。工具记录 Linux 可见内存和每个 NUMA 节点的容量。请预留约 25 GiB 可用磁盘，以容纳解包、独立拷贝、潜在失败尝试和证据归档。
- 输入包附带源机 CPython 3.12 绘图依赖，在新机上先验证导入。ABI 不兼容时使用当前 Python 的 matplotlib。若两者都不可用，在当前 Python 虚拟环境中安装 matplotlib 后再执行 build。工具不会修改系统依赖。

## 运行与恢复

默认工作区为 `build/quiet5-server/`。使用其他目录时，在每条命令的子命令之前传 `--work build/新目录名`。目录必须是当前克隆的 build 子目录。unpack 拒绝覆盖已有目录。build 在独立副本内复现 1 KiB 块和重启间隔 4，按目标 CPU 用 Release 选项重编静态库、实验客户端和独立模型工具。源机库只用于身份校验。新库 SHA-256、依赖、CPU 映射及与原模板的差异均记录于本批次的 audit 下。基准引擎的源代码和文件模式必须与输入包一致。不要直接从旧目录复制二进制或跨机合并窗口。

```bash
W=build/quiet5-server
Q="$W/route-p0-quiet5-server"
tail -n 10 "$W/build.log"
tail -n 10 "$W/prepare.log"
tail -n 10 "$Q/audit/queue.log"
```

- prepare.log 覆盖模型重放、回归、18 份投影导出、先导和冻结。queue.log 在正式阶段创建。正式工作量为 300 个计时窗口与 150 个独立诊断窗口。低干扰要求、36 次连续采样、运行中连续两次异常的整库停止规则、逐窗双零和每库最多三次尝试全部保持。无合格样本时不会填入旧性能数据。
- 如需人工暂停，在冻结后执行 `touch "$Q/PAUSE"`。它会在下一次等待准入时停止，正在执行的整库不会被强杀。出现人为暂停后先核实进程已退出，再移走自己创建的 PAUSE 文件。入场等待超时或人工暂停会返回状态 76。再次执行 run 复核同一批次并继续，已完成的库与重试次数均保留。
- 构建、先导或完整性失败要先保留日志并排查。改变硬件映射、构建或计时策略需要新批次。可以另选新工作目录重新解包。不得通过删除尝试目录来重置次数。
- 正常结束后，中文总结、轻量 ZIP、完整 ZIP 和解包验证日志在 `$Q/release/`。若正式采集已结束而离线发布失败，在批次目录执行 `bash run_all.sh publish` 单独重做离线阶段。请保留已生成的输入包、全部原始结果和校验清单。

## 源机重新打包

只在原始工作区仍保留 `build/route-p0-postpeers`、`build/route-p0-continue`、原静态库与已冻结的五臂目录时执行。输出选全新目录。打包只读取原库，不会开启计时或改动旧快照。

```bash
OUT=build/quiet5-export
python3 -B tools/route_quiet5/payload.py build/route-p0-quiet5-20261226-2205 "$OUT"
git bundle create "$OUT/RouteLSM-mix-final.bundle" refs/heads/mix-final HEAD
git bundle verify "$OUT/RouteLSM-mix-final.bundle"
(cd "$OUT" && sha256sum RouteLSM-mix-final.bundle RouteLSM-quiet5-inputs.tar.zst RouteLSM-quiet5-inputs.tar.zst.sha256 > SHA256SUMS)
```

本机先导和被拒绝的尝试不复制到目标计时队列。迁移包保留原始预注册与参考摘要用于版本核对。要运行适配器单元测试，可将 `ROUTELSM_CPU_TEMPLATE` 指向原实验目录或目标机解包得到的 template，再执行 `python3 -B tools/route_quiet5/test_cpus.py -v`。
