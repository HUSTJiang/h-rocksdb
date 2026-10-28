# stage4：显式指定 SST 存储端与透明读取

日期：2026-10-28。实现范围：h-rocksdb；access 目录只读。只使用本地源码、依赖、编译器与测试，没有网络访问、下载或真实 OBS 请求。

## 1. 分支整理结果

stage4 当前已提交的准备历史，从旧到新为：

| 提交 | 内容 |
| --- | --- |
| `6518ed22434b5356926ed56e6a89a37b3c6ecc9d` | 指定基线，原样保留 |
| `4ef9bb2068e516d59f7524a9f37d4f7b6f9c9ad3` | feature-delta，原样保留 |
| `19a2344765c83dad2014b74fd8507a69ce4fceeb` | 与上述两提交直接相连的纯 index SST 加速版本 |
| `67604e87e954fb92ee802dc1926260fc508efe7b` | 移植 a1b1482 的 index iterator 部分 |
| `95bd209b4603a8cd68a4b743aae2e2a42bc0ca70` | 移植 f00143f 的 index 事务点查部分 |
| `aa0b26c11c638fecee76c3191690b9f48afae771` | 将原工作区 6 份新增文档纳入 stage4 |

没有引入 `4655796` 起的 Delta L0/GDCT 提交，也没有引入 `62401d0`、`7edd85d` 的 Delta 优化。没有使用混合提交 bb94ac8 的整包：其 index 来源 19a2344 已有独立、干净的提交。

a1b1482 的 all-version header 冲突按 feature-delta 基线解决：保留 index specialization，去掉后来 Delta barrier 才有的 getter/reset 字段。两次 index 移植均排除 `delta/gdct_txn_test.cc`，没有将 GDCT fixture 作为依赖引入。相应 index 行为通过独立 engine 测试与 index_iterator_bench 的 correctness 模式复核，不能把原 GDCT fixture 的历史测试数算成本次执行数。

mix-lvl 分支仍为 `7edd85d67b594d3e34694453a087e65f61ab9eeb`，没有 reset、amend 或新增提交。文档转移提交完成后实际执行过 `git switch mix-lvl` 和 `git status --short --branch`，结果只有 `## mix-lvl...origin/mix-lvl`，工作区干净；随后切回 stage4 实现配套。未建立改动存档或新 stash。六份文档 SHA256 与转移前一致，见原始记录。

**本次配套实现及本文留在 stage4 工作区，尚未提交。** 六份旧文档描述的是此前 mix-lvl 源码分析，不代表 stage4 含有这些文档提到的全部 Delta 实现。

## 2. 显式控制接口

没有自动冷热识别、按层上传、超时迁移或容量驱动迁移。存储端由调用参数明确指定。

### 2.1 单个 SST 的创建参数

`FileOptions::sst_file_placement`：

- `SstFilePlacement::kLocal`：创建到本地 FS。
- `SstFilePlacement::kRemote`：创建到原传入的 FS；在 GaussDB OBS Env 下就是原 OBS 路径。
- `SstFilePlacement::kDefault`：沿用原 FS 的行为。

对外逻辑文件名保持不变，不新增一套本地目录。拉回时在原 SST 同目录使用私有物理文件名，见下文。低层调用示例：

```cpp
auto routed_fs = NewTieredSstFileSystem(existing_fs, FileSystem::Default());
FileOptions create_options;
create_options.sst_file_placement = SstFilePlacement::kLocal;
// existing_sst_path 仍是上层已经确定的 bucket/CF/编号.sst。
std::unique_ptr<FSWritableFile> output;
auto status = routed_fs->NewWritableFile(existing_sst_path, create_options,
                                         &output, nullptr);
// 后续 Append / Sync / Close 按现有调用协议执行。
```

该参数是创建时的目的端，不是读取提示，也不是对已有 SST 的原地迁移命令。已发布文件的内容与编号不变；位置只允许通过显式迁移接口改变。

### 2.2 外部 SST writer 的逐文件入口

新增重载：

```cpp
SstFileWriter writer(EnvOptions(), db->GetOptions(cf));
auto status = writer.Open(existing_sst_path, SstFilePlacement::kLocal);
```

原有 `Open(path)` 保持原行为。显式 Local 入口要求 Env 已使用配套 FS，否则返回 InvalidArgument，避免看似指定本地却继续送到原端。

### 2.3 接入现有 DB 与 CF 参数

- DB 参数 `enable_sst_tiering=true`：在 DB 内部安装配套 FS/Env。默认 false。
- CF 参数 `sst_local_storage=true/false`：明确规定该 CF 后续普通 flush、恢复 flush 和 compaction 新建 SST 的默认目的端；true 为本地，false 为原端。默认 false，支持 `SetOptions`。
- 引擎内部若在 FileOptions 中对具体输出指定非 Default 值，该逐文件值优先，BuildTable 不覆盖它。
- `sst_local_file_system` 可注入本地 FS；未指定则使用 `FileSystem::Default()`。这个指针只用于程序化接入/本地测试，不序列化为配置字符串。

两个布尔参数均已加入现有 option map/string 的解析、序列化和内部拷贝链；不要求修改 access 源码，可通过既有配置透传。CF 请求 Local 但没有安装配套 FS 时，Open/CreateColumnFamily/SetOptions 的公共校验返回错误，不静默忽略。

后续新文件改为 Remote 时，仍须保持 DB 的配套读取层启用；`enable_sst_tiering` 不是“清除已有本地文件的位置记录”的开关。SstFileWriter 单独使用时也必须传入已安装配套 FS 的 Env，例如使用 `db->GetOptions(cf)`。

## 3. 打开时确定位置，数据读取保持原后端

位置来源是 MANIFEST 的文件元数据与本地 `.sst-placement` 迁移日志。旧 MANIFEST 没有位置字段时，默认原端/OBS；新建 Local SST 带有必须识别的自定义字段，旧引擎不会静默忽略该字段后读错端。迁移日志覆盖历史 MANIFEST 的原位置，使用长度、记录内容与 CRC 封装；只给小记录做 CRC，不给迁移 payload 另算整文件 CRC。

DB 恢复/目录注册时加载位置记录并登记 MANIFEST 的文件大小。打开 SST 时只查内存路由表，选择一个确定的后端，然后调用该后端的原 `NewRandomAccessFile`/`NewSequentialFile`。没有查询位置文件、FileExists、HEAD、远端失败后试本地的分支。未知 SST 身份直接在内存中返回 NotFound，调用者必须先恢复/登记，不能猜端。

返回对象仍是原后端 reader。仅在 FS 文件基类保存一个句柄生命周期引用：打开时登记，派生对象关闭并析构后释放。没有 reader 代理，不修改 Read/MultiRead/ReadAsync 的实现，不在逐块读取时加位置检查、锁、引用计数或二次转发。TableCache 命中时也不反复解析位置。

为避免迁移刷新文件元数据时打开目标端、预读 footer/index/filter，迁移后的永久 TableCache pin 延迟到首次实际查询才建立；建立后恢复原来的直接 TableReader 路径。指针发布使用可复制的 atomic，防止多查询同时首次打开时产生数据竞争。旧 metadata 的 reader 引用在最后一个旧视图退出时立即释放，不再等 obsolete-file GC；这一点已用 `max_open_files=-1` 验证。

目录枚举、link、checkpoint、trash rename、删除使用同一位置元数据。内部日志、拉回别名和 staging 文件不作为普通 SST 对外枚举。存在在途 reader 的 SST rename 返回 Busy，避免懒打开的后端 reader 继续使用失效的旧路径。逻辑删除不会绕过仍有效的读取引用。

## 4. 主动推送、拉回与空间释放

运行中的 DB 优先使用这个接口，既迁移 SST，也处理该文件的缓存/版本引用：

```cpp
#include "rocksdb/utilities/tiered_sst_file_system.h"

SstTransferResult moved;
auto status = TransferSstFile(db, cf, file_number,
                              SstFilePlacement::kRemote, &moved); // 本地 → OBS
status = TransferSstFile(db, cf, file_number,
                          SstFilePlacement::kLocal, &moved);     // OBS → 本地
```

低层 FS 接口为 `PushSstFileToRemote`、`PullSstFileToLocal`，参数是 FS 和逻辑 SST 文件名。直接使用低层接口的调用者自行管理上层闲置缓存；原生 DB 应使用 `TransferSstFile`。只允许已经写完的不可变 SST，不能将正在输出的 SST 作为输入。默认创建仍是 Remote，新增接口不会自行触发迁移。

正常成功路径：

1. 从已知源端开一个顺序流，向目标端开一个写流，按已知文件大小只拷贝一遍。最多 1 MiB 的未清零缓冲；不解码、不重压缩、不重建 SST，不做目标回读、HEAD/list 或额外整文件校验。
2. 要求目标 Sync/Close 成功。拉回还同步本地目录，防止发布后新文件名没有持久化；不把文件 Sync 当作目录项持久化。
3. 追加并同步一个很小的本地位置记录，然后切换内存位置。原生 DB 另外写对应 MANIFEST edit、刷新 SuperVersion，并只淘汰该 SST 的旧 TableCache 条目；不因此打开目标文件。这些元数据步骤是发布/释放旧引用所需的固定工作。
4. 没有在途读取时立即删除源端。仍被读取的旧副本只保留到最后一个旧 reader/视图释放，随后自动安排后台删除，不由查询执行 payload 复制或远端删除。没有有意永久保留的旧副本。

`source_cleanup_pending` 表示旧端仍有在途引用或清理失败；`RetrySstTransferCleanup` 可以观测并重试清理。清理错误可能出现在位置已发布之后，因此接口错误不代表位置仍在源端，须检查 `active_placement`。完整的未发布目标可在重试时复用；部分写入不被当成完整目标。源端复制/目标关闭/位置记录失败均保留当前可读源，不做错误回退。

拉回的本地物理名为 `<逻辑SST>.local-data`，仍在原 SST 目录；原生访问继续使用原逻辑名。原因是 access 参考实现的 `ObsFileSystemImpl::DeleteFile` 会附带删除本地同名 cache 文件，见 `access/rocksdb/obsfilesystem/obs_file_system.cpp:249`。不同物理名让删除 OBS 对象时不会顺带删除刚激活的本地文件。该参考代码未修改。

OBS reader 还会按线程懒打开读取流，见 `obs_fs_random_access_file.cpp:43`。因此拉回后不能立即无条件删除 OBS：已打开的 reader 对象以后仍可能首次打开某线程的流。用对象生命周期引用等待这些读取结束，避免在每次 Read 上添加新工作。

`StageSstFileToLocal` 只是可选预取：先下载并保持 Remote 路由；之后 Pull 复用候选并本地 rename，不再下载。普通 Pull 直接完成复制、激活和源端删除，不要求单独预取。推送、拉回幂等重试都不重复复制已完成的当前目标。

## 5. 验收与性能证据

使用两个本地命名空间模拟 Local/Remote，所有测试不访问真实 OBS。完整命令与原始日志保存在 `build-stage4/logs`。

本轮验收共 **160 项通过**：配套功能 41、CPU 对照 1、MANIFEST 编解码 23、index DB 16、WBWI 63、block 12、options 4。最后补齐层级移动的位置字段，以及迁移刷新不能误加写入限流惩罚，随后重跑受影响的 41 项配套功能与 23 项编解码；CPU 数据读取路径及其余回归逻辑没有变化，不为凑次数重复执行。覆盖：

- 默认 Remote、显式 Local/Remote、原生 flush/compaction、外部 SST 导入和 CF 路径。
- 双向迁移、预取复用、无目标回读/HEAD/存在探测/枚举、原 reader 类型保持不变。
- 部分写、目标 Close、位置发布、源端删除失败，以及可读性、错误传播和重试。
- 持有旧 local/remote reader 后迁移、延迟首次读、最后一个 reader 关闭后自动删除；模拟 OBS 删除同名本地 cache 的副作用。
- 永久 TableCache pin、在途 iterator、无闲置永久副本、cold FS 路由恢复及 native DB 冷启动。
- 迁移日志的半条尾记录恢复、后续截断再发布，以及 CRC 错误返回而不猜端。
- 四个并发查询线程、持续 Put/Flush、checkpoint 与 8 轮双向迁移同时运行，随后执行 compaction；不把这个有界模拟称为完整 PG/COPY/Delta merge 现场测试。
- GaussDB 三 CF 事务的提交版本、CSN 可见性、flush、下层 checkpoint 和重开。

迁移计数验证使用 3,145,759 字节二进制 payload：一个源顺序流、一个目标写流、目标读/探测为零、源空间清理完成。这里的“一个流”是 FileSystem API 计数，不能等同于真实 connector 只发一个网络请求；multipart、内部缓冲、内部元数据请求仍由现有 connector 实现决定。

读取 A/B 使用同一个后端类的 direct/routed reader，预热后交替执行五轮，每轮 100,000 次 4 KiB 读取，记录当前线程 CPU 时间的中位数。测量只说明本机本地模拟结果，并不把噪声中的差异称为加速，也不宣称完成了真实 OBS 端到端性能验收。测试不设置容易受系统负载影响的计时通过门槛。

本轮安静环境对照结果（ns/次读取，当前线程 CPU 中位数）：

| 后端 | 直接 reader | 路由后 reader | 比值 |
| --- | ---: | ---: | ---: |
| 本地 | 541.77 | 542.86 | 1.0020 |
| 本地模拟 Remote | 547.21 | 548.05 | 1.0015 |

观察差异约 0.15%～0.20%；与同一原后端对象直接执行 Read 的实现一致，没有据此声称跨机器/真实 OBS 的绝对性能保证。新建位置查询只在打开文件时发生。


### 本轮最后发现并修正的两处遗漏

- Trivial move、ReFitLevel、PromoteL0 和温度元数据更新原先按参数重建 FileMetaData，没有传递新位置字段。已扩展 AddFile 的参数并逐处传递。新增 PromoteL0 验收强制滚动 MANIFEST 形成移动后的新快照，再禁用路由重开，确认 Local 字段会被拒绝而不是尝试空读 OBS；旧的初始 Local 记录不会掩盖最后一次层级移动的字段丢失。
- 新增迁移接口需要刷新 SuperVersion 释放旧缓存引用，原有写入限流逻辑会把这个位置刷新误认为债务未下降的再次压力信号。已在本地复现：debt=5,213，速率由 67,108,864 降为 53,687,091 字节/秒。迁移专用上下文现在比较 mem/imm、限流相关配置、L0 压力计数及 compaction debt；完全相同时沿用原状态，真实输入变化仍重算。修复后双向迁移保持 67,108,864 字节/秒；同一个测试主动降低真实 compaction 限额仍正常停止写入。

第二项是**本次新增迁移流程的回归**，不是之前现场 index CF 永久 flush 停顿的根因结论，也不据此归因 feature-delta 或 OBS。

## 6. 适用边界

迁移适用于一个拥有 DB 的进程/共享后端路由域，所有 reader 均通过这个 FS 管理。不实现独立进程/节点之间的 reader lease 与路由缓存失效；存在其他独立读者时，不能未经外部协调直接删除其旧端。共同看到同一目录，并不自动意味着具备跨进程迁移协议。

两个后端的 payload 命名空间须分离。检测到源/目标是同一 FS、同一物理路径时拒绝推送，避免拷贝时截断自身；不能自动识别两个不同 wrapper 实际指向同一个本地 payload 的错误配置。

保留配套层才能重开含 Local/别名 SST 的数据库。位置日志是恢复所需文件，不能由外部清理程序任意删除。它是按目录追加的元数据日志，启动时回放，不在查询时重读；当前没有后台日志压缩/跨节点复制功能。已迁移源副本的恢复清理可能重试一个已不存在的源，具体 NotFound 语义仍依赖后端正确实现。

没有改变外部 CU/TOAST、PG XLOG、access compaction listener 或原 OBS connector 的内部实现。只对新增配套层的 I/O/通信数量作计数承诺；不把本地测试等同于 GaussDB 全栈和真实 OBS 验证。文件基类增加句柄引用字段，集成时需一起重新编译依赖这些 C++ 接口的二进制。

## 7. 原始记录

- [准备历史](../build-stage4/logs/stage4-history.log)、[mix-lvl 指针](../build-stage4/logs/mix-lvl-head.log)、[排除的 Delta 差异](../build-stage4/logs/excluded-delta-diff.log)。
- [6 份转移文档 SHA256](../build-stage4/logs/transferred-documents.sha256)。
- [命令记录](../build-stage4/logs/commands.log)。
- [迁移/并发最终验收](../build-stage4/logs/placement-final-3.log)、[读取 CPU 对照](../build-stage4/logs/read-cpu-final.log)、[native 冷启动](../build-stage4/logs/native-cold-open-final.log)。
- [MANIFEST 编解码](../build-stage4/logs/version-edit-level-placement-final.log)、[index DB 回归](../build-stage4/logs/index-db-basic-placement.log)、[options](../build-stage4/logs/options-placement.log)、[block](../build-stage4/logs/block-placement.log)、[WBWI](../build-stage4/logs/wbwi-placement.log)。
- 中间失败记录保留，包括永久缓存 pin 导致清理 pending 的 `transfer-cleanup-tests-1.log`。MANIFEST 新测试首次漏设必需 epoch_number 的失败保存在 `version-edit-placement.log`，补齐 fixture 后通过。

- [迁移触发额外限流的修复前复现](../build-stage4/logs/placement-pressure-before-fix.log)、[层级移动专项验收](../build-stage4/logs/level-move-placement-final.log)。修复后的限流不变及真实限额变化验收在最终配套日志中。
