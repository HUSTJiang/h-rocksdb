# 原生 Comparator 点读目录

点读目录只优化 block-based table 的 `index` CF。它从已经读取的原生 INDEX block separator 构造内存候选表，不新增 SST 元数据，不要求自定义 Comparator 实现额外接口，也不解读 KVPack 编码。未启用、不能安全建表或查找无法证明边界时，读取继续走 RocksDB 原生 INDEX Seek。

resident 增强采用 metadata 路由、radix 范围和预解码 DATA handle，48B 主条目替换原数组，first-key 存在时另计 16B；普通命中直接使用 handle，需要继续时按 ordinal 恢复原 INDEX iterator。cached INDEX 保留原主条目。DATA 延迟重建只在点读中使用固定栈 scratch，沿用 Comparator 字节判等契约；Bloom 复用仅作用于支持原生预计算 hash 的 reader。实现与本轮验收边界见 `kvpack_point_read_next_design.md`。

## 工作方式

- DB 参数 `enable_index_cf_acceleration` 仅对名为 `index` 的 column family 生效，并映射到 table option `enable_point_block_index`。其它 CF 保留原行为。
- 对符合条件的 binary INDEX block，每条原生 restart separator 对应一个内存目录项，保存 separator 在 INDEX bytes 内的 offset、长度和 24 字节原始前缀。目录项不复制完整键，也不访问 DATA block。
- 构造时检查 INDEX 编码完整性，并确认样本前缀全块单调递增或递减且有区分度。前缀只决定候选位置，不代表 Comparator 顺序或相等关系。查找用原 Comparator 验证候选及其前一个 separator，只有精确 lower bound 得到证明时才直接定位；否则回到同一个 INDEX block 的原生 Seek。
- KVPack 前 8 字节按字节序参与 Comparator 比较时，也仅作为这 24 字节候选前缀的一部分。代码不会把它转成整数、假设 payload 编码，或按 Comparator 名称选路径。复合字段、DESC/NULL、collation、raw 字段及其它排序语义最终都由用户提供的 Comparator 验证。
- Get 到达 DATA block 后仍使用现有查找、可见性回调、删除/范围墓碑、merge 与跨块逻辑。该目录不改短读语义，也不参与范围迭代。

## 创建与生命周期

只在最新版本的点读中尝试使用目录。显式 snapshot 查询继续走原生路径。

当 INDEX block 进入 block cache 且 index/filter block 缓存已开启时，目录随解析后的 block 一起建立并计入该 block 的内存占用。INDEX block 由 table reader 常驻时，首次符合条件的点读通过 `std::call_once` 构建；并发读共享同一份不可变目录。目录随所属的解析 INDEX block 一起被缓存淘汰或随 reader 释放，flush、compaction、Version 发布、回收和恢复仍沿用原有 SST 生命周期。

额外常驻内容是合格 INDEX restart separator 的约 32 字节目录项；它没有逐 key 表、持久化 sidecar 或独立缓存对象。实际占用取决于 INDEX block 和 restart separator 数量，不承诺对任意 SST 固定的 bit/key 比例。

## 原生回退条件

以下情况不使用目录：非 binary INDEX、带 timestamp 的 Comparator、INDEX block 太小、restart separator 不是独立完整 entry、编码异常、样本前缀不单调或无区分度、Comparator 边界验证失败。配置 `index_block_restart_interval` 大于 1 时，若构造检查无法确认每个 restart 都是完整 separator，也会回退。所有情况都由原生 INDEX iterator 负责查找。

## 正确性覆盖

`db_basic_test` 保留内存目录与原生 Seek 的差分测试，覆盖 bytewise 与自定义 Comparator、前缀递增/递减、内部键、INDEX value 两种编码和不符合条件时回退；数据库级测试覆盖 index CF 隔离、版本与 snapshot、范围删除、merge、并发 compaction、flush/WAL 恢复和重启。测试 Comparator 模拟 KVPack 的排序特征，不代表 GaussDB wire 格式；实际 KVPack Comparator 不需要改动。

### cudesc 与缓存配置

`enable_cudesc_cf_acceleration` 控制 cudesc 加速路径，默认开启。
`cudesc_cf_cache_index_and_filter_blocks` 为 false 时 index/filter 由 table reader 持有，为 true 时进入 block cache；`cudesc_cf_block_cache_type` 可选 `kHyperClock` 或 `kLRU`。
`cudesc_cf_block_cache_size` 默认 0，表示不覆盖列族已有的 block cache；非零时按指定类型和容量创建独立缓存。`index_cf_block_cache_size` 也支持相同的 0 语义，其原有默认容量保持不变。两侧的元数据驻留选项不受容量是否为 0 的影响。重新打开数据库时应继续传入所需选项。
