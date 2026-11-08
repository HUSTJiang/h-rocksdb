# GaussDB 事务路径低风险优化（2026-11-09）

基线：`7e99801`。范围限定在事务侧，不改 CF 读写、后台行为或 benchmark 基线。

## 1. 改动清单

### 1.1 derived read-only txn 的 release 记账修复

`GaussdbTxnDB::BeginReadOnlyDerivedTransaction` 每次都会向
`derived_txns_num_` 插入一条记录，但唯一的删除路径在
`GaussdbTxn::~GaussdbTxn` 的 `assert(DestructTransactionInvariantCheck(...))` 里。
Release 构建使用 `-DNDEBUG`，assert 被编译掉，结果是：

- 每个 derived read txn 多一次 `derived_txns_map_mutex_` + unordered_map 操作；
- map 只增不删，长期运行会持续增长。

修复：只在 `#ifndef NDEBUG` 下维护该 map。Release 下完全跳过，debug 下 invariant
检查保持不变。

位置：`utilities/transactions/gaussdb/gaussdb_txn_db.cc:562-586`。

### 1.2 WBWI generic 点查/MultiGet 去掉每 key 堆分配

`WriteBatchWithIndex::GetFromBatchAndDBImpl<false>` 原来调用
`WriteBatchWithIndexInternal::GetFromBatch()`，后者每次都会
`new WBWIIteratorImpl`，即使事务的 write batch 为空。IndexPoint 路径
（`index` / 加速 `cudesc`）已有 empty fast path + 栈上 iterator，generic 路径没有。

修复：

- generic 单 key 路径：`Count()==0` 直接返回 `kNotFound`；非空时用栈上
  `WBWIIteratorImpl` 复用同一个 iterator 重载。
- generic MultiGet 路径：与 IndexPoint 一样，在整批 key 上复用同一个栈上
  iterator，不再每 key `new/delete`。
- 新增 `GenericRead::EmptyBatch` / `GenericRead::StackIterator` /
  `GenericRead::MultiEmptyBatch` / `GenericRead::MultiStackIterator` 同步点，
  用于回归测试确认路径选择。

位置：`utilities/write_batch_with_index/write_batch_with_index.cc:541-730`。

### 1.3 `SetName` 的全局 name-map 双锁合并

原实现先 `GetTransactionByName()`（`name_map_mutex_` 一次），再
`RegisterTransaction()`（同一把锁第二次）。Release 下每次命名事务 begin
要拿两次锁，commit/rollback 再拿一次。

修复：`RegisterTransaction` 改为返回 `Status`，在同一个锁内完成
“查重 + emplace”。`SetName` 失败时清空 `name_`，保持原来“失败后可以换名重试”的语义。
同时把并发重名从 release 下的覆盖写变成了确定性的 `InvalidArgument`。

位置：`utilities/transactions/pessimistic_transaction.cc:1156-1177`、
`utilities/transactions/pessimistic_transaction_db.cc:720-735`、
`utilities/transactions/pessimistic_transaction_db.h:148`。

### 1.4 可见性热路径 debug 日志消除

`GaussdbTxnDB::IsInSnapshot` 和 `CSNLogGetCommitSeqNo` 每次可见性判断都会调用
`ROCKS_LOG_DEBUG`。INFO 级别下虽然不输出，但仍会走一次日志函数调用和参数求值。
修复：先判断 logger 非空且级别为 DEBUG，再调用日志宏。

位置：`utilities/transactions/gaussdb/gaussdb_txn_db.h:186-193`、
`utilities/transactions/csnlog/csnlog.cc:225-228`。

## 2. 微基准

基准程序见附录 A（同时保留在本地 `docs/bench_results/gaussdb-txn-p0-20261109/`，
该目录被仓库 `.gitignore` 忽略）。它打开一个普通 DB，命中一个 memtable key，
然后对一个 **空的** `WriteBatchWithIndex` 调用 `GetFromBatchAndDB` /
`MultiGetFromBatchAndDB`，并用全局 `operator new` 计数统计分配次数。

A/B 方式：用 `git show HEAD:utilities/write_batch_with_index/write_batch_with_index.cc`
重建 baseline 静态库，再恢复当前源码重建 current 静态库；基准程序分别链接两份
`librocksdb.a`。命令：

```sh
g++ -std=gnu++17 -O2 -DNDEBUG -I<rocksdb>/include -I<rocksdb> \
    wbwi_read_bench.cc librocksdb_<variant>.a \
    -llz4 -lzstd -luring -lgflags -lpthread -ldl -o wbwi_bench_<variant>
./wbwi_bench_<variant> <db_path> 2000000 256
```

结果（两次运行）：

| 场景 | baseline | current |
| --- | --- | --- |
| 单 key，2,000,000 次 | 2,000,000 allocs，247.5 / 249.5 ns/op | 0 allocs，193.9 / 183.0 ns/op |
| MultiGet 256 keys × 2,000 次 | 582,000 allocs，472.0 / 427.1 ns/key | 70,000 allocs，390.9 / 452.5 ns/key |

单 key 路径每次 Get 正好少一次堆分配，微基准里约 22%–27% 的端到端提升
（包含 DB Get 成本）；MultiGet 少掉的 512,000 次分配恰好等于
2,000 × 256，即每个 key 一次。

## 3. 验证

均使用 ASAN Debug 构建（`build-asan`）：

| 测试 | 结果 |
| --- | --- |
| `write_batch_with_index_test` | 67/67 passed |
| `transaction_test` | 804 passed，10 disabled |
| `db_basic_test` | 255 passed，2 disabled |
| `db_secondary_test` | 37 passed，2 disabled |

Release 构建：`build-mix-final-release` 以 `-O3 -DNDEBUG` 成功编译
`librocksdb.a`，验证 `#ifndef NDEBUG` 分支和 name-map 改动在 release 下可编译。

说明：`gdct_txn_test` / `gdct_recovery_test` 的源码（`delta/gdct_txn_test.cc`）
不在当前工作树中，现有二进制是改动前链接的，且旧对象引用了当前库已不存在的 API，
无法直接重链。GaussDB 专项端到端验证需要在包含该测试源码的构建树中补跑。

## 4. 未做项

- commit-without-prepare 跳过内部 prepare：需要先确认 GaussDB 实际 commit 路径，
  且涉及 WAL 恢复和 seq 计数，风险高于本次范围。
- 轻量 snapshot（只保留 `command_seq`）：需要 GaussDB 侧确认 RocksDB snapshot
  不参与隔离/冲突校验，适合单独做 opt-in。
- `published_spans_` 分片、delta CF 名称缓存等小项：等 profile 后再评估。

## 附录 A：WBWI 读路径微基准源码

```cpp
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <vector>

#include "rocksdb/db.h"
#include "rocksdb/options.h"
#include "rocksdb/utilities/write_batch_with_index.h"

static std::atomic<uint64_t> g_allocs{0};

void* operator new(std::size_t n) {
  g_allocs.fetch_add(1, std::memory_order_relaxed);
  if (void* p = std::malloc(n)) return p;
  throw std::bad_alloc();
}
void* operator new[](std::size_t n) {
  g_allocs.fetch_add(1, std::memory_order_relaxed);
  if (void* p = std::malloc(n)) return p;
  throw std::bad_alloc();
}
void operator delete(void* p) noexcept { std::free(p); }
void operator delete[](void* p) noexcept { std::free(p); }
void operator delete(void* p, std::size_t) noexcept { std::free(p); }
void operator delete[](void* p, std::size_t) noexcept { std::free(p); }

using namespace ROCKSDB_NAMESPACE;

static double RunPoint(DB* db, WriteBatchWithIndex* batch, int iters) {
  ReadOptions ro;
  std::string value;
  for (int i = 0; i < 10000; ++i) {
    Status s = batch->GetFromBatchAndDB(db, ro, "k", &value);
    if (!s.ok()) std::abort();
  }
  g_allocs.store(0, std::memory_order_relaxed);
  auto start = std::chrono::steady_clock::now();
  for (int i = 0; i < iters; ++i) {
    value.clear();
    Status s = batch->GetFromBatchAndDB(db, ro, "k", &value);
    if (!s.ok() || value != "v") std::abort();
  }
  auto end = std::chrono::steady_clock::now();
  double ns =
      std::chrono::duration_cast<std::chrono::nanoseconds>(end - start).count();
  std::printf("point iters=%d allocs=%llu ns_per_op=%.2f\n", iters,
              static_cast<unsigned long long>(
                  g_allocs.load(std::memory_order_relaxed)),
              ns / iters);
  return ns / iters;
}

static double RunMulti(DB* db, WriteBatchWithIndex* batch,
                       const std::vector<std::string>& keys, int iters) {
  ReadOptions ro;
  std::vector<Slice> slices;
  slices.reserve(keys.size());
  for (const auto& key : keys) slices.emplace_back(key);
  std::vector<PinnableSlice> values(keys.size());
  std::vector<Status> statuses(keys.size());
  for (int i = 0; i < 100; ++i) {
    batch->MultiGetFromBatchAndDB(db, ro, db->DefaultColumnFamily(),
                                  keys.size(), slices.data(), values.data(),
                                  statuses.data(), false);
    for (auto& s : statuses) {
      if (!s.ok()) std::abort();
    }
  }
  g_allocs.store(0, std::memory_order_relaxed);
  auto start = std::chrono::steady_clock::now();
  for (int i = 0; i < iters; ++i) {
    for (auto& v : values) v.Reset();
    batch->MultiGetFromBatchAndDB(db, ro, db->DefaultColumnFamily(),
                                  keys.size(), slices.data(), values.data(),
                                  statuses.data(), false);
    for (auto& s : statuses) {
      if (!s.ok()) std::abort();
    }
  }
  auto end = std::chrono::steady_clock::now();
  double ns =
      std::chrono::duration_cast<std::chrono::nanoseconds>(end - start).count();
  std::printf("multi keys=%zu iters=%d allocs=%llu ns_per_op=%.2f "
              "ns_per_key=%.2f\n",
              keys.size(), iters,
              static_cast<unsigned long long>(
                  g_allocs.load(std::memory_order_relaxed)),
              ns / iters, ns / (iters * static_cast<double>(keys.size())));
  return ns / iters;
}

int main(int argc, char** argv) {
  if (argc < 3) {
    std::fprintf(stderr, "usage: %s <db_path> <point_iters> [multi_keys]\n",
                 argv[0]);
    return 1;
  }
  const std::string path = argv[1];
  const int point_iters = std::atoi(argv[2]);
  const int multi_keys = argc > 3 ? std::atoi(argv[3]) : 256;

  Options options;
  options.create_if_missing = true;
  options.use_direct_reads = false;
  DestroyDB(path, options);
  DB* db = nullptr;
  Status s = DB::Open(options, path, &db);
  if (!s.ok()) {
    std::fprintf(stderr, "open failed: %s\n", s.ToString().c_str());
    return 1;
  }
  s = db->Put(WriteOptions(), "k", "v");
  if (!s.ok()) std::abort();

  std::vector<std::string> keys;
  keys.reserve(multi_keys);
  for (int i = 0; i < multi_keys; ++i) {
    keys.push_back("k" + std::to_string(i));
    s = db->Put(WriteOptions(), keys.back(), "v");
    if (!s.ok()) std::abort();
  }

  WriteBatchWithIndex batch(BytewiseComparator(), 0, true);
  RunPoint(db, &batch, point_iters);
  RunMulti(db, &batch, keys, std::max(1, point_iters / 1000));

  delete db;
  DestroyDB(path, options);
  return 0;
}
```

原始输出：

```text
=== baseline run 1 ===
point iters=2000000 allocs=2000000 ns_per_op=247.51
multi keys=256 iters=2000 allocs=582000 ns_per_op=120831.41 ns_per_key=472.00
=== current run 1 ===
point iters=2000000 allocs=0 ns_per_op=193.92
multi keys=256 iters=2000 allocs=70000 ns_per_op=100064.94 ns_per_key=390.88
=== baseline run 2 ===
point iters=2000000 allocs=2000000 ns_per_op=249.53
multi keys=256 iters=2000 allocs=582000 ns_per_op=109347.51 ns_per_key=427.14
=== current run 2 ===
point iters=2000000 allocs=0 ns_per_op=182.95
multi keys=256 iters=2000 allocs=70000 ns_per_op=115833.99 ns_per_key=452.48
```
