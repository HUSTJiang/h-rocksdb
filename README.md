## RocksDB: A Persistent Key-Value Store for Flash and RAM Storage

[![CircleCI Status](https://circleci.com/gh/facebook/rocksdb.svg?style=svg)](https://circleci.com/gh/facebook/rocksdb)
[![Appveyor Build status](https://ci.appveyor.com/api/projects/status/fbgfu0so3afcno78/branch/main?svg=true)](https://ci.appveyor.com/project/Facebook/rocksdb/branch/main)
[![PPC64le Build Status](http://140-211-168-68-openstack.osuosl.org:8080/buildStatus/icon?job=rocksdb&style=plastic)](http://140-211-168-68-openstack.osuosl.org:8080/job/rocksdb)

RocksDB is developed and maintained by Facebook Database Engineering Team.
It is built on earlier work on [LevelDB](https://github.com/google/leveldb) by Sanjay Ghemawat (sanjay@google.com)
and Jeff Dean (jeff@google.com)

This code is a library that forms the core building block for a fast
key-value server, especially suited for storing data on flash drives.
It has a Log-Structured-Merge-Database (LSM) design with flexible tradeoffs
between Write-Amplification-Factor (WAF), Read-Amplification-Factor (RAF)
and Space-Amplification-Factor (SAF). It has multi-threaded compactions,
making it especially suitable for storing multiple terabytes of data in a
single database.

Start with example usage here: https://github.com/facebook/rocksdb/tree/main/examples

See the [github wiki](https://github.com/facebook/rocksdb/wiki) for more explanation.

The public interface is in `include/`.  Callers should not include or
rely on the details of any other header files in this package.  Those
internal APIs may be changed without warning.

Questions and discussions are welcome on the [RocksDB Developers Public](https://www.facebook.com/groups/rocksdb.dev/) Facebook group and [email list](https://groups.google.com/g/rocksdb) on Google Groups.

## Delta 和 Index 本地测试

在 Linux 上准备 Bash、CMake 3.13 或更高版本、Make、支持 C++17 的编译器和 Python 3.7 或更高版本。从源码根目录运行以下命令，脚本会编译所需目标。

```sh
./tools/test_delta_local.sh
./tools/test_index_local.sh
```

**Delta** 使用 `gdct_simulation_bench` 在 Delta 列族上分别运行原生删除、仅 L0 分区、仅 GDCT、L0 分区加 GDCT 四种模式。每组对 2 张表、4 个 CU 执行插入、更新、合并删除和扫描，并核对完成数和数据错误数。

**Index** 比较当前分支 `enable_index_cf_acceleration` 关闭和开启两组。每组独立建库、写入并刷盘，再用 8 个线程预热和计时。每次查询先从 Index 取出行位置，按它在 Delta 上执行 1 次 Seek，再对该 CU 的 14 个 CUDesc 描述逐个执行 Get。两组使用相同的数据、查询序列和 256 MiB Index 块缓存。

| Index 规模 | 每组 Index 记录 | 每组预热查询 | 每组计时查询 |
| --- | ---: | ---: | ---: |
| `smoke`（默认） | 120,000 | 1,024 | 8,192 |
| `full` | 60,000,000 | 1,000,000 | 20,000,000 |

```sh
./tools/test_index_local.sh full
```

Index 的 `phase=read` 输出包含实测调用次数、完整查询吞吐、墙钟耗时、采样 P50/P95/P99 延迟、每查询 CPU 时间和读进程峰值 RSS。完整规模每组应完成 2,000 万次 Index Get、2,000 万次 Delta Seek 和 2.8 亿次 CUDesc Get。

两套脚本均以退出码 0 表示通过。默认共用 `build-local-tests/` 构建目录，可用 `BUILD_DIR` 和 `JOBS` 调整构建位置和并行度。测试库使用临时目录，运行结束后自动清理。完整规模请将 `TMPDIR` 指向预留数十 GiB 空间的磁盘。

## License

RocksDB is dual-licensed under both the GPLv2 (found in the COPYING file in the root directory) and Apache 2.0 License (found in the LICENSE.Apache file in the root directory).  You may select, at your option, one of the above-listed licenses.
