# Build the measured engine from public RocksDB sources

The measured RouteLSM tree is revision `f31cb6c1bb335a772f1ff25fb133deb66c751995` with the restart-interval change in `../locality/provenance/restart_interval.patch`. The included source overlay reconstructs the implementation and its build inputs from the public RocksDB 8.1.1 release at `6a436150417120a3f9732d65a2a5c2b8d19b60fc`. Both license files and upstream copyright notices are in the public source archive. The overlay contains source and build changes from the frozen storage fork.

Use Python 3.12, Git, CMake, Ninja, a C++ compiler and gflags development headers. Obtain the commit archive from the [official repository](https://github.com/facebook/rocksdb/tree/6a436150417120a3f9732d65a2a5c2b8d19b60fc). Its SHA-256 is `ab1eb00afb11535a765034ceb4e311ea53b82f2549d28985035ad7ae86d8af84`. Run from the manuscript project directory with new source destinations.

```bash
study="$PWD/experiments"
trees="$PWD/reproduction/build"
mkdir -p "$trees/route-baselines/rocksdb-8.1.1-6a436150/src"
curl -fL https://codeload.github.com/meta/rocksdb/tar.gz/6a436150417120a3f9732d65a2a5c2b8d19b60fc -o "$trees/rocksdb.tar.gz"
python3 "$study/engine/prepare.py" "$trees/route-paper-worktree" --archive "$trees/rocksdb.tar.gz"
stock="$trees/route-baselines/rocksdb-8.1.1-6a436150"
tar -xzf "$trees/rocksdb.tar.gz" --strip-components=1 -C "$stock/src"
python3 "$study/engine/prepare.py" "$stock/src" --upstream
flags=(-G Ninja -DCMAKE_BUILD_TYPE=Release -DPORTABLE=OFF -DROCKSDB_BUILD_SHARED=OFF
       -DWITH_GFLAGS=ON -DWITH_TESTS=OFF -DWITH_SNAPPY=OFF -DWITH_LZ4=OFF -DWITH_ZSTD=OFF
       -DWITH_ZLIB=OFF -DWITH_BZ2=OFF -DWITH_BENCHMARK_TOOLS=OFF -DWITH_CORE_TOOLS=OFF
       -DWITH_TRACE_TOOLS=OFF -DWITH_LIBURING=OFF -DFAIL_ON_WARNINGS=OFF)
cmake -S "$trees/route-paper-worktree" -B "$trees/route-restart-candidate" "${flags[@]}"
cmake --build "$trees/route-restart-candidate" --target rocksdb --parallel 8
cmake -S "$stock/src" -B "$stock/build" "${flags[@]}"
cmake --build "$stock/build" --target rocksdb --parallel 8
```

`prepare.py` verifies all 1,291 selected C/C++ sources, headers and build inputs before installing the reconstructed source directory. `source.json` lists the public and research revision identifiers, modified-file digests before the restart change, and final input digests. Compiler versions and compiled-in paths can affect binary hashes.

The measured upstream static library contains 330 object files with GCC 11.4.0 identification. The RouteLSM library contains 369 GCC 11.4.0 objects and one GCC 13.3.0 object, `read_table.cc.o`, which implements the option used to write blocks at restart interval four. The [point](../point/README.md), [YCSB-C](../ycsb/README.md) and [locality](../locality/README.md) directories identify the measured drivers and commands. With these rebuilt source trees, pass `--route-include "$trees/route-paper-worktree/include"` when building the ten-field YCSB driver.

For the checkout that includes the flush, replay, routing and iterator regressions, use the [separate integration overlay and test instructions](integration/README.md). The test builds and the performance builds have distinct input inventories.
