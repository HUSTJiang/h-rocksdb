# Rebuilding the integration tests

The paper and the current repository have separate build histories. The point and transaction drivers depend on instrumentation and file-format options in the frozen tree. The integration branch has different build targets and omits several of those options. Applying this overlay to a performance binary would change the experiment.

[check.py](check.py) starts from the same [public archive](../README.md) as the paper. It applies the frozen engine without the later restart-interval option, followed by [integration.patch.gz](integration.patch.gz). [inputs.json](inputs.json) identifies the frozen revision, the parent of the tested checkout and the modified inputs. The resulting 1,290 checked files include the four test sources, the ordered-boundary router and the versioned hash memtable.

We archived both the [working checkout logs](tests.json.gz) and the
[logs of a second build from the recovered files](reconstructed.json.gz).
The latter build used a separate source and binary directory. The verifier
checks the identifiers of every test, including the expected process exits.
The two builds run the same cases. We count each case once.

## Reproduction

Run the first command with no arguments to check the packaged logs offline. Run the second with the public archive to populate a new source directory. The commands assume the manuscript project as the working directory.

```bash
check=experiments/engine/integration/check.py
python3 -B "$check"
mkdir -p reproduction/build
python3 -B "$check" --archive reproduction/build/rocksdb.tar.gz --tree reproduction/build/integration
python3 -B "$check" --tree reproduction/build/integration

for mode in Release Debug; do
  out="reproduction/build/integration-$mode"
  cmake -G Ninja -S reproduction/build/integration -B "$out" \
    -DCMAKE_BUILD_TYPE="$mode" -DPORTABLE=OFF -DROCKSDB_BUILD_SHARED=OFF \
    -DWITH_GFLAGS=ON -DWITH_TESTS=OFF -DWITH_BENCHMARK_TOOLS=ON \
    -DWITH_CORE_TOOLS=OFF -DWITH_TRACE_TOOLS=OFF -DFAIL_ON_WARNINGS=OFF \
    -DWITH_SNAPPY=OFF -DWITH_LZ4=OFF -DWITH_ZSTD=OFF -DWITH_ZLIB=OFF \
    -DWITH_BZ2=OFF -DWITH_LIBURING=OFF
  targets=(route_read_index_test epoch_new_path_test epoch_delta_integration_test)
  if [ "$mode" = Debug ]; then targets+=(db_memtable_test); fi
  cmake --build "$out" --parallel 4 --target "${targets[@]}"
  mkdir -p "$out/fixtures"
  TEST_TMPDIR="$PWD/$out/fixtures" ctest --test-dir "$out" --output-on-failure \
    -R '^(route_read_index_test|epoch_new_path_test|epoch_delta_integration_test|db_memtable_test)$'
done
```

The reconstructed Release and Debug builds use the options above with liburing disabled. Both test sets use synchronous local file access. Five deliberately terminated Debug children repeat a single worker's start line. Only parent-reported passes count.

## Coverage

| Build | Table reader | Engine | Integration | Memtable | Total |
| --- | ---: | ---: | ---: | ---: | ---: |
| Release | 57 | 110 | 2 | — | 169 |
| Debug | 59 | 118 | 2 | 6 | 185 |

The two modes exercise many of the same cases. The totals count test executions in each mode. [tests.json.gz](tests.json.gz) retains seven full suite logs and the initial failures for replay and iterator construction, with the checkout path replaced by `<project>`.

* **Flush and reads.** A partitioned flush creates one ordered point iterator. Readers preserve the covering memtable range deletion across the transition to a flushed point. A lazily opened bottom iterator reserves a matching empty range slot in the merge when range deletions are enabled.
* **Recovery.** Replaying a WAL may flush more than once. A single version edit holds only one epoch delta. Each completed spill now contributes its own edit to the recovery batch in replay order. The final edit retains responsibility for advancing the log number. A separate regression fails the open before installation and checks another reopen.
* **Partitions.** `NewOrderedBoundaryRouter` uses a sorted, nonempty list of full user-key cut points. Equality selects the following interval. For 16 intervals, supply 15 increasing bounds, bytewise comparison, ordered-prefix routing and zero prefix length. The creation manifest records the router identity and bounds. Every reopen must supply the same map. This option cannot repartition an existing database.
* **Versioned hash memtable.** `NewVersionedHashMemTableFactory(65536)` accepts a power-of-two bucket count and requires bytewise keys, serialized insertion and no in-place updates. The tests cover option checks and the preservation of version history through ordered flush and reopen. The [ordered traversal tests](../../heads/README.md) time selected variants separately. Boundary cases cover variable key lengths, repeated revisions, equal prefixes and transitions between forward and backward iteration.
* **Removing a suffix.** Tests exercise concurrent flushes and multiple outputs for the same class, an alias in the retained prefix, packed and stashed owners, uncertain buckets, code reuse and older pinned images. The [controlled replay](../../research/suffix) applies the same rule to the instrumented tree.
* **Counting misses.** The integration branch had two duplicate counter updates. We removed one increment from each affected branch. Probes that miss inside and outside a bottom file's key range now count once. The sampled mode uses the high bits of a Weyl sequence to avoid selecting the same metric on each repetition of a two-event path. Pending samples flush on thread exit. The frozen performance tree already had single increments and used exact calibration counters for the paper.
* **Scope.** The process-exit evidence for the repaired paper build is under [WAL recovery](../../wal/recovery). Ordered flush alternatives are separately linked memtable factories in [heads](../../heads). These tests cover selected histories under local file semantics. They provide no guarantee of power-loss durability.
