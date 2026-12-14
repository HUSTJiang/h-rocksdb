# Source selection at a fixed memory cap

This experiment asks how accurately a compact directory identifies an upper file on a frozen layout. It compares RouteLSM's production 22-bit projection with an independently written four-slot cuckoo directory. The latter uses the sorted source-combination idea in [Chucky, Sections 3 and 4](https://nivdayan.github.io/chucky.pdf#page=4). We have no verified author implementation of Chucky or GRF for this experiment. No throughput or engine speedup follows from this census.

## Results on three additional seeds

Each row gives medians across seeds 43001, 43013 and 43037. Exact means the earliest candidate file is the true first source. A negative candidate means an absent key received at least one file candidate. No value lookup is performed.

| Layout | Local directory | Exact first (%) | Negative candidate (%) |
|---|---|---:|---:|
| Distinct | Production 22-bit projection | 97.65 | 6.84 |
| Distinct | 10-bit fingerprint and four two-bit IDs | 99.76 | 0.72 |
| Distinct | 11-bit fingerprint and one combination code | 99.88 | 0.38 |
| Distinct | 8-bit fingerprint and four two-bit IDs | 99.03 | 2.90 |
| Distinct | 9-bit fingerprint and one combination code | 99.51 | 1.46 |
| Versions | Production 22-bit projection | 98.51 | 4.60 |
| Versions | 10-bit or 11-bit fingerprint | overflow | overflow |
| Versions | 8-bit fingerprint and four two-bit IDs | 99.40 | 1.93 |
| Versions | 9-bit fingerprint and one combination code | 99.69 | 0.99 |

The independent directory is more precise at this operating point. The 48-bit bucket layouts run out of auxiliary space on the versions input. The same deterministic placement needs 9,017–9,388 overflow entries on these seeds. The measured demand depends on the two bucket choices, insertion order, occupancy and relocation limit. It is neither an inherent requirement of cuckoo hashing nor a measurement of Chucky.

## Construction and checks

* Each of three files has 100,000 records. The distinct case has 300,000 unique keys. In the versions case each file contains the same 50,000 shared keys plus 50,000 private keys, for 200,000 unique keys. The newest file holds point tombstones for 10,000 shared keys. They remain members of the directory. Every file in this fixture belongs to one route.
* The 16-byte key is the concatenation of two big-endian words, a permutation of ID plus seed and the ID. The key sets and ordering reproduce the M2 generator. The driver enumerates all distinct members. Each seed and layout also has 65,536 absent keys inside the intersection of the file key ranges. Both structures use the same 64-bit output of RouteLSM's persisted hash protocol with column family 1. The projection takes its low 32 bits as usual. The cuckoo directory uses the low word for the bucket and bits from the high word for the fingerprint.
* The driver rebuilds the actual capsules and calls ReadSourceProjectionEditor::Rebuild. Every answer is checked against an uncompressed class-to-first-source oracle. For the original seeds 101, 202 and 303, all six member counts, first-source counts, absent-query digests and negative candidate counts agree with the [archived SST census](m2.csv), extracted from M2-MOTIVATION-002, 100,000 per file. The three additional seeds use the same generator. This replay does not create physical SSTs.
* The independent reference stores one entry per physical record, including superseded versions and point tombstones. It inserts oldest file first and sorts keys within each file. The first address uses multiplicative range reduction. The alternate address reflects the first around an odd offset modulo 80,400. This involution supports a non-power-of-two bucket count. The offset depends on five low fingerprint bits. A zero fingerprint is remapped to 32 to preserve the same candidate buckets across all widths. After trying both buckets, a bounded random walk evicts one slot at a time. An unresolved entry after 1,024 steps goes to the overflow array. A placement that exceeds capacity still counts the required overflow entries and produces no search results.
* Within a bucket the four entries are sorted by source. Three possible source IDs produce 15 multisets of size four, each encoded by four bits. This specialization for three equal sources uses a direct enumeration of the multisets. A separate control stores each ID in two bits. The saved four bits allow one more fingerprint bit per slot. The common code does not implement Chucky's general Huffman optimization, variable level-specific fingerprint lengths, XOR placement, update maintenance, recovery or version publication.
* Queries decode both packed buckets and search the sorted overflow array. Every represented file for each member must appear among the candidates. The earliest candidate may come before the true source, yet never after it. Tombstone heads are checked separately. The CSV reports both the number of negative queries with any candidate and the total number of candidate files for those queries. The projection emits only the earliest candidate, so its total candidate-file field is empty.

## Memory and selection

The common cap is 488,000 bytes for the retained local directory and catalog. The production arena recorded 487,840–487,856 bytes for the new seeds. This includes the image, catalog, chunk allocations, arena allocation headers and glibc usable-size rounding. The arena itself can be shared across projections. A separate [allocation probe](arena_probe.cc) intercepts the actual make_shared allocation and finds [104 bytes](arena.csv) for the arena object and control block. Charging that allocation in full gives 487,944–487,960 bytes for the new seeds. The maximum over all six seeds is 487,976 bytes. For the reference we charge all 119 resident 4 KiB pages (487,424 bytes). The driver initializes all pages, checks residency with mincore and makes the mapping read-only before queries. Its header and decode table occupy 96 bytes. The 48-bit format uses 80,400 six-byte buckets and 512 eight-byte overflow slots, totaling 486,592 bytes before page rounding. The 40-bit format uses five-byte buckets and 10,240 overflow slots, totaling 484,016 bytes. Both charges include empty slots and padding. Both exclude the shared hash context, transient build state, full-key oracle, on-disk evidence, external allocator bookkeeping, other process memory and OS page tables. This budget measures storage assigned to the local structures. A process RSS comparison would need a separate measurement.

A pilot on the original three seeds exhausted the 512-entry reserve on repeated versions. We added the 40-bit format and fixed the placement rule across widths before running the additional seeds. Both formats and both source encodings appear in the [complete census](census.csv), including all failed constructions. The versions fixture deliberately concentrates three versions per shared key. These tests cover static precision and capacity only. A latest-value Get would still need to validate the full key, sequence and deletion state against the file reader.

## Reproduction

To check the archived counts with only Python, run this from the manuscript directory.

~~~bash
python3 -B experiments/research/check.py
~~~

For a complete replay, first build the [frozen RouteLSM library](../engine/README.md). Use Linux x86-64, 4 KiB pages, GCC 13.3 and gflags. Supply a new output directory.

~~~bash
trees="$PWD/reproduction/build"
bash experiments/research/replay.sh "$trees/route-paper-worktree" \
  "$trees/route-restart-candidate/librocksdb.a" "$PWD/reproduction/source-map"
~~~

The [driver](source_map.cc) takes no arguments. Its CSV is checked against the archive by [check.py](check.py). The script reports differences in live allocator bytes separately because glibc usable sizes can vary with heap layout. Three local executions produced identical census files. The third also reran the standalone arena probe. SHA-256 digests are listed below.

| Item | SHA-256 |
|---|---|
| RouteLSM static library | 39f50d2d85c9970477532e26264857cb4a538de7aeb70596686a56a31b5a6024 |
| Driver source | 2ea1f7e3c1e766ea8ee3438f93f221c55ec2087b1d6996e0c3ddf9bc54272915 |
| Executable | c673be2fcecba77c67e1a7f7d5204fbc59ab70082837f8b54aa00027f24a04ce |
| Census | ae9fe6c0c0f6ff1bd74071cb5444cbaab4edd9862ec98c26ff1c43e525a32161 |

## Selecting a class width

For a key whose first file has position *i*, count the *distinct* keys in all earlier files. Call this count *nᵢ*. If distinct keys independently choose uniform *b*-bit classes, then the probability of an exact start is (1 − 2⁻ᵇ)ⁿⁱ. The exponent for an absent key is the total number of distinct keys. The complement is the probability of giving that key a candidate. The estimate is conditional on a complete projection. It excludes markers, updates, stale entries and fallback. A nonuniform hash can invalidate the probabilities without invalidating the order bound.

[build_width.py](build_width.py) regenerates the driver from the archived census source and checks its hash. It keeps the same three files, includes the tombstones, rebuilds the production projection at every width from 18 to 24, checks every answer against the class oracle and records counts by first file. No pair of versions of the same user contributes two independent collision trials. The first-file weights are (100,000, 100,000, 100,000) for distinct keys and (100,000, 50,000, 50,000) with shared versions. The original and additional seed sets remain separate.

On the additional seeds, at 22 bits the predicted and observed medians are as follows. All entries are percentages. The last two columns refer to absent keys.

| Distribution | Predicted exact | Measured exact | Predicted candidate | Measured candidate |
| --- | ---: | ---: | ---: | ---: |
| Distinct | 97.66 | 97.65 | 6.90 | 6.84 |
| Shared versions | 98.53 | 98.51 | 4.66 | 4.60 |

The [84 reconstruction counts](width.csv), [build metadata](width.json) and [28 summaries](probabilities.csv) cover both seed sets. The largest absolute difference between a prediction and a three-seed median is 0.042 percentage points or less for exact starts and 0.137 percentage points or less for negative candidates. Working memory depends on the physical table geometry. Figure 2 uses the archived SST memory measurements. The replay checks its four accuracy points independently.

~~~bash
python3 -B experiments/research/check_width.py
trees="$PWD/reproduction/build"
python3 -B experiments/research/build_width.py "$trees/route-paper-worktree" \
  "$trees/route-restart-candidate/librocksdb.a" "$PWD/reproduction/width"
python3 -B experiments/research/check_width.py --replay "$PWD/reproduction/width"
~~~

## Encoding the class in its bucket

An independent [bucket-decoding audit](encoding.py) augments the same reconstruction without changing the search stream. It visits every class in each of the 84 directories and recovers its number from each of the two candidate locations. This covers 799,014,912 decodings, including classes for which both buckets coincide. It checks the distance on the circular array and calls the engine's own inverse operation. The [per-layout records](encoding.csv) contain the actual number of identities and slots. File-local hashes can coincide, so the six unique-key layouts at 22 bits have between 299,995 and 299,999 identities.

With 300,000 keys in three files, half the bucket count is 41,666 or 41,667. A seven-bit quotient and a three-bit handle take ten bits per slot. There are four slots and one uncertainty bit per bucket. This accounts for 427,077 to 427,087 bytes before the catalog, allocation and object overheads. The measured allocation is 487,824 to 487,840 bytes in this run. See [the original census](census.csv) for the equal-space comparison. Additional overheads in the engine, such as filters and file readers, are outside this accounting.

~~~sh
python3 -B experiments/research/encoding.py
python3 -B experiments/research/encoding.py --tree "$trees/route-paper-worktree" \
  --library "$trees/route-restart-candidate/librocksdb.a" --out "$PWD/reproduction/encoding"
~~~
