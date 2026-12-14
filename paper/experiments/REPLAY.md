# Checking and repeating the full-value experiments

> This working plan includes paused experiments. Page numbers refer to an extended draft. For the current paper and its 14-page supplement, see the [review inventory](../review-files.txt) and [experiment index](README.md).

## Start with the archived observations

The complete archive includes the raw evidence used by the checkers, the derived tables and the source files for the charts. From the directory containing `main.tex`, use the [pinned packages](../requirements.txt) and run the following commands.

~~~sh
python3 -B experiments/verify_results.py
python3 -B reproduce.py --check
~~~

To audit one study, run its report script with no arguments unless the table below specifies an action. The [verification list](verify_extensions.py) gives the exact commands, including the engine checks, text comparisons and figure regeneration. The second command also typesets both documents from clean copies. These are offline checks. They re-parse archived evidence, so they can catch inconsistent tables and text but cannot detect every possible measurement error.

## Navigate the studies

| Question | Data and offline checks | Supplement pages |
| --- | --- | --- |
| How were the native reads selected? | [All candidates](tuning/results/configurations.csv), [per-window data](tuning/results/all_windows.csv), [selection replay](selection_text.py) | 6, 25 |
| Does the result survive a common profile? | [Original and starred settings](matched/check.py), [ArceKV build](arce/README.md), [controller and rates](arce/report_arce.py), [text](systems_text.py) | 1, 6, 7 |
| Does the same change help both reads and updates? | [Eight MiB comparison](combined/report_combo.py), [controlled memtable variants](heads/README.md), [16 MiB comparison](reader/buffers/report_buffers.py) | 2–3, 8, 10, 16, 18, 23 |
| Is the result sensitive to the key layout? | [Route definitions](ycsb/routes/README.md), [long runs](ycsb/routes/long/long_routes.py), [repeat block](ycsb/routes/long/replay/repeat.py) | 4, 9, 11 |
| Which requests still need an ordered index? | [D, E and F](extended/README.md), [scan checks](extended/scans/report_scans.py) | 12 |
| What if popularity, scale or memory changes? | [Uniform](uniform/report_uniform.py), [pressure](uniform/pressure/report_pressure.py), [ten million rows](scale/report_scale.py), [write buffers](scale/capacity/report_capacity.py), [same files across budgets](scale/reopen/report_reopen.py) | 13–15, 24 |
| What happens on the write path? | [Admission](admission/report_gate.py), [dedicated writer](service/report_service.py), [prefaulting](prefault/report_pages.py), [log and exit tests](wal/README.md) | 17, 21 |
| Can an in-file optimization explain a speedup? | [Offset decoding and mapped reads](reader/report_reader.py), [per-thread positions](reader/positions/report_positions.py) | 18–19 |
| When is a class absent, and where should a search resume? | [Ownership tests](research/suffix/README.md), [continuation](research/continuation/report_resume.py), [earlier maintenance costs](costs/legacy.py) | 5, 20, 22 |

The two modes of the authors' Disco source tree have distinct indexes. The two policies in the ArceKV tree share a build. These are six configurations including RocksDB 8.1.1 and RouteLSM. The star in Figures 6 and 7 identifies the fixed 1 KiB, 4 MiB-buffer configuration of those two engines. The dedicated writer, version chains and larger buffers belong to follow-up comparisons. A later change to the checkout does not change the identity of a measured executable.

### Denominators and pairing

* In the point client one database can serve several miss fractions. They share its files. A database tested at four miss fractions provides one observation for each fraction.
* A transaction rate before drain uses worker completion. The other rate charges the interval through flush and drain. A timed read or update P99 describes the foreground operation. A latency written as `>1999` was beyond the histogram limit. Check the [censoring logic](uniform/bounded.py) for the affected windows.
* The same load and request seeds identify a paired comparison within one study. Some studies deliberately replay the same files or prefixes. Keep these repeats together. Compute ratios within a pair and then take a median. Dividing the two plotted medians can give a different result.
* [Interrupted runs](interruptions/README.md), failed pilots, checks of API semantics and sensitivity repetitions have separate records. They do not contribute extra observations to the performance bars.

## Repeat a database measurement

Run the engine commands from a checkout with the manuscript under `paper/`. The reference layout expects a Linux cgroup v2 host with a user systemd instance, CPU IDs 0–15, controllable memory and swap limits and a local filesystem for the databases. The [engine guide](engine/README.md), [native readers](point/README.md), [RemixDB and DiscoDB](peers/README.md) and [ArceKV](arce/README.md) describe the source and toolchain inputs. Preserve the versions recorded in each build manifest when reproducing an archived row. The final integration tests use their own [reconstructed checkout](engine/integration/README.md).

The measured binaries, uncompressed database files, compiler toolchains and external repositories are not embedded in the ZIP. Build the prerequisites of a study before calling its runner. The build helpers name each parent input explicitly. For example, the [matched builder](matched/build.py) uses the native and full-value clients. The [six-system builder](arce/build_arce.py) also needs the ArceKV source. The [16 MiB builder](reader/buffers/build_buffers.py) needs the earlier linked-head, streaming and service-thread inputs.

With the validated six-system executables in `build/route-triptych/arce-bin`, an independent repeat uses the commands below. Choose an unused directory on the target filesystem. A fresh destination keeps new results separate from the paper evidence.

~~~sh
study=paper/experiments/arce
trial=build/route-repeat-six
python3 -B "$study/run_arce.py" register --out "$trial"
python3 -B "$study/run_arce.py" run --out "$trial"
python3 -B "$study/report_arce.py" --raw "$trial" --dest "$trial/export" --rebuilt
~~~

The checkers that support `--rebuilt` accept local executable digests while still checking internal identities, schedules, results and operation counts. Omit the flag when checking the original build. Where supported, `--progress` audits a completed prefix without publishing an incomplete study.

The buffer study uses `--raw` on both phases. With the prerequisite builds and a clean work area, run the following sequence.

~~~sh
study=paper/experiments/reader/buffers
trial=build/route-repeat-buffers
python3 -B "$study/build_buffers.py" build
python3 -B "$study/build_buffers.py" validate
python3 -B "$study/run_buffers.py" register --raw "$trial"
python3 -B "$study/run_buffers.py" run --raw "$trial"
python3 -B "$study/report_buffers.py" --raw "$trial" --dest "$trial/export" --rebuilt
~~~

The runners serialize database activity with a common advisory lock. A registered plan records streams, rotation order and binary identities before the first load. On interruption, check the study's incomplete directory before resuming. The [journal](interruptions/journal.py) preserves the handling of the recorded attempts.

### Measuring storage reads

The [large database runner](scale/run_scale.py) creates the data images used by the [fixed-file runner](scale/reopen/run_reopen.py). Keep the original `scale` directory when collecting these measurements. Supply its path via `--inputs` at registration when using a new location. The second experiment takes independent copies, verifies that the copies start with no resident pages, then charges the file reads and verifies hashes inside a fresh cgroup. A read-only run must preserve the immutable-file inventory. A B run can change the copy.

The [instrumented clients](scale/reopen/build_reopen.py) bracket timed work with [process counters](scale/reopen/cost.h). The deltas measure [Linux process I/O](https://man7.org/linux/man-pages/man5/proc_pid_io.5.html) and [process CPU time](https://man7.org/linux/man-pages/man2/getrusage.2.html), including background threads. The resulting bytes per operation are sensitive to kernel caching and read-ahead. They do not count NAND traffic. Page priming, opening the engine, warming and the final verification pass are outside the interval. On B, the process counters include drain.
