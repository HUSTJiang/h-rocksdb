"""Export portable multi-field observations and render a Chinese experiment-log entry."""
import argparse
import csv
import hashlib
import json
from pathlib import Path
import re
import shutil
from statistics import median

from run import BUILD, HERE, SEEDS, collect


def report(out, dest):
    dest.mkdir(parents=True, exist_ok=True)
    assert collect(out) == 9
    fixtures = [json.loads(p.read_text()) for p in out.glob("*/result.json")]
    with (out / "paired.csv").open() as f:
        pairs = [{k: v if k == "phase" else float(v) for k, v in r.items()} for r in csv.DictReader(f)]
    assert len(fixtures) == 18 and len(pairs) == 9
    for work in "CBA":
        grp = [r for r in pairs if r["phase"] == work]
        assert {(int(r["load_seed"]), int(r["request_seed"])) for r in grp} == set(SEEDS)
    for src, name in [(out / "paired.csv", "field-pairs.csv"), (out / "all.csv", "field-windows.csv")]:
        shutil.copyfile(src, dest / name)
    def load(file):
        return json.loads(file.read_text())
    evidence = {"reported": load(out.parent / "provenance.json"), "measured_arms": {}}
    for result in sorted(out.glob("*/result.json")):
        folder = result.parent
        measured_config = folder / "measured-config.json"
        cfg = load(measured_config if measured_config.is_file() else folder / "config.json")
        evidence["measured_arms"][folder.name] = cfg["sha"]
    reused = [c["reuse"] for c in load(out / "protocol.json") if "reuse" in c]
    if reused:
        initial = Path(reused[0]).parent
        evidence["first_batch"] = load(initial.parent / "provenance.json")
        original, revised = evidence["first_batch"], evidence["reported"]
        recovered = (HERE / "client.cc").read_text().replace(
            "// The last histogram bin represents all rounded latencies >= 2,000 us.",
            'require(q < 2000, "P99 overflow");')
        assert hashlib.sha256(recovered.encode()).hexdigest() == original["harness"]["client.cc"]
        assert original["native_core"] == revised["native_core"]
        assert original["shared_objects"]["core_workload.o"] == revised["shared_objects"]["core_workload.o"]
        for engine in ("route", "upstream"):
            assert original["engines"][engine]["library"] == revised["engines"][engine]["library"]
            assert (initial.parent / (engine + ".o")).read_bytes() == (out.parent / (engine + ".o")).read_bytes()
        evidence["reporting_change"] = {
            "engine_objects_and_static_libraries_identical": True,
            "native_generator_object_and_source_identical": True,
            "verified_client_source_delta": "Removed the post-validation last-histogram-bin error.",
            "repeated_both_arms": "A/load-7237/request-8263",
            "original_run_directory": "build/route-ycsb-dec12/formal01"}
        attempts = {}
        for engine in ["route", "upstream"]:
            folder = initial / ("A-7237-" + engine)
            attempts[engine] = {"raw_log": (folder / "raw.log").read_text(), "exit": load(folder / "exit.json"),
                                "exe_sha256": load(folder / "config.json")["sha"]}
        raw = attempts["route"]["raw_log"]
        first_seconds = re.search(r"RESULT records=1000000 .*? seconds=([\d.]+) inclusive_seconds=([\d.]+)", raw)
        assert first_seconds and "P99 overflow" in raw and " read=" not in raw and attempts["route"]["exit"]["code"] == 2
        (dest / "field-first-attempt.json").write_text(json.dumps(attempts, indent=2) + "\n")
    (dest / "field-provenance.json").write_text(json.dumps(evidence, indent=2) + "\n")
    print("""
<a id="e1-ycsbc-field-001"></a>

## E1-YCSBC-FIELD-001 — 2026-12-12

**目的。** 测量读十个字段、更新一个字段的原生 YCSB-C 事务在 RouteLSM 与官方 RocksDB 8.1.1 上的闭环吞吐、读写 P99 与排空后台工作的代价。

**设置。** 每个独立库从空库装载 100 万条原生 32 B 文本主键及十个 100 B 字段。键以 `user` 开头，后接补零的 FNV64(id) 十进制串，所有键前八字节相同。字段名按固定顺序隐式编码，一次读取向客户端返回全部十个字段；一次更新通过共同的分片锁、完整行 Get 与 Put 原子替换一个字段。8 个闭环线程，scrambled Zipf θ=0.99。每次刷新、排空、重开，先执行 524,288 次全行预热读。C、B、A 各执行 16,777,216、8,388,608、4,194,304 次事务，分别为 100%、95%、50% 读。装载/请求种子为 7207/8231、7237/8263、7253/8291。计时与排空后重开，逐字节核验每条记录的十个字段，并核验完整行数。

**资源与引擎。** 每次从装载开始独立限制 2 GiB（含文件缓存与客户端），禁用 swap，使用 0–15 号核。双方启用 mmap 和异步 WAL，关闭压缩，4 KiB 数据块、4 MiB 写缓冲和目标文件。RouteLSM 的重启间隔为 4，关闭数据块缓存。官方 RocksDB 沿用此前单字段测试选定配置，C 用 restart 4、64 MiB LRU，B 用 restart 16、无 LRU，A 用 restart 16、64 MiB LRU，均使用 10 bits/key Bloom。表中两端吞吐与 P99 为各端中位数，比值为三组配对比的中位数及实测范围。

| 负载 | RouteLSM Mops/s | RocksDB Mops/s | 前台吞吐比 [min, max] | 含排空吞吐比 [min, max] | 读 P99 µs（Route / Rocks） | 更新 P99 µs（Route / Rocks） |
|---|---:|---:|---|---|---|---|""")
    for phase in "CBA":
        r = [x for x in pairs if x["phase"] == phase]
        def med(k):
            return median(x[k] for x in r)
        def interval(k):
            vals = [x[k] for x in r]
            return f"{median(vals):.3f} [{min(vals):.3f}, {max(vals):.3f}]"
        def latency(k):
            q = med(k)
            return ">1999" if q == 2000 else f"{q:.0f}"
        print(f"| {phase} | {med('route_qps')/1e6:.3f} | {med('upstream_qps')/1e6:.3f} | "
              f"{interval('ratio')} | {interval('inclusive_ratio')} | "
              f"{latency('route_read_p99')} / {latency('upstream_read_p99')} | "
              + (f"{latency('route_update_p99')} / {latency('upstream_update_p99')} |" if phase != "C" else "— |"))
    print("\n| 负载 | 前台读 B/事务（Route / Rocks） | 含排空读 KiB/更新（Route / Rocks） | 含排空写 KiB/更新（Route / Rocks） | 计时后排空 s（Route / Rocks） |"
          "\n|---|---|---|---|---|")
    for phase in "CBA":
        groups = [[w for w in fixtures if w["phase"] == phase and w["engine"] == engine]
                  for engine in ["route", "upstream"]]
        def pair(fn):
            values = [median(fn(w) for w in g) for g in groups]
            return " / ".join("<0.01" if 0 < value < .005 else f"{value:.2f}" for value in values)
        read_bytes = pair(lambda w: w["read_bytes"] / (w["read"] + w["update"]))
        read_per_update = pair(lambda w: (w["read_bytes"] + w["drain_read_bytes"]) / 1024 / w["update"]) if phase != "C" else "—"
        written = pair(lambda w: (w["write_bytes"] + w["drain_write_bytes"]) / 1024 / w["update"]) if phase != "C" else "—"
        drain = pair(lambda w: w["inclusive_seconds"] - w["seconds"])
        print(f"| {phase} | {read_bytes} | {read_per_update} | {written} | {drain} |")
    print("\nI/O 取自整个引擎进程的 Linux 计数器。每更新 KiB 以计时事务及其后排空的合计字节除以逻辑更新次数，"
          "包括同窗读取事务、WAL 和后台工作，不能将这些字节归因到单次更新。初始装载和终态校验均在该区间之外。")
    measured = sum(w["read"] + w["update"] for w in fixtures)
    low = min(w["peak_bytes"] for w in fixtures) / (1 << 20)
    high = max(w["peak_bytes"] for w in fixtures) / (1 << 20)
    print(f"\n主表来自 18 个独立库、9 个配对、{measured:,} 次计时事务。每个库最终均校验 100 万条、每条 1,000 B。"
          f"两端逐线程逻辑输入摘要及读写数全部配对相等，cgroup 全生命周期峰值为 {low:.1f}–{high:.1f} MiB，"
          f"OOM kill 和 swap 均为 0。逐库数据见 `paper/experiments/ycsb/field-windows.csv`，"
          "逐种子比值见 `paper/experiments/ycsb/field-pairs.csv`。")
    overflows = [(r["phase"], r["load_seed"], r["engine"], op) for r in fixtures
                 for op in ["read", "update"] if r[op + "_p99"] == 2000]
    print("\nP99 以 1 µs 向上取整。最末合并桶表示原始时延 >1999 µs。"
          + ("正式删失单元：" + "、".join("%s/%s/%s/%s" % x for x in overflows) + "。" if overflows
             else "正式表中所有有样本的 P99 均低于末桶，可唯一确定至 1 µs。"))
    if reused:
        old_up = load(initial / "A-7237-upstream/result.json")
        print(f"\nA 的 7237/8263 首次 Route 运行完成全部 4,194,304 次请求、排空与 100 万条完整验证，"
              f"前台/含排空时间 {first_seconds[1]}/{first_seconds[2]} s，读 P99 >1999 µs，更新 P99 未输出。"
              f"首次配对 RocksDB 前台/含排空时间 {old_up['seconds']}/{old_up['inclusive_seconds']} s。"
              "原统计程序遇到末桶后提前退出，未输出该 Route 样本的逐线程摘要。保留首测作为单列观察。"
              "统计修订仅允许输出末桶，两臂用原种子新建数据库并重跑，正式表采用这一整对。"
              "两次原始输出见 `paper/experiments/ycsb/field-first-attempt.json`。")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", type=Path, default=BUILD.with_name("route-ycsb-dec12-v2") / "formal02")
    parser.add_argument("--dest", type=Path, default=HERE)
    args = parser.parse_args()
    report(args.out, args.dest)
