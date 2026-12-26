"""Select the quiet5 CPU layout before the pilot and specialize a fresh batch.

The source server used logical CPUs 0–15 or 20–35 with SMT partners 40 IDs
higher. Neither that numbering nor that machine's CPU count is portable.
"""

import os
import re
from pathlib import Path


def _cpu_list(value):
    cpus = set()
    for part in value.strip().split(","):
        lo, _, hi = part.partition("-")
        cpus.update(range(int(lo), int(hi or lo) + 1))
    return cpus


def _mapping(online, allowed, groups, nodes, preference):
    if preference not in ("auto", "A", "B"):
        raise ValueError("ROUTELSM_CPU_SET 必须为 auto、A 或 B")
    available = set(online).intersection(allowed)
    # pin() uses a fixed-size Linux cpu_set_t. A sibling need only be visible
    # in /proc/stat, not in the process's allowed mask.
    pairs = {}
    for cpu in sorted(available):
        group = groups[cpu]
        if cpu >= 1024 or cpu not in group or len(group) != 2:
            continue
        other, = group - {cpu}
        if other in groups and groups[other] == group:
            pairs[cpu] = other

    choices = []
    for name, first in (("A", 0), ("B", 20)):
        pool = list(range(first, first + 16))
        if preference in ("auto", name) and all(pairs.get(c) == c + 40 for c in pool):
            choices.append(pool)
    if preference == "auto":
        # Prefer a single NUMA node. Keep distinct physical cores even on
        # systems with adjacent sibling IDs or an asymmetric cpuset.
        pools = {}
        for cpu, other in pairs.items():
            if other not in pairs or cpu < other:
                pools.setdefault(nodes[cpu], []).append(cpu)
        choices += [pool[:16] for pool in pools.values() if len(pool) >= 16]
        by_node = [c for pool in pools.values() for c in pool]
        if len(by_node) >= 16:
            choices.append(sorted(by_node[:16]))

    if not choices:
        raise RuntimeError(
            f"CPU 组 {preference} 不可用。需要 16 个不同物理核，每核有两个在线 SMT 线程，"
            "并保留 8 个独立读核。请检查 SMT、CPU 编号和进程亲和性。"
        )
    target = min(choices, key=lambda pool: len({nodes[cpu] for cpu in pool}))
    siblings = [pairs[cpu] for cpu in target]
    free = available.difference(target, siblings)
    if not free:
        raise RuntimeError("监测进程需要独立物理核，不能与目标核共享 SMT")
    monitor = 17 if 17 in free else min(free)
    if set(range(16, 20)) <= free:
        maintenance = list(range(16, 20))
    else:
        # Maintenance is serialized with measurement by the common lock.
        maintenance = sorted((sorted(free) + target)[:4])
    return dict(target=target, siblings=siblings, monitor=monitor,
                maintenance=maintenance, online=sorted(online))


def choose():
    """Return a JSON-compatible mapping. No monitoring or benchmark runs."""
    stat = Path("/proc/stat").read_text()
    online = {int(i) for i in re.findall(r"^cpu(\d+)\s", stat, re.M)}
    groups, nodes = {}, {}
    for cpu in sorted(online):
        root = Path(f"/sys/devices/system/cpu/cpu{cpu}")
        topo = root / "topology"
        groups[cpu] = _cpu_list((topo / "thread_siblings_list").read_text())
        node = next(root.glob("node[0-9]*"), None)
        nodes[cpu] = node.name if node else (topo / "physical_package_id").read_text().strip()
    return _mapping(online, os.sched_getaffinity(0), groups, nodes,
                    os.environ.get("ROUTELSM_CPU_SET", "auto"))


def _validate(m):
    t, s, a, h, all_ids = (m[key] for key in
                           ("target", "siblings", "monitor", "maintenance", "online"))
    ids = t + s + [a] + h
    if (not all(type(i) is int and i >= 0 for i in ids + all_ids)
            or len(t) != 16 or len(s) != 16 or len(set(t + s + [a])) != 33
            or t != sorted(t) or max(t) >= 1024 or len(h) != 4 or len(set(h)) != 4
            or all_ids != sorted(set(all_ids)) or not set(ids) <= set(all_ids)):
        raise ValueError("无效的 quiet5 CPU 映射")


def _rewrite(path, rules):
    """Check all expected occurrences and replace simultaneously.

    A replacement may itself look like another source pattern, e.g. the
    monitor on the new host might be CPU 18.
    """
    src = path.read_text()
    replacements = {}
    for old, new, count in rules:
        actual = src.count(old)
        if actual != count:
            raise ValueError(f"{path} 中 {old!r} 预期出现 {count} 次，实际 {actual} 次")
        replacements[old] = new
    return re.sub("|".join(map(re.escape, replacements)),
                  lambda match: replacements[match[0]], src)


def apply(q: Path, mapping: dict):
    """Adapt only copied source templates in an unbuilt, unsealed directory."""
    q = Path(q)
    if any((q / p).exists() for p in ("preregistered.json", "run/study", "data")):
        raise ValueError(f"拒绝修改已构建或冻结的批次 {q}")
    _validate(mapping)
    t, s = mapping["target"], mapping["siblings"]
    a, h = mapping["monitor"], mapping["maintenance"]
    online = mapping["online"]
    readers = t[:8]

    def listing(cpus):
        return ",".join(map(str, cpus))

    target, service = listing(t), listing(h)
    maintenance = ("taskset -c 16-19 ", f"taskset -c {service} ")
    topology = f"""target=set({t});siblings=set({s})
def topology():
 for cpu,other in {list(zip(t, s))}:
  for i in (cpu,other):
   raw=Path(f'/sys/devices/system/cpu/cpu{{i}}/topology/thread_siblings_list').read_text().strip()
   assert raw in (f'{{min(cpu,other)}},{{max(cpu,other)}}',f'{{min(cpu,other)}}-{{max(cpu,other)}}' if abs(cpu-other)==1 else None)
 assert os.sched_getaffinity(0)=={{{a}}}"""
    original = """target=set(range(20,36));siblings=set(range(60,76))
def topology():
 for i in target:assert Path(f'/sys/devices/system/cpu/cpu{i}/topology/thread_siblings_list').read_text().strip()==f'{i},{i+40}'
 assert os.sched_getaffinity(0)=={17}"""
    description = (f"先导前按目标机拓扑固定进程核 {target}，读核 {listing(readers)}，"
                   f"对应 SMT 兄弟 {listing(s)}，监测核 {a}")
    rules = {
        "client/study.cc": [
            ("namespace fixed26 {", "namespace fixed26 {\n"
             f"static constexpr int kReaderCPUs[8] = {{{listing(readers)}}};", 1),
            ("pin(20+j)", "pin(kReaderCPUs[j])", 1),
            ("sched_getcpu()==20+int(j)", "sched_getcpu()==kReaderCPUs[j]", 2),
            ("pin(20);", "pin(kReaderCPUs[0]);", 1),
        ],
        "guard5.py": [
            (original, topology, 1),
            ("len(cpu)==80", f"sorted(map(int,cpu))=={online}", 1),
        ],
        "freeze.py": [
            ("'taskset','-c','17'", f"'taskset','-c','{a}'", 1),
            ("cpus=[20,35],pinned=list(range(20,28)),smt=[60,75],monitor=17,",
             f"cpus={t},pinned={readers},smt={s},monitor={a},maintenance={h},online={online},", 1),
        ],
        "windows5.py": [("list(range(20,36))", repr(t), 1)],
        "runner.py": [("'taskset','-c','20-35'", f"'taskset','-c','{target}'", 1)],
        "metrics.py": [("20+int(w['tid'])", f"{readers}[int(w['tid'])]", 1)],
        "alternate.py": [("20+int(worker['tid'])", f"{readers}[int(worker['tid'])]", 1)],
        "bits/export.py": [
            ("list(range(20, 36))", repr(t), 1),
            ('"taskset", "-c", "20-35"', f'"taskset", "-c", "{target}"', 1),
        ],
        "compile.sh": [(*maintenance, 1)],
        "regress/initial.sh": [(*maintenance, 4)],
        "regress/check.sh": [(*maintenance, 1)],
        "regress/inject.sh": [(*maintenance, 2)],
        "run_all.sh": [
            (*maintenance, 2),
            ("taskset -c 20-35 ", f"taskset -c {target} ", 1),
            ("taskset -c 17 ", f"taskset -c {a} ", 2),
            ("taskset -c 16 ", f"taskset -c {h[0]} ", 1),
            ("taskset -c 18 ", f"taskset -c {h[2]} ", 2),
        ],
        "protocol_zh.md": [
            ("先导前依机器拓扑选择第二组，第一组上有持续数小时的作业，见 audit/host.txt。"
             "进程 20–35，读核 20–27，SMT 60–75，监测核 17", description, 1),
        ],
        "report5.py": [
            ("在 A 组 CPU 上已有长作业，因此先导前统一选定进程核 20–35、"
             "固定读核 20–27、SMT 60–75，监控核 17", description, 1),
        ],
    }
    if (q / "bits/README_zh.md").is_file():
        rules["bits/README_zh.md"] = [
            ("CPU 为 20–35", f"CPU 为 {target}", 1),
            ("taskset -c 20-35 ", f"taskset -c {target} ", 1),
        ]
    if (q / "regress/README_zh.md").is_file():
        rules["regress/README_zh.md"] = [("CPU 16–19", f"CPU {service}", 1)]

    # Validate every file before changing any source. Replace the directory
    # entries so even a read-only template copy cannot modify its source.
    pending = {}
    for name, changes in rules.items():
        path = q / name
        if path.is_symlink() or not path.resolve().is_relative_to(q.resolve()):
            raise ValueError(f"无效的模板路径 {path}")
        pending[path] = _rewrite(path, changes)
    for path, content in pending.items():
        tmp = path.with_name(path.name + ".cpus-tmp")
        with tmp.open("x") as stream:
            stream.write(content)
        tmp.chmod((path.stat().st_mode & 0o777) | 0o200)
        tmp.replace(path)
