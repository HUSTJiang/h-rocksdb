"""Unit tests without benchmark, server affinity changes, or live monitoring."""

import ast
import json
import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

if __package__:
    from . import cpus
else:
    import cpus


def layout(n, *, adjacent=False, preference="auto", allowed=None, node_size=None):
    """n physical cores. IDs are either adjacent or in two equal blocks."""
    online = set(range(2 * n))
    groups = {}
    nodes = {}
    for i in range(n):
        pair = {2*i, 2*i+1} if adjacent else {i, i+n}
        for cpu in pair:
            groups[cpu] = pair
            nodes[cpu] = i // (node_size or n)
    return cpus._mapping(online, online if allowed is None else allowed,
                         groups, nodes, preference)


class SelectTests(unittest.TestCase):
    def test_source_cpu_groups(self):
        for name, base in [("A", 0), ("B", 20), ("auto", 0)]:
            mapping = layout(40, preference=name, node_size=20)
            self.assertEqual(mapping["target"], list(range(base, base+16)))
            self.assertEqual(mapping["siblings"], list(range(base+40, base+56)))
            self.assertEqual(mapping["monitor"], 17)
            self.assertEqual(mapping["maintenance"], [16, 17, 18, 19])
            self.assertEqual(json.loads(json.dumps(mapping)), mapping)
        self.assertEqual(layout(40, allowed=set(range(16, 40)))["target"],
                         list(range(20, 36)))

    def test_prefer_one_numa_node(self):
        # Only 14 cores of the first node are allowed.
        mapping = layout(36, adjacent=True, allowed=set(range(8, 72)), node_size=18)
        self.assertEqual(mapping["target"], list(range(36, 68, 2)))
        self.assertEqual(mapping["siblings"], list(range(37, 69, 2)))
        self.assertNotIn(mapping["monitor"], mapping["target"] + mapping["siblings"])

    def test_affinity_allows_only_upper_smt_ids(self):
        mapping = layout(17, allowed=set(range(17, 34)))
        self.assertEqual(mapping["target"], list(range(17, 33)))
        self.assertEqual(mapping["siblings"], list(range(16)))
        self.assertEqual(mapping["monitor"], 33)
        self.assertTrue(set(mapping["maintenance"]) <= set(range(17, 34)))
        cpus._validate(mapping)

    def test_insufficient_or_unsupported(self):
        with self.assertRaisesRegex(RuntimeError, "监测"):
            layout(16)
        with self.assertRaisesRegex(RuntimeError, "16"):
            layout(15)
        with self.assertRaises(RuntimeError):
            layout(40, allowed=set(range(16)), preference="B")
        online = set(range(72))
        for width in (1, 4):
            groups = {i: set(range(i-i%width, i-i%width+width)) for i in online}
            with self.assertRaisesRegex(RuntimeError, "SMT"):
                cpus._mapping(online, online, groups, dict.fromkeys(online, 0), "auto")

    def test_choose_reads_linux_cpu_lists(self):
        def read(p):
            if str(p) == "/proc/stat":
                return "cpu 0\n" + "".join(f"cpu{i} 0\n" for i in range(36))
            i = int(p.parent.parent.name[3:])
            base = i - i % 2
            return f"{base}-{base+1}\n" if i % 2 else f"{base},{base+1}\n"

        with patch.object(Path, "read_text", read), \
                patch.object(Path, "glob", side_effect=lambda _: iter([Path("node0")])), \
                patch.object(os, "sched_getaffinity", return_value=set(range(36))), \
                patch.dict(os.environ, ROUTELSM_CPU_SET="auto"):
            self.assertEqual(cpus.choose(), layout(18, adjacent=True))


class TemplateTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.q = Path(directory.name)

    def test_reject_frozen_or_overlapping(self):
        m = layout(40)
        m["monitor"] = m["siblings"][-1]
        with self.assertRaises(ValueError):
            cpus.apply(self.q, m)
        (self.q / "preregistered.json").touch()
        with self.assertRaisesRegex(ValueError, "冻结"):
            cpus.apply(self.q, layout(40))

    def test_rewrite_once_and_detect_drift(self):
        p = self.q / "input"
        p.write_text("CPU 17 CPU 18")
        self.assertEqual(cpus._rewrite(p, [("CPU 17", "CPU 18", 1), ("CPU 18", "CPU 19", 1)]),
                         "CPU 18 CPU 19")
        with self.assertRaisesRegex(ValueError, "预期出现"):
            cpus._rewrite(p, [("CPU 18", "CPU 16", 2)])

    @unittest.skipUnless(os.environ.get("ROUTELSM_CPU_TEMPLATE"),
                         "Set ROUTELSM_CPU_TEMPLATE to the original quiet5 template")
    def test_all_templates_in_fresh_copy(self):
        source = Path(os.environ["ROUTELSM_CPU_TEMPLATE"])
        # Only scripts and plain text. No measurements, binaries or DBs.
        names = ("client/study.cc", "guard5.py", "freeze.py", "windows5.py",
                 "runner.py", "metrics.py", "alternate.py", "bits/export.py",
                 "compile.sh", "regress/initial.sh", "regress/check.sh",
                 "regress/inject.sh", "run_all.sh", "protocol_zh.md", "report5.py")
        for name in (*names, "bits/README_zh.md", "regress/README_zh.md"):
            if name not in names and not (source / name).exists():
                continue
            dest = self.q / name
            dest.parent.mkdir(exist_ok=True)
            shutil.copyfile(source / name, dest)
        original = (self.q / "client/study.cc").read_text()
        report = self.q / "report5.py"
        good_report = report.read_text()
        report.write_text("stale")
        m = layout(20, adjacent=True)
        with self.assertRaisesRegex(ValueError, "report5.py"):
            cpus.apply(self.q, m)
        self.assertEqual((self.q / "client/study.cc").read_text(), original)
        report.write_text(good_report)
        cpus.apply(self.q, m)
        for name in names:
            p = self.q / name
            if p.suffix == ".py":
                ast.parse(p.read_text())
            if p.suffix == ".sh":
                subprocess.run(["bash", "-n", str(p)], check=True)
        src = (self.q / "client/study.cc").read_text()
        self.assertIn("{0,2,4,6,8,10,12,14}", src)
        self.assertEqual(src.count("sched_getcpu()==kReaderCPUs[j]"), 2)
        self.assertIn("pin(kReaderCPUs[j])", src)
        self.assertNotIn("20+j", src)
        self.assertIn("taskset -c 32 ", (self.q / "run_all.sh").read_text())
        self.assertIn("0,2,4,6,8,10,12,14", report.read_text())
        guard = (self.q / "guard5.py").read_text()
        self.assertIn("sorted(map(int,cpu))==", guard)
        old_guard = (source / "guard5.py").read_text()
        self.assertEqual(guard.split("def measure(")[1], old_guard.split("def measure(")[1])


if __name__ == "__main__":
    unittest.main()
