"""Set up an isolated server batch. Only the explicit 'run' command runs trials."""
import argparse
import difflib
import fcntl
import json
import os
from pathlib import Path
import platform
import shlex
import shutil
import subprocess as sp
import sys
import tempfile
import time

import cpus
from payload import ROOT, BASE, LIB, OLD, CLIENT, digest, require, engine_tree, unpack

PY = sys.executable
LOCK = ROOT / "build/route-peers-dec26/timing.lock"
DEFAULT = ROOT / "build/quiet5-server"
BATCH = "route-p0-quiet5-server"
CMAKE = [
    "-G", "Ninja", "-DCMAKE_BUILD_TYPE=Release",
    "-DCMAKE_CXX_FLAGS_RELEASE=-O3 -march=native -DNDEBUG",
    "-DCMAKE_C_FLAGS_RELEASE=-O3 -march=native -DNDEBUG",
    "-DUSE_RTTI=OFF", "-DWITH_GFLAGS=OFF", "-DWITH_LIBURING=OFF",
    "-DWITH_TESTS=OFF", "-DWITH_BENCHMARK_TOOLS=OFF", "-DWITH_TOOLS=OFF",
    "-DROCKSDB_BUILD_SHARED=OFF", "-DFAIL_ON_WARNINGS=OFF", "-DCMAKE_EXPORT_COMPILE_COMMANDS=ON",
]
SCOPE = ["systemd-run", "--user", "--scope", "--quiet", "-p", "MemoryMax=768M",
         "-p", "MemorySwapMax=0", "-p", "IOAccounting=yes"]


def output(*cmd, cwd=ROOT):
    return sp.check_output(cmd, cwd=cwd, text=True).strip()


def log_run(cmd, log, cwd=ROOT):
    print(shlex.join(map(str, cmd)), flush=True)
    with log.open("a") as f:
        print(shlex.join(map(str, cmd)), file=f, flush=True)
        sp.run(cmd, cwd=cwd, check=True, stdout=f, stderr=sp.STDOUT)


def edit(path, old, new):
    text = path.read_text()
    require(text.count(old) == 1, f"unexpected template: {path.name} {old!r}")
    path.write_text(text.replace(old, new))


def memory_layout():
    def totals(path):
        row, = [v for v in path.read_text().splitlines() if "MemTotal:" in v]
        return int(row.split()[-2])

    nodes = sorted(Path("/sys/devices/system/node").glob("node[0-9]*/meminfo"))
    return {"total": totals(Path("/proc/meminfo")),
            "numa": {p.parent.name: totals(p) for p in nodes}}


def host():
    require(sys.version_info >= (3, 11) and __debug__, "use Python >= 3.11 without -O")
    require(platform.system() == "Linux" and platform.machine() == "x86_64", "Linux x86-64 required")
    missing = [p for p in "git tar cmake ninja g++ nm objdump zstd bash flock taskset nice sha256sum "
               "python3 systemd-run lscpu".split() if not shutil.which(p)]
    require(not missing, "missing: " + ", ".join(missing))
    require(output("git", "branch", "--show-current") == "mix-final", "check out mix-final")
    require(Path("/sys/fs/cgroup/cgroup.controllers").exists(), "cgroup v2 required")
    require("pgsteal_file " in Path("/proc/vmstat").read_text(), "missing pgsteal_file")
    for name in ("io", "memory"):
        require("full " in Path("/proc/pressure", name).read_text(), "missing PSI " + name)
    mapping = cpus.choose()
    print(json.dumps(mapping, ensure_ascii=False), flush=True)
    print("Memory as reported by Linux (KiB)", memory_layout(), flush=True)
    return mapping


def check_scope(mapping):
    mask = ",".join(map(str, mapping["target"]))
    code = """
from pathlib import Path
import os
p=Path('/sys/fs/cgroup')/Path('/proc/self/cgroup').read_text().split('::')[-1].strip().lstrip('/')
assert sorted(os.sched_getaffinity(0)) == TARGET
for name in ['cpu.max','memory.max','memory.swap.max','cpu.stat','memory.peak','memory.pressure','io.pressure','memory.numa_stat']:
 print(name,(p/name).read_text().strip())
assert (p/'memory.max').read_text().strip()=='805306368'
assert (p/'memory.swap.max').read_text().strip()=='0'
assert (p/'cpu.max').read_text().startswith('max ')
"""
    return output(*SCOPE, "taskset", "-c", mask, PY, "-B", "-c", code.replace("TARGET", repr(mapping["target"])))


def plot_dependencies(home):
    # Do not install anything or modify the caller's Python environment.
    for path in ([home/"plotting", None] if sys.version_info[:2] == (3, 12) else [None]):
        with tempfile.TemporaryDirectory(dir=home) as cfg:
            env = dict(os.environ, MPLCONFIGDIR=cfg, MPLBACKEND="Agg")
            if path:
                env["PYTHONPATH"] = str(path)
            proc = sp.run([PY, "-B", "-c", "import matplotlib.pyplot as p; p.figure(); print(p.matplotlib.__version__)"],
                          env=env, capture_output=True, text=True)
        if proc.returncode == 0:
            if path:
                folder = home/"route-dec12"
                folder.mkdir(exist_ok=True)
                if not (folder/"py").exists():
                    (folder/"py").symlink_to("../plotting", target_is_directory=True)
            return f"matplotlib {proc.stdout.strip()} from {path or 'active Python'}"
    raise RuntimeError("Install matplotlib in the active Python environment, then rerun build")


def configure(home, jobs):
    src, lib = home/"ch5-dec22/src", home/"ch5-dec22/lib"
    src.mkdir(exist_ok=True, parents=True)
    log = home/"build.log"
    if not (src/"CMakeLists.txt").is_file():
        with tempfile.TemporaryFile(dir=home) as f:
            sp.run(["git", "archive", "HEAD"], cwd=ROOT, check=True, stdout=f)
            f.seek(0)
            sp.run(["tar", "-xf", "-", "-C", src], stdin=f, check=True)
        edit(src/"table/epoch_slab/read_table.cc", "data_(16),", "data_(4),")
    require("data_(4)," in (src/"table/epoch_slab/read_table.cc").read_text(), "wrong restart interval")
    log_run(["cmake", "-S", src, "-B", lib, *CMAKE], log)
    log_run(["cmake", "--build", lib, "--target", "rocksdb", "-j", str(jobs)], log)
    return lib


def adapt(q, mapping, commit, lib):
    """Specialize a clean template. All changes, including affinity, are saved for review."""
    home = q.parent
    cpus.apply(q, mapping)
    build_id = digest(lib/"librocksdb.a")
    for script in ["build.py", "regress/build.py", "regress/inject.py", "freeze.py"]:
        edit(q/script, LIB, build_id)
    for script in ["inventory.py", "freeze.py"]:
        edit(q/script, BASE, commit)
    edit(q/"freeze.py", "audit/client.json audit/build.log",
         "audit/migration.json audit/migration.diff audit/base-build.log audit/ready.sha256 audit/client.json audit/build.log")
    edit(q/"bits/inventory.py", '"db" in p.parts', '"db" in p.relative_to(ROOT).parts')
    edit(q/"run_all.sh", " bash compile.sh\n python3 -B inputs.py",
         " sha256sum -c audit/build.ok audit/objects.sha256 audit/ready.sha256")
    edit(q/"guard5.py", "=get('/sys/fs/cgroup/user.slice/io.stat')",
         "=get('/sys/fs/cgroup/user.slice/io.stat') if Path('/sys/fs/cgroup/user.slice/io.stat').is_file() else 'NA'")
    # The original branch's client differs only by the fixed CPU list.
    original = home/"template/client"
    old = digest(original/"study.cc")
    # Q and B were byte-identical at freeze. Keep just one copy in the tarball.
    registered = json.loads((home/"origin/preregistered.json").read_text())
    expected = {name[7:]: h for name, h in registered["inputs"].items() if name.startswith("client/")}
    actual = {str(p.relative_to(original)): digest(p) for p in original.rglob("*") if p.is_file()}
    require(actual == expected, "client template differs from original preregistration")
    edit(q/"inputs.py", "old=str(other/'client')", "old=str(base.parent/'template/client')")
    new = digest(q/"client/study.cc")
    for script, check in [("inventory.py", "digests(base/'client')==digests(base.parent/'route-p0-continue/client')"),
                          ("inputs.py", "digests(other/'client')==digests(base/'client')")]:
        edit(q/script, check, f"sha(base.parent/'template/client/study.cc')=='{old}' and "
             f"digests(base/'client')==dict(digests(base.parent/'template/client'),**{{'study.cc':'{new}'}})")
    edit(q/"inputs.py", "diff='empty'", "diff='study.cc affinity only, see migration.diff'")
    edit(q/"inputs.py", "B client identical", "B client verified with CPU mapping")
    edit(q/"inputs.py", "other=base.parent", "repo=base.parent/'ch5-dec22/src'\n other=base.parent")
    p = q/"inputs.py"
    p.write_text(p.read_text().replace("base.parents[1]/parent", "repo/parent"))
    edit(q/"compile.sh", "grep -q LookupIdentity", """nm -SC run/study | grep -E 'combo::table$|ReadSourceProjection::LookupIdentity' >bits/compiled_symbols.txt
grep -q 'combo::table$' bits/compiled_symbols.txt
grep -q LookupIdentity""")
    # Generate audit evidence on this host. Never reuse the original server's warnings or measurements.
    p = q/"report5.py"
    s = p.read_text()
    start, stop = s.index(" p('用户级 cgroup"), s.index(" if k:\n  p('## 2")
    s = s[:start] + """ pilot=read(base/'audit/pilot.ok')
 p(f"目标机独立先导完成 50+25 窗，计时窗中 {pilot['warn']} 窗触发 WARN，{pilot['would_reject']} 窗不满足双零。先导不参与正式计时。缺失的附加 io.stat 记为 NA，实际判据为进程读入和主缺页。")
""" + s[stop:]
    start, stop = s.index(" p('六文件自然别名"), s.index(" p('T 是同一")
    s = s[:start] + """ p('本机重新构建、回归和先导。见 audit/migration.json、regress/verify.log 和 regress/verify-faults.log。未拼接源机计时。')
""" + s[stop:]
    p.write_text(s.replace("## 1　快照、准入与失败记录",
            f"## 1　快照、准入与失败记录\\n\\n目标机 Linux 可见物理内存 {memory_layout()['total']/2**20:.2f} GiB。"
            "本组在目标机独立测量，源机窗口不进入配对。"))
    p = q/"protocol_zh.md"
    s = p.read_text()
    s = s[:s.index("初次采集尝试")] + "此批次在目标主机重新构建并重新冻结。记录调度 worker 的 /proc/self/io 和子进程资源差分。" + s[s.index("用户 scope 未委派"):]
    p.write_text(s.replace("B 客户端逐文件相同", "与 B 客户端的差异限于目标 CPU 映射"))
    for sub in ["regress", "bits"]:
        p = q/sub/"README_zh.md"
        p.write_text("> 此说明来自原机，文内历史观察和数字只用于核对。目标机结果以新批次的验证日志及表格为准。\n\n" + p.read_text())
    p = q/"REPLAY.md"
    s = p.read_text().split("## 同批次控制与恢复")[0]
    p.write_text(s.replace("precheck-io 保留第一次外侧采集受限记录，", "") +
                 "## 目标机运行\n\n见仓库 tools/route_quiet5/README.md 及本批次 audit/migration.json。原机计时与重试次数不并入此批次。\n")
    with (q/"audit/migration.diff").open("w") as diff:
        for f in sorted((home/"template").rglob("*")):
            if f.is_file() and f.suffix not in (".bin", ".gz"):
                rel = str(f.relative_to(home/"template"))
                if digest(f) != digest(q/rel):
                    diff.writelines(difflib.unified_diff(f.read_text().splitlines(True),
                        (q/rel).read_text().splitlines(True), "original/"+rel, "server/"+rel))
    for path in q.rglob("*.py"):
        compile(path.read_text(), str(path), "exec")
    for path in q.rglob("*.sh"):
        sp.run(["bash", "-n", path], check=True)


def check_inputs(home):
    from payload import check_frozen
    manifest = json.loads((home/"MANIFEST.json").read_text())
    require(engine_tree("HEAD") == manifest["tree"], "engine tree changed")
    for name, h in manifest["files"].items():
        require(digest(home/name) == h, name)
    check_frozen(home, manifest["files"])


def setup(home, jobs):
    q = home/BATCH
    if q.exists():
        require(not any((q/n).exists() for n in ("audit/ready.sha256", "preregistered.json",
                    "pilot", "data", "rejected", "regress/compile.log")), f"batch already exists: {q}")
        q.rename(home/("failed-build-" + str(time.time_ns())))
    require(home.is_relative_to(ROOT/"build") and not any(x.isspace() for x in str(home)),
            "use a build/ directory and checkout path without whitespace")
    mapping = host()
    scope = check_scope(mapping)
    check_inputs(home)
    plot = plot_dependencies(home)
    commit = output("git", "rev-parse", "HEAD")
    LOCK.parent.mkdir(exist_ok=True, parents=True)
    LOCK.touch(exist_ok=True)
    folder = home/LOCK.parent.name
    folder.mkdir(exist_ok=True)
    local_lock = folder/LOCK.name
    if not local_lock.exists():
        local_lock.symlink_to(LOCK)
    require(local_lock.samefile(LOCK), "wrong shared lock")
    with LOCK.open("rb") as fd:
        fcntl.flock(fd, fcntl.LOCK_EX)
        lib = configure(home, jobs)
    shutil.copytree(home/"template", q)
    audit = q/"audit"
    audit.mkdir()
    adapt(q, mapping, commit, lib)
    shutil.copyfile(home/"build.log", audit/"base-build.log")
    shutil.copyfile(lib/"compile_commands.json", q/"prior/compile_commands.json")
    meta = dict(baseline=BASE, original_library=LIB, server_commit=commit, server_library=digest(lib/"librocksdb.a"),
                snapshot=digest(home/"MANIFEST.json"), source_server=digest(home/"origin/preregistered.json"),
                source_options="data_(4), Release -O3 -march=native -DNDEBUG", cpus=mapping,
                memory_kib=memory_layout(), plotting=plot)
    (audit/"migration.json").write_text(json.dumps(meta, indent=2)+"\n")
    (audit/"scope_check.log").write_text(scope+"\n")
    with (audit/"host.txt").open("w") as f:
        for cmd in [["date","-Is"], ["uname","-a"], ["g++","--version"], ["cmake","--version"],
                    ["python3","--version"], ["lscpu"], ["lscpu","-e=CPU,NODE,SOCKET,CORE,ONLINE"]]:
            sp.run(cmd, stdout=f, check=True)
        print(commit, plot, mapping, file=f, sep="\n")
        for c in mapping["online"]:
            root = Path(f"/sys/devices/system/cpu/cpu{c}")
            gov = root/"cpufreq/scaling_governor"
            print(c, (root/"topology/thread_siblings_list").read_text().strip(),
                  gov.read_text().strip() if gov.exists() else "NA", file=f)
    with (audit/"original.sha256").open("w") as f:
        for path in (lib/"librocksdb.a", lib/"compile_commands.json", home/"origin/librocksdb.a",
                     home/CLIENT/"source.json", home/OLD/"plan.csv", home/"origin/preregistered.json"):
            print(digest(path), path, file=f, sep="  ")
    mask = ",".join(map(str, mapping["target"]))
    probe = "from guard5 import group; x=group(); print(x['path'],x['cpus'],x['before']['cpu.max'])"
    log_run([*SCOPE, "taskset", "-c", mask, PY, "-B", "-c", probe], audit/"nested_check.log", q)
    # Build only. No study executable, regression, pilot or measurement is launched.
    log_run(["bash", "compile.sh"], home/"build.log", q)
    log_run([PY,"-B","inputs.py"], home/"build.log", q)
    log_run([PY,"-B","-c","from campaign import *; assert len(planned())==300; "
             "assert all(original(i)==read(base/'source.json')[str(i)] for i in range(7))"],
            home/"build.log", q)
    # A successful compilation alone does not certify a complete setup.
    with (audit/"ready.sha256").open("x") as f:
        for name in ("migration.json", "migration.diff", "headers.sha256", "client.json", "build.ok"):
            print(digest(audit/name), "audit/"+name, file=f, sep="  ")
    print("Build and input verification complete. No benchmark started.", q)


def run(home):
    q = home/BATCH
    require((q/"audit/ready.sha256").exists(), "complete the build step first")
    require(not (q/"PAUSE").exists(), "manual PAUSE marker is set")
    require(not (home/"finished").exists(), "this batch was already published")
    require((home/LOCK.parent.name/LOCK.name).samefile(LOCK), "shared lock no longer matches")
    meta = json.loads((q/"audit/migration.json").read_text())
    require(output("git", "rev-parse", "HEAD") == meta["server_commit"], "changed checkout")
    require(digest(home/"ch5-dec22/lib/librocksdb.a") == meta["server_library"], "changed build")
    with (home/"launch.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if not (q/"preregistered.json").exists():
            require(not (q/"regress/compile.log").exists(),
                    "preparation stopped before freeze; investigate the saved logs first")
            log_run(["bash","run_all.sh","prepare"], home/"prepare.log", q)
            log_run(["bash","run_all.sh","freeze"], home/"prepare.log", q)
        try:
            log_run(["bash","run_all.sh","measure"], q/"audit/queue.log", q)
        except sp.CalledProcessError as exc:
            if exc.returncode != 76:
                raise
            paused = max((q/"interference").glob("paused-*.json"))
            reason = json.loads(paused.read_text())["reason"]
            if reason.startswith("6h:"):
                log_run(["bash","run_all.sh","publish"], home/"publish.log", q)
            print("Queue paused.", reason, paused, flush=True)
            raise SystemExit(76) from None
        log_run(["bash","run_all.sh","publish"], home/"publish.log", q)
        (home/"finished").write_text(digest(q/"release/SHA256SUMS")+"\n")


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--work", type=Path, default=DEFAULT, help="fresh directory beneath build/")
    sub = p.add_subparsers(dest="action", required=True)
    sub.add_parser("check", help="check dependencies and CPU/cgroup compatibility")
    sub.add_parser("unpack").add_argument("archive", type=Path)
    sub.add_parser("build").add_argument("-j", type=int, default=4, choices=range(1, 65))
    sub.add_parser("run", help="start pilot and formal queue, or resume a sealed batch")
    args = p.parse_args()
    require(__debug__ and sys.version_info >= (3, 11), "use python3 -B, never -O")
    os.environ["PATH"] = str(Path(PY).parent) + os.pathsep + os.environ["PATH"]
    identity = "import sys; print(sys.prefix, sys.version_info[:3])"
    require(output("python3","-B","-c",identity) == output(PY,"-B","-c",identity),
            "activate the matching Python environment before running")
    home = args.work.resolve()
    require(home.is_relative_to(ROOT/"build") and home != ROOT/"build", "use a subdirectory of build/")
    for key in ("PREVIOUS", "P0_BITS", "P0_TRUTH_READER", "CHUCKY_PRECHECK", "PYTHONOPTIMIZE"):
        os.environ.pop(key, None)
    os.environ.update(PYTHONDONTWRITEBYTECODE="1", OPENBLAS_NUM_THREADS="1", OMP_NUM_THREADS="1")
    if args.action == "check":
        print(check_scope(host()))
    elif args.action == "unpack":
        unpack(args.archive.resolve(), home)
    elif args.action == "build":
        require((home/"MANIFEST.json").is_file(), "unpack the inputs first")
        with (home/"launch.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            setup(home, args.j)
    else:
        run(home)


if __name__ == "__main__":
    main()
