"""Independent two-factor B replication with a crossed block and filter setting."""
import argparse
from datetime import datetime, timezone
import fcntl
from pathlib import Path
import subprocess
import sys

from execute import HERE, OPS, SETTINGS, apply, read_json, require, sha, suite, write

SEEDS = ((61001,71011), (61027,71039), (61063,71081), (61121,71129))
ARMS = ("control","block1k","bloom","both","remix","disco")


def schedule():
    # Reverse each of two rotations to balance the mean run position.
    for i, (load, read) in enumerate(SEEDS):
        shift = 3*(i//2)
        order = ARMS[shift:] + ARMS[:shift]
        for pos, name in enumerate(order[::-1] if i%2 else order, 1):
            engine = name if name in ("remix","disco") else "route"
            yield dict(tag=f"B-{load}-{name}", engine=engine, workload="B", load=load, read=read,
                       position=pos, order=pos, variant=name, ops=OPS["B"])


def sources():
    return {str(p.relative_to(HERE.parent)):sha(p) for p in (
        HERE/"build.py", HERE/"factorial.py", HERE/"execute.py",
        HERE.parent/"peers/run.py", Path(suite.__file__))}


def register(original, peers, mixed, root, dest):
    spec = read_json(original/"trials.json")
    require(spec["build_script"] == sha(HERE/"build.py") and
            spec["adapter"] == sha(original/"candidate.cc"), "adapter")
    build = spec["mixed"]
    inputs = build["loaded_with"]
    require(sha(peers/"common.o") == inputs["files"]["common.o"] and
            sha(mixed/"common.o") == build["files"]["common.o"], "client inputs")
    lib = root/"route-restart-candidate/librocksdb.a"
    require(sha(lib)==inputs["libraries"]["route"], "library")
    bins = dest/"bin"
    dest.mkdir(parents=True)
    bins.mkdir()
    # The two changes only select open-time options in the reference adapter.
    code = (original/"candidate.cc").read_text()
    require(code.count('const bool bloom = ')==code.count("const bool small = ")==1,"options")
    code = code.replace('const bool bloom = ', '''const bool both = !std::strcmp(name, "both");
  const bool bloom = both || ''').replace("const bool small = ", "const bool small = both || ")
    adapter, obj = bins/"candidate.cc", bins/"route.o"
    adapter.write_text(code)
    abi = [s for s in read_json(HERE.parent/"ycsb/compiler.json")["compile"]
           if s.startswith("-D") and s != "-DNDEBUG"]
    tree = root/"route-paper-worktree"
    subprocess.run(["g++", "-std=c++17", "-O3", "-DNDEBUG", "-march=native", "-pthread",
                    "-I", peers, "-I", HERE.parent/"point", *abi, "-DROUTE",
                    "-I", lib.parent/"src/include", "-fno-rtti", "-fno-omit-frame-pointer",
                    "-momit-leaf-frame-pointer", "-fno-builtin-memcmp", "-I", tree, "-I", tree/"include",
                    "-c", adapter, "-o", obj], check=True)
    for suffix, path, manifest in (("get",peers,inputs), ("mix",mixed,build)):
        binary = bins / ("route_"+suffix)
        subprocess.run(["g++", "-pthread", path/"common.o", obj, lib, "-ldl", "-lgflags", "-lrt",
                        "-o", binary], check=True)
        manifest["files"][binary.name] = sha(binary)
        for peer in ("disco","remix"):
            name = peer+"_"+suffix
            (bins/name).symlink_to(original/name)
    (bins/"disco.so").symlink_to(original/"disco.so")
    write(dest/"registration.json", dict(created=datetime.now(timezone.utc).isoformat(),
          bin=str(bins), build=dict(mixed=build, reference_adapter=spec["adapter"],
          adapter=sha(adapter), obj=sha(obj)), specs={m:sha(suite.spec(m)) for m in "CB"},
          drivers=sources(), cells=list(schedule()), settings=dict(SETTINGS,ops=OPS["B"])))


def run(dest, lock, cell):
    plan = read_json(dest/"registration.json")
    require(plan["cells"]==list(schedule()) and plan["drivers"]==sources(), "registration")
    if cell is not None:
        return apply(plan,dest,cell)
    for i, entry in enumerate(plan["cells"]):
        arm = dest / entry["tag"]
        if arm.exists():
            require((arm/"complete.json").is_file(),"Inspect incomplete database")
            continue
        with lock.open("a") as stream:
            fcntl.flock(stream,fcntl.LOCK_EX)
            print(datetime.now().isoformat(),i,entry["tag"],flush=True)
            subprocess.run(["systemd-run","--user","--scope","--quiet","-p","MemoryMax=256M",
                "-p","MemorySwapMax=0","taskset","-c","0-15",sys.executable,"-B",
                HERE/"factorial.py","run","--out",dest,"--cell",str(i)],check=True)


if __name__=="__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("action",choices=["register","run"])
    p.add_argument("--out",type=Path,required=True)
    p.add_argument("--bin",type=Path)
    p.add_argument("--root",type=Path,default=Path("build"))
    p.add_argument("--peers",type=Path,default=Path("build/route-peer-c/bin"))
    p.add_argument("--mixed",type=Path,default=Path("build/route-peer-mixed/bin2"))
    p.add_argument("--lock",type=Path,default=Path("build/route-measure-dec12.lock"))
    p.add_argument("--cell",type=int)
    a = p.parse_args()
    if a.action=="register":
        register(a.bin.resolve(),a.peers.resolve(),a.mixed.resolve(),a.root.resolve(),a.out.resolve())
    else:
        run(a.out.resolve(),a.lock.resolve(),a.cell)
