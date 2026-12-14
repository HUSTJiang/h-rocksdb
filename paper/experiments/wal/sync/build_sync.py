"""Link a common B client with ordinary or per-update WAL synchronization."""
import argparse
import json
import os
from pathlib import Path
import subprocess as sp
import sys
import tempfile

HERE = Path(__file__).resolve().parent
EX = HERE.parents[1]
sys.path.insert(0, str(EX/"scale/capacity"))
import build_capacity as cap
from build_capacity import W, ENGINES, LIB, base, check, sha, write, edits, digest, require
from matched.build import adapter

COUNTS = (1, 513, 2049)
DECL = """int Commit(void*,const unsigned char*,const unsigned char*);
void ReportCommits();
"""


def sources():
    return cap.sources() | {str(p.relative_to(EX)):sha(p) for p in
                            (HERE/"build_sync.py",HERE/"commit.cc",EX/"wal/exit.cc")}


def inputs():
    original = adapter(edits((EX/"point/rocks_adapter.cc").read_text(),
                       [("b.block_restart_interval=16;","b.block_restart_interval=4;")]))
    host = edits(cap.host(original),[
        ("wb_mib=%zu wal=1 sync=0","wb_mib=%zu wal=1 sync=%u"),
        ("table_factory->Name(),buffer_mib());",
         "table_factory->Name(),buffer_mib(),unsigned(per_update));")])
    mix = edits(cap.client(),[
        ("e2_put(","Commit("),
        ("  phase(db, oracle, p, std::stoull(argv[5]), ops, true);",
         "  phase(db, oracle, p, std::stoull(argv[5]), ops, true);\n  ReportCommits();")])
    reopen = edits((EX/"wal/exit.cc").read_text(),[
        ("e2_put(","Commit("),("    std::ifstream maps", "    ReportCommits();\n    std::ifstream maps")])
    return {"mix.cc":DECL+mix,"exit.cc":DECL+reopen,"adapter.cc":host}


def build(out, root, parent, route):
    prior = check.read(parent/"build.json")
    common = prior["parent"]
    require(prior["sources"]==cap.sources() and
            all(sha(parent/k)==h for k,h in prior["binaries"].items()),"prior client")
    core = root/"route-peer-c/bin"
    require(sha(core/"core_workload.o")==prior["core"],"generator")
    stock = root/"route-baselines/rocksdb-8.1.1-6a436150"
    out.mkdir(parents=True)
    files = inputs()
    for name,s in files.items():
        (out/name).write_text(s)
    cxx = ["g++","-std=c++17","-O3","-DNDEBUG","-march=native","-pthread",
           "-I",out,"-I",core,"-I",EX/"point"]
    flags = check.read(EX/"ycsb/compiler.json")["compile"]
    abi = [f for f in flags if f.startswith("-D") and f!="-DNDEBUG"]
    metadata = dict(parent=prior, sources=sources(),
                    compiler=sp.check_output(["g++","-dumpfullversion"],text=True).strip(),
                    generated={k:sha(out/k) for k in files}, objects={}, binaries={})
    for program in ("mix","exit"):
        obj = out/(program+".o")
        sp.run([*cxx,"-c",out/(program+".cc"),"-o",obj],check=True)
        metadata["objects"][obj.name]=sha(obj)
    for name in ["disco.so",*(e+"_get" for e in ENGINES)]:
        (out/name).symlink_to(parent/name)
        metadata["binaries"][name]=sha(out/name)
    for e in ENGINES:
        obj=out/(e+".o")
        if e in ("route","upstream"):
            tree,lib,more=(root/"route-paper-worktree",route,["-DROUTE","-I",
                            root/"route-restart-candidate/src/include"]) if e=="route" else (
                            stock/"src",stock/"build/librocksdb.a",[])
            require(sha(lib)==common["libraries"][e],"archive")
            sp.run([*cxx,*abi,*more,"-DROCKS_HOST","-fno-rtti","-fno-omit-frame-pointer",
                    "-momit-leaf-frame-pointer","-fno-builtin-memcmp","-I",tree,
                    "-I",tree/"include","-c",HERE/"commit.cc","-o",obj],check=True)
            libs=[obj,lib,"-ldl","-lgflags","-lrt"]
        else:
            require(sha(parent/obj.name)==prior["adapters"][e],"peer object")
            sp.run([*cxx,"-c",HERE/"commit.cc","-o",obj],check=True)
            libs=[obj,parent/obj.name,core/"disco.so"]
        metadata["objects"][obj.name]=sha(obj)
        for prog,client in (("mix",[out/"mix.o",core/"core_workload.o"]),("exit",[out/"exit.o"])):
            exe=out/(e+"_"+prog)
            sp.run(["g++","-pthread",*client,*libs,"-o",exe],check=True)
            metadata["binaries"][exe.name]=sha(exe)
        print("linked",e,flush=True)
    write(out/"build.json",metadata)


def verify(b, original):
    require(b["sources"]==sources() and
            b["generated"]=={k:digest(v) for k,v in inputs().items()} and
            b["compiler"]==b["parent"]["compiler"],"build lineage")
    require(set(b["binaries"])=={"disco.so"}|{e+"_"+p for p in ("exit","mix","get")
                                                 for e in ENGINES},"programs")
    require(all(b["binaries"][k]==h for k,h in b["parent"]["binaries"].items()
                if not k.endswith("_mix")),"unchanged load")
    if original:
        require(b["parent"]["core"]==check.read(EX/"peers/mixed/evidence.json")
                ["protocol"]["build"]["adapter_inputs"]["core_workload.o"],"same generator")


def environment(engine, sync):
    return dict(base.ENV, SYNC_EACH_PUT=str(int(sync)), CAPACITY_MIB="4",
                MATCHED_POLICY="small" if engine in ("route","upstream") else "original")


def proof(b, folder):
    results=[]
    for n in COUNTS:
        for e in ENGINES:
            exe=folder/(e+"_exit")
            require(sha(exe)==b["binaries"][exe.name] and
                    sha(folder/"disco.so")==b["binaries"]["disco.so"],"client")
            r=dict(engine=e, acknowledged=n)
            with tempfile.TemporaryDirectory(dir=folder) as path:
                for phase in ("put","read"):
                    p=sp.run([exe,phase,Path(path)/"db",str(n)],stdout=sp.PIPE,
                             stderr=sp.STDOUT,text=True,env=os.environ|environment(e,phase=="put"))
                    r[phase]=dict(log=p.stdout,status=p.returncode)
                    require(p.returncode==(85 if phase=="put" else 0),str(r))
            results.append(r)
    return dict(build=b,cases=results)


def audit(data,original=True):
    verify(data["build"],original)
    for d,(n,e) in zip(data["cases"],((n,e) for n in COUNTS for e in ENGINES),strict=True):
        p,r=d["put"],d["read"]
        require((n,e)==(d["acknowledged"],d["engine"]) and
                p["status"]==85 and r["status"]==0 and
                f"acked={n} shared=0\n" in p["log"] and
                f"per_update=1 completions={n}\n" in p["log"] and
                f"recovered={n} missing=0\n" in r["log"],"exit and reopen")
        with cap.banners(4):
            require(base.peers.EXPECTED[e] in p["log"] and base.peers.EXPECTED[e] in r["log"],
                    "profile")
            if e in ("route","upstream"):
                require("wb_mib=4 wal=1 sync=1\n" in p["log"] and
                        "wb_mib=4 wal=1 sync=0\n" in r["log"],"host flags")
    print("All four engines recovered 1, 513 and 2,049 synchronized Puts.")


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("action",choices=("build","validate","check"))
    p.add_argument("--root",type=Path,default=Path("build"))
    p.add_argument("--lib",type=Path,default=LIB)
    p.add_argument("--previous",type=Path,default=W/"capacity-bin")
    p.add_argument("--out",type=Path,default=W/"sync-bin")
    a=p.parse_args()
    if a.action=="build":
        build(a.out.resolve(),a.root.resolve(),a.previous.resolve(),a.lib.resolve())
    elif a.action=="validate":
        checks=proof(check.read(a.out/"build.json"),a.out.resolve())
        audit(checks,False)
        write(a.out/"checks.json",checks)
    else:
        audit(check.read(HERE/"checks.json"))
