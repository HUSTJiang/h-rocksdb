"""Exercise range visibility, order, direction switches and committed placement."""
import argparse
import fcntl
import json
import os
from pathlib import Path
import subprocess as sp
import re
from build_scans import EX,HERE,libraries,sha,write,require


def inputs():
    return {k:sha(HERE/k) for k in ("proof.cc","proof.py")}


def check(data):
    require(data["inputs"]==inputs() and data["scans"]["sources"]==libraries.inputs(),"fixture")
    logs=[]
    for arm in ("control","group"):
        log=data[arm]["log"]
        require("plans=256\n" in log and "passes=7 seeks=35000 rows=" in log,"coverage")
        f,g=map(int,re.search(r"files=(\d+) runs=(\d+)",log).groups())
        require(f>g>0,"file count")
        logs.append(log.strip().splitlines()[-1])
        print(arm, f,g,logs[-1])
    require(logs[0]==logs[1],"row count")


def run(root,b,lib,dest,lock):
    dest.mkdir(parents=True)
    tree=root/"route-paper-worktree"
    src=(lib/"group/db/db_impl/db_impl.cc").read_text()
    code=src[src.index("static bool GroupEpochScanFiles("):].split("}  // namespace",1)[0]
    (dest/"groups.inc").write_text(code)
    bm=json.loads((b/"build.json").read_bytes())
    archive=json.loads((lib/"build.json").read_bytes())
    require(sha(b/"adapter.cc")==bm["adapter"] and
            sha(lib/"group/db/db_impl/db_impl.cc")==archive["arms"]["group"]["objects"]["group"]["source"],
            "validated planner")
    data=dict(inputs=inputs(),scans=archive,adapter=bm["adapter"],group=sha(dest/"groups.inc"))
    flags=json.loads((EX/"ycsb/compiler.json").read_text())["compile"]
    for arm in ("control","group"):
        archive_file=lib/arm/"librocksdb.a"
        require(sha(archive_file)==archive["arms"][arm]["library"],"archive")
        exe=dest/arm
        sp.run([*flags,"-DROUTE","-std=c++17","-I",dest,"-I",b,"-I",EX/"wal","-I",EX/"point",
               "-I",root/"route-restart-candidate/src/include","-I",tree,"-I",tree/"include",
               HERE/"proof.cc",archive_file,"-ldl","-lrt","-lgflags","-o",exe],check=True)
        with lock.open("a") as f:
            fcntl.flock(f,fcntl.LOCK_EX)
            result=sp.run([exe,dest/(arm+".db")],stdout=sp.PIPE,stderr=sp.STDOUT,text=True,
                          env=os.environ|dict(MATCHED_POLICY="original",LOG_MMAP="0"))
        print(arm,result.returncode,result.stdout,flush=True)
        (dest/(arm+".log")).write_text(result.stdout)
        result.check_returncode()
        data[arm]=dict(binary=sha(exe),log=result.stdout)
    check(data)
    write(dest/"proof.json",data)


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    for k,d in (("root","build"),("b","build/route-triptych/wal-bin"),
                ("lib","build/route-triptych/scan-lib"),("lock","build/route-measure-dec12.lock")):
        p.add_argument("--"+k,type=Path,default=Path(d))
    p.add_argument("--dest",type=Path)
    a=p.parse_args()
    if a.dest:
        run(**{k:v.resolve() for k,v in vars(a).items()})
    else:
        check(json.loads((HERE/"proof.json").read_text()))
