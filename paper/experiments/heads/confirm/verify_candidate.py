"""Test the exact representation and the timed RouteLSM adapter outside the timing windows."""
import argparse
import json
import os
from pathlib import Path
import re
import subprocess as sp
import sys
from build_candidate import HERE, EX, sources as inputs, require, sha, write

VAL=EX/"ordered/single/validation"
sys.path.insert(0,str(VAL))
from verify import expected

MODES=(("mixed",4,0),("mixed",8,1),("mixed",16,0),("native",4,0),("default",4,0))


def sources():
    return inputs()|{k.name:sha(k) for k in (Path(__file__),EX/"heads/validate.cc",VAL/"verify.py",VAL/"run.py")}


def check(data):
    require(data["inputs"]==sources() and data["build"]["sources"]==inputs(),"verification sources")
    check_fields=dict(keys=199,versions=29,widths=3,rows=106257,seeks=71640,callbacks=519390,
                      concurrent=40000)
    def fields(text):
        return {a:int(b) for a,b in (x.split("=") for x in text.split())}
    require(fields(data["direct"])==check_fields,"history test")
    require(len(data["histories"])==len(MODES) and len(data["exit"])==12,"coverage")
    for (mode,width,mapping),r in zip(MODES,data["histories"]):
        model,failures=expected(mode,False)
        require(not failures and fields(r["stdout"])==model and r["status"]==0
                and r["config"]==[mode,width,mapping],"verification")
        stderr=r["stderr"]
        if mode=="mixed":
            banner=("E2 index=RouteReadTable mmap=1 bloom_native=10 cache_mib=0 "
                    f"wb_mib={width} wal=1 sync=0\nsetting=small block=1024 interval=4 manual=0 hash=1\n"
                    f"mem=split buckets={width*8192} size={width}\n")
            require(stderr.count(banner)==3,"fixture index")
            stderr=stderr.replace(banner,"")
            require(len(re.findall(rf"logfs mapped={mapping} opened=[1-9]\d*\n",stderr))==3,"log choice")
            stderr=re.sub(rf"logfs mapped={mapping} opened=[1-9]\d*\n","",stderr)
        require(not stderr,"diagnostic")
    n=130001
    for i,(engine,width,mapping) in enumerate((e,w,m) for e in ("route","upstream")
                              for w in (4,8,16) for m in (0,1)):
        r=data["exit"][i]
        require(r["config"]==[engine,width,mapping] and r["put"]["status"]==85 and
                r["read"]["status"]==0 and f"recovered={n} missing=0" in r["read"]["stderr"],"replay")
        for k in ("put","read"):
            require(f"mem=split buckets={width*8192} size={width}" in r[k]["stderr"]
                    and "manual=0" in r[k]["stderr"],"choice")
        ack=re.search(r"acked=(\d+) shared=(\d+)",r["put"]["stderr"])
        require(ack and int(ack[1])==n and bool(int(ack[2]))==bool(mapping),"abrupt exit")
    print("Checked version histories, collisions, 40000 concurrent reads, 5 range histories and 12 reopens.")


def run(root,b,out):
    out.mkdir(parents=True,exist_ok=True)
    require(not any(out.iterdir()),"use a fresh directory")
    tree=root/"route-paper-worktree"
    flags=json.loads((EX/"ycsb/compiler.json").read_text())["compile"]
    lib=b.parent/"recovery-bin/librocksdb.a"
    info=json.loads((b/"build.json").read_text())
    require(sha(lib)==info["base"]["libraries"]["route"] and
            all(sha(b/k)==v for k,v in info["binaries"].items()),"library")
    src = (EX/"heads/validate.cc").read_text().replace('"version_heads.h"', '"versioned_hash_memtable.cc"')
    src = src.replace("version_heads::","versioned_hash::")
    (out/"validate.cc").write_text(src)
    sp.run([*flags,"-std=c++17","-I",HERE,"-I",tree,"-I",tree/"include",out/"validate.cc",lib,
            "-ldl","-lgflags","-lrt","-o",out/"validate"],check=True)
    data=dict(inputs=sources(),build=info,validate=sha(out/"validate"),
        direct=sp.check_output([out/"validate"],text=True),histories=[],exit=[])
    def capture(args,w,m):
        env=os.environ|dict(MATCHED_POLICY="small",LOG_MMAP=str(m),HEAD_STYLE="split",HEAD_SIZE=str(w))
        proc=sp.run(args,env=env,capture_output=True,text=True)
        return dict(status=proc.returncode,stderr=proc.stderr,stdout=proc.stdout)
    for mode,w,m in MODES:
        r=capture([b/"ranges",mode,out/f"{mode}-{w}"],w,m)
        data["histories"].append(dict(config=[mode,w,m],**r))
    for e in ("route","upstream"):
        for w in (4,8,16):
            for m in (0,1):
                target=out/f"{e}-{w}-{m}"
                r=dict(config=[e,w,m])
                for phase in ("put","read"):
                    r[phase]=capture([b/(e+"_exit"),phase,target,"130001"],w,m if phase=="put" else 0)
                data["exit"].append(r)
    write(out/"checks.json",data)
    check(data)


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--root",type=Path,default=Path("build"))
    p.add_argument("--bin",type=Path,default=Path("build/route-triptych/confirmhash-bin"))
    p.add_argument("--out",type=Path)
    a=p.parse_args()
    if a.out:
        run(a.root.resolve(),a.bin.resolve(),a.out.resolve())
    else:
        check(json.loads((HERE/"checks.json").read_text()))
