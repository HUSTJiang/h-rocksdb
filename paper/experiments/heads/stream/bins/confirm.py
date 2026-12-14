"""Isolate cycle placement and bin width on six fresh inputs and six fresh databases."""
import argparse
from datetime import datetime, timezone
import fcntl
import json
from pathlib import Path
import subprocess as sp
from types import SimpleNamespace
import tempfile

import compare_bins as screen
import flush_bins as db
from compare_bins import HERE, EX, CONFIRM, W, sha, require

ARMS=("ahead","cycle","compact")
SEEDS=(973013,973031,973067,973103,973127,973153)
FLUSH=(974017,974039,974057,974089,974117,974143)
PILOT=974003


def sources():
    return db.sources()|{str(p.relative_to(EX)):sha(p) for p in
                         (HERE/"confirm.py",HERE/"cycle.patch")}


def change(source,name):
    require(name in ARMS,"placement")
    if name=="ahead":
        return source
    with tempfile.TemporaryDirectory() as tmp:
        initial=Path(tmp)/"before.cc"
        initial.write_text(source)
        patch=HERE/("bins.patch" if name=="compact" else "cycle.patch")
        result=sp.check_output(["patch","--batch","--silent","--fuzz=0","-o","-",initial,patch],text=True)
    require(result.split("class Rep final",1)[1]==source.split("class Rep final",1)[1],
            "only the sort may change")
    return (result.replace("namespace ahead","namespace "+name).replace("ahead::",name+"::")
            .replace("NewAheadHashMemTableFactory","New"+name.title()+"HashMemTableFactory"))


def code(flush):
    orig=db.code() if flush else screen.generated()
    src="flush.cc" if flush else "trial.cc"
    driver=orig[src]
    for a,b in zip(screen.ARMS[1:],ARMS[1:]):
        require(driver.count(a)==(2 if flush else 4),"driver variants")
        driver=driver.replace(a,b).replace(a.title(),b.title())
    return {k+".cc":change(orig["ahead.cc"],k) for k in ARMS}|{
        "inputs.inc":orig["inputs.inc"],src:driver}


def context(flush):
    return SimpleNamespace(HERE=HERE, SEEDS=FLUSH if flush else SEEDS, ARMS=ARMS,
            require=require, sha=sha, sources=sources, generated=lambda:code(False),
            code=lambda:code(True), OUTPUT=screen.OUTPUT, TAGS=screen.TAGS,
            CONFIRM=CONFIRM, ENGINES=db.ENGINES, schedule=db.schedule, result=db.result)


def build(a,flush):
    d=(a.work/("db" if flush else "walk")).resolve()
    d.mkdir(parents=True)
    root=a.root.resolve()
    client=root/"route-peer-c/bin"
    tree=root/"route-paper-worktree"
    frozen=root/"route-restart-candidate"
    stock=root/"route-baselines/rocksdb-8.1.1-6a436150"
    files=code(flush)
    for name,src in files.items():
        (d/name).write_text(src)
    meta=dict(sources=sources(),generated={n:sha(d/n) for n in files},
              seeds=FLUSH if flush else SEEDS,client=sha(client/"core_workload.o"),
              compiler=sp.check_output(["g++","-dumpfullversion"],text=True).strip())
    flags=json.loads((EX/"ycsb/compiler.json").read_bytes())["compile"]
    programs={"trial":(tree,[],frozen/"librocksdb.a")} if not flush else {
       "route":(tree,["-DROUTE","-I",frozen/"src/include"],a.repair.resolve()/"librocksdb.a"),
       "upstream":(stock/"src",[],stock/"build/librocksdb.a")}
    if flush:
        meta.update(binaries={},libraries={})
    for name,(src,extra,lib) in programs.items():
        sp.run([*flags,"-std=c++17","-pthread","-iquote",HERE.parent,"-I",CONFIRM,"-I",client,
                *extra,"-I",src,"-I",src/"include",d/("flush.cc" if flush else "trial.cc"),
                client/"core_workload.o",lib,"-ldl","-lgflags","-lrt","-o",d/name],check=True)
        if flush:
            meta["binaries"][name]=sha(d/name)
            meta["libraries"][name]=sha(lib)
        else:
            meta.update(binary=sha(d/name),library=sha(lib))
    meta["created"]=datetime.now(timezone.utc).isoformat()
    (d/"plan.json").write_text(json.dumps(meta,indent=2)+"\n")


def check(a,flush,raw):
    config=context(flush)
    d=a.work/("db" if flush else "walk")
    loc=HERE/"confirm"
    if flush:
        loc=loc/"flush"
    saved=loc/"evidence.json"
    if raw:
        data=db.report.load(d,config,PILOT) if flush else screen.report.gather(d,config)
    else:
        data=json.loads(saved.read_bytes())
    if flush:
        rows,pairs=db.report.audit(data,a.rebuilt,config,PILOT,HERE/"confirm/evidence.json")
        db.report.report(rows,pairs,config)
        label="flushes"
    else:
        rows,pairs=screen.report.verify(data,a.rebuilt,config,HERE/"evidence.json")
        require(all(p["arena"]==1 for p in pairs),"arena changed")
        screen.report.describe(rows,pairs,config)
        label="seeds"
    if not a.rebuilt:
        file=(HERE/"flush" if flush else HERE)/"evidence.json"
        parent=json.loads(file.read_bytes())["plan"]
        require(parent["generated"]["ahead.cc"]==data["plan"]["generated"]["ahead.cc"] and
                not set(parent["seeds"]).intersection(config.SEEDS),"same baseline and new seeds")
    if raw:
        loc.mkdir(parents=True,exist_ok=True)
        saved.write_text(json.dumps(data,indent=2)+"\n")
    for n,v in ((label,rows),("pairs",pairs)):
        f=loc/(n+".csv")
        data=db.report.table(v)
        if raw:
            f.write_text(data)
        require(f.read_text()==data,"stored comparison")


def measure(a):
    d=(a.work/"walk").resolve()
    f=(a.work/"db").resolve()
    for root,seeds in ((d,SEEDS),(f,FLUSH)):
        info=json.loads((root/"plan.json").read_bytes())
        bins=info["binaries"] if root==f else {"trial":info["binary"]}
        require(info["sources"]==sources() and info["seeds"]==list(seeds) and
                all(sha(root/k)==v for k,v in (info["generated"]|bins).items()),"build")
    with a.lock.open("a") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX)
        def run(cpus,cmd):
            return sp.run(["taskset","-c",cpus,*cmd],text=True,capture_output=True,check=True)
        trial=run("0-4",[d/"trial", W, "0","0"])
        require(trial.stderr==screen.OUTPUT and not trial.stdout,"differential pass")
        (d/"correctness.txt").write_text(trial.stderr)
        for i,seed in enumerate(SEEDS):
            result=run("2",[d/"trial",W,str(seed),str(i)])
            require(not result.stderr and len(result.stdout.splitlines())==28,"trial")
            (d/f"{seed}.csv").write_text(result.stdout)
            print("walk",seed,flush=True)
        for seeds in ((PILOT,),FLUSH):
            for engine,i,seed in db.schedule(seeds):
                with tempfile.TemporaryDirectory(dir=f) as tmp:
                    result=run("0-7",[f/engine,W,str(seed),str(i),tmp])
                require(len(result.stdout.splitlines())==7,"database")
                db.result(f,engine,seed).write_text(result.stdout)
                print(engine,seed,flush=True)


if __name__=="__main__":
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument("action",nargs="?",default="check",choices=("build","measure","archive","check"))
    ap.add_argument("--work",type=Path,default=Path("build/route-triptych/placement"))
    ap.add_argument("--root",type=Path,default=Path("build"))
    ap.add_argument("--repair",type=Path,default=Path("build/route-triptych/recovery-bin"))
    ap.add_argument("--lock",type=Path,default=Path("build/route-measure-dec12.lock"))
    ap.add_argument("--rebuilt",action="store_true")
    args=ap.parse_args()
    if args.action=="build":
        for flush in (False,True):
            build(args,flush)
    elif args.action=="measure":
        measure(args)
    else:
        for flush in (False,True):
            check(args,flush,args.action=="archive")
