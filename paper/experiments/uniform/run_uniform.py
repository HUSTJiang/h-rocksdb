"""Repeat the six shared profiles with uniformly sampled request keys."""
import argparse
import json
from pathlib import Path
from build_uniform import HERE, EX, sources, sha, require, write
import execute as base
from interruptions.resume import run as resume


def specs():
    result={}
    for k in "CBA":
        original=base.suite.spec(k)
        uniform=HERE/original.name
        require(uniform.read_bytes()==original.read_bytes().replace(b"zipfian",b"uniform")
                and b"requestdistribution=uniform" in uniform.read_bytes(),"only key distribution changes")
        result[k]=sha(uniform)
    return result


def drivers():
    return base.drivers() | sources() | {"uniform/run_uniform.py":sha(HERE/"run_uniform.py")}


def settings(smoke):
    return dict(base.SETTINGS,ops={k:base.OPS[k] for k in "CBA"}) | (dict(records=100000,warm=32768) if smoke else {})


def schedule(smoke):
    # Reuse the matched input seeds. Reverse each six-profile subsequence,
    # with every workload measured on its own independent database.
    runs=list(base.schedule(smoke))
    for tag in dict.fromkeys((c["load"],c["read"]) for c in runs if c["workload"]!="db"):
        group=[c for c in runs if (c["load"],c["read"])==tag and c["arm"] in base.ORDER]
        require(len(group)==6,"balanced design")
        for j,c in enumerate(group[::-1],1):
            yield dict(c,position=j,order=j)


def register(out,b,smoke):
    build=json.loads((b/"build.json").read_text())
    require(sources()==build["sources"] and all(sha(b/k)==v for k,v in build["binaries"].items()),"build")
    out.mkdir(parents=True)
    write(out/"plan.json",dict(created=base.datetime.now(base.timezone.utc).isoformat(),smoke=smoke,
          bin=str(b),build=build,drivers=drivers(),cells=list(schedule(smoke)),settings=settings(smoke),
          env=base.ENV,specs=specs(),requestdistribution="uniform"))


def run(out,lock,i):
    p=json.loads((out/"plan.json").read_text())
    require(p["cells"]==list(schedule(p["smoke"])) and p["drivers"]==drivers() and
            p["specs"]==specs() and p["settings"]==settings(p["smoke"]),"registered inputs")
    if i is None:
        resume("uniform",out,lock)
        return
    # These module globals live only in the per-cell subprocess.
    base.peers.SPEC=base.suite.SPEC=HERE/"workloadc.spec"
    base.measure(out,p,p["cells"][i])


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("action",choices=("register","run"))
    p.add_argument("--out",type=Path,required=True)
    p.add_argument("--bin",type=Path,default=Path("build/route-triptych/uniform-bin"))
    p.add_argument("--pilot",action="store_true")
    p.add_argument("--lock",type=Path,default=Path("build/route-measure-dec12.lock"))
    p.add_argument("--cell",type=int)
    a=p.parse_args()
    if a.action=="register":
        register(a.out.resolve(),a.bin.resolve(),a.pilot)
    else:
        run(a.out.resolve(),a.lock,a.cell)
