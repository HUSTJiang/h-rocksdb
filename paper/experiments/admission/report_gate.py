"""Audit loaded and reopened tables, membership, gate activations and histograms."""
import argparse
import gzip
import json
from pathlib import Path
import re
from statistics import median
import sys
from build_gate import HERE,EX,require,sources,sha
import run_gate as run
sys.path.insert(0,str(EX/"heads"))
from heads.report_heads import collect,validate_windows
from matched import check


def annotate(item,c):
    out=dict(groups="",group_size="")
    if c["engine"] not in ("route","upstream"):
        return out
    for phase in ("load","run"):
        text=item[phase]
        require(check.digest(text)==item["metadata"][phase]["log_sha256"],"raw source")
        expr=r"gate enabled=(\d) calls=(\d+) groups=(\d+)\n"
        activations=[tuple(map(int,v)) for v in re.findall(expr,text)]
        require(len(activations)==(1 if phase=="load" else 2) and
                all(en==c["gate"] for en,_,_ in activations),"mode")
        _,calls,n=activations[0]
        if not c["gate"]:
            require(not calls and not n,"disabled queue")
        else:
            require(0<n<=calls,"groups")
            if phase=="load":
                require(n==calls,"single writer")
            else:
                out.update(groups=n,group_size=calls/n)
        if phase=="run":
            require(activations[1][1:]==(0,0),"open after drain")
        item[phase]=re.sub(expr,"",text)
        item["metadata"][phase]["log_sha256"]=check.digest(item[phase])
    return out


def audit(data,partial=False,original=True):
    plan=data["plan"]
    b=plan["build"]
    pilot=plan["smoke"]
    require(plan["cells"]==list(run.schedule(pilot)) and plan["settings"]==run.settings(pilot) and
            plan["drivers"]==run.drivers() and b["sources"]==sources() and
            plan["env"]==run.execute.ENV and plan["specs"]=={
            k:sha(run.execute.suite.spec(k)) for k in "CBA"},"registration")
    if original and not pilot:
        require(json.loads((HERE/"checks.json").read_text())["build"]==b and
                json.loads((EX/"heads/checks.json").read_text())["build"]==b["base"],"binary lineage")
    require(all(b["binaries"][k]==b["base"]["binaries"][k] for k in
            ("remix_get","remix_mix","disco_get","disco_mix","disco.so")),"author files")
    rows,pairs=validate_windows(data,partial,run.ARMS,annotate)
    for r in rows:
        if r["groups"]!="":
            require(abs(r["groups"]*r["group_size"]-r["updates"])<.01,"queued request count")
            require(1<=r["group_size"]<=8,"concurrent clients")
    return rows,pairs


def describe(rows,pairs):
    for t in run.OPS:
        for arm in run.ARMS[t]:
            g=[r for r in rows if r["task"]==t and r["arm"]==arm]
            if not g:
                continue
            print(t,arm,len(g),*(f"{median(r[k] for r in g)/m:.3f}" for k,m in
                  [("qps",1e6),("inclusive_qps",1e6),("read_p99",1),("update_p99",1),
                   ("group_size",1)] if g[0][k]!=""))
        for a,b in (("route_q4","route_h4"),("route_q8m","route_h8m"),("upstream_q8m","upstream_h8m"),
                    ("route_q8m","upstream_q8m"),("route_q8m","remix"),("route_q8m","disco")):
            g=[p for p in pairs if (p["task"],p["numerator"],p["denominator"])==(t,a,b)]
            if g:
                x=[p["qps"] for p in g]
                print(t,a,b,f"{median(x):.4f} [{min(x):.4f}, {max(x):.4f}]",sum(v>1 for v in x))
    print(len(rows),"validated windows")


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--raw",type=Path)
    p.add_argument("--progress",action="store_true")
    p.add_argument("--rebuilt",action="store_true")
    p.add_argument("--dest",type=Path,default=HERE)
    a=p.parse_args()
    file=a.dest/"evidence.json.gz"
    data=collect(a.raw,a.progress) if a.raw else json.loads(gzip.decompress(file.read_bytes()))
    rows,pairs=audit(data,a.progress,not a.rebuilt)
    describe(rows,pairs)
    if not (a.progress or data["plan"]["smoke"]):
        if a.raw:
            a.dest.mkdir(exist_ok=True,parents=True)
            file.write_bytes(gzip.compress(json.dumps(data).encode(),mtime=0))
        for name,series in (("windows.csv",rows),("pairs.csv",pairs)):
            if a.raw:
                (a.dest/name).write_text(check.table(series))
            else:
                require((a.dest/name).read_text()==check.table(series),name)
