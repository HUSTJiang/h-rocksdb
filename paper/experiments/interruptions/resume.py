"""Complete a validated prefix of a registered run in the original order.

Keep any unfinished directory outside the study root together with its logs.
No completed database can be replaced and no new seeds can be supplied here.
"""
import argparse
from datetime import datetime
import fcntl
import json
from pathlib import Path
import subprocess as sp
import sys

EX = Path(__file__).resolve().parents[1]
TOOLS = {
    "combined": ("combined/run_combo.py","combined/report_combo.py","256M"),
    "confirmhash": ("heads/confirm/run_candidate.py","heads/confirm/report_candidate.py","256M"),
    "arce": ("arce/run_arce.py","arce/report_arce.py","256M"),
    "scale": ("scale/run_scale.py","scale/report_scale.py","2G"),
    "service": ("service/run_service.py","service/report_service.py","256M"),
    "uniform": ("uniform/run_uniform.py","uniform/report_uniform.py","256M"),
    "gate": ("admission/run_gate.py","admission/report_gate.py","256M"),
    "heads": ("heads/run_heads.py","heads/report_heads.py","256M"),
    "routes": ("ycsb/routes/run_routes.py","ycsb/routes/report_routes.py","2G"),
    "matched": ("matched/execute.py","matched/check.py","256M"),
    "scans": ("extended/scans/run_scans.py","extended/scans/report_scans.py","256M"),
    "wal": ("wal/run.py","wal/report.py","256M"),
}


def run(study,root,lock,rebuilt=False,dest=None):
    script,report,memory = TOOLS[study]
    plan=root/("protocol.json" if study in ("scans","routes") else "plan.json")
    cells=json.loads(plan.read_text())["cells"]
    if len({c["tag"] for c in cells})!=len(cells):
        raise ValueError("duplicate registration tag")
    command=[sys.executable,"-B",EX/report,"--raw",root]
    if rebuilt:
        command.append("--rebuilt")
        if dest is None:
            dest=root.with_name(root.name+"-report")
    if dest is not None:
        command.extend(["--dest",dest])
    with lock.open("a") as f:
        fcntl.flock(f,fcntl.LOCK_EX)
        prefix=0
        for i,c in enumerate(cells):
            path=root/c["tag"]
            if not path.exists():
                continue
            marker=("result.json" if study=="routes" else
                    "results.json" if c["workload"]=="db" else "complete.json")
            if study=="combined":
                marker="process.json"
            if prefix!=i or not (path/marker).is_file():
                raise ValueError(f"inspect interrupted cell {i+1} {c['tag']}")
            prefix+=1
        summary=sp.check_output(command+["--progress"],text=True)
        print("resume after",prefix,summary.strip().splitlines()[-1],flush=True)
    for i in range(prefix,len(cells)):
        tag=cells[i]["tag"]
        with lock.open("a") as f:
            fcntl.flock(f,fcntl.LOCK_EX)
            if (root/tag).exists():
                raise ValueError("refusing to replace another run")
            print(datetime.now().isoformat(),i+1,tag,flush=True)
            sp.run(["systemd-run","--user","--scope","--quiet","-p","MemoryMax="+memory,
                    "-p","MemorySwapMax=0","taskset","-c","0-15",sys.executable,"-B",EX/script,
                    "run","--out",root,"--cell",str(i)],check=True)
    print("complete",len(cells),flush=True)
    with (root.parent/(root.name+".stats")).open("w") as f:
        sp.run(command,check=True,stdout=f)


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("study",choices=TOOLS)
    p.add_argument("--out",type=Path,required=True)
    p.add_argument("--lock",type=Path,default=Path("build/route-measure-dec12.lock"))
    p.add_argument("--rebuilt",action="store_true",help="Audit a locally rebuilt set of binaries")
    p.add_argument("--dest",type=Path,help="Report output. Rebuilds default to OUT-report")
    a=p.parse_args()
    run(a.study,a.out.resolve(),a.lock,a.rebuilt,a.dest)
