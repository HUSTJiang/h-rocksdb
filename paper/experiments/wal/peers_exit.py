"""Check what an acknowledged Put means for the two research engines.

Link the same adapter objects and use the same writer and reader as the
RocksDB exit test. A positive control changes just the final sync request.
This is a process-exit experiment. There is no throughput measurement.
"""
import argparse
import csv
import fcntl
import hashlib
import io
import json
import os
from pathlib import Path
import re
import subprocess as sp
from tempfile import TemporaryDirectory

from build import EX, HERE, require, sha, write
from reopen import COUNTS, check as verify_hosts
from peers.run import ENV, EXPECTED

ENGINES = ("remix", "disco")
FLAGS = ("-O2", "-std=c++17", "-pthread")
LIBRARIES = ("disco.so", "remix_open.o")


def read(file):
    return json.loads(file.read_bytes())


def source():
    original = (HERE/"exit.cc").read_text()
    anchor = '    std::ifstream maps("/proc/self/maps");'
    require(original.count(anchor) == 1, "exit fixture")
    return ('struct xdb_ref;\nextern "C" void remixdb_sync(xdb_ref*);\n' +
            original.replace(anchor, '''    if (std::getenv("FINAL_SYNC")) {
      remixdb_sync(static_cast<xdb_ref*>(worker));
      std::fprintf(stderr, "final_sync=1\\n");
    }
''' + anchor))


def inputs():
    return {str(p.relative_to(EX)):sha(p) for p in
            (HERE/"peers_exit.py", HERE/"exit.cc", HERE/"reopen.py", EX/"point/adapter.h")}


def cases():
    for n in COUNTS:
        for e in ENGINES:
            for sync in (False, True):
                yield dict(engine=e, count=n, sync=sync)


def compile_clients(out, parent):
    out.mkdir(parents=True)
    adapters = {k:sha(parent/k) for k in LIBRARIES}
    cpp = out/"exit.cc"
    cpp.write_text(source())
    apps = {}
    for name in ENGINES:
        libs = [parent/"disco.so"]
        if name == "remix":
            libs.insert(0, parent/"remix_open.o")
        sp.run(["g++", *FLAGS, "-I", EX/"point", cpp, *libs, "-o", out/name], check=True)
        apps[name] = sha(out/name)
    return dict(sources=inputs(), generated=sha(cpp), adapters=adapters, binaries=apps,
                flags=list(FLAGS), compiler=sp.check_output(["g++","-dumpfullversion"],text=True).strip())


def validate(plan, original):
    require(plan["cases"] == list(cases()) and plan["env"] == ENV, "exit design")
    build = plan["build"]
    require(build["sources"] == inputs() and build["flags"] == list(FLAGS)
            and build["generated"] == hashlib.sha256(source().encode()).hexdigest()
            and set(build["adapters"]) == set(LIBRARIES)
            and set(build["binaries"]) == set(ENGINES), "exit sources")
    if original:
        common = read(EX/"peers/mixed/evidence.json")["protocol"]["build"]["adapter_inputs"]
        require(build["adapters"] == {k:common[k] for k in LIBRARIES}, "same author binaries")
        require(build["adapters"]["disco.so"] ==
                read(HERE/"recovery.json")["build"]["binaries"]["disco.so"],"same library")


def run(root, engines, lock, original):
    out, parent = root.resolve(), engines.resolve()
    data = dict(plan=dict(cases=list(cases()), env=ENV, build=compile_clients(out, parent)),
                results=[])
    validate(data["plan"], original)
    write(out/"plan.json", data["plan"])
    with lock.open("a") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
        for i, c in enumerate(cases()):
            e = c["engine"]
            require(sha(out/e) == data["plan"]["build"]["binaries"][e] and
                    all(sha(parent/k) == v for k,v in data["plan"]["build"]["adapters"].items()),
                    "client identity")
            result = dict(case=c)
            with TemporaryDirectory(dir=out) as temp:
                path = Path(temp)/"db"
                for phase in ("put", "read"):
                    env = os.environ | ENV
                    env.pop("FINAL_SYNC",None)
                    if phase == "put" and c["sync"]:
                        env["FINAL_SYNC"]="1"
                    p = sp.run([out/e, phase, path, str(c["count"])], stdout=sp.PIPE,
                               stderr=sp.STDOUT, text=True, env=env)
                    result[phase] = dict(status=p.returncode, log=p.stdout)
                    write(out/f"{i:02d}-{phase}.json",result[phase])
                    require(p.returncode == (85 if phase == "put" else 0), "fixture "+str(c))
                data["results"].append(result)
                print(i, c, result["read"]["log"].strip().splitlines()[-1],flush=True)
    write(out/"history.json",data)
    return data


def table(data, original):
    validate(data["plan"], original)
    hosts = read(HERE/"recovery.json")
    verify_hosts(hosts)
    results = []
    for v in hosts["cells"]:
        n, mode, db = v["count"], v["mode"], v["engine"]
        match = re.search(r"recovered=(\d+) missing=(\d+)",v["read"]["log"])
        kept, missing = map(int,match.groups())
        results.append((db,mode,n,kept,missing))
    for c,r in zip(cases(),data["results"],strict=True):
        e,n,sync = c["engine"],c["count"],c["sync"]
        require(r["case"] == c, "same cut")
        for phase in ("put","read"):
            rec = r[phase]
            require(rec["status"] == (85 if phase == "put" else 0) and
                    rec["log"].count(EXPECTED[e]+"\n") == 1,"process and open")
            require(rec["log"].count("final_sync=1\n") == int(sync and phase=="put"),
                    "single sync after final Put")
        require(re.search(rf"^acked={n} shared=\d+$",r["put"]["log"],re.M),"acknowledgments")
        (pair,) = re.findall(r"^recovered=(\d+) missing=(\d+)$",r["read"]["log"],re.M)
        kept,missing = map(int,pair)
        require(kept+missing == n and (not sync or not missing), "prefix and sync control")
        results.append((e,"final_sync" if sync else "default",n,kept,missing))
    buf = io.StringIO()
    out = csv.writer(buf,lineterminator="\n")
    out.writerow(("engine","mode","acknowledged","prefix","missing"))
    out.writerows(results)
    for e in ENGINES:
        for mode in ("default","final_sync"):
            print(e,mode,[v[-1] for v in results if v[:2] == (e,mode)])
    return buf.getvalue()


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--run",type=Path,help="Use a new directory for standalone clients and raw output.")
    p.add_argument("--bin",type=Path,default=Path("build/route-peer-c/bin"))
    p.add_argument("--lock",type=Path,default=Path("build/route-measure-dec12.lock"))
    p.add_argument("--raw",type=Path)
    p.add_argument("--dest",type=Path,default=HERE)
    p.add_argument("--rebuilt",action="store_true")
    a = p.parse_args()
    if a.run:
        require(not a.raw,"choose one operation")
        table(run(a.run,a.bin,a.lock,not a.rebuilt),not a.rebuilt)
    else:
        data = read(a.raw/"history.json" if a.raw else a.dest/"peer_exit.json")
        text = table(data,not a.rebuilt)
        if a.raw:
            a.dest.mkdir(parents=True,exist_ok=True)
            write(a.dest/"peer_exit.json",data)
            (a.dest/"exit_prefixes.csv").write_text(text)
        require((a.dest/"exit_prefixes.csv").read_text()==text,"verified prefixes")
