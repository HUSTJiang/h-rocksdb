"""Check every failing pilot key against regenerated load and eight worker streams."""
import argparse
import gzip
import json
from pathlib import Path
import re
import subprocess as sp

import accept
from accept import HERE, base, require, sha

# The storage client reports local operation counts and the value oracle
# but records no global time ordering. Reproduce each request at its local
# offset. A same-worker write before the failed Get is particularly useful.
EXPECTED = {
    758010: ("disco", 3, 7802, 2, 8058, 1, 34, 76),
    736392: ("remix", 4, 7504, 5, 6019, 3, 122, 64),
    63704: ("remix", 3, 7411, 3, 3696, 1, 87, 121),
}


def load(name):
    return json.loads(gzip.decompress((HERE/name).read_bytes()))


def regenerate(binary, proof):
    require(sha(binary)==proof["plan"]["build"]["replay"],"registered replay program")
    c = accept.tasks()[0]
    prefix = [binary, base.suite.spec("B"), c["records"], c["load"], c["read"], c["ops"]]
    return {str(key):sp.check_output(list(map(str, prefix+[key])), text=True) for key in EXPECTED}


def check(replays, proof, pilot):
    accept.verify_plan(proof["plan"])
    require(set(replays)==set(map(str, EXPECTED)) and replays["758010"]==proof["replay"],
            "pilot replay identity")
    laps = pilot["larger"]
    cells = laps["plan"]["cells"]
    require(len(cells)==4 and len(laps["records"])==4, "both budgets for both systems")
    require(len(proof["rows"])==2 and all("rejected" not in x for x in proof["rows"]),
            "both acceptance controls completed")
    seen = set()
    for cell in cells:
        e = cell["engine"]
        out = laps["records"][cell["tag"]]
        if cell["wal_mib"]==64:
            require("rejected" not in out and cell["ops"]==2**21,"large-log pilot")
            continue
        require(cell["ops"]==2**18 and "rejected" in out, "8 MiB failure retained")
        lines=out["rejected"][-1]["lines"]
        require(any(re.search(r"msstz_comp_reject reject size ([1-9]\d*)/\1 np 1/1",s)
                    for s in lines),"log records one deferred partition")
        errors = re.findall(
            r"check_error id=(\d+) before=(\d+) after=(\d+) end=(\d+) overlap=(\d) "
            r"byte=(\d+) uniform=(\d) retry=(-?\d+) next=(\d+) reads=(\d+) writes=(\d+)",
            out["run"])
        require(len(errors)==out["run"].count("check_error"),"parse all failed reads")
        for row in errors:
            key, pre, post, end, busy, got, uniform, ok, again, r, w = map(int, row)
            name, who, pos, writer, at, version, wanted, initial = EXPECTED[key]
            require(key not in seen and e==name and r+w==pos and not busy and
                    pre==post==end==(version<<9)+wanted and uniform==ok==1 and
                    got==again==initial!=wanted,"read and retry with stable oracle")
            text = replays[str(key)]
            require(f"initial id={key} byte={initial}\n" in text, "initial byte")
            digests = [s for s in text.splitlines() if s.startswith(("timed ", "oracle="))]
            require(len(digests)==9 and all(s in proof["replay"] for s in digests)
                    and all(s in x["run"] for x in proof["rows"] for s in digests),
                    "load digest and all eight worker streams")
            requests = [tuple(map(int,q)) for q in re.findall(
                r"request worker=(\d+) position=(\d+) byte=(\d+)",text)]
            require([q for q in requests if q[1:]==(pos,0)]==[(who,pos,0)],
                    "unique local read position")
            require([q for q in requests if q[-1]==wanted]==[(writer,at,wanted)],
                    "unique generated update with expected byte")
            if who==writer:
                require(at<pos and version==1, "same-worker write precedes read")
            seen.add(key)
            print(name, "key", key, "update", (writer, at), "read", (who, pos),
                  "expected", wanted, "initial and observed", initial)
    require(seen==set(EXPECTED), "every diagnostic failure")


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary",type=Path,help="Run the recorded storage-free generator again.")
    parser.add_argument("--dest",type=Path,help="Save a separate regenerated archive.")
    a=parser.parse_args()
    proof=load("accept.json.gz")
    if a.dest and not a.binary:
        parser.error("--dest requires --binary")
    traces=regenerate(a.binary,proof) if a.binary else load("traces.json.gz")
    check(traces, proof, load("screen.json.gz"))
    if a.dest:
        a.dest.write_bytes(gzip.compress(json.dumps(traces).encode(),mtime=0))
    elif a.binary:
        require(traces==load("traces.json.gz"),"regenerated storage-free replay")
