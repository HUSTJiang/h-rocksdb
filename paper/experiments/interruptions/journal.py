"""Verify recorded stops against original plans and complete database histories."""
import argparse
from collections import defaultdict
from datetime import datetime
import gzip
from hashlib import sha256
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
EX = HERE.parent
STUDIES = {
    "matched":"matched", "scale":"scale", "heads":"heads",
    "scans":"extended/scans", "wal":"wal", "routes":"ycsb/routes",
    "suffix":"research/suffix", "resume":"research/continuation"
}


def require(ok, msg):
    if not ok:
        raise ValueError(msg)


def decode(path):
    return json.loads(gzip.decompress(path.read_bytes()))


def record_files():
    inventory = EX.parent / "review-files.txt"
    if not inventory.is_file():
        return HERE.glob("*-*-*.json.gz")
    return [EX.parent / name for name in inventory.read_text().splitlines()
            if name.startswith("experiments/interruptions/") and Path(name).match("*-*-*.json.gz")]


def plans(raw, partial):
    candidates = set(STUDIES)
    candidates |= {decode(p)["study"] for p in record_files()}
    candidates.discard("wal-reopen")
    out = {}
    for n in sorted(candidates):
        dirs = [raw/n]
        if n == "reopen-smoke":
            dirs.append(raw/"reopen-flag"/n)
        if n == "pages-smoke":
            dirs.append(raw/"pages-missing-loader"/n)
        for d in dirs:
            if partial and not d.exists():
                continue
            name = "protocol.json" if n in ("routes","routes-long","routes-repeat","scans") else "plan.json"
            text = (d/name).read_bytes()
            entry = dict(study=n, name=name, plan=text.decode())
            if n == "scans":
                entry["reference"] = (d/"reference.json").read_text()
            out[sha256(text).hexdigest()] = entry
    return out


def tags(plan):
    return [c["tag"] for c in plan.get("cells",plan.get("runs",[]))]


def series(n, data):
    if n == "suffix":
        return [x["record"]["job"]["tag"] for x in data["results"]]
    if n == "scans":
        return list(data["arms"])
    return list(data.get("records",data.get("cells",{})))


def check(book, partial):
    design = {}
    for h,j in book.items():
        require(sha256(j["plan"].encode()).hexdigest()==h,"registration digest")
        n = j["study"]
        plan = json.loads(j["plan"])
        order = tags(plan)
        require(order and len(order)==len(set(order)),n+" plan")
        if n.endswith("-smoke"):
            continue
        require(n in STUDIES and n not in design,"duplicate plan "+n)
        design[n] = order
        path = EX/STUDIES[n]/"evidence.json.gz"
        if partial and not path.exists():
            continue
        data = decode(path)
        if n == "scans":
            require(data["reference"] == json.loads(j["reference"]), "changed scan reference")
        actual = plan.copy()
        for k in (("bin","wal") if n=="scans" else ("bin","scale") if n=="reopen" else ("bin",)):
            if k not in data["plan"]:
                actual.pop(k, None)
        require(actual==data["plan"],"changed conditions "+n)
        jobs = series(n,data)
        require(len(jobs)==len(order) and set(jobs)==set(order),"missing or repeated database "+n)
    if not partial:
        require(set(design)==set(STUDIES),"missing formal schedule")
    records = sorted((decode(f) for f in record_files()),key=lambda x:x["recorded"])
    incomplete = defaultdict(list)
    progress = {}
    recovery = json.loads((EX/"wal/recovery.json").read_bytes())["cells"]
    for e in records:
        n = e["study"]
        require(datetime.fromisoformat(e["recorded"]).tzinfo is not None,"clock")
        if n=="wal-reopen":
            require(len(e["files"])==30 and all(json.loads(x) in recovery for x in
                    e["files"].values()),"recovery results")
            continue
        inputs = e["registered"].copy()
        refs = inputs.pop("reference.json", None)
        require(len(inputs)==1,"one schedule "+n)
        name,h = next(iter(inputs.items()))
        b = book[h]
        require(refs == (sha256(b["reference"].encode()).hexdigest() if n=="scans" else None),
                "reference digest "+n)
        require(b["study"]==n and b["name"]==name,"identity")
        plan = json.loads(b["plan"])
        ids = tags(plan)
        seen = e["completed"]
        require(seen==sorted(ids[:len(seen)]) and len(seen)>=progress.get(h,0),
                "not a prefix "+n)
        progress[h] = len(seen)
        t = e["incomplete"]
        if t:
            require(len(seen)<len(ids) and t==ids[len(seen)] and t not in seen,
                    "restart beyond a gap "+n)
            marker = ("process.json" if n.startswith(("combined","pages")) else
                      "record.json" if n.startswith(("linked","bloom","pressure","positions","capacity","sync","limit","buffers","reopen")) else
                      "finished.json" if n.startswith("reader") else
                      "result.json" if n in ("routes","routes-long","routes-repeat","suffix","resume") else
                      "results.json" if t.startswith("db-") else "complete.json")
            require(marker not in e["files"],"completed database was restarted "+t)
            incomplete[n].append(t)
        else:
            require(not e["files"],"orphan files")
        require(e["status"] in (1,143) and
                (e["status"]==143 or n.endswith("-smoke")), "unexpected status")
    return len(records),sum(map(len,design.values())),dict(incomplete)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--raw",type=Path,help="Archive plan files from the measured workspace")
    ap.add_argument("--progress",action="store_true",help="Check available plans without writing")
    a = ap.parse_args()
    dest = HERE/"registrations.json.gz"
    book = plans(a.raw,a.progress) if a.raw else decode(dest)
    n,db,unfinished = check(book,a.progress)
    print(n,"interruptions and",db,"scheduled databases, including reruns of",unfinished)
    if a.raw and not a.progress:
        dest.write_bytes(gzip.compress(json.dumps(book,sort_keys=True).encode(),mtime=0))


if __name__ == "__main__":
    main()
