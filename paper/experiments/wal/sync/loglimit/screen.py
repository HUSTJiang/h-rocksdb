"""Retain the interrupted pilot and all follow-up checks outside the rate comparison."""
import argparse
import gzip
import json
from pathlib import Path

import report_limit as limit
from report_limit import HERE, check, require, sha
import run_limit as run
import report_sync as first


def collect(root,partial):
    old=first.collect(root/"sync-smoke",True)
    job=old["plan"]["cells"][2]
    folder=root/"sync-smoke"/job["tag"]/"failed"
    return dict(first=old,aborted=run.failed(folder),
                larger=limit.collect(root/"limit-smoke",partial))


def failures(data,partial=False):
    first_run=data["first"]
    require(first_run["plan"]["smoke"] and data["larger"]["plan"]["smoke"],"screen only")
    rows,_=first.audit(first_run,partial=True)
    require(len(rows)==2 and {r["engine"] for r in rows}=={"route","upstream"},
            "unchanged pilot prefix")
    orig=first_run["plan"]["cells"][2]
    require(orig["engine"]=="disco" and orig["sync"] and orig["ops"]==262144,"original abort")
    limit.mismatch(dict(orig,wal_mib=8),data["aborted"],original=True)
    more=data["larger"]
    pairs=[c for c in more["plan"]["cells"] if c["wal_mib"]==8]
    require(len(pairs)==2 and all(c["sync"] and
            all(c[k]==orig[k] for k in ("ops","load","read","budget_mib")) for c in pairs),
            "same request stream")
    valid,_=limit.audit(more,partial)
    bad=[(c["engine"],c["wal_mib"]) for c in more["plan"]["cells"]
         if "rejected" in more["records"].get(c["tag"],{})]
    require(len(valid)+len(bad)==len(more["records"]),"all pilot outcomes retained")
    print("Initial DiscoDB abort at 8 MiB and",len(bad),"failed read checks in",
          len(more["records"]),"replays",bad)
    return bad


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--raw",type=Path,help="Root containing both sync-smoke and limit-smoke.")
    p.add_argument("--progress",action="store_true")
    a=p.parse_args()
    f=HERE/"screen.json.gz"
    d=collect(a.raw,a.progress) if a.raw else json.loads(gzip.decompress(f.read_bytes()))
    failures(d,a.progress)
    if a.raw and not a.progress:
        f.write_bytes(gzip.compress(json.dumps(d).encode(),mtime=0))
