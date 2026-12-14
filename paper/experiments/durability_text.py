"""Build a process-exit and per-update synchronization control from verified rows."""
import argparse
import gzip
import json
import re
from paired import ROOT, Paired, fmt, read, require, substitute, verify

CUTS = (1, 509, 513, 2049, 16387, 65537, 130001)
ENGINES = dict(upstream="RocksDB", remix="RemixDB", disco="DiscoDB", route="RouteLSM")
ARMS = tuple(f"{e}_{flag}" for e in ENGINES for flag in ("default", "sync"))


def prefixes():
    rows = read("wal/exit_prefixes.csv")
    require(len(rows) == 70, "ten protocols at seven cut points")
    losses = {}
    for e in ENGINES:
        modes = ("default", "final_sync") if e in ("remix", "disco") else ("auto", "mapped", "buffered")
        for m in modes:
            data = [r for r in rows if (r["engine"],r["mode"]) == (e,m)]
            data.sort(key=lambda r:int(r["acknowledged"]))
            require(tuple(int(r["acknowledged"]) for r in data) == CUTS, "exit cut points")
            loss = [int(r["missing"]) for r in data]
            require(all(n == int(r["prefix"]) + v and 0 <= v <= n
                        for n,r,v in zip(CUTS,data,loss,strict=True)), "recovered prefix")
            require(all(loss) if m in ("default","buffered") else not any(loss),
                    "reported process-exit outcomes")
            losses[e,m] = loss
    return losses



def single_worker():
    """Bind the two visibility counts to exact 80-byte returned values."""
    case = ROOT/"wal/sync/loglimit/visibility.json.gz"
    data = json.loads(gzip.decompress(case.read_bytes()))
    seen = set()
    old = []
    for row in data["rows"]:
        tag = row["tag"]
        require(tag not in seen, "single-worker duplicate")
        seen.add(tag)
        for stage in ("live", "reopened"):
            hit = re.findall(rf"phase={stage} current=(\d+) initial=(\d+) other=(\d+)",
                             row["output"])
            require(len(hit)==1, "single-worker phase")
            current, initial, other = map(int, hit[0])
            require(current+initial == 1536 and other == 0, "all updated keys accounted for")
            if tag.endswith("-small"):
                require(any("xdb_do_comp mtsz 196608 walsz 8388608 " in line
                            for line in row["events"]), "small flush at WAL limit")
                require(any(re.search(r"reject size ([1-9]\d*)/\1 np 1/1", line)
                            for line in row["events"]), "deferred batch")
                old.append(initial)
            else:
                require(initial == 0, "three single-worker controls")
    require(seen == {e+"-"+m for e in ("remix", "disco")
                      for m in ("small","large","accept","final")}
            and old == [1279]*4, "same mismatch before and after reopen")
    return f"{old[0]:,}"

def render(rows=None):
    losses = prefixes()
    g = Paired(read("wal/sync/loglimit/windows.csv") if rows is None else rows, {"B":4}, ARMS)
    keys = ("upstream_auto", "route_auto", "upstream_buffered", "route_buffered",
            "remix_default", "disco_default")
    prefix = []
    for i,n in enumerate(CUTS):
        fields = [n] + [losses[tuple(arm.split("_"))][i] for arm in keys]
        prefix.append(" & ".join(f"{x:,}" for x in fields) + r"\\")
    rates = []
    for e,name in ENGINES.items():
        for k,label in (("default","Normal"),("sync","Sync")):
            a = f"{e}_{k}"
            data = g.rows("B",a)
            require(all(int(r["ops"]) == 2**21 and int(r["completions"]) == int(r["updates"])
                        and int(r["sync"]) == int(k=="sync") and r["engine"] == e
                        for r in data), "timed completions")
            rates.append(" & ".join((name if k=="default" else "",label,
                         fmt(g.mid("B",a)/1000,1),fmt(g.mid("B",a,"inclusive_qps")/1000,1),
                         fmt(g.mid("B",a,"mean_update_us"),2),
                         fmt(g.mid("B",a,"slow_update_pct"),3))) + r"\\")
        rates.append(r"\addlinespace[2pt]")
    return substitute(r"""
\heading{__}{What does a successful update guarantee?}
\lead{Which writes survive process exit?}
A single writer inserts unique 32-byte keys and 80-byte values.
Immediately after Put number $n$ succeeds, the process exits without
closing the database. A fresh process reopens the files and verifies
all $n$ keys and values. In each of the 70 tests, the recovered keys
form an exact prefix. No test returned an incorrect value.

\begingroup\small\centering
\captionof{table}{Number of acknowledged Puts missing after exit.
Automatic and manual refer to WAL submission in RocksDB and RouteLSM.
The last two columns use the unmodified engines' default APIs.}
\begin{tabular*}{.98\linewidth}{@{\extracolsep{\fill}}rrrrrrr@{}}
\toprule
 & \multicolumn{2}{c}{Automatic} & \multicolumn{2}{c}{Manual}
 & \multicolumn{2}{c}{Default}\\
\cmidrule(lr){2-3}\cmidrule(lr){4-5}\cmidrule(lr){6-7}
$n$ & RocksDB & RouteLSM & RocksDB & RouteLSM & RemixDB & DiscoDB\\
\midrule
@PREFIX@
\bottomrule
\end{tabular*}
\par\endgroup

A memory-mapped WAL with automatic submission also recovers all
writes in both RocksDB variants. In a separate control, the RemixDB
and DiscoDB clients each call \code{remixdb\_sync} once after the last
Put and before exit. Both recover every write at every cut point.
The OS and device stay up throughout these tests. Acknowledgment
before log submission can lose writes on process exit. Successful
reopen alone cannot establish power-loss durability.

\lead{How much does synchronizing each update cost?}
We repeat single-field YCSB~B on four fresh loads of one million
records, with eight clients, 256\,MiB of memory and 4\,MiB write
buffers. Both RemixDB and DiscoDB use a 64\,MiB log limit in
both modes. Each run times 2,097,152
transactions. We alternate the order of the two policies within each
engine and rotate engine order across loads. Normal uses each
engine's usual completion policy. Sync sets
\code{WriteOptions::sync} on the two RocksDB variants. On RemixDB
and DiscoDB the client calls \code{remixdb\_sync} after each successful
Put, before returning to the worker. Different requests may still
share a log write.

\begingroup\small\centering
\captionof{table}{Medians over four matched request streams.
Rates are thousands of transactions/s. End includes drain.
Update time is the per-run mean in $\mu$s from uncapped nanosecond
sums. Slow is the percentage of updates taking over 1,999\,$\mu$s.}
\begin{tabular*}{.97\linewidth}{@{\extracolsep{\fill}}llrrrr@{}}
\toprule
Engine & Policy & Foreground & End & Update time & Slow (\%)\\
\midrule
@RATES@
\bottomrule
\end{tabular*}
\par\endgroup

With explicit synchronization, the paired foreground throughput
ratios of RouteLSM to RocksDB, RemixDB and DiscoDB are @U@,
@M@ and @D@. In separate exit tests all four clients recover
1, 513 and 2,049 synchronized Puts. These API-level controls
include each engine's own synchronization and batching costs.

\lead{Why change the log limit?}
With an 8\,MiB log and explicit synchronization, a DiscoDB pilot
failed a value check. A diagnostic repeat found one stale read in
DiscoDB and two in RemixDB. A stable client oracle and a replay of
all eight streams confirmed that each read returned the initial byte.

A single worker reproduced the behavior. After loading and verifying
262,144 keys it issued 2,304 synchronized updates to 1,536 keys. In
both modes, @OLD@ keys returned their initial values before close
and again after reopen. Both logs recorded a fully deferred merge at
the 8\,MiB limit. Each of three independent changes restored all
1,536 values in this test. We either accepted every nonempty merge,
raised the limit to 64\,MiB, or called sync only after the last Put.
These checks apply to the tested revision. No diagnostic run enters
the rate comparison.
""", dict(OLD=single_worker(),PREFIX="\n".join(prefix),RATES="\n".join(rates[:-1]),
          U=g.ratio("B","route_sync","upstream_sync"),M=g.ratio("B","route_sync","remix_sync"),
          D=g.ratio("B","route_sync","disco_sync")))


def main():
    prefixes()
    return r"""The default RemixDB and DiscoDB APIs also lose a suffix at
each cut point. Automatic submission in RocksDB and \sys
preserves all acknowledged writes. The OS stays up throughout.
In separate tests with synchronization after each Put, both
research engines failed a read check at an 8\,MiB log limit.
We use 64\,MiB for both policies in that comparison
(supplement, page~21)."""


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--print",choices=("extra","main"),dest="part")
    part = p.parse_args().part
    if part:
        print(render() if part=="extra" else main())
    else:
        verify({"experiments/controls.tex":{"exit":render().split("\n",1)[1]},
                "main.tex":{"acknowledgment":main()}})
        print("Checked 70 process exits and 32 policy comparisons.")
