"""Check sorted output costs independently of mixed-workload timings."""
import argparse
from statistics import median

from paired import Paired, fixed, fmt, read, require, substitute, verify

WORK = ("distinct", "updates", "prefix")
TITLES = {"distinct": "All unique", "updates": "B updates", "prefix": "B with prefix"}
METHODS = ("hash", "heads", "split")
GROUP = ("route_hash4","route_group4","route_hash8m","route_group8m",
         "upstream_group8m","remix","disco")
PROFILES = {"B": (*GROUP,"route_group8","route_group16","upstream_hash8m"),
            "B4": (*GROUP,"route_group8"), "A": (*GROUP,"upstream_hash4")}
STUDIES = {"B": 6, "B4": 4, "A": 4}
SECOND = ("route_group8m","disco","route_split8","upstream_split8m","remix","route_split8m")
PER_SEED = {"B":6, "B4":6, "A":6}
SEED_KEY = ("workload","arm","seed","digest")


def ordered(rows=None):
    s = Paired(read("heads/order/seeds.csv") if rows is None else rows,
               dict.fromkeys(WORK, 6), METHODS, SEED_KEY)
    for t in WORK:
        for a in METHODS:
            require(set(s.vals(t,a,"records")) == {49152}, "window")
    return s


def profile():
    return Paired(read("heads/windows.csv"),STUDIES,PROFILES)


def confirmation():
    return Paired(read("heads/confirm/windows.csv"),PER_SEED,SECOND)


def cost(s, t, method, field="order_ns"):
    unit = 2**20 if field=="arena" else 1e6
    return fmt(s.mid(t,method,field)/unit)


def isolated(s):
    return substitute(r"""
\paragraph{Ordering distinct keys.}
Repeated updates to the same key need only one place in
the sort. We link its versions in sequence order, newest first.
A frozen iterator sorts one head per distinct key and emits
each chain in full. We first partition heads on the high bits
that vary among their leading eight bytes. If the first word
is constant we use the next one. The internal comparator
resolves ties. This design requires bytewise ordering and
serialized insertion.

We replay 49,152 updates drawn from B. The median stream
contains @KEYS@ distinct keys. Building and walking the ordered
iterator costs @HASH@\,ms of thread CPU with a temporary
skip list, @HEADS@\,ms with a comparison sort of heads and
@SPLIT@\,ms after partitioning. Giving every key the same
eight-byte prefix raises the comparison sort to @SLOW@\,ms.
Partitioning on the next word takes @FAST@\,ms. These times
exclude SSTable construction and I/O.
""", dict(KEYS=f'{int(s.mid("updates","split","distinct")):,}',
          HASH=cost(s,"updates","hash"), HEADS=cost(s,"updates","heads"),
          SPLIT=cost(s,"updates","split"), SLOW=cost(s,"prefix","heads"),
          FAST=cost(s,"prefix","split")))


def body(first, second):
    return substitute(r"""
In the engine we first hold the buffer at 4\,MiB. Moving
from the skip list to a comparison sort of heads gives a
paired flush CPU ratio of @CPU@ and a foreground throughput
ratio of @FG@ on B. On six fresh loads we then compare the
two head sorts at 8\,MiB with a mapped WAL. Partitioning
gives @PART@ of the comparison sort's foreground throughput.
The iterator accounts for only part of a flush, which itself
can overlap the clients (supplement, page~10).
""", dict(CPU=first.ratio("B","route_group4","route_hash4","flush_cpu_us"),
          FG=first.ratio("B","route_group4","route_hash4",span=True),
          PART=second.ratio("B","route_split8m","route_group8m",span=True)))


def order_table(s):
    lines = []
    for t in WORK:
        metrics = [cost(s,t,a,f) for f in ("insert_ns","order_ns") for a in METHODS]
        lines.append(" & ".join([TITLES[t],f'{int(s.mid(t,"heads","distinct")):,}',*metrics])+r"\\")
    return "\n".join(lines)


def engine_table(first, second):
    lines = []
    for name, data, a, b in [(r"Heads / hash, 4\,MiB",first,"route_group4","route_hash4"),
                             (r"Heads / hash, 8\,MiB",first,"route_group8m","route_hash8m"),
                             (r"Split / heads, 8\,MiB",second,"route_split8m","route_group8m")]:
        if lines:
            lines.append(r"\midrule")
        for t, workload in (("B","B, 8.4M"), ("B4","B, 33.6M"), ("A","A, 4.2M")):
            tests = str(len(data.rows(t,a)))
            counts = [fixed(data.mid(t,x,"flush_count")) for x in (a,b)]
            ratios = [data.ratio(t,a,b,f) for f in ("flush_cpu_us","qps","inclusive_qps")]
            lines.append(" & ".join([name if t=="B" else "",workload,tests," / ".join(counts),
                                     *ratios])+r"\\")
    return "\n".join(lines)


def extra(s, first, second, files):
    def transient(arm):
        rows = [r for r in files if (r["study"],r["arm"])==("B",arm)]
        require(len(rows)==len(first.rows("B",arm)), "matching catalog")
        def frac(r):
            return int(r["removed_bytes"])/int(r["before_bytes"])
        return fmt(100*median(map(frac, rows)),1)
    return substitute(r"""
\heading{__}{How much work disappears from a flush?}

\lead{A fixed stream.}
We draw 6,144 updates from each of eight independent B streams
and interleave them round-robin. Replacing the leading word of each key
with a common prefix preserves the grouping into histories. A third stream
contains 49,152 unique keys in random order. Each replay uses 65,536
buckets and a fresh arena. We rotate execution order three times per
seed. The median within each seed contributes a single observation.
We check both directions of the ordered iterator against a reference sort.

\begin{center}
\captionof{table}{Median thread CPU in milliseconds for six seeds.
Hash builds a temporary skip list. Heads sorts distinct keys by comparison.
Split partitions first. Ordering includes iterator construction and one
forward traversal. Insertion includes allocation.}
\small
\begin{tabular*}{.96\linewidth}{@{\extracolsep{\fill}}lrrrrrrr@{}}
\toprule
&& \multicolumn{3}{c}{Insertion} & \multicolumn{3}{c}{Ordering}\\
\cmidrule(lr){3-5}\cmidrule(l){6-8}
Input & Keys & Hash & Heads & Split & Hash & Heads & Split\\
\midrule
@MICRO@
\bottomrule
\end{tabular*}
\end{center}

\lead{The cost of keeping versions together.}
With distinct keys the arena accounts for @DH@\,MiB in Hash and
@DS@\,MiB in Split. On B it accounts for @BH@ and @BS@\,MiB.
Arena accounting excludes transient vectors for the sorted heads
and emitted row pointers. Every revision remains available to readers.
In an independent test we check 163,840 records and 327,680 seeks
including short keys, embedded zeros, long prefixes and out-of-order
insertion.

\lead{Whole-engine comparison.}
The next experiment includes the Bloom filter, SSTable writer and WAL.
Hash uses one temporary skip list per flush in \sys. We compare it
with Heads at the same capacity and log policy. We then use six fresh
seeds per task to compare Split and Heads. The 4\,MiB comparisons use
regular writes and the 8\,MiB comparisons use a mapped WAL. All
submit log bytes automatically.

\begin{center}
\captionof{table}{Within each row, the first method is the numerator.
Flush counts are separate medians. CPU is summed across the run's
completed flush jobs. The final columns give paired median ratios
of CPU, foreground throughput and throughput through drain.}
\small
\begin{tabular*}{.95\linewidth}{@{\extracolsep{\fill}}llrrrrr@{}}
\toprule
Comparison & Window & Loads & Flushes & CPU & Foreground & Inclusive\\
\midrule
@ENGINE@
\bottomrule
\end{tabular*}
\end{center}

\lead{File turnover.}
Even at a common buffer size, arena overhead affects flush boundaries.
We identify the SSTables present after loading, then count the fraction
of those bytes whose files have disappeared from the live set at the
final inventory. Retained file numbers must keep the same digest.
On the shorter B at 4\,MiB, Hash and Heads replace @LO@\% and @HI@\%
of the initial bytes by this measure. This is a change in the live set.
It excludes intermediate files created and consumed during the run.
""", dict(MICRO=order_table(s), ENGINE=engine_table(first,second),
          DH=cost(s,"distinct","hash","arena"), DS=cost(s,"distinct","split","arena"),
          BH=cost(s,"updates","hash","arena"), BS=cost(s,"updates","split","arena"),
          LO=transient("route_hash4"), HI=transient("route_group4")))


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--print", dest="which", choices=("isolated","main","extra"))
    p.add_argument("--order-only",action="store_true")
    a = p.parse_args()
    s = ordered()
    if a.order_only:
        verify({"main.tex":{"iterator":isolated(s)}})
        print("Verified the isolated iterator replay.")
    elif a.which=="isolated":
        print(isolated(s))
    else:
        first, second = profile(), confirmation()
        results = {"main": body(first,second),
                   "extra": extra(s,first,second,read("heads/turnover.csv"))}
        if a.which:
            print(results[a.which])
        else:
            verify({"main.tex":{"iterator":isolated(s),"flush":results["main"]},
                    "experiments/controls.tex":{"ordered":results["extra"].split("\n",1)[1]}})
            print("Verified order timings, flush counts, paired engine ratios and turnover.")
