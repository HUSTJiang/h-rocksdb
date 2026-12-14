"""Bind the claims about fixed split keys to independent ten-field runs."""
import argparse

from paired import Paired, fmt, read, require, substitute, verify

KEYS = ("phase","arm","load_seed","request_seed")
ALL = tuple(a+str(m) for m in (16,64) for a in "urs")
TITLE = dict(u="RocksDB", r="Prefix", s="Splits")
UNITS = {"C":(16777216,), "B":(8388608,67108864), "A":(4194304,8388608)}


def study(long=False):
    tasks = ("A","B") if long else ("A","B","C")
    arms = {t:ALL[:3] if t=="C" else ALL for t in tasks}
    rows = read("ycsb/routes/"+("long/" if long else "")+"windows.csv")
    g = Paired(rows,dict.fromkeys(tasks,4),arms,KEYS)
    for t in tasks:
        for k in range(4):
            peers = [g.rows(t,a)[k] for a in arms[t]]
            require(len({r["trace_sha256"] for r in peers})==1,"ten-field trace")
            require(all(int(r["read"])+int(r["update"])==UNITS[t][int(long)]
                        for r in peers), "transaction counts")
    return g


def short_text(s):
    return substitute(r"""
On B with a 16\,MiB buffer, the split layout delivers
$@BF@\times$ the prefix layout's foreground rate. Charging
drain reduces the ratio to @BI@. Relative to RocksDB the
two ratios are @BU@ and @BIU@. On A, splitting lowers
read P99 from @AP@ to @AS@\,$\mu$s and median drain time
from @BEFORE@ to @AFTER@\,s. The inclusive speedup
over RocksDB is @AIU@. On C the change from prefix to
splits has a smaller effect (@C@). Both layouts serve all
reads without processing updates.
""", dict(BF=s.ratio("B","s16","r16"), BI=s.ratio("B","s16","r16","inclusive_qps"),
          BU=s.ratio("B","s16","u16"), BIU=s.ratio("B","s16","u16","inclusive_qps"),
          AP=s.tail("A","r16"), AS=s.tail("A","s16"),
          BEFORE=fmt(s.mid("A","r16","drain_s")), AFTER=fmt(s.mid("A","s16","drain_s")),
          AIU=s.ratio("A","s16","u16","inclusive_qps",True),
          C=s.ratio("C","s16","r16",span=True)))


def long_text(s, z):
    for t in "AB":
        require(set(s.groups[t]["s16"]).isdisjoint(z.groups[t]["s16"]),"independent lengths")
    def ratio(t,m,other):
        return z.ratio(t,"s"+m,other+m,"inclusive_qps")
    return substitute(r"""
\paragraph{Extending the run.}
We increase B eightfold and A twofold on fresh databases
(Figure~\ref{fig:wide}). On the longer B, the inclusive
split-to-prefix ratio is @BR@ at 16\,MiB and @BRL@ at
64\,MiB. The corresponding ratios to RocksDB are @BU@
and @BUL@. On the longer A they are @AU@ and @AUL@.
At 16\,MiB the prefix and split layouts process @INP@ and
@INS@\,GiB of compaction input on B. These windows measure
a fixed number of updates from a fresh load.
""",dict(BR=ratio("B","16","r"), BRL=ratio("B","64","r"),
         BU=ratio("B","16","u"), BUL=ratio("B","64","u"),
         AU=ratio("A","16","u"), AUL=ratio("A","64","u"),
         INP=fmt(z.mid("B","r16","input_sst")/2**30,2),
         INS=fmt(z.mid("B","s16","input_sst")/2**30,2)))


def table(g, long):
    groups=[]
    for t in ("BA" if long else "CBA"):
        for m in (("16",) if t=="C" else ("16","64")):
            title=t+" "+m
            if groups:
                groups.append(r"\midrule")
            for a, label in TITLE.items():
                k=a+m
                r=[title if a=="u" else "",label,g.rate(t,k),g.rate(t,k,"inclusive_qps"),
                   fmt(g.mid(t,k,"drain_s"),2),g.tail(t,k),
                   "---" if t=="C" else g.tail(t,k,"update_p99")]
                r.append("---" if a=="u" or t=="C" else fmt(g.mid(t,k,"input_sst")/2**30,2))
                groups.append(" & ".join(r)+r"\\")
    return "\n".join(groups)


def sensitivity(z):
    """Keep the one additional block out of the four original medians."""
    repeated = Paired(read("ycsb/routes/long/replay/windows.csv"), {"A":1}, ALL, KEYS)
    replacement = Paired([r for a in ALL for r in z.rows("A",a) if r["load_seed"]!="172071"] +
                         [repeated.rows("A",a)[0] for a in ALL],{"A":4},ALL,KEYS)
    pairs = []
    for m in ("16","64"):
        for a in "urs":
            arm = a+m
            rerun = repeated.rows("A",arm)[0]
            original = next(r for r in z.rows("A",arm) if r["load_seed"]=="172071")
            require(all(original[f]==rerun[f] for f in
                        ("load_seed","request_seed","trace_sha256","read","update")),
                    "same long A stream")
            pairs.append("/".join(fmt(float(r["inclusive_qps"])/1e6)
                                  for r in (original,rerun)))
    return substitute(r"""
\lead{Shared device.}
A separate log-sync check used the SSD during the first run of
long A with seed 172071. We retain that block and repeat all six
configurations. Original/repeat inclusive rates in table order
are @SMALL@ at 16\,MiB and @LARGE@ at 64\,MiB. Replacing the original
block changes the median split-to-RocksDB ratio from @O16@ to @R16@
at 16\,MiB and from @O64@ to @R64@ at 64\,MiB.
""", dict(SMALL=", ".join(pairs[:3]), LARGE=", ".join(pairs[3:]),
          O16=z.ratio("A","s16","u16","inclusive_qps"),
          R16=replacement.ratio("A","s16","u16","inclusive_qps"),
          O64=z.ratio("A","s64","u64","inclusive_qps"),
          R64=replacement.ratio("A","s64","u64","inclusive_qps")))


def wide_control(s,z=None):
    title = r"""\heading{__}{Changing the partition map on ten-field records}

\lead{One input format.}
Every key is the same 32-byte padded decimal representation in all
engines. Prefix and Splits use identical file targets and point readers.
The split keys divide the unsigned hash domain into 16 equal intervals.
The logical trace includes key, operation, field and replacement bytes.
Every finished database passes a full-value check after reopen.

\begin{center}
\captionof{table}{Engine medians over four fresh loads per group.
The number next to the workload gives the buffer size in MiB.
Foreground and inclusive rates are millions of transactions/s.
Drain gives the additional seconds until background work finishes.
P99s are in microseconds. Input is the sum of input SSTable bytes
in RouteLSM compactions during the run in GiB.}
\small
\begin{tabular*}{.98\linewidth}{@{\extracolsep{\fill}}llrrrrrr@{}}
\toprule
Group & Layout & Foreground & Inclusive & Drain & Read P99 & Update P99 & Input\\
\midrule
\multicolumn{8}{@{}l}{16.78M C, 8.39M B and 4.19M A}\\
\midrule
"""
    lines = [title,table(s,False)]
    if z is not None:
        lines.extend([r"\midrule",r"\multicolumn{8}{@{}l}{67.11M B and 8.39M A on independent loads}\\",
                      r"\midrule",table(z,True)])
    lines.append(r"""\bottomrule
\end{tabular*}
\end{center}

\lead{Reading the columns.}
A larger buffer can postpone a merge. Completing the last flush and
draining background work changes the denominator of the inclusive rate.
Each column is a separate median. Dividing rates in this table therefore
need not recover the median of the paired ratios. A dash denotes an
inapplicable metric or a counter collected only for RouteLSM.""")
    if z is None:
        lines.append(substitute(r"""
\lead{Sensitivity to capacity.}
With a 64\,MiB buffer the inclusive split-to-prefix throughput ratio
is @RB@ on B and @RA@ on A. Relative to RocksDB the split ratios
are @UB@ and @UA@. On C with a 16\,MiB buffer, the prefix and
split layouts deliver @PC@ and @SC@ times RocksDB's rate.
""",dict(RB=s.ratio("B","s64","r64","inclusive_qps",True),
         RA=s.ratio("A","s64","r64","inclusive_qps",True),
         UB=s.ratio("B","s64","u64","inclusive_qps",True),
         UA=s.ratio("A","s64","u64","inclusive_qps",True),
         PC=s.ratio("C","r16","u16"), SC=s.ratio("C","s16","u16"))))
    else:
        lines.append(sensitivity(z))
    return "\n".join(lines)


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--print",choices=("short","long","extra"),dest="piece")
    p.add_argument("--short-only",action="store_true")
    a=p.parse_args()
    s=study()
    if a.piece=="short":
        print(short_text(s))
    else:
        z=None if a.short_only else study(True)
        if a.piece=="long" and z is not None:
            print(long_text(s,z))
        elif a.piece=="extra":
            print(wide_control(s,z))
        else:
            text={"partitioning":short_text(s)}
            if z is not None:
                text["duration"]=long_text(s,z)
            verify({"main.tex":text, "experiments/controls.tex":{
                        "wide record timings":wide_control(s,z).split("\n",1)[1]}})
            print("Verified load, duration, partition and drain comparisons.")
