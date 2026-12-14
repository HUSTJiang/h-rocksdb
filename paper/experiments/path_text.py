"""Rebuild supplementary comparisons of reader and writer mechanisms."""
import argparse
from paired import MAIN, POINTS, Paired, fmt, read, require, substitute, verify

WAL = ("route_auto","route_mapped","upstream_auto","upstream_mapped","remix","disco")
QUEUE = ("route_h8m","upstream_q8m","remix","route_q8m","disco","upstream_h8m")
SERVICE = ("upstream_g8m","remix","route_g8m","disco","route_s8m","upstream_s8m")
PAGES = ("route_file","disco","upstream_ahead","route_ahead","remix","route_map")
MIXED = ("route_base","disco","route_suffix","route_both","remix","route_plain")
FIXED = ("route_suffix","route_packed","route_mapped","route_both")
LINKS = ("route_plus","upstream_linked","remix","route_linked","disco","upstream_plus")
FILTER = ("route_both","disco","upstream_once","route_once","remix","upstream_both")
STREAM = ("route_stream","disco","upstream_stream","route_reuse","remix","route_linked")
SHORT = {"B":4,"B4":4,"A":4}
SIX = dict.fromkeys((*MAIN,"B4"),6)
SPECS = {
    "wal": (dict(B=6,B4=6,A=4),WAL),
    "admission": (SHORT, dict(B=(*QUEUE,"route_h4","route_q4","route_q16m","route_q8",
                               "route_g8m","upstream_q4"),B4=QUEUE,A=QUEUE)),
    "service": (SHORT, dict(B=(*SERVICE,"route_s8","route_g8"),B4=SERVICE,A=SERVICE)),
    "prefault": ({"B":6},PAGES),
    "reader": ({**dict.fromkeys((*POINTS,"C"),8),"B":6},
               {**dict.fromkeys((*POINTS,"C"),FIXED),"B":MIXED}),
    "heads/links/database": (SIX,LINKS),
    "heads/bloom": (dict(A=6,B=6),FILTER),
    "reader/positions": (SIX,STREAM),
}
NAMES = {"0": "Hits", "10": r"10\% misses", "50": r"50\% misses","90": r"90\% misses",
         "C":"C","B":"B","B4":"Long B","A":"A"}


def load(name):
    return Paired(read(name+"/windows.csv"),*SPECS[name])


def row(*cells):
    return " & ".join(map(str,cells))+r"\\"


def writer():
    wal,queue,service,pages = (load(n) for n in ("wal","admission","service","prefault"))
    lines = []
    for study,k,a,b,tasks in (
            (wal,"Mapped WAL","route_mapped","route_auto",SHORT),
            (queue,"Client queue","route_q8m","route_h8m",SHORT),
            (service,"Writer thread","route_s8m","route_g8m",SHORT),
            (service,"Writer, append","route_s8","route_g8",("B",)),
            (pages,"Map, chains","route_map","route_file",("B",)),
            (pages,"Prefault","route_ahead","route_map",("B",))):
        for i,t in enumerate(tasks):
            lines.append(row(k if i==0 else "",NAMES[t],len(study.rows(t,a)),
                             study.ratio(t,a,b,span=True),
                             study.ratio(t,a,b,"inclusive_qps",True),
                             study.tail(t,b,"update_p99"),study.tail(t,a,"update_p99")))
        lines.append(r"\addlinespace[2pt]")
    effects = []
    for t in SHORT:
        for label,a,b in (("RouteLSM","route_s8m","route_g8m"),
                          ("RocksDB","upstream_s8m","upstream_g8m")):
            effects.append(row(NAMES[t] if a.startswith("route") else "",label,
                               service.rate(t,b),service.rate(t,a),
                               fmt(service.mid(t,a,"group_size"),2),
                               fmt(service.mid(t,a,"writer_cpu_ns")/1e9,2),
                               service.ratio(t,a,b,"inclusive_qps")))
    return substitute(r"""
\heading{__}{Who submits a write and when does it finish?}

\lead{Separating the mechanisms.}
We test four changes in separate experiments. All use automatic
WAL submission without a synchronization request, one million
keys, eight clients and 256\,MiB. Clients wait until the engine
returns from a write. B and long B have 8,388,608 and 33,554,432
transactions with 5\% updates. A has 4,194,304 with 50\% updates.

\begingroup\small\centering
\captionof{table}{Each row changes one part of the RouteLSM write
path. Ratios give the median and range over $n$ matched pairs after
the change, relative to before it. The last two columns report
median update P99 in $\mu$s.}
\begin{tabular*}{.99\linewidth}{@{\extracolsep{\fill}}llrrrrr@{}}
\toprule
Change & Task & $n$ & Foreground & Through drain & Before & After\\
\midrule
@ROWS@
\bottomrule
\end{tabular*}
\par\endgroup

\lead{WAL.}
We start with the 4\,MiB filtered hash table and replace regular file
writes with a shared writable mapping. At seven process-exit points
between 1 and 130,001 acknowledged Puts, both engines recover all keys
in both modes. Keeping the WAL in a private userspace buffer loses
a suffix in all 14 corresponding controls. These processes exit without
closing the database. This test does not model loss of power.

\lead{Batch formation.}
For the client queue, one of the callers submits the group of
overlapping requests waiting at handoff. The experiment uses an
8\,MiB hash table with a mapped WAL. The writer experiment
assigns submission to a dedicated thread. Both sides of this second
comparison use one head per key, comparison sorting at flush and
8\,MiB buffers. The thread runs in the same CPU set as the callers.
We repeat short B with ordinary file writes (Writer, append).

\begingroup\small\centering
\captionof{table}{Dedicated writer with a mapped WAL. Median
foreground rates in millions of transactions/s, median of the per-run
mean Puts per batch and median writer CPU seconds through shutdown. The last column gives the paired throughput
ratio with drain included. Each group has four pairs.}
\begin{tabular*}{.95\linewidth}{@{\extracolsep{\fill}}llrrrrr@{}}
\toprule
Task & Engine & Default & Writer & Puts/batch & Writer CPU & With drain\\
\midrule
@EFFECTS@
\bottomrule
\end{tabular*}
\par\endgroup

\lead{Where page faults occur.}
Finally we use the partitioned sort and the writer thread throughout.
We switch from appending to mapping the WAL (Map, chains), then
ask a helper to populate writable pages beyond the first page of
each new mapping (Prefault). Across six B loads, the helper covers
@MIB@\,MiB and consumes @MS@\,ms of CPU in the median
transaction process. The final comparison charges the helper
to the same process and memory budget.

\begingroup\centering
\includegraphics[width=.90\linewidth]{figures/ycsb_updates.pdf}
\captionof{figure}{Combined changes from page~8. The two lengths
of B use six fresh loads each. The plus configurations use a dedicated
writer and an 8\,MiB buffer. Both throughput panels share a scale.}
\par\endgroup
""", dict(ROWS="\n".join(lines[:-1]), EFFECTS="\n".join(effects),
          MIB=fmt(pages.mid("B","route_ahead","advised_bytes")/2**20,1),
          MS=fmt(pages.mid("B","route_ahead","advice_cpu_ns")/1e6,2)))


def components():
    reader,links,bloom = (load(n) for n in ("reader","heads/links/database","heads/bloom"))
    fixed = []
    for t in (*POINTS,"C"):
        a,b,c,d = FIXED
        fixed.append(row(NAMES[t],reader.rate(t,a),reader.ratio(t,b,a,span=True),
                         reader.ratio(t,c,a,span=True),reader.ratio(t,d,a,span=True)))
    mixed = []
    for title,study,t,a,b in (
            ("Suffix rule",reader,"B","route_suffix","route_base"),
            ("Both reader changes",reader,"B","route_both","route_suffix"),
            ("Remove memtable filter",reader,"B","route_plain","route_both"),
            *(("Link heads",links,t,"route_linked","route_plus") for t in ("B","B4","A")),
            *(("Insert once",bloom,t,"route_once","route_both") for t in ("B","A"))):
        mixed.append(row(title,NAMES[t],study.ratio(t,a,b,span=True),
                         study.ratio(t,a,b,"inclusive_qps",True),
                         study.tail(t,a),study.tail(t,a,"update_p99")))
    return substitute(r"""
\heading{__}{Locating blocks and following version chains}

\lead{Read-only controls.}
A lookup reaches a block after resolving a file. Can we reduce
the remaining work without changing the file? We reload eight
databases per experiment and run each of four readers against the
same immutable files. Each reader runs twice in each position.
All four use the suffix rule and a 1\,KiB block target. We warm
each reader before timing 16 million full-value requests.

\begingroup\small\centering
\captionof{table}{Fixed files. The first column of numbers shows
median throughput in millions of requests/s. Other columns give
paired foreground ratios to that reader and ranges over eight loads.}
\begin{tabular*}{.985\linewidth}{@{\extracolsep{\fill}}lrrrr@{}}
\toprule
Task & Base & Packed offsets & Borrowed frame & Both\\
\midrule
@FIXED@
\bottomrule
\end{tabular*}
\par\endgroup

\lead{Packed offsets.}
The file directory locates a restart offset every four data frames.
When consecutive frames have no gaps and their combined length
fits in 16 bits, the reader stores four relative ends in one
64-bit word at file open. A point read can recover the extent
without decoding the intervening variable-length integers.
Other groups retain the original representation.

\lead{Borrowed frame.}
A synchronous point lookup can inspect the bytes returned by the
memory mapping directly. The table reader stays pinned during
verification. We still check the frame and return a copy of the
value. This change removes a copy of the frame, which contains
several keys. Iterators retain their own buffers.

\begingroup\small\centering
\captionof{table}{Mixed requests. Each comparison has six matched pairs. Rates are ratios to the control. P99s in
$\mu$s refer to the modified configuration.}
\begin{tabular*}{.99\linewidth}{@{\extracolsep{\fill}}llrrrr@{}}
\toprule
Change & Task & Foreground & Through drain & Read & Update\\
\midrule
@MIXED@
\bottomrule
\end{tabular*}
\par\endgroup

\lead{Changing files.}
Unlike the fixed-file tests, these experiments start each variant
from a separate load. On B we first replace markers with the suffix
rule, then apply the two reader changes together, then remove the
memtable Bloom filter. These three comparisons use the same six
load and request pairs, a dedicated writer, 8\,MiB buffers and
regular WAL writes.

\lead{Memtable controls.}
Two independent experiments return to the original reader. Both
keep the filter. Link heads makes the newest record itself the
head of the chain, eliminating a separate object per distinct key.
Insert once avoids hashing the same bytes twice when a prefix
extractor returns the complete key and both whole keys and prefixes
feed the same Bloom filter. It preserves the second insertion for
different prefixes. On RocksDB the corresponding paired B ratios
for linking heads and inserting once are @U1@ and @U2@.
""", dict(FIXED="\n".join(fixed), MIXED="\n".join(mixed),
          U1=links.ratio("B","upstream_linked","upstream_plus"),
          U2=bloom.ratio("B","upstream_once","upstream_both")))


def positions():
    g = load("reader/positions")
    a,b,c,d = "route_stream","route_reuse","route_linked","upstream_stream"
    table, mixed = [], []
    for t in SIX:
        table.append(row(NAMES[t],*(g.rate(t,k) for k in (d,"remix","disco",c,a,b)),
                         g.ratio(t,b,a,span=True)))
    for t in ("B","B4","A"):
        for label,k in (("RemixDB","remix"),("DiscoDB","disco"),("RocksDB",d),
                        ("Linked",c),("Stream",a),("Reuse",b)):
            mixed.append(row(NAMES[t] if k=="remix" else "",label,
                             g.rate(t,k,"inclusive_qps"),g.tail(t,k),
                             g.tail(t,k,"update_p99"),fmt(g.mid(t,k,"lifecycle_cpu_s"),2),
                             fmt(g.mid(t,k,"peak_bytes")/2**20,1)))
        mixed.append(r"\addlinespace[2pt]")
    return substitute(r"""
\heading{__}{Reusing a record position within one immutable file}

\lead{What can a thread reuse?}
For keys of up to 32 bytes we test remembering the last verified
position within an immutable table. A direct-mapped array of 2,048
entries costs 128\,KiB per participating thread. Each entry holds
the complete key, a reader identifier that is never recycled,
the block and value coordinates, tag and checksum. It holds no
value or reader pointer. We still probe the memtables and choose a
file under the current view. The reader obtains the block and checks
its checksum and sequence visibility again. A different key in that slot or a change of
reader forces the ordinary lookup.

\begingroup\small\centering
\captionof{table}{Six independent loads per task. Rates are median foreground rates in
millions of operations/s. Only Reuse remembers positions across
calls. The last column shows the median
paired speed ratio and range.}
\begin{tabular*}{.99\linewidth}{@{\extracolsep{\fill}}lrrrrrrr@{}}
\toprule
Task & RocksDB & RemixDB & DiscoDB & Linked & Stream & Reuse & Reuse/Stream\\
\midrule
@ROWS@
\bottomrule
\end{tabular*}
\par\endgroup

\lead{What else changes?}
All three RouteLSM variants use a dedicated writer, 8\,MiB buffers
and one linked head per key. Linked materializes all row pointers.
Stream also uses the frozen forward iterator, suppresses duplicate
Bloom insertions, applies the suffix rule and enables both reader
changes on the preceding page. The RocksDB control uses the same
writer, table and iterator in memory and retains its block-based
SSTables. Both engines submit regular WAL writes automatically.

\begingroup\small\centering
\captionof{table}{Mixed workloads. Throughput includes drain.
P99s are in $\mu$s. CPU seconds and peak cgroup memory cover the
entire database lifetime from load to final verification.}
\begin{tabular*}{.94\linewidth}{@{\extracolsep{\fill}}llrrrrr@{}}
\toprule
Task & Profile & M ops/s & Read P99 & Update P99 & CPU (s) & Peak (MiB)\\
\midrule
@MIXED@
\bottomrule
\end{tabular*}
\par\endgroup

\lead{Comparing like requests.}
The four miss rates share a database within each load.
C, B, long B and A use separate databases. In the shorter B
experiment, the paired foreground ratios of Stream to RemixDB
and DiscoDB are @M@ and @D@. The ratios for Reuse are @RM@
and @RD@. Total CPU includes the initial load, spinning clients,
the writer thread and verification.
""", dict(ROWS="\n".join(table),MIXED="\n".join(mixed[:-1]),
          M=g.ratio("B",a,"remix"),D=g.ratio("B",a,"disco"),
          RM=g.ratio("B",b,"remix"),RD=g.ratio("B",b,"disco")))


FUNCTIONS = {"writer":writer, "components":components, "positions":positions}

if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--print",choices=FUNCTIONS,dest="page")
    page = p.parse_args().page
    if page:
        print(FUNCTIONS[page]())
    else:
        verify({"experiments/controls.tex": {
                 k:func().split("\n",1)[1] for k,func in FUNCTIONS.items()}})
        print("Checked queue, writer, reader, position and filter controls.")
