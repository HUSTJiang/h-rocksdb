"""Report matched write buffers and an isolated memtable-filter change."""
import argparse
from paired import D, M, SIX, Paired, fmt, read, substitute, verify

U, E, F, R = "upstream_plain16", "route_filtered8", "route_filtered16", "route_plain16"
NAMES = {U:"RocksDB 16", M:"RemixDB", D:"DiscoDB", E:"Route 8F", F:"Route 16F", R:"Route 16"}


def measurements():
    return Paired(read("reader/buffers/windows.csv"), dict(SIX, B4=6), tuple(NAMES))


def cell(g, t, k):
    return [g.rate(t,k), g.rate(t,k,"inclusive_qps"), g.tail(t,k), g.tail(t,k,"update_p99")]


def main(g):
    return substitute(r"""
\begin{figure*}[t]
\centering
\includegraphics[width=.985\textwidth]{figures/ycsb_buffers_b.pdf}
\caption{YCSB B with 16\,MiB write buffers and a 256\,MiB total
budget. Route denotes RouteLSM. F enables a memtable Bloom filter.
Route 8F halves the buffer and bucket count. Bars and whiskers
give the median and range over six loads at each length.}
\Description{Three panels compare foreground throughput, throughput
through drain and update P99 at 8.4 and 33.6 million transactions.
The throughput panels share a scale.}
\label{fig:write-profile}
\end{figure*}

\paragraph{Matching buffer capacity.}
Figure~\ref{fig:write-profile} compares fresh loads with 16\,MiB
buffers in all four engines. RouteLSM and RocksDB use the
dedicated writer and stream the version chains at flush.
RouteLSM also clears proven suffixes and decodes adjacent
block offsets together (supplement, pages~18 and~23).

At 8.4 million transactions, doubling the RouteLSM buffer and
bucket count together gives $@SIZE@\times$ the throughput.
Removing the memtable filter changes it by a factor of @F@.
With both changes, RouteLSM serves @B@ million transactions/s.
Its ratios to RocksDB, RemixDB and DiscoDB are @U@, @M@ and
@D@. Charging drain gives @DM@ and @DD@ relative to the two
ordered indexes. At 33.6 million transactions these become
@LM@ and @LD@.
""", dict(SIZE=g.ratio("B",F,E),F=g.ratio("B",R,F),B=g.rate("B",R),
          U=g.ratio("B",R,U),M=g.ratio("B",R,M),D=g.ratio("B",R,D),
          DM=g.ratio("B",R,M,"inclusive_qps"),DD=g.ratio("B",R,D,"inclusive_qps"),
          LM=g.ratio("B4",R,M,"inclusive_qps"),LD=g.ratio("B4",R,D,"inclusive_qps")))


def extra(g):
    rows = []
    for k, name in NAMES.items():
        costs = [fmt(g.mid("B4", k, "lifecycle_cpu_s"), 2), fmt(g.mid("B4", k, "peak_bytes")/2**20, 1)]
        rows.append(" & ".join([name, *cell(g,"B",k), *cell(g,"B4",k), *costs])+r"\\")
    return substitute(r"""
\heading{__}{Matching the write buffer across four engines}

The four stores use 16\,MiB write buffers and a 256\,MiB cgroup
limit. RemixDB and DiscoDB each use a 32\,MiB log limit. Route 16
and RocksDB 16 use the same dedicated writer, 131,072 buckets,
linked heads, forward iterator and no memtable Bloom filter.
SSTable filters stay on. RouteLSM uses the suffix rule and the two
reader changes on page~18. No variant reuses record positions.
The additional Route 16F and 8F controls enable the memtable Bloom
filter. Route 8F also halves the buffer and bucket count.

\chart{figures/dbbench_buffers.pdf}{Full-value \code{db\_bench}.
Whiskers span six loads. Annotations compare Route 16 with DiscoDB
on the same seeds. The four miss fractions share each database.}

\chart{figures/ycsb_buffers.pdf}{Single-field YCSB. Each workload
uses six new loads. Annotations use foreground throughput.
Horizontal ticks include drain.}

\begingroup\small\centering
\captionof{table}{YCSB B at two lengths. Median foreground and through-drain
rates are in millions of transactions/s. Read and update P99s are in
$\mu$s. CPU time and peak cgroup memory cover the entire long run,
including load and verification.}
\begin{tabular*}{\linewidth}{@{\extracolsep{\fill}}lrrrrrrrrrr@{}}
\toprule
 & \multicolumn{4}{c}{8.4M transactions} & \multicolumn{6}{c}{33.6M transactions}\\
\cmidrule(lr){2-5}\cmidrule(l){6-11}
Configuration & Fore. & Drain & Read & Update & Fore. & Drain & Read & Update & CPU (s) & MiB\\
\midrule
@ROWS@
\bottomrule
\end{tabular*}
\par\endgroup

\lead{Separating two changes.}
On B, the paired foreground ratios for increasing the buffer and
bucket count together (16F/8F) and then removing the memtable filter
(16/16F) are @SIZE@ and @FILTER@. The corresponding filter ratios
on C and at 10\% misses are @C@ and @TEN@. All configurations use
their normal asynchronous log policy. Page~21 examines the
acknowledgment contract separately.
""", dict(ROWS="\n".join(rows), SIZE=g.ratio("B", F, E, span=True),
          FILTER=g.ratio("B", R, F, span=True), C=g.ratio("C", R, F),
          TEN=g.ratio("10", R, F)))


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--print", choices=("extra","main"), dest="piece")
    a = p.parse_args()
    data = measurements()
    if a.piece:
        print(main(data) if a.piece=="main" else extra(data))
    else:
        verify({"main.tex":{"matched buffers":main(data)},
                "experiments/controls.tex": {"buffers": extra(data).split("\n", 1)[1]}})
        print("Verified write buffers, filter controls and YCSB B at both lengths.")
