# RouteLSM manuscript

[Manuscript source](main.tex) · [Experimental supplement](experiments/README.md)

The manuscript uses the supplied PVLDB template. Open main.tex in Overleaf and select pdfLaTeX. Locally, run pdfLaTeX, BibTeX, then pdfLaTeX until the references and page labels stop changing. The class, style, bibliography, figures and verification inputs are bundled.

## Building from a Git checkout

Run these commands in `paper/` after installing the dependencies listed under Offline checks. The manuscript PDFs, generated supplement and ZIP archives are local build products. The source figures and measured inputs are versioned.

~~~sh
python3 -B reproduce.py
~~~

For the Chinese reading edition, use XeLaTeX with Noto Serif CJK SC, Noto Sans CJK SC and DejaVu Sans Mono installed.

~~~sh
xelatex -no-shell-escape -jobname=RouteLSM_zh main_zh.tex
bibtex RouteLSM_zh
xelatex -no-shell-escape -jobname=RouteLSM_zh main_zh.tex
xelatex -no-shell-escape -jobname=RouteLSM_zh main_zh.tex
~~~

The Chinese source is in the Git checkout or the separate Chinese archive. The English archives use the review inventory and exclude ongoing studies.

## Reading the comparisons

* [Native db_bench](figures/dbbench_native.pdf) shows paired RouteLSM/RocksDB throughput, the absolute rates and read P99s for both engines. The [numerical table](experiments/native_results.csv) includes each observed range.
* [Full-value db_bench](figures/dbbench_matched.pdf) and [single-field YCSB](figures/ycsb_matched.pdf) use the same four profiles on six matched loads. The star denotes a common change to RouteLSM and RocksDB. [All six profiles](experiments/controls.pdf#page=8) include their original settings.
* [Ten million keys](experiments/scale/README.md) uses four new loads with a 2 GiB limit. The [ratio table](experiments/review_ratios.csv) gives each denominator separately. For the fastest-peer column, identify the fastest competitor within each load before taking the median of the ratios. The [original four-engine study](experiments/four_engine_summary.csv) used different loads and belongs to the supplement.
* [Streaming a frozen memtable](experiments/heads/README.md) and [alternative orderings](experiments/heads/stream/bins/README.md) distinguish ordering CPU from whole-flush elapsed time. [Integration tests](experiments/engine/integration/README.md) also cover snapshot reads and recovery.
* [Targeted parameter trials](experiments/targeted/README.md) repeat the 10% miss and compact B workloads with matched controls. A [separate reader experiment](experiments/borrow/README.md) holds file contents fixed and changes frame copying.
* [Single-field B diagnostics](experiments/writers/README.md) distinguish write-group coordination, WAL work and memtable insertion. Separate uninstrumented tests compare waiting policies and memtable layouts.
* [Smaller blocks on C](experiments/read_c/README.md) and [ordered flushes on B](experiments/ordered/README.md) use separate, fresh comparisons. The [updated controls](experiments/ordered/compare.pdf) preserve the original four-engine results above. A [snapshot test](experiments/ordered/single/validation/README.md) separates the measured binaries from a later historical-read correction.
* [D, E and F](experiments/extended/README.md) use a single foreground client to control insert and scan order. [Long ten-field B](experiments/ycsb/sustained/README.md) measures repeated bottom merges, including work after the final foreground transaction.
* [Read-time memory](experiments/memory/README.md) varies the budget on fixed databases. The [source directory comparison](experiments/research/README.md) measures selection precision at a common space limit.

* [Data block targets](figures/block_size.pdf) compare 4 KiB and 1 KiB for two read-only workloads and one mixed workload. The two research systems retain their author settings.
* [Ordering frozen memtables](experiments/heads/order/README.md) isolates iterator construction and traversal. The [suffix experiment](experiments/research/suffix/README.md) holds the files constant and compares three representations.
* [Partitioning ten-field records](experiments/ycsb/routes/windows.csv) compares one occupied prefix route and a fixed split of the ordered domain. [WAL histories](experiments/wal/recovery.json) preserve the acknowledgments in each process-exit test.

## Offline checks

The measured archive uses Python 3.12. Install [the pinned packages](requirements.txt) in an isolated Python environment. The full rebuild also requires pdfLaTeX, BibTeX and the packages used by acmart. It rebuilds the full and typesetting archives in separate directories and checks text and rendered pixels on every page.

~~~sh
python3 -B experiments/verify_results.py
python3 -B reproduce.py --check
~~~

The [experiment index](experiments/README.md) links to individual build, replay, data validation and supplementary plotting instructions. No engine builds or network access are required to verify the archived measurements. Rerunning the engines requires the documented external sources, build environment and host resources.

Author names, affiliations and a public artifact location still need to be supplied. The English build produces RouteLSM.pdf, experiments/controls.pdf, RouteLSM_typesetting.zip for Overleaf and RouteLSM_Overleaf_revised.zip for evidence checks.
