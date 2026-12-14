"""Small helpers for rendering registered paired measurements in the paper."""
import csv
from collections import defaultdict
from math import isfinite
from pathlib import Path
from statistics import median

ROOT = Path(__file__).resolve().parent
PAPER = ROOT.parent


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def read(filename):
    with (ROOT / filename).open(newline="") as f:
        return list(csv.DictReader(f))


def number(v):
    x = float(v)
    require(isfinite(x), "non-finite measurement")
    return x


def fmt(value, places=3):
    return f"{value:.{places}f}"


def interval(values, places=3):
    return f"{fmt(median(values), places)} [{fmt(min(values), places)}, {fmt(max(values), places)}]"


def fixed(s):
    """Preserve fractional P99 medians without binary floating-point artifacts."""
    return f"{s:.12g}"


class Paired:
    """Index a single experiment. Join on the load and request seeds within each task."""

    def __init__(self, rows, sizes, arms, keys=("task", "arm", "load", "read")):
        self.groups = defaultdict(lambda: defaultdict(dict))
        for row in rows:
            t, a, load, request = (row[k] for k in keys)
            g = self.groups[t][a]
            k = load, request
            require(k not in g, f"{t}/{a} duplicate pair")
            g[k] = row
        require(set(self.groups) == set(sizes), "workloads differ from schedule")
        for t, n in sizes.items():
            group = self.groups[t]
            expect = arms[t] if isinstance(arms, dict) else arms
            require(set(group) == set(expect), f"{t} configurations")
            ref = next(iter(group.values()))
            require(len(ref) == n and all(g.keys() == ref.keys() for g in group.values()),
                    f"{t} unmatched seeds")

    def rows(self, t, a):
        g = self.groups[t][a]
        return [g[k] for k in sorted(g)]

    def vals(self, t, a, field="qps"):
        return [number(r[field]) for r in self.rows(t, a)]

    def mid(self, t, a, field="qps"):
        return median(self.vals(t, a, field))

    def rate(self, t, a, field="qps"):
        return fmt(self.mid(t, a, field)/1e6)

    def tail(self, t, a, field="read_p99"):
        return fixed(self.mid(t, a, field))

    def ratios(self, t, a, b, field="qps"):
        return [x/y for x, y in zip(self.vals(t, a, field), self.vals(t, b, field), strict=True)]

    def ratio(self, t, a, b, field="qps", span=False):
        values = self.ratios(t, a, b, field)
        return interval(values) if span else fmt(median(values))

    def fastest_ratios(self, t, a, rivals, field="qps"):
        """Use the highest competing rate on each matched stream."""
        peers=[self.vals(t,v,field) for v in rivals]
        require(peers and a not in rivals, "baseline group")
        return [x/max(others) for x,*others in zip(self.vals(t,a,field),*peers,strict=True)]

    def wins(self, t, a, rivals, field="qps"):
        peers = [self.vals(t, v, field) for v in rivals]
        return sum(x > max(others) for x, *others in zip(self.vals(t, a, field), *peers, strict=True))

    def overlap(self, t):
        return 100*max(number(r["overlaps"])/number(r["reads"])
                       for g in self.groups[t].values() for r in g.values())


POINTS = ("0", "10", "50", "90")
MAIN = (*POINTS, "C", "B", "A")
SIX = dict.fromkeys(MAIN, 6)
R, U = "route_small", "upstream_small"
M, D = "remix", "disco"
SUPPORT = (R, U, M, D, "route", "upstream")
PLUS = ("route_plus", "upstream_plus", M, D, "route_star", "upstream_star")


def original(rows=None):
    arms = {t: SUPPORT + (("route_buffered", "upstream_buffered") if t in ("A", "B") else ())
            for t in MAIN}
    result = Paired(read("matched/windows.csv") if rows is None else rows, SIX, arms)
    return result


def systems(rows=None):
    return Paired(read("arce/windows.csv") if rows is None else rows,
                  SIX, (R, U, M, D, "arce", "level"))


def modified(rows=None):
    return Paired(read("combined/windows.csv") if rows is None else rows,
                  dict(SIX, B4=6), PLUS)


def substitute(body, fields):
    for k, v in fields.items():
        key = "@" + k + "@"
        require(key in body, f"missing field {key}")
        body = body.replace(key, str(v))
    require("@" not in body.replace("@{}", "").replace("@{\\extracolsep{\\fill}}", ""),
            "unresolved manuscript field")
    return body.strip()


def verify(chunks):
    for path, pieces in chunks.items():
        text = (PAPER / path).read_text()
        for tag, piece in pieces.items():
            require(text.count(piece) == 1, f"check {tag} in {path}")
