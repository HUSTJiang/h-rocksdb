"""Recover every class from each candidate bucket on each archived projection."""
import argparse
import csv
import hashlib
import io
import json
from pathlib import Path
from statistics import median
import subprocess
from build_width import FLAGS, HERE, SEEDS, WIDTHS, source, sha

HEADER = ("seed,layout,bits,identities,half_buckets,tag_bits,handle_bits,"
          "occupied,packed_bytes,arena_bytes,decoded,coincident\n")


def unit():
    marker = "  auto projection = editor.Seal();"
    s = source()
    require(s.count(marker) == 1, "projection hook")
    return s.replace(marker, marker + r"""
  const auto& table = projection->classes();
  const uint64_t P = table.options().half_buckets;
  check(P && P == geometry.half_buckets && table.available() && !table.has_dirty(),
        "complete class table");
  uint64_t tested = 0, same = 0;
  for (uint32_t c = 0; c < spec.universe(); ++c) {
    uint32_t a, b;
    table.CandidateBuckets(c, &a, &b);
    const uint32_t tag = c / P;
    const uint64_t d = c % P + 1;
    const uint64_t pivot = (a + 2*P - d) % (2*P);
    check(pivot < P && a < 2*P && b == (pivot + 2*P - d) % (2*P), "reflection");
    for (uint32_t bucket : {a, b}) {
      check(table.DecodeClass(bucket, tag) == c, "decode");
      ++tested;
    }
    same += a == b;
  }
  const unsigned w = table.handle_bits(), t = table.tag_bits();
  std::cerr << seed << ',' << layout << ',' << unsigned(bits) << ',' << total << ','
            << P << ',' << t << ',' << w << ',' << table.entries() << ','
            << (2*P*(4*(w+t)+1)+7)/8 << ',' << arena->live_bytes() << ','
            << tested << ',' << same << '\n';""")


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def build(tree, lib, dest):
    dest.mkdir(parents=True)
    src, exe = dest / "encoding.cc", dest / "encoding"
    src.write_text(unit())
    subprocess.run(["g++", *FLAGS, "-I", tree, "-I", tree / "include", src, lib, "-lgflags",
                    "-o", exe], check=True)
    r = subprocess.run([exe], check=True, capture_output=True, text=True)
    check_census(r.stdout)
    (dest / "encoding.csv").write_text(HEADER + r.stderr)
    data = dict(library=sha(lib), source=sha(src), binary=sha(exe), flags=FLAGS,
                compiler=subprocess.check_output(["g++", "-dumpfullversion"], text=True).strip(),
                table=sha(dest / "encoding.csv"))
    (dest / "encoding.json").write_text(json.dumps(data, indent=2, sort_keys=True) + "\n")


def check_census(text):
    def facts(s):
        # The allocator can return a different number of usable bytes.
        return [{k:v for k,v in r.items() if k!="directory_bytes"} for r in csv.DictReader(io.StringIO(s))]
    require(facts(text) == facts((HERE / "width.csv").read_text()), "search census")


def audit(dest, original):
    info = json.loads((dest / "encoding.json").read_text())
    if original:
        require(info["library"] == json.loads((HERE / "width.json").read_text())["library"], "archive")
    path = dest / "encoding.csv"
    require(info["source"] == hashlib.sha256(unit().encode()).hexdigest()
            and info["flags"] == FLAGS and info["table"] == sha(path), "inputs")
    rows = list(csv.DictReader(io.StringIO(path.read_text())))
    require([(int(r["seed"]),int(r["bits"]),r["layout"]) for r in rows] ==
            [(s,b,l) for s in SEEDS for b in WIDTHS for l in ("unique","versions")], "matrix")
    for row in rows:
        r = {k:int(v) for k,v in row.items() if k!="layout"}
        p, b = r["half_buckets"], r["bits"]
        tag = ((2**b - 1)//p).bit_length()
        require(p == (r["identities"]*10+71)//72 and r["handle_bits"] == 3 and
                r["tag_bits"] == tag and r["packed_bytes"] == (2*p*(4*(tag+3)+1)+7)//8
                and r["arena_bytes"] >= r["packed_bytes"] and 0 < r["occupied"] <= 8*p,
                "packing")
        require(r["decoded"] == 2*(1<<b) and r["coincident"] == (1<<b)//p, "round trip")
    print(len(rows), "projections,", sum(int(r["decoded"]) for r in rows), "bucket decodings")
    group = [r for r in rows if r["layout"]=="unique" and r["bits"]=="22"]
    for k in ("identities", "half_buckets", "tag_bits", "handle_bits", "packed_bytes", "arena_bytes"):
        X = [int(r[k]) for r in group]
        print(k, median(X), min(X), max(X))


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--tree", type=Path)
    p.add_argument("--library", type=Path)
    p.add_argument("--out", type=Path, default=HERE)
    a = p.parse_args()
    if a.tree or a.library:
        if not (a.tree and a.library) or a.out.exists():
            p.error("Specify both inputs and a new --out path")
        build(a.tree.resolve(), a.library.resolve(), a.out.resolve())
    audit(a.out, a.out.resolve() == HERE)
