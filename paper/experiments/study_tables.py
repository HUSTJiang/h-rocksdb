"""Regenerate the result rows for the additional controls, preserving pairing."""
import argparse
import csv
from pathlib import Path
from statistics import median

HERE = Path(__file__).resolve().parent


def rows(name, **keys):
    with (HERE/name).open(newline="") as f:
        return [r for r in csv.DictReader(f) if all(r[k] == str(v) for k,v in keys.items())]


def central(group, key, divisor=1):
    return median(float(r[key])/divisor for r in group)


def spread(values):
    return f"{median(values):.3f} [{min(values):.3f}, {max(values):.3f}]"


def group_by(data, seed, count):
    keyed = {r[seed]:r for r in data}
    if len(keyed) != len(data) or len(data) != count:
        raise ValueError(f"Incomplete or duplicate {seed} group")
    return keyed


def tex(data):
    return "\n".join(" & ".join(r) + r"\\" for r in data)


def extended():
    output = []
    for mix in "DEF":
        data = rows("extended/pairs.csv",workload=mix)
        group_by(data,"load",4)
        rates = [f"{central(data, e+'_qps', 1000):.1f}" for e in ("upstream","remix","disco","route")]
        paired = [float(r["route_qps"])/float(r["disco_qps"]) for r in data]
        output.append([mix,*rates,spread(paired)])
    return tex(output)


def targeted():
    result = []
    names = {"block1k":"1 KiB blocks", "restart1":"1 KiB, restart 1",
             "control":"Reference", "bloom":"Memtable Bloom", "pipeline":"Pipelined writes", "both":"1 KiB + Bloom"}
    for workload, title, variants in [("hit10",r"10\% misses",("control","block1k","restart1")),
                                      ("C", "C", ("control","block1k")),
                                      ("B","B, first test",("control","bloom","pipeline")),
                                      ("B","B, crossed",("control","block1k","bloom","both"))]:
        if workload == "C":
            data = [dict(r, initial_bytes=r["immutable_bytes"]) for r in rows("read_c/windows.csv")]
        elif "both" in variants:
            data = rows("targeted/factorial_windows.csv")
        else:
            data = rows("targeted/windows.csv",workload=workload)
        cells = {v:group_by([r for r in data if r["variant"]==v],"load",4)
                 for v in (*variants,"remix","disco")}
        for v in variants:
            arm = cells[v]
            def ratios(peer):
                return [float(arm[k]["qps"])/float(cells[peer][k]["qps"]) for k in arm]
            group = list(arm.values())
            if any(r["read"] != cells[e][k]["read"] for k,r in arm.items() for e in cells):
                raise ValueError("request seed mismatch")
            base = spread(ratios("control")) if v!="control" else "---"
            result.append([title if v=="control" else "", names[v], f"{central(group,'qps',1e6):.3f}",
                           base, f"{median(ratios('remix')):.3f}", f"{median(ratios('disco')):.3f}",
                           f"{central(group,'p99_us'):.2f}",
                           f"{central(group,'update_p99_us'):g}" if workload=="B" else "---",
                           f"{central(group,'initial_bytes',2**20):.1f}"])
    return "\n\\midrule\n".join(tex(group) for group in (result[:3],result[3:5],result[5:8],result[8:]))


def sustained():
    output=[]
    for buf in (4,16):
        data = rows("ycsb/sustained/results/windows.csv",write_buffer_mib=buf)
        route, stock = [group_by([r for r in data if r["engine"]==name],"load_seed",3)
                        for name in ("route","upstream")]
        if any(route[k]["trace_sha256"] != stock[k]["trace_sha256"] for k in route):
            raise ValueError("unmatched requests")
        for metric, label in (("qps","Foreground"),("inclusive_qps","With drain")):
            rates = [f"{central(arm.values(),metric,1e6):.3f}" for arm in (route,stock)]
            ratios = [float(route[k][metric])/float(stock[k][metric]) for k in route]
            output.append([str(buf) if metric=="qps" else "", label, *rates, spread(ratios)])
    return tex(output[:2])+"\n"+r"\midrule"+"\n"+tex(output[2:])


TABLES = dict(extended=extended,sustained=sustained,targeted=targeted)


def verify():
    manuscript = (HERE.parent/"main.tex").read_text()
    supplement = (HERE/"controls.tex").read_text()
    for name, render in TABLES.items():
        if render() not in (supplement if name in ("targeted","sustained") else manuscript):
            raise ValueError(f"{name} table differs from paired data")
    print("Three follow-up tables verified against per-seed data.")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--show",choices=list(TABLES))
    opts = p.parse_args()
    if opts.show:
        print(TABLES[opts.show]())
    else:
        verify()
