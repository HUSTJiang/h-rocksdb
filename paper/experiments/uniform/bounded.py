"""Validate mixed reads when the final histogram bucket contains P99.

The registered point and mixed clients have a final bin for all
latencies above 1,999 us. Some validation programs require an exact
percentile. Preserve all the data and distinguish that bin from a time.
"""
from statistics import median
from matched import check

LIMIT = 1999
CENSORED = ">1999"


def percentile(log, kind, count):
    bucket, n = check.latency(log, kind, count)
    check.require((bucket == LIMIT + 1) == (100 * n > count), "overflow rank")
    return bucket, n


def mixed_window(c, item, n, warm):
    """Check the original log, clock, inventory, stream, and the percentile rank."""
    if c["workload"] == "C":
        return next(check.ycsb_window(c,item,n,warm))
    engine, task = c["engine"], c["workload"]
    check.require(task in ("A","B") and c == item["cell"], "mixed binding")
    sizes = {}
    for phase in ("load","run"):
        meta = item["metadata"][phase]
        log = item[phase]
        check.require(meta["status"] == 0 and int(meta["memory_events"]["oom_kill"]) == 0
                      and check.digest(log) == meta["log_sha256"], "process")
        cmd = ([engine+"_get","load","db","workloadc.spec"] if phase=="load" else
               [engine+"_mix","db","workload"+task.lower()+".spec"])
        cmd += list(map(str,(n,c["load"],c["read"],warm,c["ops"])))
        check.require(item[phase+"_cmd"] == cmd, "command")
        check.require(f'oracle={item["oracle"]} rows={n}\n' in log, "load digest")
        if engine in ("disco","remix"):
            check.require("drained=1 mt_bytes=0" in log, "drain")
        parsed = check.strip_banner(log,c,1 if phase=="load" else 2)
        sizes[phase] = check.inventory(item[phase+"_files"],engine,meta["inventory_sha256"])
        check.require(sizes[phase] == meta["immutable_bytes"], "volume")
    check.require(f"verified={n}\n" in parsed, "final values")
    w = check.mixed(parsed,"warm",warm)[-1]
    nr,nu,ns,drain,overlap,trace = check.mixed(parsed,"timed",c["ops"])
    check.require(abs(nu/c["ops"]-(.05 if task=="B" else .5)) < (.012 if n<1e6 else .002), "mix")
    rp,rt = percentile(parsed,"read",nr)
    wp,ut = percentile(parsed,"write",nu)
    row = check.row(c,task,sizes["load"],sizes["run"],item["metadata"]["run"]["peak"],
                    c["ops"]*1e9/ns,c["ops"]*1e9/drain,rp,wp,nr,nu,overlap,rt,ut)
    stream = item["oracle"], w, trace
    if max(rp,wp)<=LIMIT:
        check.require((row,stream)==next(check.ycsb_window(c,item,n,warm)), "exact replay")
    for f in ("read_p99","update_p99"):
        if row[f] == LIMIT+1:
            row[f] = CENSORED
    return row,stream


def ratio(num, den):
    if CENSORED in (num,den) or not den:
        return ""
    return num/den


def show(rows, profiles):
    print("workload",*profiles)
    for t in "CBA":
        for key in ("qps","inclusive_qps","read_p99","update_p99"):
            values=[]
            for arm in profiles:
                observations = [r[key] for r in rows if r["task"]==t and r["arm"]==arm and r[key]!=""]
                if not observations:
                    values.append("-")
                elif CENSORED in observations:
                    values.append(f"{observations.count(CENSORED)}/{len(observations)}>{LIMIT}")
                else:
                    scale = 1e6 if key.endswith("qps") else 1
                    values.append(f"{median(observations)/scale:.3f}")
            print(t,key,*values)
    print(len(rows),"verified windows")
