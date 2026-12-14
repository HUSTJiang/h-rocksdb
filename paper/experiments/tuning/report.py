"""Export the complete search and produce the experiment-log entry from validated pairs."""
import argparse
import csv
import fcntl
import hashlib
import json
import os
from pathlib import Path
import shutil
import tempfile

from analyze import coords
from sweep import OPS, PROFILES, REFERENCE, SEEDS, THREADS, WORKLOADS
from worker import read_json, save, sha, write_csv


HERE = Path(__file__).resolve().parent
IDENTIFIER = "TUNING-POINT-RESOURCES-DEC12"
NAMES = {"hit":"均匀命中", "C":"YCSB C", "miss90":"约 90% 缺失"}


def read_csv(file):
    with file.open(newline="") as stream:
        return list(csv.DictReader(stream))


def table(columns, data):
    return "\n".join(["| " + " | ".join(columns) + " |", "|" + "---|" * len(columns),
                      *["| " + " | ".join(str(x) for x in row) + " |" for row in data]])


def config(row):
    return tuple(map(int,coords(row)))


def display(cfg):
    n,v,m,t=cfg
    return f"{n/1e6:g}M / {v} / {m} / {t}"


def interval(r):
    return f'{float(r["median_ratio"]):.3f} [{float(r["minimum"]):.3f}, {float(r["maximum"]):.3f}]'


def portable_program(path):
    program = Path(path)
    project = HERE.parents[2]
    return str(program.relative_to(project)) if program.is_relative_to(project) else program.name


def update_log(path, text):
    bookmark=f'<a id="{IDENTIFIER.lower()}"></a>'
    index='本轮参数搜索及五批独立复测见[数据量、线程数与内存缓存](#'+IDENTIFIER.lower()+')。\n\n'
    path=path.resolve()
    alias=path.parents[1]/"build/route-paper-worktree/docs"/path.name
    linked=alias.exists() and alias.samefile(path) and alias!=path
    # Prepare the full replacement before updating either name of the shared log.
    with path.open("rb") as stream, tempfile.TemporaryDirectory(dir=path.parent) as temp:
        fcntl.flock(stream,fcntl.LOCK_EX)
        if any(bookmark.encode() in line for line in stream):
            raise ValueError("This experiment already has a log entry.")
        stream.seek(0)
        staging=Path(temp)
        new=staging/"updated"
        header=[stream.readline() for _ in range(4)]
        assert header[0].startswith(b"# RouteLSM") and header[-1]==b"\n"
        with new.open("wb") as out:
            out.write(b"".join(header)+index.encode())
            shutil.copyfileobj(stream,out,2**20)
            out.write(("\n"+bookmark+"\n\n"+text.rstrip()+"\n").encode())
            out.flush()
            os.fsync(out.fileno())
        os.chmod(new,path.stat().st_mode & 0o777)
        if linked:
            os.link(path,staging/"prior")
            os.link(new,staging/"alias")
            os.replace(staging/"alias",alias)
        try:
            os.replace(new,path)
        except OSError:
            if linked:
                os.replace(staging/"prior",alias)
            raise
        assert not linked or path.samefile(alias)


def collect(run, dest):
    dest.mkdir(parents=True, exist_ok=True)
    protocol=read_json(run/"protocol.json")
    shortlist=read_json(run/"shortlist.json")
    selection=read_json(run/"selection.json")
    assert shortlist["selection_input_sha256"]==sha(run/"screen/all.json")
    assert selection["selection_input_sha256"]==sha(run/"tune/all.json")
    stages=["screen","tune","confirm"]
    windows=[r for stage in stages for r in read_json(run/stage/"all.json")]
    configs=[r for stage in stages for r in read_csv(run/stage/"selected_cells.csv")]
    held=read_csv(run/"confirm/selected_pairs.csv")
    fails=[r for stage in stages for r in read_json(run/stage/"failures.json")]
    place=read_json(run/"confirm/unavailable.json")
    large_protocol=None
    large_pairs=[]
    large_summary=[]
    if (run/"large-memory-protocol.json").exists():
        large_protocol=read_json(run/"large-memory-protocol.json")
        checked=read_json(run/"large_memory/analysis.json")
        assert checked["protocol_sha256"]==sha(run/"large-memory-protocol.json")
        windows.extend(read_json(run/"large_memory/all.json"))
        fails.extend(read_json(run/"large_memory/failures.json"))
        large_pairs=read_csv(run/"large_memory/pairs.csv") if (run/"large_memory/pairs.csv").exists() else []
        large_summary=checked["groups"]
        write_csv(dest/"large_memory_pairs.csv",large_pairs)
    thread_protocol=None
    thread_summary=[]
    if (run/'uniform-threads-protocol.json').exists():
        thread_protocol=read_json(run/'uniform-threads-protocol.json')
        result=read_json(run/'uniform_threads/analysis.json')
        assert result['protocol_sha256']==sha(run/'uniform-threads-protocol.json')
        assert thread_protocol['selection_sha256']==sha(run/'selection.json')
        thread_summary=result['groups']
        windows.extend(read_json(run/'uniform_threads/all.json'))
        fails.extend(read_json(run/'uniform_threads/failures.json'))
        if (run/'uniform_threads/pairs.csv').exists():
            write_csv(dest/'uniform_threads_pairs.csv',read_csv(run/'uniform_threads/pairs.csv'))
    partial=[]
    for stage in [*stages, *(["large_memory"] if large_protocol else []), *(['uniform_threads'] if thread_protocol else [])]:
        for failed in (run/stage).glob("*/failure.json"):
            file=failed.parent/"windows.json"
            if file.exists():
                partial.extend(read_json(file))
    for row in windows:
        row["completed_fixture"]=True
    for row in partial:
        row["completed_fixture"]=False
    windows.extend(partial)
    # Preserve all successful individual measurements, including an unpaired
    # arm of a failed comparison and every upstream cache candidate.
    flat=[]
    for r in windows:
        copy=r.copy()
        audit=json.dumps(copy.pop("audit"),separators=(",",":")).encode()
        copy["worker_audit_json"]=audit.decode('ascii')
        copy["worker_audit_sha256"]=hashlib.sha256(audit).hexdigest()
        flat.append(copy)
    write_csv(dest/"all_windows.csv",flat)
    write_csv(dest/"configurations.csv",configs)
    write_csv(dest/"confirmation_pairs.csv",held)
    diagnostics=[]
    affected=[('combined-output-p0','Merged stderr progress and stdout split a native per-worker audit line at 16 threads.',
               'Separated stdout and stderr before repeating the fixture.'),
              ('interrupted-thread-upstream-s22613','The supervising process terminated with status 143 during the one-thread window.',
               'Archived the partial fixture and repeated all four scheduled windows on a fresh database at the registered seed.')]
    for name,cause,action in affected:
        directory=run.parent/'diagnostics'/name
        if directory.is_dir():
            attempted=read_json(directory/'windows.json')
            plan=read_json(directory/'plan.json')
            diagnostics.append(dict(stage=plan['stage'],records=plan['records'],load=plan['load'],read=plan['read'],
                 cause=cause,action=action,complete_windows_before_abort=len(attempted),
                 observations=[{k:r[k] for k in ('engine','threads','workload','cache_mib','restart','operations',
                                                  'seconds','qps','p99_us','found')} for r in attempted]))
    drivers={f.name:sha(f) for f in (*HERE.glob("*.py"),HERE/"hit_oracle.cc")}
    # Preserve executable hashes; resolve paths relative to the repository in the supplement.
    protocol['oracle'] = portable_program(protocol['oracle'])
    for program in protocol['binaries'].values():
        program['binary'] = portable_program(program['binary'])
    for extra in (large_protocol,thread_protocol):
        for item in extra['schedule'] if extra else []:
            for key in ('binary', 'oracle'):
                item['spec'][key] = portable_program(item['spec'][key])
    observation=read_json(run/'large-memory-observation.json') if large_protocol else None
    if observation:
        assert observation['primary_protocol_sha256']==sha(run/'large-memory-protocol.json')
    save(dest/"study.json",dict(protocol=protocol,shortlist=shortlist,selection=selection,
                                failed_fixtures=fails,unavailable_confirmations=place,
                                driver_sha256=drivers,driver_sha256_scope='Distributed sources. The registration identifies the measured native and YCSB executables separately.',collection_diagnostics=diagnostics,
                                measurement_table_sha256={f.name:sha(f) for f in sorted(dest.glob('*.csv'))},
                                environment=read_json(HERE.parent/'data/environment.json'),
                                stage_counts={s:read_json(run/s/'analysis.json') for s in stages},
                                large_memory_protocol=large_protocol,large_memory_observation=observation,
                                large_memory_results=large_summary, uniform_threads_protocol=thread_protocol,
                                uniform_threads_results=thread_summary))
    score={s:{(config(r),r["workload"],int(r["operations"])):r for r in configs if r["stage"]==s} for s in stages}
    winners={w:tuple(c) for w,c in selection["winners"].items()}
    common=winners["balanced"]
    cache_sizes='、'.join(str(c) for c in sorted({r['cache_mib'] for r in windows if r['engine']=='upstream'}))
    lines=[f"## {IDENTIFIER} — 2026-12-12","",
           "**目的。** 在相同总内存和请求流下，寻找 RouteLSM 相对调优 RocksDB 8.1.1 最有利的主键点查配置，并检验这一优势在新数据库和更长的测量窗口上是否成立。","",
           "**设置。** 同一台双路 Xeon Gold 5218R、62.5 GiB 内存、KIOXIA EXCERIA PRO NVMe 主机，Linux 6.8.0-149、ext4，两端依次运行。32 B 键，80 或 256 B 值，单写线程建不同的新库。全部采用 4 KiB 表块、mmap、无压缩、WAL、无 swap 的 cgroup v2。从建库开始计入引擎、基准程序和操作系统页缓存。读取固定在同一插槽的前 1、4、8 或 16 个物理核。RouteLSM 重启间隔固定为 4，使用页缓存，其 DATA 表没有独立块缓存。RocksDB 的 Bloom 过滤器为 10 位/键。两端先以零块缓存装载，运行读进程时配置 RocksDB 的块缓存。同一阶段、规模、内存、引擎、驱动及重启间隔内，各线程数和缓存选项复用该种子建的同一库，并按不同顺序重开独立读进程。","",
           f"原生 db_bench 先 filluniquerandom、刷盘、等待归并。每一读进程先扫描所有记录，然后做均匀 readrandom。全命中域等于装载域。高缺失域为装载域十倍，并独立用生成器重放逐线程的命中数和返回字节。本地 C++ YCSB 客户端运行单字段、100% 读取的工作负载 C，使用二进制哈希键和 scrambled Zipf 分布。该生成器按固定的逻辑键序列装载。不同装载种子改变值，重复项均重新建库。每个新进程先按该分布预热 max(1,048,576,min(N,4,194,304)) 次。两端检查每个线程的操作摘要、返回值长度和全库逐字节摘要。每个只读窗口前后按文件名、大小和修改时间核对 SST 清单。RocksDB 实测的读块缓存容量为 {cache_sizes} MiB。两端使用同一套 YCSB 客户端源码，存储引擎库沿用此前论文实验的二进制。","",
           "三个阶段共用预登记的排名准则。先按绝对吞吐为 RocksDB 选本格最快的已测选项，再按同种子 R/U 取中位数。共同得分为均匀命中与 YCSB C 两个倍率的较小值。约 90% 缺失单独排名。第一个阶段在 8 个规模/内存组合 × 4 个线程数上用一个新库种子，各端每窗口 400 万次。RocksDB 原生用间隔 16，C 用间隔 4，每格测 0/64 MiB。第二阶段用两个新库种子，各端 800 万次，比较间隔 4/16 与缓存 0/64/min(512,预算的一半) MiB。第三阶段锁定各配置及对手选项，在五个新种子上分别测 400 万次和 1,600 万次，长窗口作为主结果。长、短窗口共享同一库和请求前缀，属于同一重复。表中范围是不同建库的最小和最大观察值。","",
           "装载/读取种子为 "+ "，".join(s+" "+", ".join(f"{a}/{b}" for a,b in SEEDS[s]) for s in stages)+"。db_bench 的 P99 取原生直方图。YCSB 的 P99 按微秒向上分箱，最高一档为 ≥2,000 µs。两端的绝对吞吐和 P99 各取跨库中位数。","",
           "**结果数据。** R 表示 RouteLSM，U 表示 RocksDB 8.1.1。",""]
    prof=lambda c:display(c)+"（记录数 / 值 B / 总内存 MiB / 线程）"
    reference_text="，与原论文的资源设置一致。" if common==REFERENCE else "。原论文配置为 "+prof(REFERENCE)+"。"
    lines+=["独立复测前锁定的共同配置为 "+prof(common)+reference_text+"调参阶段各负载相对吞吐最高的配置分别为 "+
            "、".join(NAMES[k]+" "+display(winners[k]) for k in WORKLOADS)+"。",""]
    data=[]
    for item in selection["cases"]:
        cfg=tuple(item["config"])
        for workload in item["workloads"]:
            a=score["confirm"].get((cfg,workload,OPS["confirm"][-1]))
            b=score["confirm"].get((cfg,workload,OPS["confirm"][0]))
            if not a or not b:
                data.append([display(cfg),NAMES[workload],"—","—","—","—","—","—","—"])
                continue
            data.append([display(cfg),NAMES[workload],a["upstream_restart"]+" / "+a["upstream_cache_mib"],
                         f'{float(a["route_qps"])/1e6:.3f} / {float(a["upstream_qps"])/1e6:.3f}',
                         interval(a),a["wins"]+"/"+a["pairs"],
                         f'{float(a["route_p99_us"]):.2f} / {float(a["upstream_p99_us"]):.2f}',
                         interval(b),f'{float(a["route_sst_bytes"])/2**20:.1f} / {float(a["upstream_sst_bytes"])/2**20:.1f}'])
    lines+=[table(["N / 值 B / 内存 MiB / 线程","负载","RocksDB 块内键重启间隔 / 块缓存 MiB","长窗口 Mops/s，R/U",
                   "长窗口 R/U [范围]","R 胜/对数","长窗口读 P99 µs，R/U","短窗口 R/U [范围]","SST MiB，R/U"],data),""]
    if all((c,w,OPS["confirm"][-1]) in score["confirm"] for c in (common,REFERENCE) for w in ("hit","C")):
        for c,which in [(common,"共同配置"),(REFERENCE,"原配置")]:
            if c==REFERENCE and common==REFERENCE and which=="原配置":
                continue
            joint=min(float(score["confirm"][c,w,OPS["confirm"][-1]]["median_ratio"]) for w in ("hit","C"))
            lines += [f"{which}的长窗口共同得分为 {joint:.3f}。",""]
    for stage in stages:
        summ=read_json(run/stage/"analysis.json")
        lines+=[f'{stage} 已完成 {summ["windows"]} 个引擎窗口，取得 {summ["selected_pairs"] if "selected_pairs" in summ else len(read_csv(run/stage/"selected_pairs.csv"))} 个按所选对手参数配对的窗口。']
    completed=[r for r in windows if r['completed_fixture']]
    lines+=[f"计入单因素对照后，两端共有 {len(completed)} 个完整运行中的定时窗口，合计 {sum(r['operations'] for r in completed):,} 次请求。失败的正式数据库实例数为 {len(fails)}。",""]
    if diagnostics:
        for d in diagnostics:
            if d['stage']=='screen':
                lines+=['初筛第一次采集时，db_bench 进度文本插入了一个 16 线程审计字段。随后分开收集标准输出和标准错误。']
            else:
                lines+=['独立线程对照的最后一个 RocksDB 实例运行单线程窗口期间，调度进程以状态 143 结束。该实例另外三个线程数的窗口已完成。']
        lines+=["保留了中断时的原始输出，按原种子重建相应数据库并重测该实例的所有窗口。下列中断前完成的诊断读数单独列出。","",
                table(['阶段','装载/读种子','引擎','线程','负载','操作数','次/s','P99 µs'],
                      [(d['stage'],f"{d['load']}/{d['read']}",r['engine'],r['threads'],NAMES[r['workload']],r['operations'],r['qps'],r['p99_us'])
                       for d in diagnostics for r in d['observations']]),""]
    if partial:
        lines+=[f"另保留未完成进程域中终止前取得的 {len(partial)} 个完整窗口。配对排名取完整进程域。",
                ""]
    if fails:
        lines += [table(["阶段","标识","终止状态"],[(r["stage"],r["tag"],r["status"].replace("\n"," ")) for r in fails]),""]
    if thread_protocol:
        setting=thread_protocol['schedule'][0]['spec']
        lines += [f"线程单因素对照固定 {setting['records']:,} 条、32 B 键、{setting['value_bytes']} B 值和 {setting['budget_mib']} MiB 总内存，"
                  "采用共同配置下锁定的均匀命中读取器。在第三阶段预选结束后登记 22433/32441、22541/32561、22613/32603 三对新种子。"
                  "在每份库上依次重开进程、全库预热，在 1、4、8、16 线程各测 1,600 万次成功点查，顺序按引擎和种子打乱。该对照不参与候选排名。","",
                  table(['线程','有效库对','吞吐 Mops/s，R/U','R/U [范围]','读 P99 µs，R/U'],
                        [(r['threads'],r['pairs'],f"{r['route_qps']/1e6:.3f} / {r['upstream_qps']/1e6:.3f}",
                          interval(r),f"{r['route_p99_us']:.2f} / {r['upstream_p99_us']:.2f}") for r in thread_summary]),""]
    if large_protocol:
        lines+=["千万条单因素对照固定 K32/V256、8 线程、320 万次均匀成功读取、两端零数据块缓存、间隔 4/16，各端只改变总预算。在 22111/32117、22229/32233、22307/32309 三对新种子上独立重复两个预算。该项用来检验前一轮的大库负例，独立于参数排名。","",
                table(["总内存 MiB","有效库对","吞吐（次/s），R/U","R/U [范围]","读 P99 µs，R/U","SST GiB，R/U"],
                      [(r["budget_mib"],r["pairs"],f'{r["route_qps"]:,.0f} / {r["upstream_qps"]:,.0f}',
                        interval(r),f'{r["route_p99_us"]:.2f} / {r["upstream_p99_us"]:.2f}',
                        f'{r["route_sst_bytes"]/2**30:.3f} / {r["upstream_sst_bytes"]/2**30:.3f}')
                       for r in large_summary]),"",
                "读进程的 Linux 资源计数覆盖打开、全表预热、定时读取和关闭。下表给出三个种子的中位数。吞吐和 P99 只统计其中的定时读取。","",
                table(["预算 MiB","输入块 ru_inblock，R/U","主缺页 ru_majflt，R/U"],
                      [(r['budget_mib'],f"{r['route_warm_read_input_blocks']:,} / {r['upstream_warm_read_input_blocks']:,}",
                        f"{r['route_warm_read_major_faults']:,} / {r['upstream_warm_read_major_faults']:,}")
                       for r in large_summary]),"",
                table(["装载/读取种子","预算 MiB","Route 次/s","RocksDB 次/s","配对比"],
                      [(r["load"]+" / "+r["read"],r["budget_mib"],r["route_qps"],r["upstream_qps"],
                        f'{float(r["ratio"]):.5f}') for r in large_pairs]),""]
    fitted=read_csv(run/"tune/all_options.csv")
    fitted={(r["workload"],int(r["upstream_restart"]),int(r["upstream_cache_mib"])):r
            for r in fitted if config(r)==common}
    lines+=["<details><summary>共同配置上 RocksDB 调参的绝对吞吐（两批新库中位数，百万次/s）</summary>","",
            table(["RocksDB 重启间隔","读缓存 MiB","均匀命中","YCSB C","约 90% 缺失"],
                  [[restart,cache,*[f'{float(fitted[(w,restart,cache)]["upstream_qps"])/1e6:.3f}' for w in ("hit","C","miss90")]]
                   for restart,cache in sorted({(r,c) for _,r,c in fitted})
                   if all((w,restart,cache) in fitted for w in WORKLOADS)]),"","</details>",""]
    lines += ["<details><summary>32 个初筛资源配置及其三种吞吐倍率（每格一个建库种子）</summary>",""]
    coarse=[]
    for p in PROFILES:
        for t in THREADS:
            cfg=(*p,t)
            vals=[score["screen"].get((cfg,k,OPS["screen"][0])) for k in ("hit","C","miss90")]
            coarse.append([display(cfg),*[f'{float(v["median_ratio"]):.3f}（{v["upstream_cache_mib"]}）' if v else "—" for v in vals]])
    lines += [table(["N / 值 B / 内存 MiB / 线程","均匀命中 R/U（上游 LRU MiB）","YCSB C R/U（上游 LRU MiB）",
                     "约 90% 缺失 R/U（上游 LRU MiB）"],coarse),"","</details>",""]
    lines+=["<details><summary>复测的逐种子结果</summary>","",
            table(["N / 值 B / 内存 MiB / 线程","负载","装载/读取种子","操作数","命中","吞吐 R / U（次/s）","R/U","读 P99 R / U（µs）"],
                  [[display(config(r)),NAMES[r["workload"]],r["load"]+"/"+r["read"],r["operations"],r["found"],
                    f'{float(r["route_qps"]):.0f} / {float(r["upstream_qps"]):.0f}',f'{float(r["ratio"]):.5f}',
                    r["route_p99_us"]+" / "+r["upstream_p99_us"]] for r in held]),"","</details>",""]
    lines+=["<details><summary>全部实测引擎窗口，含未胜出的缓存选项及内存和线程单因素对照</summary>","",
            table(["阶段","N / 值 B / 内存 MiB / 线程","负载","引擎","装载/读种子","间隔 / 缓存 MiB",
                   "操作数","秒","次/s","P99 µs","命中"],
                  [[r["stage"],display(config(r)),NAMES[r["workload"]],r["engine"],f'{r["load"]}/{r["read"]}',
                    f'{r["restart"]} / {r["cache_mib"]}',r["operations"],f'{r["seconds"]:.4f}',
                    f'{r["qps"]:.1f}',r["p99_us"],r["found"]] for r in windows]),"","</details>","",
            "[逐窗口数据](../paper/experiments/tuning/results/all_windows.csv)的 SHA-256 为 "+
            sha(dest/"all_windows.csv")+"，[独立复测配对表](../paper/experiments/tuning/results/confirmation_pairs.csv)的 SHA-256 为 "+
            sha(dest/"confirmation_pairs.csv")+"。"]
    return "\n".join(lines)+"\n"


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--out",type=Path,required=True)
    p.add_argument("--dest",type=Path,default=HERE/"results")
    p.add_argument("--append-to",type=Path)
    a=p.parse_args()
    text=collect(a.out.resolve(),a.dest.resolve())
    if a.append_to:
        update_log(a.append_to,text)
    print(text.split("<details>")[0])
