"""Test ordered domain boundaries with unchanged native YCSB-C keys and rows."""
import argparse
import json
from pathlib import Path
import shutil
import subprocess as sp
import sys

HERE=Path(__file__).resolve().parent
YCSB=HERE.parent
sys.path.insert(0,str(YCSB/"buffer"))
from build_buffer import binding,replace_once,sha


def source_ids():
    paths=[HERE/x for x in ("build_routes.py","config.cc","boundaries.h","splits.patch")]
    paths+=[YCSB/x for x in ("compiler.json","client.cc","engine.cc","engine.h","build.py",
                            "buffer/build_buffer.py")]
    return {str(x.relative_to(YCSB)):sha(x) for x in paths}


def sources():
    e=binding().replace('#include "engine.h"','#include "engine.h"\n#include <array>')
    e=replace_once(e,'#include "db/db_impl/db_impl.h"', '#include "boundaries.h"\n#include "db/db_impl/db_impl.h"')
    e=replace_once(e,'std::string(size) != "4"', 'std::string(size) != "64"')
    e=e.replace("180000)","600000)").replace("minutes(3)","minutes(10)")
    e=replace_once(e,"  o.epoch_slab_options.enable_epoch_system = true;",'''  const char* layout = std::getenv("YCSB_SPLITS");
  if (!layout) throw std::runtime_error("missing layout");
  if (std::string(layout) == "domain")
    o.epoch_slab_options.route_router = std::make_shared<OrderedBoundaries>(id_splits());
  else if (std::string(layout) != "default") throw std::runtime_error("wrong layout");
  o.epoch_slab_options.enable_epoch_system = true;''')
    e=replace_once(e,"  return e.release();",'''#ifdef ROUTE
  auto* epoch = static_cast<rk::DBImpl*>(e->db)->epoch_engine();
  if (!epoch || epoch->partition_map().BottomRangeCount()!=16) throw std::runtime_error("map");
  const auto& map = epoch->partition_map();
  const bool split = std::string(layout)=="domain";
  if ((map.route_router_name()=="OrderedBoundaries.v1")!=split) throw std::runtime_error("router");
  for (uint64_t i=0; i<16; ++i)
    if (map.AssignStableRoute(native_key(i<<60))!=(split ? i : 7))
      throw std::runtime_error("incorrect boundaries");
  std::cout << "PARTITION " << layout << std::endl;
#endif
  return e.release();''')
    e=replace_once(e,"  for (it->SeekToFirst();",'''#ifdef ROUTE
  std::array<uint64_t,16> histogram{};
  const auto& map = static_cast<rk::DBImpl*>(e->db)->epoch_engine()->partition_map();
#endif
  for (it->SeekToFirst();''')
    e=replace_once(e,"    visitor(arg, k.data()",'''#ifdef ROUTE
    ++histogram.at(map.AssignStableRoute(k));
#endif
    visitor(arg, k.data()''')
    assert e.endswith("  check(it->status());\n}\n")
    e=e[:-2]+'''#ifdef ROUTE
  std::cout << "ROUTES";
  for (auto n : histogram) std::cout << " " << n;
  std::cout << std::endl;
#endif
}
'''
    c=(YCSB/"client.cc").read_text()
    c=c.replace("2001>", "20001>").replace("2000, (ns", "20000, (ns").replace("2,000 us","20,000 us")
    c=replace_once(c,'  cout << "RESULT records="','''  cout.precision(15);
  cout << "RESULT records="''')
    c=replace_once(c,'  for (unsigned j = 0; j < threads; ++j) cout << "TRACE "',r'''  for (unsigned op=0; op<2; ++op) {
    cout << "LAT " << op;
    for (unsigned t=0; t<=20000; ++t) {
      uint64_t n=0;
      for (const auto& s : samples) n+=s.histogram[op][t];
      if (n) cout << " " << t << ":" << n;
    }
    cout << endl;
  }
  for (unsigned j = 0; j < threads; ++j) cout << "TRACE "''')
    return c,e


def build(root,out,base,ycsb):
    src=out/"binding"
    src.mkdir(parents=True)
    tree=root/"route-paper-worktree"
    rel=Path("db/epoch/partition_map.cc")
    (src/rel.parent).mkdir(parents=True)
    shutil.copyfile(tree/rel,src/rel)
    sp.run(["patch","--fuzz=0","-p1","-i",HERE/"splits.patch"],cwd=src,check=True)
    opts=json.loads((YCSB/"compiler.json").read_text())["compile"]
    flags=[*opts,"-std=c++17","-I",tree,"-I",tree/"include"]
    obj=src/(rel.name+".o")
    sp.run([*flags,"-c",src/rel,"-o",obj],check=True)
    lib=out/"librocksdb.a"
    shutil.copyfile(base,lib)
    if sp.check_output(["ar","t",lib],text=True).splitlines().count(obj.name)!=1:
        raise ValueError("archive layout")
    sp.run(["ar","rs",lib,obj],check=True)
    if sp.check_output(["ar","p",lib,obj.name])!=obj.read_bytes():
        raise ValueError("partition object")
    sp.run([*flags,HERE/"config.cc",lib,"-ldl","-lgflags","-lrt","-o",out/"check"],check=True)
    log=sp.check_output([out/"check"],text=True)
    print(log,end="",flush=True)
    for name in ("build.py","compiler.json","engine.h"):
        shutil.copyfile(YCSB/name,src/name)
    shutil.copyfile(HERE/"boundaries.h",src/"boundaries.h")
    client,engine=sources()
    (src/"engine.cc").write_text(engine)
    (src/"client.cc").write_text(client)
    sp.run([sys.executable,"-B",src/"build.py","--build",root,"--out",out,
            "--ycsb",ycsb,"--route-lib",lib],check=True)
    manifest=json.loads((out/"provenance.json").read_text())
    manifest.update(parent=sha(base),original=sha(tree/rel),patched=sha(src/rel),object=sha(obj),
                    config=log,test_binary=sha(out/"check"),sources=source_ids(),
                    specs={k:sha(out/f"workload{k.lower()}.spec") for k in "CBA"})
    (out/"build.json").write_text(json.dumps(manifest,indent=2)+"\n")


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--root",type=Path,default=Path("build"))
    p.add_argument("--out",type=Path,default=Path("build/route-triptych/routes-bin"))
    p.add_argument("--base",type=Path,default=Path("build/route-ordered/single-validation/checked/fixed/hash_once/librocksdb.a"))
    p.add_argument("--ycsb",type=Path,default=Path.home()/"YCSB-C")
    build(**{k:v.resolve() for k,v in vars(p.parse_args()).items()})
