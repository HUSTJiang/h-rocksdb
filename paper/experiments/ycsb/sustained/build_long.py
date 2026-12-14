"""Add per-second operation histograms and maintenance snapshots to the buffer test."""
import argparse
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / 'buffer'))
from build_buffer import ROOT, YCSB, binding, replace_once, sha


def sources():
    code = binding().replace('180000)', '600000)').replace('minutes(3)', 'minutes(10)')
    code += r"""
std::string snapshot(Engine* e) {
  std::ostringstream s;
  uint64_t stopped = 0, imm = 0;
  if (!e->db->GetIntProperty(e->index(), "rocksdb.is-write-stopped", &stopped) ||
      !e->db->GetIntProperty(e->index(), "rocksdb.num-immutable-mem-table", &imm))
    throw std::runtime_error("missing flow control property");
  s << " stopped=" << stopped << " immutable=" << imm;
#ifdef ROUTE
  const auto m = static_cast<rk::DBImpl*>(e->db)->epoch_engine()->GetMetrics();
  s << " flushes=" << m.flush_count << " scatter_jobs=" << m.scatter_job_count
    << " sink_jobs=" << m.sink_job_count << " input_sst=" << m.job_input_sst_bytes
    << " output_sst=" << m.job_output_sst_bytes;
#endif
  return s.str();
}
"""
    code = '#include <sstream>\n' + code
    client = (YCSB/'client.cc').read_text()
    client = replace_once(client, '#include "engine.h"', '''#include "engine.h"
#include <condition_variable>
#include <deque>
#include <iomanip>
#include <sstream>
std::string snapshot(Engine*);''')
    client = replace_once(client, '  vector<Sample> samples(threads);', r"""
  using Bins = array<array<uint32_t, 2001>, 2>;
  vector<deque<Bins>> buckets(threads);
  vector<string> points;
  Clock::time_point t0;
  vector<Sample> samples(threads);""")
    client = replace_once(client, '''      auto ns = chrono::duration_cast<chrono::nanoseconds>(Clock::now() - start).count();
      ++local.histogram[local.last][min<int64_t>(2000, (ns + 999) / 1000)];''', r"""      auto done = Clock::now();
      auto ns = chrono::duration_cast<chrono::nanoseconds>(done - start).count();
      auto sec = static_cast<size_t>(chrono::duration_cast<chrono::seconds>(done - t0).count());
      auto bin = min<int64_t>(2000, (ns + 999) / 1000);
      ++local.histogram[local.last][bin];
      auto& mine = buckets[j];
      while (mine.size() <= sec) mine.emplace_back();
      ++mine[sec][local.last][bin];""")
    client = replace_once(client, '''  auto io0 = proc_io();
  auto t0 = Clock::now();
  go = true;''', r"""  const auto base = snapshot(db.engine);
  auto io0 = proc_io();
  mutex mu;
  condition_variable update;
  bool stop = false;
  t0 = Clock::now();
  thread sampler([&] {
    unique_lock<mutex> guard(mu);
    for (unsigned tick=1; !stop; ++tick) {
      if (update.wait_until(guard, t0 + chrono::seconds(tick), [&]{return stop;})) break;
      auto state = snapshot(db.engine);
      auto io = proc_io();
      ostringstream line;
      line << "POINT tick=" << tick << " ns="
           << chrono::duration_cast<chrono::nanoseconds>(Clock::now()-t0).count()
           << " read_bytes=" << io.read-io0.read << " write_bytes=" << io.write-io0.write << state;
      points.push_back(line.str());
    }
  });
  go = true;""")
    client = replace_once(client, '  auto io2 = proc_io();', r"""  auto io2 = proc_io();
  {
    lock_guard<mutex> guard(mu);
    stop = true;
  }
  update.notify_one();
  sampler.join();
  cout << setprecision(17);
  cout << "BASE" << base << endl;
  for (const auto& s : points) cout << s << endl;
  size_t duration = 1 + chrono::duration_cast<chrono::seconds>(t1-t0).count();
  for (size_t sec=0; sec<duration; ++sec) {
    for (unsigned op=0; op<2; ++op) {
      array<uint64_t, 2001> bins{};
      for (const auto& thread : buckets)
        if (thread.size() > sec)
          for (size_t i=0; i<bins.size(); ++i) bins[i] += thread[sec][op][i];
      cout << "BINS " << sec << " " << op;
      for (size_t i=0; i<bins.size(); ++i) if (bins[i]) cout << " " << i << "=" << bins[i];
      cout << endl;
    }
  }""")
    return {'engine.cc': code, 'client.cc': client}


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--out', type=Path, required=True)
    parser.add_argument('--build', type=Path, default=ROOT / 'build')
    args, extra = parser.parse_known_args()
    out = args.out.resolve()
    src = out / 'binding'
    src.mkdir(parents=True, exist_ok=False)
    for name in ('engine.h','compiler.json','build.py'):
        shutil.copyfile(YCSB/name, src/name)
    for name, code in sources().items():
        (src/name).write_text(code)
    subprocess.run([sys.executable, '-B', src/'build.py', '--build', args.build.resolve(),
                    '--out', out, *extra], check=True)
    prov = out/'provenance.json'
    manifest = json.loads(prov.read_text())
    manifest['specs'] = {m: sha(out/f'workload{m.lower()}.spec') for m in 'BA'}
    manifest['builder'] = sha(Path(__file__))
    prov.write_text(json.dumps(manifest, indent=2)+'\n')
