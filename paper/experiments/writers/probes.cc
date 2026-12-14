// Interpose only at references in other objects of the frozen static archive.
#include "probes.h"
#include "db/write_thread.h"
#include "rocksdb/perf_context.h"
#include "rocksdb/perf_level.h"
using W = ROCKSDB_NAMESPACE::WriteThread;
namespace rk = ROCKSDB_NAMESPACE;
#define JOIN "_ZN7rocksdb11WriteThread14JoinBatchGroupEPNS0_6WriterE"
#define LEAD "_ZN7rocksdb11WriteThread23EnterAsBatchGroupLeaderEPNS0_6WriterEPNS0_10WriteGroupE"
#define FINISH "_ZN7rocksdb11WriteThread30CompleteParallelMemTableWriterEPNS0_6WriterE"
extern "C" void original_join(W*, W::Writer*) asm("__real_" JOIN);
extern "C" void timed_join(W*, W::Writer*) asm("__wrap_" JOIN);
extern "C" size_t original_lead(W*, W::Writer*, W::WriteGroup*) asm("__real_" LEAD);
extern "C" size_t count_lead(W*, W::Writer*, W::WriteGroup*) asm("__wrap_" LEAD);
extern "C" bool original_finish(W*, W::Writer*) asm("__real_" FINISH);
extern "C" bool timed_finish(W*, W::Writer*) asm("__wrap_" FINISH);
void timed_join(W* q, W::Writer* w) {
  auto t = mark_ns();
  original_join(q,w);
  local_trace.join_ns += mark_ns()-t;
  ++local_trace.joins;
}
size_t count_lead(W* q, W::Writer* w, W::WriteGroup* g) {
  auto n = original_lead(q,w,g);
  ++local_trace.leaders;
  local_trace.grouped += g->size;
  local_trace.single += g->size==1;
  return n;
}
bool timed_finish(W* q, W::Writer* w) {
  auto t = mark_ns();
  auto v = original_finish(q,w);
  local_trace.complete_ns += mark_ns()-t;
  ++local_trace.complete;
  return v;
}

void monitor_start() {
  rk::get_perf_context()->Reset();
  rk::SetPerfLevel(rk::kEnableCount);
}
void monitor_end() {
  const auto* p = rk::get_perf_context();
  local_trace.wal = p->write_wal_time;
  local_trace.mem = p->write_memtable_time;
  local_trace.delay = p->write_delay_time;
  local_trace.negative = p->bloom_memtable_miss_count;
  local_trace.maybe = p->bloom_memtable_hit_count;
  rk::SetPerfLevel(rk::kDisable);
}
void enable_put_timing() { rk::SetPerfLevel(rk::kEnableTimeExceptForMutex); }
void disable_put_timing() { rk::SetPerfLevel(rk::kEnableCount); }
