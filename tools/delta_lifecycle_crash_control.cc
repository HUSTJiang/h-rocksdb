// Portable control: compile this same source against each unmodified branch.
// No candidate APIs or test hooks; native WAL and native filesystem only.
#include <signal.h>
#include <unistd.h>

#include <cstdio>
#include <atomic>
#include <cstdlib>
#include <filesystem>
#include <memory>
#include <string>
#include <vector>

#include "rocksdb/db.h"
#include "rocksdb/listener.h"
#include "rocksdb/utilities/transaction_db.h"
#include "utilities/transactions/gaussdb/gaussdb_txn.h"

namespace ROCKSDB_NAMESPACE {
namespace {
void CheckCrashControl(const Status& status) {
  if (!status.ok()) {
    fprintf(stderr, "control_error=%s\n", status.ToString().c_str());
    std::exit(2);
  }
}
std::string ControlKey(unsigned off) {
  std::string key(28, '\0');
  key[3] = key[7] = 1;
  key[14] = 3;
  key[15] = 3;
  for (unsigned i = 0; i < 4; ++i) key[19 - i] = char(off >> (8 * i));
  const uint64_t event = 1000 + off;
  for (unsigned i = 0; i < 8; ++i) key[27 - i] = char(event >> (8 * i));
  return key;
}
void KillControl(const std::string& path, const std::string& boundary) {
  const auto marker = path + "/control-killed.txt";
  FILE* out = fopen(marker.c_str(), "wx");
  if (!out) std::exit(2);
  fprintf(out, "boundary=%s\npid=%ld\n", boundary.c_str(), long(getpid()));
  if (fflush(out) || fsync(fileno(out)) || fclose(out)) std::exit(2);
  kill(getpid(), SIGKILL);
  _exit(99);
}
class ControlFlushListener : public EventListener {
 public:
  ControlFlushListener(std::string path, std::string boundary)
      : path_(std::move(path)), boundary_(std::move(boundary)) {}
  void OnFlushCompleted(DB*, const FlushJobInfo& info) override {
    if (armed && info.cf_name == "delta") KillControl(path_, boundary_);
  }
  std::atomic<bool> armed{false};
 private:
  const std::string path_, boundary_;
};
int ControlMain(const std::string& action, const std::string& path,
                const std::string& boundary) {
  if (path.find("/tmp/delta-tpcc-ingest/process-crash-") != 0 ||
      path.find("..") != std::string::npos) return 2;
  std::filesystem::create_directories(path);
  Options options;
  options.create_if_missing = options.create_missing_column_families = true;
  options.write_wal_to_xlog = options.write_manifest_to_xlog = false;
  options.txndb_keep_min_log_policy = TxnDBKeepMinLogPolicy::kKeepEarliestWalLog;
  const char* prepared_env = std::getenv("DELTA_LIFECYCLE_CONTROL_PREPARED");
  const bool prepared = prepared_env && std::string(prepared_env) == "1";
  const char* policy_env = std::getenv("DELTA_LIFECYCLE_CONTROL_POLICY");
  const std::string policy = policy_env ? policy_env : "wal";
  if (policy == "state") {
    options.txndb_keep_min_log_policy = TxnDBKeepMinLogPolicy::kDoNotKeepLog;
  } else if (policy == "prepare") {
    options.txndb_keep_min_log_policy = TxnDBKeepMinLogPolicy::kKeepEarliestPrepareLog;
  } else if (policy != "wal") {
    return 2;
  }
  const char* resolution_env = std::getenv("DELTA_LIFECYCLE_CONTROL_RESOLUTION");
  const bool abort = resolution_env && std::string(resolution_env) == "abort";
  auto listener = std::make_shared<ControlFlushListener>(path, boundary);
  options.listeners.push_back(listener);
  options.compression = kNoCompression;
  options.disable_auto_compactions = true;
  options.write_buffer_size = 8U << 20;
  options.target_file_size_base = 1U << 20;
  TransactionDBOptions tx_options;
  tx_options.write_policy = GAUSSDB;
  tx_options.default_write_batch_flush_threshold = 0;
  tx_options.get_oldest_xid_callback = [] { return uint64_t{100000}; };
  tx_options.get_dws_csn_callback = [](uint64_t) { return uint64_t{0}; };
  tx_options.interrupt_callback = [] { return false; };
  tx_options.rollback_deletion_type_callback =
      [](TransactionDB*, ColumnFamilyHandle*, const Slice&) { return false; };
  ColumnFamilyOptions cf(options), delta(options);
  delta.cf_paths = {{path + "/delta", 0}};
  std::vector<ColumnFamilyDescriptor> descriptors{
      {kDefaultColumnFamilyName, cf}, {"index", cf}, {"delta", delta}, {"cudesc", cf}};
  std::vector<ColumnFamilyHandle*> handles;
  TransactionDB* raw = nullptr;
  CheckCrashControl(TransactionDB::Open(options, tx_options, path,
                                      descriptors, &handles, &raw));
  std::unique_ptr<TransactionDB> engine(raw);
  auto transaction = [&](const char* name) {
    std::unique_ptr<Transaction> tx(engine->BeginTransaction(WriteOptions()));
    CheckCrashControl(tx->SetName(name));
    tx->DisableIndexing();
    return tx;
  };
  if (action == "create") {
    auto writer = transaction("100001");
    for (unsigned off = 0; off < 300; ++off) {
      CheckCrashControl(writer->PutUnlock(handles[2], ControlKey(off), "payload"));
      CheckCrashControl(writer->PutUnlock(handles[1], ControlKey(off), "tid"));
    }
    CheckCrashControl(writer->FlushWriteBufferToDB());
    CheckCrashControl(writer->Prepare());
    CheckCrashControl(writer->CommitWithCsn(3));
    writer.reset();
    CheckCrashControl(engine->Flush(FlushOptions(), handles[1]));
    auto cleanup = transaction("100002");
    for (unsigned off = 0; off < 300; ++off)
      CheckCrashControl(cleanup->Delete(handles[2], ControlKey(off)));
    CheckCrashControl(cleanup->FlushWriteBufferToDB());
    CheckCrashControl(cleanup->Prepare());
    const uint64_t checkpoint_redo =
        static_cast<GaussdbTxn*>(cleanup.get())->GetPrepareLogNumber() + 1;
    if (!prepared) {
      CheckCrashControl(cleanup->CommitWithCsn(4));
      cleanup.reset();
    }
    CheckCrashControl(engine->FlushWAL(true));
    if (boundary == "checkpoint" || boundary == "checkpoint-inflight") {
      listener->armed = boundary == "checkpoint-inflight";
      uint64_t redo = checkpoint_redo;
      CheckCrashControl(engine->Checkpoint(&redo, handles, false));
    } else if (boundary == "flush") {
      CheckCrashControl(engine->Flush(FlushOptions(), handles[2]));
    } else {
      return 2;
    }
    if (boundary == "checkpoint-inflight") return 2;  // Listener must fire.
    KillControl(path, boundary);
  }
  auto recovered = engine->GetAllRecoveredPreparedTransactions();
  printf("prepared_recovered=%zu expected_prepared=%u\n", recovered.size(),
         prepared ? 1U : 0U);
  if (recovered.size() != (prepared ? 1U : 0U)) {
    for (auto* handle : handles) delete handle;
    engine.reset();
    return 4;
  }
  if (prepared) {
    CheckCrashControl(abort ? recovered[0]->Rollback()
                            : recovered[0]->CommitWithCsn(1000));
    delete recovered[0];
  }
  auto reader = transaction("200001");
  ReadOptions read;
  read.xmin = 100000;
  read.snapshot_csn = 2000;
  unsigned index_present = 0, delta_present = 0, raw_index_present = 0;
  for (unsigned off = 0; off < 300; ++off) {
    std::string value;
    auto status = reader->Get(read, handles[1], ControlKey(off), &value);
    if (status.ok() && value == "tid") ++index_present;
    else if (!status.IsNotFound()) CheckCrashControl(status);
    status = reader->Get(read, handles[2], ControlKey(off), &value);
    if (status.ok()) ++delta_present;
    else if (!status.IsNotFound()) CheckCrashControl(status);
    status = engine->GetRootDB()->Get(ReadOptions(), handles[1], ControlKey(off), &value);
    if (status.ok() && value == "tid") ++raw_index_present;
    else if (!status.IsNotFound()) CheckCrashControl(status);
  }
  CheckCrashControl(reader->Rollback());
  reader.reset();
  printf("boundary=%s index_visible=%u raw_index=%u delta_visible=%u\n",
         boundary.c_str(), index_present, raw_index_present, delta_present);
  for (auto* handle : handles) delete handle;
  engine.reset();
  const unsigned expected_delta = prepared && abort ? 300 : 0;
  return index_present == 300 && delta_present == expected_delta ? 0 : 3;
}
}  // namespace
}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  if (argc != 4) return 2;
  return ROCKSDB_NAMESPACE::ControlMain(argv[1], argv[2], argv[3]);
}
