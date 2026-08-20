#include <algorithm>
#include <cstdlib>
#include <functional>
#include <iostream>
#include <memory>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include <unistd.h>

#include "db/db_impl/db_impl.h"
#include "db/dbformat.h"
#include "memory/arena.h"
#include "rocksdb/db.h"
#include "rocksdb/gaussdb/all_versions_iterator.h"
#include "rocksdb/options.h"
#include "rocksdb/utilities/transaction_db.h"
#include "util/hash.h"
#include "utilities/transactions/gaussdb/gaussdb_txn.h"

using namespace rocksdb;

namespace {

class RedisDeltaTupleComparator final : public Comparator {
 public:
  const char* Name() const override {
    return "obs.redis.delta.tuple.comparator.v1";
  }

  int Compare(const Slice& left, const Slice& right) const override {
    // Redis' Delta key carries an update sequence after the row identity. The
    // probe models the KVPack relation comparator used by an HStore index:
    // dbid|relid|cuid|offset identify the logical tuple, while udseq selects
    // a physical representation of that same tuple version.
    constexpr size_t kLogicalTupleBytes = 20;
    const size_t left_size = std::min(left.size(), kLogicalTupleBytes);
    const size_t right_size = std::min(right.size(), kLogicalTupleBytes);
    const int prefix = Slice(left.data(), left_size)
                           .compare(Slice(right.data(), right_size));
    if (prefix != 0 || left_size != right_size) {
      return prefix != 0 ? prefix : (left_size < right_size ? -1 : 1);
    }
    if (left.size() >= kLogicalTupleBytes &&
        right.size() >= kLogicalTupleBytes) {
      return 0;
    }
    return left.compare(right);
  }

  void FindShortestSeparator(std::string*, const Slice&) const override {}
  void FindShortSuccessor(std::string*) const override {}
};

template <typename T, typename = void>
struct HasHashFanout : std::false_type {};

template <typename T>
struct HasHashFanout<T, std::void_t<decltype(std::declval<T&>().hash_fanout)>>
    : std::true_type {};

template <typename T>
uint32_t SetHashFanout(T* options, uint32_t requested) {
  if constexpr (HasHashFanout<T>::value) {
    options->hash_fanout = requested;
    return requested;
  }
  return 0;
}

void AppendBigEndian32(std::string* out, uint32_t value) {
  for (int shift = 24; shift >= 0; shift -= 8) {
    out->push_back(static_cast<char>((value >> shift) & 0xffU));
  }
}

void AppendBigEndian64(std::string* out, uint64_t value) {
  for (int shift = 56; shift >= 0; shift -= 8) {
    out->push_back(static_cast<char>((value >> shift) & 0xffULL));
  }
}

std::string DeltaKey(uint32_t dbid, uint32_t relid, uint64_t cuid,
                     uint32_t offset, uint64_t udseq) {
  std::string key;
  key.reserve(28);
  AppendBigEndian32(&key, dbid);
  AppendBigEndian32(&key, relid);
  AppendBigEndian64(&key, cuid);
  AppendBigEndian32(&key, offset);
  AppendBigEndian64(&key, udseq);
  return key;
}

std::string DeltaPrefix(uint32_t dbid, uint32_t relid, uint64_t cuid) {
  return DeltaKey(dbid, relid, cuid, 0, 0).substr(0, 16);
}

std::string DeltaValue(char operation_type, uint32_t xmin) {
  std::string value(1, operation_type);
  AppendBigEndian32(&value, xmin);
  return value;
}

struct Version {
  std::string key;
  std::string value;
  uint64_t xmin;
  SequenceType xmin_type;
  uint64_t xmax;
  SequenceType xmax_type;
};

Status CollectVersions(TransactionDB* db, ColumnFamilyHandle* cf,
                       const std::string& prefix,
                       std::vector<Version>* versions) {
  versions->clear();
  Slice lower_bound(prefix);
  ReadOptions options;
  options.total_order_seek = true;
  options.iterate_lower_bound = &lower_bound;
  options.xmin = 1;
  std::unique_ptr<AllVersionsIterator> iterator(
      db->GetAllVersionsForDelta(options, cf));
  if (!iterator) {
    return Status::Corruption("GetAllVersionsForDelta returned null");
  }
  for (iterator->SeekToFirst(); iterator->Valid(); iterator->Next()) {
    const VersionEntry entry = iterator->Entry();
    versions->push_back({entry.key.ToString(), entry.value.ToString(),
                         entry.xmin, entry.xmin_type, entry.xmax,
                         entry.xmax_type});
  }
  return iterator->status();
}

Status Commit(TransactionDB* db, uint32_t xid, CommitSequenceNumber csn,
              const std::function<Status(Transaction*)>& write) {
  std::unique_ptr<Transaction> transaction(db->BeginTransaction(WriteOptions()));
  if (!transaction) {
    return Status::Corruption("BeginTransaction returned null");
  }
  Status status = transaction->SetName(std::to_string(xid));
  if (status.ok()) {
    status = write(transaction.get());
  }
  if (status.ok()) {
    status = static_cast<GaussdbTxn*>(transaction.get())->CommitWithCsn(csn);
  }
  return status;
}

Status Verify(TransactionDB* db, ColumnFamilyHandle* index_cf,
              const std::string& prefix, const std::string& insert_key,
              CommitSequenceNumber delete_csn, const char* stage,
              bool* exposed) {
  std::vector<Version> versions;
  Status status = CollectVersions(db, index_cf, prefix, &versions);
  if (!status.ok()) {
    return status;
  }
  const CommitSequenceNumber snapshot_csn = delete_csn + 1;
  for (const auto& version : versions) {
    if (version.key == insert_key && !version.value.empty() &&
        version.value.front() == static_cast<char>(73)) {
      const bool xmin_visible =
          version.xmin_type == SequenceType::CSN &&
          version.xmin <= GetCSN(snapshot_csn);
      const bool xmax_deleted =
          version.xmax_type == SequenceType::CSN &&
          version.xmax <= GetCSN(snapshot_csn);
      if (xmin_visible && !xmax_deleted) {
        *exposed = true;
        std::cerr << "EXPOSED_INSERT stage=" << stage
                  << " snapshot_csn=" << GetCSN(snapshot_csn)
                  << " xmin=" << version.xmin
                  << " xmin_type=" << static_cast<unsigned>(version.xmin_type)
                  << " xmax=" << version.xmax
                  << " xmax_type=" << static_cast<unsigned>(version.xmax_type)
                  << " key=" << Slice(version.key).ToString(true) << '\n';
      }
    }
  }
  return Status::OK();
}

void DumpPhysicalVersions(TransactionDB* db, ColumnFamilyHandle* cf,
                          const std::string& logical_prefix,
                          const char* stage) {
  auto* impl = static_cast<DBImpl*>(db->GetRootDB());
  Arena arena;
  ReadOptions options;
  options.total_order_seek = true;
  InternalIterator* iterator = impl->NewInternalIterator(
      options, &arena, kMaxSequenceNumber, cf);
  std::cerr << "PHYSICAL_VERSIONS stage=" << stage << '\n';
  for (iterator->SeekToFirst(); iterator->Valid(); iterator->Next()) {
    ParsedInternalKey parsed;
    if (!ParseInternalKey(iterator->key(), &parsed, false).ok() ||
        parsed.user_key.size() < 4) {
      continue;
    }
    const Slice logical_key(parsed.user_key.data() + 4,
                            parsed.user_key.size() - 4);
    if (!logical_key.starts_with(logical_prefix)) {
      continue;
    }
    std::cerr << "  hash="
              << Slice(parsed.user_key.data(), 4).ToString(true)
              << " key=" << logical_key.ToString(true)
              << " sequence=" << parsed.sequence
              << " value_type=" << static_cast<unsigned>(parsed.type)
              << " value=" << iterator->value().ToString(true) << '\n';
  }
  std::cerr << "  status=" << iterator->status().ToString() << '\n';
  iterator->~InternalIterator();
}

Status OpenDatabase(const Options& options, const TransactionDBOptions& txn_options,
                    const std::string& path,
                    std::vector<ColumnFamilyHandle*>* handles,
                    std::unique_ptr<TransactionDB>* database) {
  const std::vector<ColumnFamilyDescriptor> descriptors{
      {kDefaultColumnFamilyName, ColumnFamilyOptions(options)},
      {"index", ColumnFamilyOptions(options)},
      {"delta", ColumnFamilyOptions(options)},
      {"cudesc", ColumnFamilyOptions(options)}};
  TransactionDB* raw = nullptr;
  Status status = TransactionDB::Open(DBOptions(options), txn_options, path,
                                      descriptors, handles, &raw);
  if (status.ok()) {
    database->reset(raw);
  }
  return status;
}

}  // namespace

int main(int argc, char** argv) {
  const uint32_t requested_fanout = argc == 2
                                        ? static_cast<uint32_t>(
                                              std::strtoul(argv[1], nullptr, 10))
                                        : 4;
  const std::string path = "/tmp/redis-insert-hash-compaction-probe-" +
                           std::to_string(static_cast<long long>(getpid()));
  static RedisDeltaTupleComparator comparator;
  Options options;
  options.create_if_missing = true;
  options.comparator = &comparator;
  options.disable_auto_compactions = false;
  options.level0_file_num_compaction_trigger = 2;
  options.level0_slowdown_writes_trigger = 20;
  options.level0_stop_writes_trigger = 36;
  options.max_background_jobs = 4;
  options.write_buffer_size = 64 << 10;
  options.target_file_size_base = 64 << 10;
  options.avoid_flush_during_shutdown = true;
  const uint32_t fanout = SetHashFanout(&options, requested_fanout);
  DestroyDB(path, options).PermitUncheckedError();

  DB* bootstrap_raw = nullptr;
  Status status = DB::Open(options, path, &bootstrap_raw);
  if (!status.ok()) {
    std::cerr << status.ToString() << '\n';
    return 2;
  }
  std::unique_ptr<DB> bootstrap(bootstrap_raw);
  for (const char* name : {"index", "delta", "cudesc"}) {
    ColumnFamilyHandle* handle = nullptr;
    status = bootstrap->CreateColumnFamily(ColumnFamilyOptions(options), name,
                                            &handle);
    if (!status.ok()) {
      std::cerr << status.ToString() << '\n';
      return 2;
    }
    delete handle;
  }
  bootstrap.reset();

  TransactionDBOptions transaction_options;
  transaction_options.write_policy = GAUSSDB;
  transaction_options.skip_concurrency_control = true;
  transaction_options.get_oldest_xid_callback = [] { return kInvalidXid; };
  std::vector<ColumnFamilyHandle*> handles;
  std::unique_ptr<TransactionDB> db;
  status = OpenDatabase(options, transaction_options, path, &handles, &db);
  if (!status.ok()) {
    std::cerr << status.ToString() << '\n';
    return 2;
  }

  const uint32_t dbid = 0x80000006;
  const uint32_t relid = 0x8000005c;
  const uint64_t cuid = 1029;
  const std::string prefix = DeltaPrefix(dbid, relid, cuid);
  const std::string insert_key = DeltaKey(dbid, relid, cuid, 0, 1);
  std::string delete_key;
  for (uint64_t udseq = 2; udseq < 100000; ++udseq) {
    const std::string candidate = DeltaKey(dbid, relid, cuid, 0, udseq);
    if ((BloomHash(insert_key) >> 30) != (BloomHash(candidate) >> 30)) {
      delete_key = candidate;
      break;
    }
  }
  if (delete_key.empty()) {
    std::cerr << "could not select a different hash partition\n";
    return 2;
  }

  uint32_t xid = 1;
  CommitSequenceNumber csn = COMMITSEQNO_FIRST_NORMAL;
  const uint32_t redistribution_xid = xid++;
  const CommitSequenceNumber redistribution_csn = csn++;
  status = Commit(db.get(), redistribution_xid, redistribution_csn,
                  [&](Transaction* transaction) {
    constexpr char kInsertType = static_cast<char>(73);
    // redis_insert emits the source tuple and its destination cleanup in one
    // physical batch. The Index record is a Delta-index entry and retains the
    // Delta operation byte; Index, Delta, and CUDesc records are interleaved.
    Status s = transaction->Put(handles[1], insert_key,
                                DeltaValue(kInsertType, redistribution_xid));
    if (s.ok()) {
      s = transaction->Put(handles[2], insert_key,
                           DeltaValue(kInsertType, redistribution_xid));
    }
    if (s.ok()) s = transaction->Put(handles[3], insert_key, "cudesc-I");
    if (s.ok()) s = transaction->Delete(handles[1], delete_key);
    if (s.ok()) s = transaction->Put(handles[2], delete_key, "D");
    if (s.ok()) s = transaction->Put(handles[3], delete_key, "cudesc-D");
    return s;
  });
  if (status.ok()) status = db->Flush(FlushOptions(), handles[1]);
  if (status.ok()) status = db->Flush(FlushOptions(), handles[2]);
  if (status.ok()) status = db->Flush(FlushOptions(), handles[3]);
  const CommitSequenceNumber delete_csn = redistribution_csn;

  bool exposed = false;
  if (status.ok()) {
    status = Verify(db.get(), handles[1], prefix, insert_key, delete_csn,
                    "after-initial-flush", &exposed);
    if (status.ok() && exposed) {
      DumpPhysicalVersions(db.get(), handles[1], prefix,
                           "after-initial-flush");
    }
  }

  // Force the old value and its equivalent tombstone through several hash
  // compaction rounds. Each write also touches Delta and CUDesc, preserving the
  // redistribution batch shape instead of testing a standalone Index CF.
  for (uint32_t round = 0; status.ok() && round < 24; ++round) {
    const std::string noise_key =
        DeltaKey(dbid, relid, cuid + 1 + round, round, round + 17);
    status = Commit(db.get(), xid++, csn++, [&](Transaction* transaction) {
      Status s = transaction->Put(handles[1], noise_key, "index-noise");
      if (s.ok()) s = transaction->Put(handles[2], noise_key, "delta-noise");
      if (s.ok()) s = transaction->Put(handles[3], noise_key, "cudesc-noise");
      return s;
    });
    if (status.ok()) status = db->Flush(FlushOptions(), handles[1]);
  }
  if (status.ok()) {
    auto* impl = static_cast<DBImpl*>(db->GetRootDB());
    status = impl->TEST_WaitForCompact();
  }
  if (status.ok()) {
    status = db->CompactRange(CompactRangeOptions(), handles[2], nullptr,
                              nullptr);
  }
  if (status.ok()) {
    status = db->CompactRange(CompactRangeOptions(), handles[3], nullptr,
                              nullptr);
  }

  if (status.ok()) {
    status = Verify(db.get(), handles[1], prefix, insert_key, delete_csn,
                    "after-hash-compaction", &exposed);
  }

  for (auto* handle : handles) {
    delete handle;
  }
  handles.clear();
  db.reset();
  if (status.ok()) {
    status = OpenDatabase(options, transaction_options, path, &handles, &db);
  }
  if (status.ok()) {
    status = Verify(db.get(), handles[1], prefix, insert_key, delete_csn,
                    "after-reopen", &exposed);
  }

  for (auto* handle : handles) {
    delete handle;
  }
  db.reset();
  DestroyDB(path, options).PermitUncheckedError();
  if (!status.ok()) {
    std::cerr << "ERROR " << status.ToString() << '\n';
    return 2;
  }
  if (exposed) {
    return 1;
  }
  std::cout << "PASS fanout=" << fanout
            << ": hash-compacted equivalent Delta index version hidden\n";
  return 0;
}
