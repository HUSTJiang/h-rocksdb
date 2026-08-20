#include <cstdlib>
#include <iostream>
#include <map>
#include <memory>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include <unistd.h>

#include "port/port.h"
#include "rocksdb/db.h"
#include "rocksdb/gaussdb/all_versions_iterator.h"
#include "rocksdb/options.h"
#include "rocksdb/utilities/transaction_db.h"
#include "util/coding.h"
#include "utilities/transactions/gaussdb/gaussdb_txn.h"

using namespace rocksdb;

namespace {

class KVPackLikeComparator final : public Comparator {
 public:
  const char* Name() const override {
    return "obs.test.KVPackLikeComparator.semantic-repro.v1";
  }

  int Compare(const Slice& lhs, const Slice& rhs) const override {
    constexpr size_t kMetaSize = 12;
    constexpr size_t kAttributeSize = sizeof(uint32_t);
    if (lhs.size() < kMetaSize + kAttributeSize ||
        rhs.size() < kMetaSize + kAttributeSize) {
      return BytewiseComparator()->Compare(lhs, rhs);
    }
    const int meta_result =
        Slice(lhs.data(), kMetaSize).compare(Slice(rhs.data(), kMetaSize));
    if (meta_result != 0) {
      return meta_result;
    }
    const uint32_t lhs_attribute = DecodeFixed32(lhs.data() + kMetaSize);
    const uint32_t rhs_attribute = DecodeFixed32(rhs.data() + kMetaSize);
    if (lhs_attribute != rhs_attribute) {
      return lhs_attribute < rhs_attribute ? -1 : 1;
    }
    // The trailing tuple payload is not part of the Delta relation's key.
    return 0;
  }

  void FindShortestSeparator(std::string*, const Slice&) const override {}
  void FindShortSuccessor(std::string*) const override {}
};

std::string MakeDeltaKey(const std::string& prefix, uint32_t attribute,
                         uint32_t suffix) {
  std::string key = prefix;
  PutFixed32(&key, attribute);
  PutFixed32(&key, suffix);
  return key;
}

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

struct OwnedVersion {
  std::string key;
  std::string value;
  uint64_t xmin;
  SequenceType xmin_type;
  uint64_t xmax;
  SequenceType xmax_type;

  bool operator==(const OwnedVersion& rhs) const {
    return key == rhs.key && value == rhs.value && xmin == rhs.xmin &&
           xmin_type == rhs.xmin_type && xmax == rhs.xmax &&
           xmax_type == rhs.xmax_type;
  }
};

Status Commit(TransactionDB* db, ColumnFamilyHandle* cf, uint32_t xid,
              CommitSequenceNumber csn, const std::string& key,
              const std::string* value) {
  std::unique_ptr<Transaction> txn(db->BeginTransaction(WriteOptions()));
  Status s = txn->SetName(std::to_string(xid));
  if (s.ok()) {
    s = value == nullptr ? txn->Delete(cf, key) : txn->Put(cf, key, *value);
  }
  if (s.ok()) {
    s = static_cast<GaussdbTxn*>(txn.get())->CommitWithCsn(csn);
  }
  return s;
}

Status CollectVersions(TransactionDB* db, ColumnFamilyHandle* delta_cf,
                       const std::string& prefix,
                       std::vector<OwnedVersion>* versions) {
  versions->clear();
  Slice lower_bound(prefix);
  ReadOptions read_options;
  read_options.xmin = 1;
  read_options.iterate_lower_bound = &lower_bound;
  std::unique_ptr<AllVersionsIterator> it(
      db->GetAllVersionsForDelta(read_options, delta_cf));
  if (it == nullptr) {
    return Status::Corruption("GetAllVersionsForDelta returned null");
  }
  for (it->SeekToFirst(); it->Valid(); it->Next()) {
    const VersionEntry entry = it->Entry();
    versions->push_back({entry.key.ToString(), entry.value.ToString(),
                         entry.xmin, entry.xmin_type, entry.xmax,
                         entry.xmax_type});
  }
  return it->status();
}

Status CollectVisible(TransactionDB* db, ColumnFamilyHandle* delta_cf,
                      const std::string& prefix,
                      CommitSequenceNumber snapshot_csn,
                      std::map<std::string, std::string>* visible) {
  visible->clear();
  ReadOptions read_options;
  read_options.xmin = 1;
  read_options.snapshot_csn = snapshot_csn;
  std::unique_ptr<Transaction> txn(db->BeginTransaction(WriteOptions()));
  std::unique_ptr<Iterator> it(txn->GetIterator(read_options, delta_cf));
  if (it == nullptr) {
    return Status::Corruption("transaction iterator returned null");
  }
  for (it->Seek(prefix); it->Valid(); it->Next()) {
    if (!it->key().starts_with(prefix)) {
      break;
    }
    (*visible)[it->key().ToString()] = it->value().ToString();
  }
  return it->status();
}

Status VerifyCommittedState(TransactionDB* db, ColumnFamilyHandle* delta_cf,
                            const std::string& prefix,
                            const std::string& deleted_insert_key,
                            const std::string& live_delete_key,
                            CommitSequenceNumber insert_csn,
                            CommitSequenceNumber delete_csn,
                            CommitSequenceNumber live_csn,
                            const char* stage) {
  std::vector<OwnedVersion> versions;
  Status s = CollectVersions(db, delta_cf, prefix, &versions);
  if (!s.ok()) {
    return s;
  }
  const std::vector<OwnedVersion> expected{
      {deleted_insert_key, "I", GetCSN(insert_csn), SequenceType::CSN,
       GetCSN(delete_csn), SequenceType::CSN},
      {live_delete_key, "D", GetCSN(live_csn), SequenceType::CSN,
       COMMITSEQNO_INVALID, SequenceType::UNKNOWN}};
  if (versions != expected) {
    return Status::Corruption(std::string(stage) +
                              ": all-version history differs");
  }

  std::map<std::string, std::string> visible;
  s = CollectVisible(db, delta_cf, prefix, live_csn + 1, &visible);
  if (!s.ok()) {
    return s;
  }
  const std::map<std::string, std::string> expected_visible{
      {live_delete_key, "D"}};
  if (visible != expected_visible) {
    return Status::Corruption(std::string(stage) +
                              ": snapshot exposed deleted insert record");
  }
  return Status::OK();
}

Status VerifyUncommittedInsertIsolation(
    TransactionDB* db, ColumnFamilyHandle* delta_cf, const std::string& prefix,
    const std::string& staged_key, uint32_t staged_xid,
    CommitSequenceNumber snapshot_csn) {
  TransactionOptions transaction_options;
  transaction_options.write_batch_flush_threshold = 1;
  std::unique_ptr<Transaction> redistribution(
      db->BeginTransaction(WriteOptions(), transaction_options));
  Status s = redistribution->SetName(std::to_string(staged_xid));
  if (s.ok()) {
    s = redistribution->Put(delta_cf, staged_key, "I");
  }
  if (s.ok()) {
    // gs_redis can flush an unprepared redistribution batch before the full
    // merge worker starts; model that explicit boundary rather than relying on
    // the byte threshold callback timing.
    s = redistribution->FlushWriteBufferToDB();
  }
  if (!s.ok()) {
    return s;
  }

  std::vector<OwnedVersion> versions;
  s = CollectVersions(db, delta_cf, prefix, &versions);
  if (!s.ok()) {
    return s;
  }
  size_t staged_count = 0;
  for (const auto& version : versions) {
    if (version.key == staged_key) {
      ++staged_count;
      if (version.value != "I" || version.xmin != staged_xid ||
          version.xmin_type != SequenceType::XID ||
          version.xmax != COMMITSEQNO_INVALID ||
          version.xmax_type != SequenceType::UNKNOWN) {
        return Status::Corruption(
            "uncommitted insert has incorrect version metadata");
      }
    }
  }
  if (staged_count != 1) {
    std::string detail = "all-version scan staged count=" +
                         std::to_string(staged_count) + " entries=" +
                         std::to_string(versions.size());
    for (const auto& version : versions) {
      detail.append(" [").append(version.key).append(",xmin=").append(
          std::to_string(version.xmin)).append(",type=").append(
          std::to_string(static_cast<unsigned int>(version.xmin_type))).append(
          "]");
    }
    return Status::Corruption(detail);
  }

  std::map<std::string, std::string> visible;
  s = CollectVisible(db, delta_cf, prefix, snapshot_csn, &visible);
  if (!s.ok()) {
    return s;
  }
  if (visible.count(staged_key) != 0) {
    return Status::Corruption(
        "snapshot exposed another transaction's uncommitted insert");
  }

  s = redistribution->Rollback();
  if (!s.ok()) {
    return s;
  }
  versions.clear();
  s = CollectVersions(db, delta_cf, prefix, &versions);
  if (!s.ok()) {
    return s;
  }
  for (const auto& version : versions) {
    if (version.key == staged_key) {
      return Status::Corruption("rolled-back insert remains in history");
    }
  }
  return Status::OK();
}

Status VerifyFullMergeUncommittedDelete(
    TransactionDB* db, ColumnFamilyHandle* index_cf,
    ColumnFamilyHandle* delta_cf, const std::string& prefix,
    const std::string& insert_key, const std::string& delete_key,
    uint32_t insert_xid,
    CommitSequenceNumber insert_csn, uint32_t merge_xid) {
  const std::string insert_value = "I";
  Status s =
      Commit(db, delta_cf, insert_xid, insert_csn, insert_key, &insert_value);
  if (s.ok()) {
    s = Commit(db, index_cf, insert_xid + 1, insert_csn + 1, insert_key,
               &insert_value);
  }
  if (s.ok()) {
    s = db->Flush(FlushOptions(), delta_cf);
  }
  if (s.ok()) {
    s = db->Flush(FlushOptions(), index_cf);
  }
  if (!s.ok()) {
    return s;
  }

  std::unique_ptr<Transaction> merge(db->BeginTransaction(WriteOptions()));
  s = merge->SetName(std::to_string(merge_xid));
  if (s.ok()) {
    s = merge->Delete(index_cf, delete_key);
  }
  if (s.ok()) {
    s = merge->Delete(delta_cf, delete_key);
  }
  if (s.ok()) {
    s = merge->FlushWriteBufferToDB();
  }
  if (!s.ok()) {
    return s;
  }

  std::vector<OwnedVersion> versions;
  s = CollectVersions(db, delta_cf, prefix, &versions);
  if (!s.ok()) {
    return s;
  }
  size_t matching = 0;
  for (const auto& version : versions) {
    if (version.key != insert_key) {
      continue;
    }
    ++matching;
    if (version.value != "I" || version.xmin != GetCSN(insert_csn) ||
        version.xmin_type != SequenceType::CSN || version.xmax != merge_xid ||
        version.xmax_type != SequenceType::XID) {
      return Status::Corruption(
          "full-merge delete did not attach its XID as the insert xmax");
    }
  }
  if (matching != 1) {
    return Status::Corruption("full-merge insert version count=" +
                              std::to_string(matching));
  }

  // DeltaScan for a column store relation is driven by its Delta index. Scan
  // that Index CF with the same raw CU-prefix contract as the Delta scan; an
  // old InsertType must carry the uncommitted cleanup XID as xmax here too.
  std::vector<OwnedVersion> index_versions;
  s = CollectVersions(db, index_cf, prefix, &index_versions);
  if (!s.ok()) {
    return s;
  }
  size_t index_matching = 0;
  for (const auto& version : index_versions) {
    if (version.key != insert_key) {
      continue;
    }
    ++index_matching;
    if (version.value != "I" || version.xmin != GetCSN(insert_csn + 1) ||
        version.xmin_type != SequenceType::CSN || version.xmax != merge_xid ||
        version.xmax_type != SequenceType::XID) {
      return Status::Corruption(
          "delta-index scan exposed InsertType to full merge: key=" +
          Slice(version.key).ToString(/*hex=*/true) +
          " xmin=" + std::to_string(version.xmin) +
          " xmin_type=" +
          std::to_string(static_cast<unsigned>(version.xmin_type)) +
          " xmax=" + std::to_string(version.xmax) + " xmax_type=" +
          std::to_string(static_cast<unsigned>(version.xmax_type)));
    }
  }
  if (index_matching != 1) {
    return Status::Corruption("delta-index scan insert version count=" +
                              std::to_string(index_matching));
  }

  s = merge->Rollback();
  if (!s.ok()) {
    return s;
  }
  versions.clear();
  s = CollectVersions(db, delta_cf, prefix, &versions);
  if (!s.ok()) {
    return s;
  }
  for (const auto& version : versions) {
    if (version.key == insert_key &&
        (version.xmax != COMMITSEQNO_INVALID ||
         version.xmax_type != SequenceType::UNKNOWN)) {
      return Status::Corruption(
          "rolled-back full-merge delete remains attached to insert");
    }
  }
  return Status::OK();
}

Status VerifyRedisInsertOptimizedWritePath(
    TransactionDB* db, ColumnFamilyHandle* index_cf,
    ColumnFamilyHandle* delta_cf, ColumnFamilyHandle* cudesc_cf,
    const std::string& prefix, const std::string& insert_key) {
  // gs_redis uses TransactionDB::Write with both optimization flags when it
  // copies a redistribution batch. Keep the hash Index mutation and the Delta
  // cleanup in the same physical WriteBatch: this is the boundary where an
  // index-beta rewrite must not perturb the Delta version chain.
  TransactionDBWriteOptimizations optimized;
  optimized.skip_concurrency_control = true;
  optimized.skip_duplicate_key_check = true;

  WriteBatch insert_batch;
  Status s = insert_batch.Put(delta_cf, insert_key, "I");
  if (s.ok()) s = insert_batch.Put(index_cf, insert_key, "index-I");
  if (s.ok()) s = insert_batch.Put(cudesc_cf, insert_key, "cudesc-I");
  if (s.ok()) s = db->Write(WriteOptions(), optimized, &insert_batch);
  if (!s.ok()) return s;
  for (auto* cf : {index_cf, delta_cf, cudesc_cf}) {
    s = db->Flush(FlushOptions(), cf);
    if (!s.ok()) return s;
  }

  WriteBatch clean_batch;
  // A SingleDelete requires the index-beta write preparation path, where a
  // logical Index deletion is rewritten before the mixed batch is published.
  // The Delta cleanup remains an ordinary physical tombstone.
  s = clean_batch.SingleDelete(index_cf, insert_key);
  if (s.ok()) s = clean_batch.Delete(delta_cf, insert_key);
  if (s.ok()) s = clean_batch.Put(cudesc_cf, insert_key, "cudesc-merged");
  if (s.ok()) s = db->Write(WriteOptions(), optimized, &clean_batch);
  if (!s.ok()) return s;
  for (auto* cf : {index_cf, delta_cf, cudesc_cf}) {
    s = db->Flush(FlushOptions(), cf);
    if (!s.ok()) return s;
  }
  s = db->CompactRange(CompactRangeOptions(), delta_cf, nullptr, nullptr);
  if (!s.ok()) return s;

  std::vector<OwnedVersion> versions;
  s = CollectVersions(db, delta_cf, prefix, &versions);
  if (!s.ok()) return s;
  for (const auto& version : versions) {
    if (version.key == insert_key && version.value == "I" &&
        version.xmax == COMMITSEQNO_INVALID) {
      return Status::Corruption(
          "optimized redis_insert batch left InsertType visible: xmin=" +
          std::to_string(version.xmin) + " xmin_type=" +
          std::to_string(static_cast<unsigned>(version.xmin_type)) +
          " xmax=" + std::to_string(version.xmax));
    }
  }
  return Status::OK();
}

Status VerifyRedisInsertRangeCleanupPath(
    TransactionDB* db, ColumnFamilyHandle* index_cf,
    ColumnFamilyHandle* delta_cf, ColumnFamilyHandle* cudesc_cf,
    const std::string& prefix, uint32_t xid_base,
    CommitSequenceNumber csn_base) {
  // A redistribution cleanup can delete an Index relation range after its
  // rows have reached the destination. In index-beta that logical range is
  // expanded into one tombstone per hash-routed key. Put the Delta cleanup at
  // the end of the original batch, exactly where a stale pre-expansion batch
  // count would leave it without the CSN that hides its prior InsertType.
  const std::string insert_key = MakeDeltaKey(prefix, 1029, 1);
  const std::string range_begin = MakeDeltaKey(prefix, 1, 0);
  const std::string range_end = MakeDeltaKey(prefix, 5, 0);
  const std::string cudesc_key = MakeDeltaKey(prefix, 2048, 1);
  const std::string insert = "I";

  Status s = Commit(db, delta_cf, xid_base, csn_base, insert_key, &insert);
  for (uint32_t attribute = 1; s.ok() && attribute < 5; ++attribute) {
    const std::string index_key = MakeDeltaKey(prefix, attribute, 1);
    s = Commit(db, index_cf, xid_base + attribute, csn_base + attribute,
               index_key, &insert);
  }
  if (s.ok()) s = db->Flush(FlushOptions(), delta_cf);
  if (s.ok()) s = db->Flush(FlushOptions(), index_cf);
  if (!s.ok()) return s;

  TransactionDBWriteOptimizations optimized;
  optimized.skip_concurrency_control = true;
  // This is the optimized redis writer contract. The caller declares that the
  // whole physical WriteBatch is one atomic redistribution unit.
  optimized.skip_duplicate_key_check = true;
  WriteBatch cleanup;
  s = cleanup.DeleteRange(index_cf, range_begin, range_end);
  if (s.ok()) s = cleanup.Put(cudesc_cf, cudesc_key, "cudesc-merged");
  if (s.ok()) s = cleanup.Delete(delta_cf, insert_key);
  if (s.ok()) s = db->Write(WriteOptions(), optimized, &cleanup);
  if (!s.ok()) return s;
  for (auto* cf : {index_cf, delta_cf, cudesc_cf}) {
    s = db->Flush(FlushOptions(), cf);
    if (!s.ok()) return s;
  }

  std::vector<OwnedVersion> versions;
  s = CollectVersions(db, delta_cf, prefix, &versions);
  if (!s.ok()) return s;
  for (const auto& version : versions) {
    if (version.key == insert_key && version.value == "I" &&
        version.xmax == COMMITSEQNO_INVALID) {
      return Status::Corruption(
          "range cleanup exposed InsertType: cuid=1029 offset=0 udseq=1 "
          "xmin=" + std::to_string(version.xmin) + " xmin_type=" +
          std::to_string(static_cast<unsigned>(version.xmin_type)) +
          " xmax=" + std::to_string(version.xmax));
    }
  }
  return Status::OK();
}

Status VerifyIndexDeltaScanAfterMaintenance(
    TransactionDB* db, ColumnFamilyHandle* index_cf, const std::string& prefix,
    uint32_t xid, CommitSequenceNumber insert_csn,
    CommitSequenceNumber delete_csn) {
  const std::string insert_key = MakeDeltaKey(prefix, 1029, 1);
  // KVPack considers these two encodings one logical Delta-index row. The
  // raw key differs only in the trailing tuple suffix, as when the merge
  // worker cleans a copied tuple after the original insert was flushed.
  const std::string delete_key = MakeDeltaKey(prefix, 1029, 2);
  const std::string value = "I";
  Status s = Commit(db, index_cf, xid, insert_csn, insert_key, &value);
  if (s.ok()) s = db->Flush(FlushOptions(), index_cf);
  if (s.ok()) s = Commit(db, index_cf, xid + 1, delete_csn, delete_key, nullptr);
  if (s.ok()) s = db->Flush(FlushOptions(), index_cf);
  if (s.ok()) {
    s = db->CompactRange(CompactRangeOptions(), index_cf, nullptr, nullptr);
  }
  if (!s.ok()) return s;

  std::vector<OwnedVersion> versions;
  s = CollectVersions(db, index_cf, prefix, &versions);
  if (!s.ok()) return s;
  for (const auto& version : versions) {
    if (version.key == insert_key && version.value == "I" &&
        version.xmax == COMMITSEQNO_INVALID) {
      return Status::Corruption(
          "post-maintenance Delta-index scan exposes InsertType: key=" +
          Slice(version.key).ToString(/*hex=*/true) +
          " xmin=" + std::to_string(version.xmin) + " xmax=" +
          std::to_string(version.xmax));
    }
  }
  return Status::OK();
}

}  // namespace

int main(int argc, char** argv) {
  uint32_t requested_fanout = 0;
  if (argc == 2) {
    requested_fanout = static_cast<uint32_t>(std::strtoul(argv[1], nullptr, 10));
  }
  const std::string path = "/tmp/redis-insert-semantic-repro-" +
                           std::to_string(static_cast<long long>(getpid()));
  Options options;
  options.create_if_missing = true;
  options.disable_auto_compactions = true;
  options.avoid_flush_during_shutdown = true;
  static KVPackLikeComparator kvpack_comparator;
  options.comparator = &kvpack_comparator;
  const uint32_t effective_fanout = SetHashFanout(&options, requested_fanout);

  DestroyDB(path, options).PermitUncheckedError();
  DB* bootstrap_raw = nullptr;
  Status s = DB::Open(options, path, &bootstrap_raw);
  if (!s.ok()) {
    std::cerr << "FAIL bootstrap: " << s.ToString() << '\n';
    return 2;
  }
  std::unique_ptr<DB> bootstrap(bootstrap_raw);
  std::vector<ColumnFamilyHandle*> created;
  for (const char* name : {"index", "delta", "cudesc"}) {
    ColumnFamilyHandle* cf = nullptr;
    s = bootstrap->CreateColumnFamily(ColumnFamilyOptions(options), name, &cf);
    if (!s.ok()) {
      std::cerr << "FAIL create " << name << ": " << s.ToString() << '\n';
      return 2;
    }
    created.push_back(cf);
  }
  for (auto* cf : created) {
    delete cf;
  }
  bootstrap.reset();

  const std::vector<ColumnFamilyDescriptor> descriptors{
      {kDefaultColumnFamilyName, ColumnFamilyOptions(options)},
      {"index", ColumnFamilyOptions(options)},
      {"delta", ColumnFamilyOptions(options)},
      {"cudesc", ColumnFamilyOptions(options)}};
  TransactionDBOptions txn_options;
  txn_options.write_policy = GAUSSDB;
  txn_options.skip_concurrency_control = true;
  txn_options.get_oldest_xid_callback = [] { return kInvalidXid; };

  auto open = [&](std::vector<ColumnFamilyHandle*>* handles,
                  std::unique_ptr<TransactionDB>* db) {
    TransactionDB* raw = nullptr;
    Status open_status = TransactionDB::Open(
        DBOptions(options), txn_options, path, descriptors, handles, &raw);
    db->reset(raw);
    return open_status;
  };

  std::vector<ColumnFamilyHandle*> handles;
  std::unique_ptr<TransactionDB> db;
  s = open(&handles, &db);
  if (!s.ok()) {
    std::cerr << "FAIL transaction open: " << s.ToString() << '\n';
    return 2;
  }
  ColumnFamilyHandle* index_cf = handles[1];
  ColumnFamilyHandle* delta_cf = handles[2];
  ColumnFamilyHandle* cudesc_cf = handles[3];

  // OBS KVPack layout: bucket, database node, relation node, attribute,
  // followed by a tuple-specific suffix. The lower bound is the raw
  // bucket/db/relation prefix used by hstore full merge.
  std::string prefix;
  PutFixed32(&prefix, 0);
  PutFixed32(&prefix, 0x80000006);
  PutFixed32(&prefix, 0x8000005c);
  std::string foreign_prefix;
  PutFixed32(&foreign_prefix, 1);
  PutFixed32(&foreign_prefix, 0x80000006);
  PutFixed32(&foreign_prefix, 0x8000006a);
  std::string merge_prefix;
  PutFixed32(&merge_prefix, 0);
  PutFixed32(&merge_prefix, 0x80000006);
  PutFixed32(&merge_prefix, 0x8000007a);
  const std::string deleted_insert_key = MakeDeltaKey(prefix, 1029, 0);
  const std::string live_delete_key = MakeDeltaKey(prefix, 1030, 0);
  const std::string foreign_key = MakeDeltaKey(foreign_prefix, 1029, 0);
  const std::string insert_value = "I";
  const std::string delete_value = "D";
  const std::string foreign_value = "I";
  const CommitSequenceNumber insert_csn = COMMITSEQNO_FIRST_NORMAL;
  const CommitSequenceNumber delete_csn = insert_csn + 1;
  const CommitSequenceNumber live_csn = insert_csn + 2;

  s = Commit(db.get(), delta_cf, 1, insert_csn, deleted_insert_key,
             &insert_value);
  if (s.ok()) s = db->Flush(FlushOptions(), delta_cf);
  if (s.ok()) {
    s = Commit(db.get(), delta_cf, 2, delete_csn, deleted_insert_key, nullptr);
  }
  if (s.ok()) s = db->Flush(FlushOptions(), delta_cf);
  if (s.ok()) {
    s = Commit(db.get(), delta_cf, 3, live_csn, live_delete_key,
               &delete_value);
  }
  if (s.ok()) {
    s = Commit(db.get(), delta_cf, 4, live_csn + 1, foreign_key,
               &foreign_value);
  }
  if (s.ok()) {
    s = Commit(db.get(), index_cf, 5, live_csn + 2, deleted_insert_key,
               &insert_value);
  }
  if (s.ok()) {
    const std::string cudesc_value = "cudesc";
    s = Commit(db.get(), cudesc_cf, 6, live_csn + 3, deleted_insert_key,
               &cudesc_value);
  }
  if (s.ok()) {
    for (auto* handle : handles) {
      s = db->Flush(FlushOptions(), handle);
      if (!s.ok()) break;
    }
  }
  if (!s.ok()) {
    std::cerr << "FAIL setup: " << s.ToString() << '\n';
    return 2;
  }

  s = VerifyCommittedState(db.get(), delta_cf, prefix, deleted_insert_key,
                           live_delete_key, insert_csn, delete_csn, live_csn,
                           "after-flush");
  if (s.ok()) {
    s = VerifyUncommittedInsertIsolation(
        db.get(), delta_cf, prefix, prefix + "cuid-1031", /*staged_xid=*/50,
        live_csn + 4);
  }
  if (s.ok()) {
    s = VerifyFullMergeUncommittedDelete(
        db.get(), index_cf, delta_cf, merge_prefix,
        MakeDeltaKey(merge_prefix, 1032, 0),
        MakeDeltaKey(merge_prefix, 1032, 1), /*insert_xid=*/60, live_csn + 5,
        /*merge_xid=*/62);
  }
  if (s.ok()) {
    const std::string optimized_prefix = foreign_prefix + "redis-optimized/";
    s = VerifyRedisInsertOptimizedWritePath(
        db.get(), index_cf, delta_cf, cudesc_cf, optimized_prefix,
        optimized_prefix + "cuid-1029/offset-0/udseq-1");
  }
  if (s.ok()) {
    std::string range_prefix;
    PutFixed32(&range_prefix, 2);
    PutFixed32(&range_prefix, 0x80000006);
    PutFixed32(&range_prefix, 0x8000007b);
    s = VerifyRedisInsertRangeCleanupPath(
        db.get(), index_cf, delta_cf, cudesc_cf, range_prefix,
        /*xid_base=*/100, live_csn + 100);
  }
  if (s.ok()) {
    std::string index_scan_prefix;
    PutFixed32(&index_scan_prefix, 3);
    PutFixed32(&index_scan_prefix, 0x80000006);
    PutFixed32(&index_scan_prefix, 0x8000007c);
    s = VerifyIndexDeltaScanAfterMaintenance(
        db.get(), index_cf, index_scan_prefix, /*xid=*/200,
        live_csn + 200, live_csn + 201);
  }
  if (s.ok()) {
    CompactRangeOptions compact_options;
    s = db->CompactRange(compact_options, delta_cf, nullptr, nullptr);
  }
  if (s.ok()) {
    s = VerifyCommittedState(db.get(), delta_cf, prefix, deleted_insert_key,
                             live_delete_key, insert_csn, delete_csn, live_csn,
                             "after-compaction");
  }
  if (!s.ok()) {
    std::cerr << "FAIL semantic check: " << s.ToString() << '\n';
    return 1;
  }

  for (auto* handle : handles) {
    delete handle;
  }
  handles.clear();
  db.reset();
  s = open(&handles, &db);
  if (s.ok()) {
    s = VerifyCommittedState(db.get(), handles[2], prefix, deleted_insert_key,
                             live_delete_key, insert_csn, delete_csn, live_csn,
                             "after-reopen");
  }
  if (!s.ok()) {
    std::cerr << "FAIL reopen check: " << s.ToString() << '\n';
    return 1;
  }

  std::cout << "PASS semantic fanout=" << effective_fanout
            << ": deleted I hidden, Delta history preserved through flush/"
               "compaction/reopen\n";
  for (auto* handle : handles) {
    delete handle;
  }
  handles.clear();
  db.reset();
  DestroyDB(path, options).PermitUncheckedError();
  return 0;
}
