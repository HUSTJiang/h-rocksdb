#include <algorithm>
#include <cstdlib>
#include <iostream>
#include <memory>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include <unistd.h>

#include "rocksdb/db.h"
#include "rocksdb/gaussdb/all_versions_iterator.h"
#include "rocksdb/options.h"
#include "rocksdb/utilities/transaction_db.h"
#include "utilities/transactions/gaussdb/gaussdb_txn.h"

using namespace rocksdb;

namespace {

template <typename T, typename = void>
struct HasHashFanout : std::false_type {};

template <typename T>
struct HasHashFanout<T, std::void_t<decltype(std::declval<T&>().hash_fanout)>>
    : std::true_type {};

template <typename T>
void SetHashFanout(T* options, uint32_t fanout) {
  if constexpr (HasHashFanout<T>::value) {
    options->hash_fanout = fanout;
  }
}

std::string Key(const std::string& prefix, int key) {
  return prefix + std::to_string(key);
}

void PrintVersions(TransactionDB* db, ColumnFamilyHandle* cf,
                   const std::string& prefix, const char* label) {
  Slice lower(prefix);
  ReadOptions ro;
  ro.xmin = 1;
  ro.iterate_lower_bound = &lower;
  std::unique_ptr<AllVersionsIterator> it(
      db->GetAllVersionsForDelta(ro, cf));
  std::cout << label << ":";
  if (!it) {
    std::cout << " <null>\n";
    return;
  }
  for (it->SeekToFirst(); it->Valid(); it->Next()) {
    const VersionEntry e = it->Entry();
    std::cout << " [" << e.key.ToString() << "," << e.value.ToString()
              << ",xmin=" << e.xmin << ",xmax=" << e.xmax << "]";
  }
  std::cout << " status=" << it->status().ToString() << "\n";
}

Status Run(uint32_t fanout) {
  const std::string path = "/tmp/gaussdb-mixed-diff-" +
                           std::to_string(static_cast<unsigned long long>(
                               getpid())) +
                           "-" + std::to_string(fanout);
  Options options;
  options.create_if_missing = true;
  options.disable_auto_compactions = true;
  options.avoid_flush_during_shutdown = true;
  SetHashFanout(&options, fanout);
  std::vector<ColumnFamilyHandle*> bootstrap_handles;
  DB* bootstrap_raw = nullptr;
  Status s = DB::Open(options, path, &bootstrap_raw);
  if (!s.ok()) return s;
  std::unique_ptr<DB> bootstrap(bootstrap_raw);
  for (const char* name : {"index", "delta", "cudesc"}) {
    ColumnFamilyHandle* h = nullptr;
    s = bootstrap->CreateColumnFamily(ColumnFamilyOptions(options), name, &h);
    if (!s.ok()) return s;
    bootstrap_handles.push_back(h);
  }
  for (auto* h : bootstrap_handles) delete h;
  bootstrap.reset();

  const std::vector<ColumnFamilyDescriptor> desc{
      {kDefaultColumnFamilyName, ColumnFamilyOptions(options)},
      {"index", ColumnFamilyOptions(options)},
      {"delta", ColumnFamilyOptions(options)},
      {"cudesc", ColumnFamilyOptions(options)}};
  TransactionDBOptions txopts;
  txopts.write_policy = GAUSSDB;
  txopts.skip_concurrency_control = true;
  txopts.get_oldest_xid_callback = [] { return kInvalidXid; };
  std::vector<ColumnFamilyHandle*> handles;
  TransactionDB* raw = nullptr;
  s = TransactionDB::Open(DBOptions(options), txopts, path, desc, &handles,
                          &raw);
  if (!s.ok()) return s;
  std::unique_ptr<TransactionDB> db(raw);
  auto cleanup = [&] {
    for (auto* h : handles) delete h;
    handles.clear();
    db.reset();
    DestroyDB(path, options).PermitUncheckedError();
  };

  uint32_t xid = 10;
  CommitSequenceNumber csn = COMMITSEQNO_FIRST_NORMAL;
  auto mixed_commit = [&](int round) -> Status {
    std::unique_ptr<Transaction> tx(db->BeginTransaction(WriteOptions()));
    Status st = tx->SetName(std::to_string(xid++));
    if (!st.ok()) return st;
    // Each batch deliberately mixes ordinary Delta/CUDesc writes with hash
    // Index writes. The same logical row gets an I and a later D in one
    // transaction, which exercises sequence-to-CSN mapping at the boundary
    // used by redistribution.
    for (int k = 0; k < 4; ++k) {
      const int key = round * 4 + k;
      st = tx->Put(handles[2], Key("delta/rel/", key),
                   k == 0 ? "I" : "U");
      if (!st.ok()) return st;
      st = tx->Put(handles[1], Key("index/rel/", key), "I");
      if (!st.ok()) return st;
      st = tx->Put(handles[3], Key("cudesc/rel/", key), "C");
      if (!st.ok()) return st;
    }
    if ((round & 1) != 0) {
      st = tx->Delete(handles[1], Key("index/rel/", round * 4));
      if (!st.ok()) return st;
      st = tx->Delete(handles[2], Key("delta/rel/", round * 4));
      if (!st.ok()) return st;
    }
    st = static_cast<GaussdbTxn*>(tx.get())->CommitWithCsn(csn++);
    return st;
  };

  for (int round = 0; round < 8 && s.ok(); ++round) {
    s = mixed_commit(round);
    if ((round & 1) != 0 && s.ok()) {
      for (auto* h : handles) s = db->Flush(FlushOptions(), h);
    }
    if (round == 5 && s.ok()) {
      s = db->CompactRange(CompactRangeOptions(), handles[2], nullptr, nullptr);
    }
  }
  // Full merge removes one staged Delta/Index tuple after it has been copied
  // into the CU. Exercise the SingleDelete path as well as ordinary Delete;
  // the hash branch rewrites Index SingleDelete, while Delta must remain on
  // the native GaussDB version-history path.
  if (s.ok()) {
    std::unique_ptr<Transaction> tx(db->BeginTransaction(WriteOptions()));
    s = tx->SetName(std::to_string(xid++));
    if (s.ok()) s = tx->Put(handles[2], "delta/rel/single", "I");
    if (s.ok()) s = tx->Put(handles[1], "index/rel/single", "I");
    if (s.ok()) s = static_cast<GaussdbTxn*>(tx.get())->CommitWithCsn(csn++);
  }
  if (s.ok()) {
    s = db->Flush(FlushOptions(), handles[2]);
    if (s.ok()) s = db->Flush(FlushOptions(), handles[1]);
  }
  if (s.ok()) {
    std::unique_ptr<Transaction> tx(db->BeginTransaction(WriteOptions()));
    s = tx->SetName(std::to_string(xid++));
    if (s.ok()) s = tx->SingleDelete(handles[2], "delta/rel/single");
    if (s.ok()) s = tx->SingleDelete(handles[1], "index/rel/single");
    if (s.ok()) s = static_cast<GaussdbTxn*>(tx.get())->CommitWithCsn(csn++);
  }
  if (s.ok()) {
    s = db->Flush(FlushOptions(), handles[2]);
    if (s.ok()) s = db->Flush(FlushOptions(), handles[1]);
  }
  if (s.ok()) {
    PrintVersions(db.get(), handles[2], "delta/rel/", "delta");
    PrintVersions(db.get(), handles[1], "index/rel/", "index");
  }
  cleanup();
  return s;
}

}  // namespace

int main(int argc, char** argv) {
  const uint32_t fanout = argc > 1 ? static_cast<uint32_t>(std::strtoul(
                                                argv[1], nullptr, 10))
                                  : 0;
  const Status s = Run(fanout);
  if (!s.ok()) {
    std::cerr << s.ToString() << '\n';
    return 1;
  }
  return 0;
}
