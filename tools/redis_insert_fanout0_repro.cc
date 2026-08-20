#include <iostream>
#include <memory>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include <unistd.h>

#include "port/port.h"
#include "rocksdb/db.h"
#include "rocksdb/options.h"
#include "rocksdb/table_properties.h"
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
void SetFanoutZero(T* options) {
  if constexpr (HasHashFanout<T>::value) {
    options->hash_fanout = 0;
  }
}

Status CheckNativeSstProperties(DB* db, ColumnFamilyHandle* cf,
                                const std::string& expected_name) {
  TablePropertiesCollection properties;
  Status s = db->GetPropertiesOfAllTables(cf, &properties);
  if (!s.ok()) {
    return s;
  }
  if (properties.empty()) {
    return Status::Corruption("no SST for " + expected_name);
  }

  // This property is valid only for a hash-routed Index CF. It must never be
  // emitted for Delta/CUDesc or for a fanout=0 Index CF.
  constexpr const char* kHashOnlyProperty =
      "rocksdb.block.based.table.index.shortening.mode";
  for (const auto& table : properties) {
    if (table.second->user_collected_properties.count(kHashOnlyProperty) != 0) {
      return Status::Corruption("hash-only property leaked into " +
                                expected_name + " (" + table.first + ")");
    }
  }
  return Status::OK();
}

}  // namespace

int main() {
  const std::string path = "/tmp/redis-insert-fanout0-repro-" +
                           std::to_string(static_cast<long long>(getpid()));
  Options options;
  options.create_if_missing = true;
  options.error_if_exists = false;
  options.disable_auto_compactions = true;
  SetFanoutZero(&options);

  DestroyDB(path, options).PermitUncheckedError();
  DB* db_raw = nullptr;
  Status s = DB::Open(options, path, &db_raw);
  if (!s.ok()) {
    std::cerr << "open: " << s.ToString() << '\n';
    return 2;
  }
  std::unique_ptr<DB> bootstrap(db_raw);
  std::vector<ColumnFamilyHandle*> created;
  for (const char* name : {"index", "delta", "cudesc"}) {
    ColumnFamilyHandle* cf = nullptr;
    s = bootstrap->CreateColumnFamily(ColumnFamilyOptions(options), name, &cf);
    if (!s.ok()) {
      std::cerr << "create " << name << ": " << s.ToString() << '\n';
      return 2;
    }
    created.push_back(cf);
  }
  for (auto* cf : created) {
    delete cf;
  }
  bootstrap.reset();

  std::vector<ColumnFamilyDescriptor> descriptors;
  descriptors.emplace_back(kDefaultColumnFamilyName, ColumnFamilyOptions(options));
  descriptors.emplace_back("index", ColumnFamilyOptions(options));
  descriptors.emplace_back("delta", ColumnFamilyOptions(options));
  descriptors.emplace_back("cudesc", ColumnFamilyOptions(options));

  // SQL analogue: each row/index/Delta/CUDesc write is committed through the
  // GaussDB policy and flushed before gs_redis starts redistribution.
  TransactionDBOptions txn_options;
  txn_options.write_policy = GAUSSDB;
  txn_options.skip_concurrency_control = true;
  txn_options.get_oldest_xid_callback = [] { return kInvalidXid; };
  std::vector<ColumnFamilyHandle*> handles;
  TransactionDB* txn_db_raw = nullptr;
  s = TransactionDB::Open(DBOptions(options), txn_options, path, descriptors,
                          &handles, &txn_db_raw);
  if (!s.ok()) {
    std::cerr << "transaction reopen: " << s.ToString() << '\n';
    return 2;
  }
  std::unique_ptr<TransactionDB> txn_db(txn_db_raw);

  const char* values[] = {"row", "I", "I", "cu"};
  for (size_t i = 0; i < handles.size(); ++i) {
    std::unique_ptr<Transaction> txn(
        txn_db->BeginTransaction(WriteOptions()));
    s = txn->SetName(std::to_string(i + 1));
    if (s.ok()) {
      s = txn->Put(handles[i], "dbnode/relnode/cuid-1029", values[i]);
    }
    if (s.ok()) {
      s = static_cast<GaussdbTxn*>(txn.get())
              ->CommitWithCsn(COMMITSEQNO_FIRST_NORMAL + i);
    }
    if (!s.ok()) {
      std::cerr << "put " << handles[i]->GetName() << ": " << s.ToString()
                << '\n';
      return 2;
    }
    s = txn_db->Flush(FlushOptions(), handles[i]);
    if (!s.ok()) {
      std::cerr << "flush " << handles[i]->GetName() << ": " << s.ToString()
                << '\n';
      return 2;
    }
  }

  bool failed = false;
  for (size_t i = 1; i < handles.size(); ++i) {
    s = CheckNativeSstProperties(txn_db.get(), handles[i], handles[i]->GetName());
    if (!s.ok()) {
      std::cerr << "FAIL fanout=0 cf=" << handles[i]->GetName() << ": "
                << s.ToString() << '\n';
      failed = true;
    }
  }

  if (!failed) {
    std::cout
        << "PASS fanout=0: index/delta/cudesc all use native SST metadata\n";
  }
  for (auto* handle : handles) {
    delete handle;
  }
  DestroyDB(path, options).PermitUncheckedError();
  return failed ? 1 : 0;
}
