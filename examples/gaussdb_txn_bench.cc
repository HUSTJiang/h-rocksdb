#include <algorithm>
#include <iostream>
#include <thread>

#include "rocksdb/db.h"
#include "rocksdb/options.h"
#include "rocksdb/slice.h"
#include "rocksdb/utilities/transaction.h"
#include "rocksdb/utilities/transaction_db.h"

using ROCKSDB_NAMESPACE::CommitSequenceNumber;
using ROCKSDB_NAMESPACE::Options;
using ROCKSDB_NAMESPACE::ReadOptions;
using ROCKSDB_NAMESPACE::Snapshot;
using ROCKSDB_NAMESPACE::Status;
using ROCKSDB_NAMESPACE::Transaction;
using ROCKSDB_NAMESPACE::TransactionDB;
using ROCKSDB_NAMESPACE::TransactionDBOptions;
using ROCKSDB_NAMESPACE::TransactionOptions;
using ROCKSDB_NAMESPACE::TxnDBWritePolicy;
using ROCKSDB_NAMESPACE::WriteOptions;
using ROCKSDB_NAMESPACE::Xid;
using ROCKSDB_NAMESPACE::SystemClock;
using ROCKSDB_NAMESPACE::Env;
using ROCKSDB_NAMESPACE::ColumnFamilyHandle;

std::string kDBPath = "/tmp/gaussdb_transaction_example";

int main(int argc, char* argv[0]) {
  if (argc != 7) {
    std::cout << "usage: ./gaussdb_txn_bench num_threads num_keys_per_txn num_stripes"
                 "two_write_queues(true/false) allow_concurrent_memtable_write(true/false) "
                 "putifunqiue(true/false)"
              << std::endl;
    exit(1);
  }

  size_t num_keys_per_thread = 1000000;
  size_t num_threads = 16;
  size_t num_keys_per_txn = 10;
  size_t num_stripes = 16;
  bool two_write_queues = false;
  bool allow_concurrent_memtable_write = false;
  bool putifunqiue = false;

  num_threads = std::stoull(argv[1]);
  num_keys_per_txn = std::stoull(argv[2]);
  num_stripes = std::stoull(argv[3]);
  if (strncasecmp(argv[4], "true", std::min(strlen(argv[1]), (size_t)4)) == 0) {
    two_write_queues = true;
  }
  if (strncasecmp(argv[5], "true", std::min(strlen(argv[1]), (size_t)4)) == 0) {
    allow_concurrent_memtable_write = true;
  }
  if (strncasecmp(argv[6], "true", std::min(strlen(argv[1]), (size_t)4)) == 0) {
    putifunqiue = true;
  }

  // open DB
  Options options;
  options.create_if_missing = true;
  options.two_write_queues = two_write_queues;
  options.allow_concurrent_memtable_write = allow_concurrent_memtable_write;

  TransactionDBOptions txn_db_options;
  txn_db_options.write_policy = TxnDBWritePolicy::GAUSSDB;
  txn_db_options.num_stripes = num_stripes;

  TransactionDB* txn_db = nullptr;
  Status s = TransactionDB::Open(options, txn_db_options, kDBPath, &txn_db);
  if (!s.ok()) {
    std::cout << "Open txn db failes: " << s.ToString() << std::endl;
    exit(1);
  }

  WriteOptions write_options;
  TransactionOptions txn_options;

  std::atomic<Xid> xid(1);
  std::atomic<CommitSequenceNumber> csn(3);

  auto txn_thread = [&](size_t thread_index) {
    size_t start_key = thread_index * num_keys_per_thread;
    size_t end_key = (thread_index + 1) * num_keys_per_thread;
    Status s;

    for (size_t key = start_key; key < end_key;) {
      Transaction* txn = txn_db->BeginTransaction(write_options, txn_options);
      Xid txn_xid = xid.fetch_add(1);
      s = txn->SetName(std::to_string(txn_xid));
      if (!s.ok()) {
        std::cout << "thread " << thread_index << ": txn set name failed, "
                  << s.ToString() << std::endl;
        exit(1);
      }
      ReadOptions read_options;
      read_options.snapshot_csn = csn.load();
      ColumnFamilyHandle *cf = txn_db->DefaultColumnFamily();
      for (size_t i = 0; i < num_keys_per_txn; i++) {
        std::string kv = std::to_string(key + i);
        if (!putifunqiue) {
          s = txn->Put(kv, kv);
        } else {
          s = txn->PutIfUnique(read_options, cf, kv, kv); 
        }
        
        if (!s.ok()) {
          std::cout << "thread " << thread_index << ": txn " << txn_xid
                    << " put " << kv << " failed, " << s.ToString()
                    << std::endl;
          exit(1);
        }
      }
      s = txn->Prepare();
      if (!s.ok()) {
        std::cout << "thread " << thread_index << ": txn " << txn_xid
                  << " prepare failed, " << s.ToString() << std::endl;
        exit(1);
      }
      s = txn->CommitWithCsn(csn.fetch_add(1));
      if (!s.ok()) {
        std::cout << "thread " << thread_index << ": txn " << txn_xid
                  << " commit failed, " << s.ToString() << std::endl;
        exit(1);
      }
      delete txn;

      key += num_keys_per_txn;
    }
  };

  SystemClock* clock = Env::Default()->GetSystemClock().get();
  uint64_t now = clock->NowMicros();
  std::vector<std::thread> txns;
  for (size_t i = 0; i < num_threads; i++) {
    txns.emplace_back(std::thread(txn_thread, i));
  }

  for (size_t i = 0; i < num_threads; i++) {
    txns[i].join();
  }
  uint64_t end = clock->NowMicros();
  std::cout << num_keys_per_thread * num_threads / ((end - now) / 1000000.0) << std::endl;

  // Cleanup
  delete txn_db;
  ROCKSDB_NAMESPACE::DestroyDB(kDBPath, options);
  return 0;
}
