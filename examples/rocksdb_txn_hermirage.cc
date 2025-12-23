#include <atomic>
#include <chrono>
#include <functional>
#include <iomanip>
#include <iostream>
#include <mutex>
#include <set>
#include <sstream>
#include <thread>
#include <vector>

#include "rocksdb/db.h"
#include "rocksdb/options.h"
#include "rocksdb/slice.h"
#include "rocksdb/utilities/transaction.h"
#include "rocksdb/utilities/transaction_db.h"

using ROCKSDB_NAMESPACE::Iterator;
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

#pragma GCC diagnostic ignored "-Wshadow"

std::string kDBPath = "/tmp/rocksdb_transaction_example";

int64_t txnLockTimeout = 100000;  // 10 seconds
int64_t timeSlice = 1000;
int64_t timeSleep = 200;

enum Operator {
  Put,
  Get,
  GetForUpdate,
  FullScan,
  Commit,
  Rollback,
  WritePredicate,
  Delete,
  DeletePredicate,
  NoOp,
};

using Predicate =
    std::function<bool(const std::string &key, const std::string &value)>;
using Write = std::function<std::string(const std::string &key,
                                        const std::string &value)>;

struct Operation {
  Operator op;
  const char *key{nullptr};
  const char *value{nullptr};
  Predicate pred{nullptr};
  Write write{nullptr};

  Operation(Operator op, const char *key, const char *value)
      : op(op), key(key), value(value) {}

  Operation(Operator op, Predicate pred) : op(op), pred(pred) {}

  Operation(Operator op, Predicate pred, Write write)
      : op(op), pred(pred), write(write) {}

  Operation(const Operation &rhs)
      : op(rhs.op),
        key(rhs.key),
        value(rhs.value),
        pred(rhs.pred),
        write(rhs.write) {}
};

enum TxnRole {
  Txn1 = 1,
  Txn2 = 2,
  Observer,
};

enum SnapshotPolicy {
  NoSnapshot = 0,
  SetAndGetSnapshotAtFirst = 1,
  SetAndGetSnapshotEveryWrite = 2,
};

const std::map<SnapshotPolicy, const char *> SnapshotPolicyNames = {
    {SnapshotPolicy::NoSnapshot, "no snapshot"},
    {SnapshotPolicy::SetAndGetSnapshotAtFirst,
     "set snapshot at first and read from it"},
    {SnapshotPolicy::SetAndGetSnapshotEveryWrite,
     "set snapshot after each write and read from most recently snapshot"},
};

const std::map<TxnRole, const char *> TxnRoleNames = {
    {TxnRole::Txn1, "txn1"},
    {TxnRole::Txn2, "txn2"},
    {TxnRole::Observer, "Observer"},
};

struct TxnOperation {
  TxnRole role;
  Operation operation;
  std::string result;

  TxnOperation(TxnRole role, Operator op, const char *key, const char *value)
      : role(role), operation(op, key, value) {}

  TxnOperation(TxnRole role, Operator op)
      : role(role), operation(op, nullptr, nullptr) {}

  TxnOperation(TxnRole role, Operator op, Predicate pred)
      : role(role), operation(op, pred) {}

  TxnOperation(TxnRole role, Operator op, Predicate pred, Write write)
      : role(role), operation(op, pred, write) {}

  TxnOperation(const TxnOperation &rhs)
      : role(rhs.role), operation(rhs.operation) {}
};

using History = std::vector<TxnOperation>;
using Clock = std::chrono::steady_clock::time_point;

void TxnExecute(TransactionDB *txnDB, const WriteOptions &writeOption,
                const TransactionOptions &txnOption,
                const ReadOptions &readOption, SnapshotPolicy snapshotP,
                History &history, TxnRole role, Clock start,
                std::map<TxnRole, History> &txnHistories) {
  TransactionOptions txnOpt(txnOption);
  if (snapshotP == SnapshotPolicy::SetAndGetSnapshotAtFirst ||
      snapshotP == SnapshotPolicy::SetAndGetSnapshotEveryWrite) {
    txnOpt.set_snapshot = true;
  }
  Transaction *txn = txnDB->BeginTransaction(writeOption, txnOpt);

  Status s;
  History &txnHis = txnHistories[role];
  for (unsigned i = 0; i < history.size(); i++) {
    TxnOperation &his = history[i];
    if (his.role != role) {
      continue;
    }

    Clock opStart = std::chrono::steady_clock::now();
    while (
        std::chrono::duration_cast<std::chrono::milliseconds>(opStart - start)
                .count() /
            timeSlice <
        i) {
      std::this_thread::sleep_for(std::chrono::milliseconds(timeSleep));
      opStart = std::chrono::steady_clock::now();
    }

    ReadOptions readOpt(readOption);
    if (snapshotP == SnapshotPolicy::SetAndGetSnapshotAtFirst ||
        snapshotP == SnapshotPolicy::SetAndGetSnapshotEveryWrite) {
      readOpt.snapshot = txn->GetSnapshot();
    }

    std::stringstream ss;
    if (his.operation.op == Operator::Put) {
      s = txn->Put(his.operation.key, his.operation.value);
      ss << "Put (" << his.operation.key << "," << his.operation.value
         << "): " << s.ToString();
      if (snapshotP == SnapshotPolicy::SetAndGetSnapshotEveryWrite) {
        txn->SetSnapshot();
      }
    } else if (his.operation.op == Operator::WritePredicate) {
      Iterator *iter = txn->GetIterator(readOpt);
      assert(iter);
      iter->SeekToFirst();
      ss << "WritePredicate: ";
      bool writeHappened = false;
      while (iter->Valid()) {
        std::string key = iter->key().ToString();
        std::string value = iter->value().ToString();
        if (his.operation.pred) {
          if (his.operation.pred(key, value)) {
            std::string newValue = his.operation.write(key, value);
            s = txn->Put(key, newValue);
            ss << "[" << key << "," << value << "," << newValue << ":"
               << s.ToString() << "] ";
            writeHappened = true;
          }
        } else {
          std::string newValue = his.operation.write(key, value);
          s = txn->Put(key, newValue);
          ss << "[" << key << "," << value << "," << newValue << ":"
             << s.ToString() << "] ";
          writeHappened = true;
        }
        iter->Next();
      }
      if (writeHappened &&
          snapshotP == SnapshotPolicy::SetAndGetSnapshotEveryWrite) {
        txn->SetSnapshot();
      }
    } else if (his.operation.op == Operator::Delete) {
      s = txn->Delete(his.operation.key);
      ss << "Delete " << his.operation.key << ": " << s.ToString();
      if (snapshotP == SnapshotPolicy::SetAndGetSnapshotEveryWrite) {
        txn->SetSnapshot();
      }
    } else if (his.operation.op == Operator::DeletePredicate) {
      Iterator *iter = txn->GetIterator(readOpt);
      assert(iter);
      iter->SeekToFirst();
      ss << "DeletePredicate: ";
      bool writeHappened = false;
      while (iter->Valid()) {
        std::string key = iter->key().ToString();
        std::string value = iter->value().ToString();
        if (his.operation.pred(key, value)) {
          s = txn->Delete(key);
          ss << "[" << key << "," << value << "," << s.ToString() << "] ";
          writeHappened = true;
        }
        iter->Next();
      }
      if (writeHappened &&
          snapshotP == SnapshotPolicy::SetAndGetSnapshotEveryWrite) {
        txn->SetSnapshot();
      }
    } else if (his.operation.op == Operator::GetForUpdate) {
      std::string value;
      s = txn->GetForUpdate(readOpt, his.operation.key, &value);
      ss << "GetForUpdate (" << his.operation.key << "," << value
         << "): " << s.ToString();
    } else if (his.operation.op == Operator::Get) {
      std::string value;
      s = txn->GetForUpdate(readOpt, his.operation.key, &value);
      ss << "Get (" << his.operation.key << "," << value
         << "): " << s.ToString();
    } else if (his.operation.op == Operator::FullScan) {
      std::string value;
      Iterator *iter = txn->GetIterator(readOpt);
      assert(iter);
      iter->SeekToFirst();
      ss << "Scan: ";
      while (iter->Valid()) {
        if (his.operation.pred) {
          if (his.operation.pred(iter->key().ToString(),
                                 iter->value().ToString())) {
            ss << "[" << iter->key().ToString() << ","
               << iter->value().ToString() << "] ";
          }
        } else {
          ss << "[" << iter->key().ToString() << "," << iter->value().ToString()
             << "] ";
        }
        iter->Next();
      }
    } else if (his.operation.op == Operator::Commit) {
      s = txn->Commit();
      ss << "Commit: " << s.ToString();
    } else if (his.operation.op == Operator::Rollback) {
      s = txn->Rollback();
      ss << "Rollback: " << s.ToString();
    }
    txnHis[i].result = ss.str();

    Clock opEnd = std::chrono::steady_clock::now();
    long sliceCnt =
        std::chrono::duration_cast<std::chrono::milliseconds>(opEnd - opStart)
            .count() /
        timeSlice;
    for (unsigned j = 1; j <= sliceCnt; j++) {
      txnHis[i + j].result = "Blocked";
    }
  }
  delete txn;
}

std::map<TxnRole, History> ExecuteHistory(TransactionDB *txnDB,
                                          const WriteOptions &writeOption,
                                          const TransactionOptions &txnOption,
                                          const ReadOptions &readOption,
                                          SnapshotPolicy snapshotP,
                                          History &history) {
  std::map<TxnRole, History> txnHistories;

  std::set<TxnRole> roles;
  for (const auto &his : history) {
    roles.insert(his.role);
  }

  for (TxnRole role : roles) {
    txnHistories[role] = history;
  }

  std::vector<std::thread> txns;
  Clock start = std::chrono::steady_clock::now();
  for (TxnRole role : roles) {
    std::thread txn(TxnExecute, txnDB, writeOption, txnOption, readOption,
                    snapshotP, std::ref(history), role, start,
                    std::ref(txnHistories));
    txns.push_back(std::move(txn));
  }
  for (auto &txn : txns) {
    txn.join();
  }

  return txnHistories;
}

void PrintTxnHistory(const std::map<TxnRole, History> &txnHistories) {
  const int width = 50;

  for (const auto &iter : txnHistories) {
    std::cout << std::left << std::setw(width) << TxnRoleNames.at(iter.first);
  }
  std::cout << std::endl;

  unsigned hisLen = txnHistories.begin()->second.size();
  for (unsigned i = 0; i < hisLen; i++) {
    for (const auto &iter : txnHistories) {
      std::cout << std::left << std::setw(width) << iter.second[i].result;
    }
    std::cout << std::endl;
  }
}

int main(int argc, char *argv[]) {
  History G0 = {
      TxnOperation{TxnRole::Txn1, Operator::Put, "1", "11"},
      TxnOperation{TxnRole::Txn2, Operator::Put, "1", "12"},
      TxnOperation{TxnRole::Txn1, Operator::Put, "2", "21"},
      TxnOperation{TxnRole::Txn1, Operator::Commit},
      TxnOperation{TxnRole::Txn1, Operator::FullScan},
      TxnOperation{TxnRole::Txn2, Operator::Put, "2", "22"},
      TxnOperation{TxnRole::Txn2, Operator::Commit},
      TxnOperation{TxnRole::Observer, Operator::FullScan},
  };

  History G1a = {
      {TxnRole::Txn1, Operator::Put, "1", "101"},
      {TxnRole::Txn2, Operator::FullScan},
      {TxnRole::Txn1, Operator::Rollback},
      {TxnRole::Txn2, Operator::FullScan},
      {TxnRole::Txn2, Operator::Commit},
  };

  History G1b = {
      {TxnRole::Txn1, Operator::Put, "1", "101"},
      {TxnRole::Txn2, Operator::FullScan},
      {TxnRole::Txn1, Operator::Put, "1", "11"},
      {TxnRole::Txn1, Operator::Commit},
      {TxnRole::Txn2, Operator::FullScan},
      {TxnRole::Txn2, Operator::Commit},
  };

  History G1c = {
      {TxnRole::Txn1, Operator::Put, "1", "101"},
      {TxnRole::Txn2, Operator::Put, "2", "22"},
      {TxnRole::Txn1, Operator::Put, "1", "11"},
      {TxnRole::Txn2, Operator::FullScan},
      {TxnRole::Txn1, Operator::FullScan},
      {TxnRole::Txn1, Operator::Commit},
      {TxnRole::Txn2, Operator::Commit},
  };

  History OTV = {
      {TxnRole::Txn1, Operator::Put, "1", "11"},
      {TxnRole::Txn2, Operator::Put, "2", "19"},
      {TxnRole::Txn2, Operator::Put, "1", "12"},
      {TxnRole::Txn1, Operator::Commit},
      {TxnRole::Observer, Operator::FullScan},
      {TxnRole::Txn2, Operator::Put, "2", "18"},
      {TxnRole::Txn1, Operator::FullScan},
      {TxnRole::Observer, Operator::Commit},
      {TxnRole::Txn2, Operator::Commit},
  };

  History PMPR = {
      {TxnRole::Txn1, Operator::FullScan,
       [](const std::string &key, const std::string &value) {
         return value == "30";
       }},
      {TxnRole::Txn2, Operator::Put, "3", "30"},
      {TxnRole::Txn2, Operator::Commit},
      {TxnRole::Txn1, Operator::FullScan,
       [](const std::string &key, const std::string &value) {
         return value == "30";
       }},
      {TxnRole::Txn1, Operator::Commit},
  };

  History PMPW = {
      {TxnRole::Txn1, Operator::WritePredicate, nullptr,
       [](const std::string &key, const std::string &value) {
         return std::to_string(std::stoi(value) + 10);
       }},
      {TxnRole::Txn2, Operator::FullScan,
       [](const std::string &key, const std::string &value) {
         return value == "20";
       }},
      {TxnRole::Txn2, Operator::DeletePredicate,
       [](const std::string &key, const std::string &value) {
         return value == "20";
       }},
      {TxnRole::Txn1, Operator::Rollback},
      {TxnRole::Txn2, Operator::Commit},
  };

  History PMP2 = {
      {TxnRole::Txn2, Operator::FullScan,
       [](const std::string &key, const std::string &value) {
         return value == "20";
       }},
      {TxnRole::Txn1, Operator::WritePredicate, nullptr,
       [](const std::string &key, const std::string &value) {
         return std::to_string(std::stoi(value) + 10);
       }},
      {TxnRole::Txn2, Operator::DeletePredicate,
       [](const std::string &key, const std::string &value) {
         return value == "20";
       }},
      {TxnRole::Txn1, Operator::Rollback},
      {TxnRole::Txn2, Operator::FullScan},
      {TxnRole::Txn2, Operator::Commit},
  };

  History P4 = {
      {TxnRole::Txn1, Operator::FullScan,
       [](const std::string &key, const std::string &value) {
         return key == "1";
       }},
      {TxnRole::Txn2, Operator::FullScan,
       [](const std::string &key, const std::string &value) {
         return key == "1";
       }},
      {TxnRole::Txn1, Operator::Put, "1", "11"},
      {TxnRole::Txn2, Operator::Put, "1", "11"},
      {TxnRole::Txn1, Operator::Commit},
      {TxnRole::Txn2, Operator::Commit},
  };

  History G_single = {
      {TxnRole::Txn1, Operator::Get, "1", nullptr},
      {TxnRole::Txn2, Operator::Get, "1", nullptr},
      {TxnRole::Txn2, Operator::Get, "2", nullptr},
      {TxnRole::Txn2, Operator::Put, "1", "12"},
      {TxnRole::Txn2, Operator::Put, "2", "18"},
      {TxnRole::Txn2, Operator::Commit},
      {TxnRole::Txn1, Operator::Get, "2", nullptr},
      {TxnRole::Txn1, Operator::Commit},
  };

  History G_single1 = {
      {TxnRole::Txn1, Operator::FullScan,
       [](const std::string &key, const std::string &value) {
         return std::stoi(value) % 5 == 0;
       }},
      {TxnRole::Txn2, Operator::WritePredicate,
       [](const std::string &key, const std::string &value) {
         return value == "10";
       },
       [](const std::string &key, const std::string &value) { return "12"; }},
      {TxnRole::Txn2, Operator::Commit},
      {TxnRole::Txn1, Operator::FullScan,
       [](const std::string &key, const std::string &value) {
         return std::stoi(value) % 3 == 0;
       }},
      {TxnRole::Txn1, Operator::Commit},
  };

  History G_single2 = {
      {TxnRole::Txn1, Operator::Get, "1", nullptr},
      {TxnRole::Txn2, Operator::FullScan},
      {TxnRole::Txn2, Operator::Put, "1", "12"},
      {TxnRole::Txn2, Operator::Put, "2", "18"},
      {TxnRole::Txn2, Operator::Commit},
      {TxnRole::Txn1, Operator::DeletePredicate,
       [](const std::string &key, const std::string &value) {
         return value == "20";
       }},
      {TxnRole::Txn1, Operator::Get, "2", nullptr},
      {TxnRole::Txn1, Operator::Commit},
  };

  History G2_item = {
      {TxnRole::Txn1, Operator::FullScan,
       [](const std::string &key, const std::string &value) {
         return key == "1" or key == "2";
       }},
      {TxnRole::Txn2, Operator::FullScan,
       [](const std::string &key, const std::string &value) {
         return key == "1" or key == "2";
       }},
      {TxnRole::Txn1, Operator::Put, "1", "11"},
      {TxnRole::Txn2, Operator::Put, "2", "21"},
      {TxnRole::Txn1, Operator::Commit},
      {TxnRole::Txn2, Operator::Commit},
  };

  History G2 = {
      {TxnRole::Txn1, Operator::FullScan,
       [](const std::string &key, const std::string &value) {
         return std::stoi(value) % 3 == 0;
       }},
      {TxnRole::Txn1, Operator::FullScan,
       [](const std::string &key, const std::string &value) {
         return std::stoi(value) % 3 == 0;
       }},
      {TxnRole::Txn1, Operator::Put, "3", "30"},
      {TxnRole::Txn2, Operator::Put, "4", "42"},
      {TxnRole::Txn1, Operator::Commit},
      {TxnRole::Txn2, Operator::Commit},
      {TxnRole::Observer, Operator::FullScan,
       [](const std::string &key, const std::string &value) {
         return std::stoi(value) % 3 == 0;
       }},
  };

  std::map<std::string, std::pair<const char *, History>> histories = {
      {"G0", {"G0 Write Cycles", G0}},
      {"G1a", {"G1a Aborted Reads", G1a}},
      {"G1b", {"G1b Intermediate Reads", G1b}},
      {"G1c", {"G1c Circular Information Flow", G1c}},
      {"OTV", {"OTV Observed Transaction Vanished", OTV}},
      {"PMPR", {"PMP predicate many preceders for read predicate", PMPR}},
      {"PMPW", {"PMP predicate many preceders for write predicate", PMPW}},
      {"PMP2", {"PMP predicate many preceders for write predicate", PMP2}},
      {"P4", {"P4 lost update", P4}},
      {"G-single", {"G-single read skew", G_single}},
      {"G-single1",
       {"G-single read skew with predicate dependencies", G_single1}},
      {"G-single2", {"G-single read skew with write predicate", G_single2}},
      {"G2-item", {"G2-item write skew", G2_item}},
      {"G2", {"G2 Anti dependency cycles", G2}},
  };

  if (argc != 4) {
    std::cout << "xxx history snapshot_policy write_policy" << std::endl;
    exit(1);
  }

  if (histories.find(argv[1]) == histories.end()) {
    std::cout << "history " << argv[1] << " not found" << std::endl;
    exit(1);
  }

  char *hisName = argv[1];
  SnapshotPolicy snapshotP = static_cast<SnapshotPolicy>(std::stoi(argv[2]));

  std::map<std::string, TxnDBWritePolicy> write_policies{
      {"write_committed", TxnDBWritePolicy::WRITE_COMMITTED},
      {"write_prepared", TxnDBWritePolicy::WRITE_PREPARED},
      {"write_unprepared", TxnDBWritePolicy::WRITE_UNPREPARED},
      {"gaussdb", TxnDBWritePolicy::GAUSSDB},
  };

  char *write_policy_name = argv[3];
  auto iter = write_policies.find(write_policy_name);
  if (iter == write_policies.end()) {
    std::cout << "write_policy " << write_policy_name << " not valid"
              << std::endl;
    exit(1);
  }

  // open DB
  Options options;
  TransactionDBOptions txn_db_options;
  options.create_if_missing = true;
  txn_db_options.transaction_lock_timeout = 60000;
  txn_db_options.write_policy = iter->second;
  TransactionDB *txn_db;

  Status s = TransactionDB::Open(options, txn_db_options, kDBPath, &txn_db);
  assert(s.ok());

  WriteOptions write_options;
  ReadOptions read_options;
  TransactionOptions txn_options;
  txn_options.deadlock_detect = true;
  std::string value;

  //
  // prepare data
  // (1, 10) (2, 20)
  //
  Transaction *txn = txn_db->BeginTransaction(write_options);
  s = txn->Put("1", "10");
  std::cout << s.ToString() << std::endl;
  s = txn->Put("2", "20");
  assert(s.ok());
  s = txn->Commit();
  assert(s.ok());

  std::cout << SnapshotPolicyNames.at(snapshotP) << std::endl;

  std::cout << "Origin Data: ";
  rocksdb::Iterator *read_iter = txn->GetIterator(read_options);
  read_iter->SeekToFirst();
  while (read_iter->Valid()) {
    std::cout << "[" << read_iter->key().ToString() << ","
              << read_iter->value().ToString() << "] ";
    read_iter->Next();
  }
  std::cout << std::endl;
  delete read_iter;
  delete txn;

  std::string hisDesc;
  History his;
  std::tie(hisDesc, his) = histories.at(hisName);

  std::cout << hisDesc << std::endl;

  auto txnHis = ExecuteHistory(txn_db, write_options, txn_options, read_options,
                               snapshotP, his);
  PrintTxnHistory(txnHis);

  delete txn_db;
  ROCKSDB_NAMESPACE::DestroyDB(kDBPath, options);

  return 0;
}

#pragma GCC diagnostic pop 