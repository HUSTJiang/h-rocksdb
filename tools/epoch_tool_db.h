// Copyright (c) 2011-present, Facebook, Inc. All rights reserved.
#pragma once

#include <memory>
#include <vector>

#include "rocksdb/db.h"
#include "rocksdb/options.h"
#include "rocksdb/route_read_table.h"
#include "rocksdb/utilities/stackable_db.h"

namespace ROCKSDB_NAMESPACE {
namespace epoch_tools {

// Tool-local owner: implicit operations target the managed index CF. Handles
// are released before StackableDB destroys its DB. No borrowed handle escapes.
class IndexDB final : public StackableDB {
 public:
  IndexDB(DB* db, std::vector<ColumnFamilyHandle*> handles)
      : StackableDB(db), handles_(std::move(handles)), index_(handles_[1]) {}
  ~IndexDB() override { ReleaseHandles(); }
  Status Close() override {
    // Handle destruction uses live ColumnFamilyData and DB bookkeeping.
    // Explicit Close must release handles before DBImpl tears those down.
    ReleaseHandles();
    return db_->Close();
  }
  using StackableDB::Put;
  using StackableDB::Get;
  using StackableDB::Delete;
  using StackableDB::MultiGet;
  using StackableDB::Flush;
  using StackableDB::NewIterator;
  ColumnFamilyHandle* DefaultColumnFamily() const override { return index_; }
  Status Put(const WriteOptions& o, const Slice& k, const Slice& v) override {
    return db_->Put(o, index_, k, v);
  }
  Status Get(const ReadOptions& o, const Slice& k, std::string* v) override {
    return db_->Get(o, index_, k, v);
  }
  Status Delete(const WriteOptions& o, const Slice& k) override {
    return db_->Delete(o, index_, k);
  }
  std::vector<Status> MultiGet(const ReadOptions& o, const std::vector<Slice>& k,
                              std::vector<std::string>* v) override {
    return db_->MultiGet(o, std::vector<ColumnFamilyHandle*>(k.size(), index_), k, v);
  }
  Status Flush(const FlushOptions& o) override { return db_->Flush(o, index_); }
  Iterator* NewIterator(const ReadOptions& o) override {
    return db_->NewIterator(o, index_);
  }
 private:
  void ReleaseHandles() {
    for (auto* handle : handles_) delete handle;
    handles_.clear();
    index_ = nullptr;
  }
  std::vector<ColumnFamilyHandle*> handles_;
  ColumnFamilyHandle* index_;
};

inline Status Open(const Options& input, const std::string& path, DB** result) {
  *result = nullptr;
  if (!input.epoch_slab_options.enable_epoch_system ||
      !input.table_factory->GetOptions<RouteReadTableOptions>())
    return Status::InvalidArgument("Epoch tool requires new Route reader");
  Options options(input);
  options.create_missing_column_families = input.create_if_missing;
  ColumnFamilyOptions ordinary(input);
  ordinary.table_factory.reset(NewBlockBasedTableFactory());
  std::vector<ColumnFamilyDescriptor> descriptors{
      {kDefaultColumnFamilyName, ordinary}, {"index", ColumnFamilyOptions(input)}};
  std::vector<ColumnFamilyHandle*> handles;
  DB* raw = nullptr;
  Status s = DB::Open(options, path, descriptors, &handles, &raw);
  if (!s.ok()) {
    for (auto* handle : handles) delete handle;
    delete raw;
    return s;
  }
  *result = new IndexDB(raw, std::move(handles));
  return Status::OK();
}

}  // namespace epoch_tools
}  // namespace ROCKSDB_NAMESPACE
