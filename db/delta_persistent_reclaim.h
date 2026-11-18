// Copyright (c) 2026. Licensed under Apache 2.0 / GPLv2.
#pragma once

#include <algorithm>
#include <array>
#include <cstring>
#include <memory>
#include <vector>

#include "db/column_family.h"
#include "db/delta_memtable_reclaim.h"
#include "db/table_cache.h"
#include "db/version_set.h"
#include "table/internal_iterator.h"

namespace ROCKSDB_NAMESPACE {

// One immutable Version owns every source for this job. Open only overlapping
// consume files, reuse their lookup/page cursors across a CU, and never inject
// deletes into the DATA stream. The overlay remains installed until all its
// older DATA dependencies are gone. An I/O error aborts the output job.
class DeltaPersistentReclaim {
 public:
  struct SourceFile {
    int level;
    FileMetaData* meta;
  };
  DeltaPersistentReclaim(Version* version, const FileOptions& file_options,
                         const MutableCFOptions& options,
                         const std::vector<SequenceNumber>& snapshots,
                         const SnapshotChecker* checker, SequenceNumber frontier,
                         const std::vector<SourceFile>* fixed_sources = nullptr,
                         Env::IOPriority priority = Env::IO_LOW)
      : version_(version), file_options_(file_options), options_(options),
        snapshots_(snapshots), checker_(checker), frontier_(frontier),
        through_(frontier) {
    if (!snapshots.empty()) {
      const auto oldest = *std::min_element(snapshots.begin(), snapshots.end());
      through_ = oldest == 0 ? 0 : std::min(through_, oldest - 1);
    }
    if (fixed_sources) {
      // Retirement owns precisely this set through VersionEdit installation.
      // Do not borrow a concurrently compacted overlay merely because the
      // old Version still keeps its bytes alive.
      for (const auto& source : *fixed_sources)
        sources_.push_back({source.meta, source.level, nullptr});
    } else {
      auto* storage = version->storage_info();
      for (int level = 0; level < storage->num_non_empty_levels(); ++level) {
        for (auto* file : storage->LevelFiles(level)) {
          if (file->delta_role == DeltaFileRole::kConsume)
            sources_.push_back({file, level, nullptr});
        }
      }
    }
    std::sort(sources_.begin(), sources_.end(), [](const Source& a, const Source& b) {
      return a.meta->smallest.user_key().compare(b.meta->smallest.user_key()) < 0;
    });
    Slice largest;
    for (const auto& source : sources_) {
      if (largest.empty() || largest.compare(source.meta->largest.user_key()) < 0)
        largest = source.meta->largest.user_key();
      prefix_largest_.push_back(largest);
    }
    read_.total_order_seek = true;
    read_.fill_cache = false;
    read_.verify_checksums = true;
    read_.rate_limiter_priority = priority;
  }

  bool Drop(const Slice& user, SequenceNumber data) {
    if (user.size() != 28 || data >= through_ || !status_.ok()) return false;
    if (!has_cu_ || memcmp(cu_.data(), user.data(), cu_.size()) != 0) {
      memcpy(cu_.data(), user.data(), cu_.size());
      has_cu_ = true;
      candidates_.clear();
      // Prefix envelope includes every offset/event in this CU. The prefix
      // maximum skips old ranges without rescanning the whole file directory.
      std::array<char, 28> last;
      memcpy(last.data(), user.data(), 16);
      memset(last.data() + 16, 0xff, 12);
      const Slice first(cu_.data(), cu_.size()), end(last.data(), last.size());
      auto begin = std::lower_bound(prefix_largest_.begin(), prefix_largest_.end(),
          first, [](const Slice& a, const Slice& b) { return a.compare(b) < 0; });
      for (size_t n = size_t(begin - prefix_largest_.begin()); n < sources_.size(); ++n) {
        const auto* meta = sources_[n].meta;
        if (meta->smallest.user_key().compare(end) > 0) break;
        if (meta->largest.user_key().compare(first) >= 0) candidates_.push_back(n);
      }
    }
    for (size_t n : candidates_) {
      auto& source = sources_[n];
      if (source.meta->fd.largest_seqno <= data ||
          user.compare(source.meta->smallest.user_key()) < 0 ||
          user.compare(source.meta->largest.user_key()) > 0) continue;
      if (!source.cursor) {
        auto* cfd = version_->cfd();
        source.cursor.reset(cfd->table_cache()->NewIterator(
            read_, file_options_, cfd->internal_comparator(), *source.meta,
            nullptr, options_.prefix_extractor, nullptr, nullptr,
            TableReaderCaller::kCompaction, nullptr, false, source.level,
            MaxFileSizeForL0MetaPin(options_), nullptr, nullptr, false));
      }
      SequenceNumber consume = 0;
      bool found = false;
      status_ = source.cursor->GetLatestConsumeSequence(
          user, data, through_, &consume, &found);
      if (!status_.ok()) return false;
      if (found && DeltaCanReclaimSequence(consume, data, snapshots_, checker_, frontier_))
        return true;
    }
    return false;
  }
  Status status() const { return status_; }

 private:
  struct Source {
    FileMetaData* meta;
    int level;
    std::unique_ptr<InternalIterator> cursor;
  };
  Version* version_;
  const FileOptions& file_options_;
  const MutableCFOptions& options_;
  const std::vector<SequenceNumber>& snapshots_;
  const SnapshotChecker* checker_;
  SequenceNumber frontier_, through_;
  ReadOptions read_;
  std::vector<Source> sources_;
  std::vector<Slice> prefix_largest_;
  std::vector<size_t> candidates_;
  std::array<char, 16> cu_{};
  bool has_cu_ = false;
  Status status_;
};

}  // namespace ROCKSDB_NAMESPACE
