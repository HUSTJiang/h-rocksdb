// Copyright (c) 2026. Licensed under Apache 2.0 / GPLv2.
#pragma once

#include <algorithm>
#include <array>
#include <cstring>
#include <memory>
#include <vector>

#include "db/column_family.h"
#include "db/delta_data_directory.h"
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
    std::sort(sources_.begin(), sources_.end(),
              [](const Source& a, const Source& b) {
                const int order = a.meta->smallest.user_key().compare(
                    b.meta->smallest.user_key());
                return order == 0 ? a.meta->fd.GetNumber() < b.meta->fd.GetNumber()
                                  : order < 0;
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

  // Route with key/sequence envelopes; actual coverage is always proved
  // against decoded consume records. Remember the exact intersecting source
  // set for small overlaps, even when file numbers install out of order.
  bool FindFileSources(const FileMetaData& file,
                       std::vector<uint64_t>* ids) const {
    constexpr size_t kMaxCachedSources = 16;
    size_t matches = 0;
    VisitSources(file.smallest.user_key(), file.largest.user_key(),
                 [&](size_t index) {
                   const auto& descriptor = sources_[index].meta->fd;
                   if (descriptor.largest_seqno <= file.fd.smallest_seqno ||
                       descriptor.smallest_seqno > through_) {
                     return;
                   }
                   if (++matches <= kMaxCachedSources) {
                     ids->push_back(descriptor.GetNumber());
                   }
                 });
    if (matches > kMaxCachedSources) ids->clear();
    return matches != 0;
  }

  bool MayCoverSequence(SequenceNumber minimum) const {
    return minimum < through_ &&
           std::any_of(sources_.begin(), sources_.end(), [&](const auto& source) {
             return source.meta->fd.largest_seqno > minimum &&
                    source.meta->fd.smallest_seqno <= through_;
           });
  }

  bool Drop(const Slice& user, SequenceNumber data) {
    if (user.size() != 28 || data >= through_ || !status_.ok()) return false;
    RouteCu(user);
    for (size_t n : candidates_) {
      auto& source = sources_[n];
      if (source.meta->fd.largest_seqno <= data ||
          user.compare(source.meta->smallest.user_key()) < 0 ||
          user.compare(source.meta->largest.user_key()) > 0) continue;
      auto* cursor = OpenSource(source);
      SequenceNumber consume = 0;
      bool found = false;
      status_ = cursor->GetLatestConsumeSequence(
          user, data, through_, &consume, &found);
      if (!status_.ok()) return false;
      if (!found || consume <= data) continue;
      if (SafeConsume(consume)) return SafeData(data);
    }
    return false;
  }

  bool DropRun(const DeltaDataDirectory::Run& run) {
    if (run.count == 1) return Drop(run.FirstKey(), run.sequence);
    if (run.sequence >= through_ || !status_.ok() || !SafeData(run.sequence)) {
      return false;
    }
    RouteCu(run.FirstKey());
    const uint32_t first = run.FirstOffset();
    const uint32_t last = first + (run.count - 1);
    // Exact history reports the range containing this user key. Union spans
    // across pages and SSTs by proving the first offset after each covered
    // range. Affine histories currently expose one offset at a time.
    for (uint64_t offset = first; offset <= last;) {
      const auto key = run.KeyAt(static_cast<uint32_t>(offset));
      const Slice user(key.data(), key.size());
      uint64_t next = offset;
      for (size_t n : candidates_) {
        auto& source = sources_[n];
        if (source.meta->fd.largest_seqno <= run.sequence ||
            source.meta->fd.smallest_seqno > through_ ||
            user.compare(source.meta->smallest.user_key()) < 0 ||
            user.compare(source.meta->largest.user_key()) > 0) {
          continue;
        }
        bool found = false;
        status_ =
            OpenSource(source)->GetConsumeHistory(user, through_, &history_,
                                                  &found);
        if (!status_.ok()) return false;
        if (!found) continue;
        for (const auto& span : history_) {
          if (span.first <= offset && offset <= span.last &&
              span.sequence > run.sequence && span.sequence <= through_ &&
              memcmp(span.cu.data(), user.data(), span.cu.size()) == 0 &&
              memcmp(span.event.data(), user.data() + 20, span.event.size()) ==
                  0 &&
              SafeConsume(span.sequence)) {
            next = std::max(next, uint64_t(span.last) + 1);
          }
        }
        if (next > last) return true;
      }
      if (next == offset) return false;
      offset = next;
    }
    return true;
  }

  Status status() const { return status_; }

 private:
  void RouteCu(const Slice& user) {
    if (has_cu_ && memcmp(cu_.data(), user.data(), cu_.size()) == 0) return;
    memcpy(cu_.data(), user.data(), cu_.size());
    has_cu_ = true;
    candidates_.clear();
    // Prefix envelope includes every offset and event in this CU.
    std::array<char, 28> last;
    memcpy(last.data(), user.data(), cu_.size());
    memset(last.data() + cu_.size(), 0xff, last.size() - cu_.size());
    const Slice first(cu_.data(), cu_.size()), end(last.data(), last.size());
    VisitSources(first, end, [&](size_t i) { candidates_.push_back(i); });
  }

  template <typename Visitor>
  void VisitSources(const Slice& first, const Slice& last,
                    Visitor visit) const {
    const auto begin = std::lower_bound(
        prefix_largest_.begin(), prefix_largest_.end(), first,
        [](const Slice& a, const Slice& b) { return a.compare(b) < 0; });
    for (size_t i = size_t(begin - prefix_largest_.begin()); i < sources_.size();
         ++i) {
      const auto* file = sources_[i].meta;
      if (file->smallest.user_key().compare(last) > 0) break;
      if (file->largest.user_key().compare(first) >= 0) visit(i);
    }
  }

  struct Source {
    FileMetaData* meta;
    int level;
    std::unique_ptr<InternalIterator> cursor;
  };

  InternalIterator* OpenSource(Source& source) {
    if (!source.cursor) {
      auto* cfd = version_->cfd();
      source.cursor.reset(cfd->table_cache()->NewIterator(
          read_, file_options_, cfd->internal_comparator(), *source.meta,
          nullptr, options_.prefix_extractor, nullptr, nullptr,
          TableReaderCaller::kCompaction, nullptr, false, source.level,
          MaxFileSizeForL0MetaPin(options_), nullptr, nullptr, false));
    }
    return source.cursor.get();
  }

  bool SafeConsume(SequenceNumber consume) {
    if (consume == proven_consume_) return true;
    if (!DeltaConsumeSafeForReclaim(consume, snapshots_, checker_, frontier_)) {
      return false;
    }
    proven_consume_ = consume;
    return true;
  }

  bool SafeData(SequenceNumber data) {
    if (checker_ == nullptr || data == proven_data_) return true;
    if (checker_->GetKeyState(data, frontier_) !=
        KeyState::kCommittedAndInJobSnapshot) {
      return false;
    }
    proven_data_ = data;
    return true;
  }

  Version* version_;
  const FileOptions& file_options_;
  const MutableCFOptions& options_;
  const std::vector<SequenceNumber>& snapshots_;
  const SnapshotChecker* checker_;
  SequenceNumber frontier_, through_;
  // Only positive, terminal proofs are reusable under the pinned frontier.
  // Consecutive rows from one transaction often have the same sequence.
  SequenceNumber proven_consume_ = kMaxSequenceNumber;
  SequenceNumber proven_data_ = kMaxSequenceNumber;
  ReadOptions read_;
  std::vector<Source> sources_;
  std::vector<Slice> prefix_largest_;
  std::vector<size_t> candidates_;
  std::vector<MemTableRep::ConsumeSpan> history_;
  std::array<char, 16> cu_{};
  bool has_cu_ = false;
  Status status_;
};

}  // namespace ROCKSDB_NAMESPACE
