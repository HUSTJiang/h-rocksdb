//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
//
// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.
#include "table/block_based/binary_search_index_reader.h"

#include "table/block_based/block_cache.h"

namespace ROCKSDB_NAMESPACE {
bool BinarySearchIndexReader::GetPointBlock(const ReadOptions& /*read_options*/,
                                            const Slice& key, IndexValue* value,
                                            uint32_t* ordinal) {
  auto* block = static_cast<Block_kIndex*>(ResidentIndexBlock());
  const auto* rep = table()->get_rep();
  if (block == nullptr ||
      internal_comparator()->user_comparator()->timestamp_size() != 0 ||
      (index_has_first_key() && rep->get_global_seqno(BlockType::kIndex) !=
                                    kDisableGlobalSequenceNumber))
    return false;
  if (block->comparator_point_index() == nullptr) {
    block->BuildComparatorPointIndexOnce(
        internal_comparator()->user_comparator(), index_key_includes_seq(),
        index_value_is_full(), index_has_first_key(), true);
  }
  return block->GetPointBlock(key, internal_comparator()->user_comparator(),
                              index_key_includes_seq(), value, ordinal);
}

Status BinarySearchIndexReader::Create(
    const BlockBasedTable* table, const ReadOptions& ro,
    FilePrefetchBuffer* prefetch_buffer, bool use_cache, bool prefetch,
    bool pin, BlockCacheLookupContext* lookup_context,
    std::unique_ptr<IndexReader>* index_reader) {
  assert(table != nullptr);
  assert(table->get_rep());
  assert(!pin || prefetch);
  assert(index_reader != nullptr);

  CachableEntry<Block> index_block;
  if (prefetch || !use_cache) {
    const Status s =
        ReadIndexBlock(table, prefetch_buffer, ro, use_cache,
                       /*get_context=*/nullptr, lookup_context, &index_block);
    if (!s.ok()) {
      return s;
    }

    if (use_cache && !pin) {
      index_block.Reset();
    }
  }

  index_reader->reset(
      new BinarySearchIndexReader(table, std::move(index_block)));

  return Status::OK();
}

InternalIteratorBase<IndexValue>* BinarySearchIndexReader::NewIterator(
    const ReadOptions& read_options, bool /* disable_prefix_seek */,
    IndexBlockIter* iter, GetContext* get_context,
    BlockCacheLookupContext* lookup_context) {
  const BlockBasedTable::Rep* rep = table()->get_rep();
  const bool no_io = (read_options.read_tier == kBlockCacheTier);
  CachableEntry<Block> index_block;
  const Status s =
      GetOrReadIndexBlock(no_io, read_options,
                          get_context, lookup_context, &index_block);
  if (!s.ok()) {
    if (iter != nullptr) {
      iter->Invalidate(s);
      return iter;
    }

    return NewErrorInternalIterator<IndexValue>(s);
  }

  Statistics* kNullStats = nullptr;
  // We don't return pinned data from index blocks, so no need
  // to set `block_contents_pinned`.
  auto it = index_block.GetValue()->NewIndexIterator(
      internal_comparator()->user_comparator(),
      rep->get_global_seqno(BlockType::kIndex), iter, kNullStats, true,
      index_has_first_key(), index_key_includes_seq(), index_value_is_full());
  if (get_context != nullptr && read_options.snapshot == nullptr &&
      rep->table_options.enable_point_block_index) {
    auto* parsed_index =
        static_cast<Block_kIndex*>(index_block.GetValue());
    const auto* directory = parsed_index->comparator_point_index();
    if (directory == nullptr) {
      parsed_index->BuildComparatorPointIndexOnce(
          internal_comparator()->user_comparator(), index_key_includes_seq(),
          index_value_is_full(), index_has_first_key(), !cache_index_blocks());
      directory = parsed_index->comparator_point_index();
    }
    it->SetComparatorPointIndex(directory);
  } else if (get_context == nullptr && read_options.snapshot == nullptr &&
             rep->table_options.enable_point_block_index &&
             read_options.iterate_lower_bound != nullptr &&
             read_options.iterate_upper_bound != nullptr &&
             lookup_context != nullptr &&
             lookup_context->caller == TableReaderCaller::kUserIterator &&
             rep->table_properties != nullptr &&
             (rep->table_properties->column_family_name == "index" ||
              rep->table_properties->column_family_name == "cudesc") &&
             internal_comparator()->user_comparator()->timestamp_size() == 0) {
    // Borrow only. An index-only insert workload must not start constructing
    // point directories on its first uniqueness check. TransferTo below pins
    // the owning INDEX for the entire lifetime of this iterator.
    const auto* directory = static_cast<Block_kIndex*>(index_block.GetValue())
                                ->comparator_point_index();
    if (directory != nullptr) {
      it->SetComparatorPointIndex(directory);
      TEST_SYNC_POINT("IndexIterator::BorrowDirectory");
    }
  }

  assert(it != nullptr);
  index_block.TransferTo(it);

  return it;
}
}  // namespace ROCKSDB_NAMESPACE
