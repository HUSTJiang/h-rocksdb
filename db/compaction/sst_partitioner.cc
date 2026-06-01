//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
//

#include "rocksdb/sst_partitioner.h"

#include <algorithm>

#include "rocksdb/utilities/customizable_util.h"
#include "rocksdb/utilities/object_registry.h"
#include "rocksdb/utilities/options_type.h"
#include "util/hash_key_adapter.h"
#include "util/hash_tree_routing.h"

namespace ROCKSDB_NAMESPACE {
static std::unordered_map<std::string, OptionTypeInfo>
    sst_fixed_prefix_type_info = {
        {"length",
         {0, OptionType::kSizeT, OptionVerificationType::kNormal,
          OptionTypeFlags::kNone}},
};

SstPartitionerFixedPrefixFactory::SstPartitionerFixedPrefixFactory(size_t len)
    : len_(len) {
  RegisterOptions("Length", &len_, &sst_fixed_prefix_type_info);
}

PartitionerResult SstPartitionerFixedPrefix::ShouldPartition(
    const PartitionerRequest& request) {
  Slice last_key_fixed(*request.prev_user_key);
  if (last_key_fixed.size() > len_) {
    last_key_fixed.size_ = len_;
  }
  Slice current_key_fixed(*request.current_user_key);
  if (current_key_fixed.size() > len_) {
    current_key_fixed.size_ = len_;
  }
  return last_key_fixed.compare(current_key_fixed) != 0 ? kRequired
                                                        : kNotRequired;
}

bool SstPartitionerFixedPrefix::CanDoTrivialMove(
    const Slice& smallest_user_key, const Slice& largest_user_key) {
  return ShouldPartition(PartitionerRequest(smallest_user_key, largest_user_key,
                                            0)) == kNotRequired;
}

std::unique_ptr<SstPartitioner>
SstPartitionerFixedPrefixFactory::CreatePartitioner(
    const SstPartitioner::Context& /* context */) const {
  return std::unique_ptr<SstPartitioner>(new SstPartitionerFixedPrefix(len_));
}

std::shared_ptr<SstPartitionerFactory> NewSstPartitionerFixedPrefixFactory(
    size_t prefix_len) {
  return std::make_shared<SstPartitionerFixedPrefixFactory>(prefix_len);
}

// SstPartitionerHashPrefix implementation
SstPartitionerHashPrefix::SstPartitionerHashPrefix(
    const uint32_t fanout, const uint32_t logical_output_level)
    : fanout_(fanout), output_level_(logical_output_level) {}

PartitionerResult SstPartitionerHashPrefix::ShouldPartition(
    const PartitionerRequest& request) {
  // Keys must be hash-prefixed (4-byte big-endian hash prefix)
  assert(request.prev_user_key->size() >= HashKeyAdapter::kPrefixLen &&
         request.current_user_key->size() >= HashKeyAdapter::kPrefixLen);

  const uint32_t prev_partition = HashTreeRouting::GlobalPartitionIndex(
      fanout_, output_level_,
      HashKeyAdapter::ExtractHashValue(*request.prev_user_key));
  const uint32_t curr_partition = HashTreeRouting::GlobalPartitionIndex(
      fanout_, output_level_,
      HashKeyAdapter::ExtractHashValue(*request.current_user_key));

  // Partition boundary crossed if partition IDs differ
  return prev_partition == curr_partition ? kNotRequired : kRequired;
}

bool SstPartitionerHashPrefix::CanDoTrivialMove(const Slice& smallest_user_key,
                                                const Slice& largest_user_key) {
  return ShouldPartition(PartitionerRequest(smallest_user_key, largest_user_key,
                                            0)) == kNotRequired;
}

// SstPartitionerHashPrefixFactory implementation
SstPartitionerHashPrefixFactory::SstPartitionerHashPrefixFactory(
    const uint32_t fanout)
    : fanout_(fanout) {}

std::unique_ptr<SstPartitioner>
SstPartitionerHashPrefixFactory::CreatePartitioner(
    const SstPartitioner::Context& ctx) const {
  return std::unique_ptr<SstPartitioner>(
      new SstPartitionerHashPrefix(fanout_, ctx.logical_output_level));
}

std::shared_ptr<SstPartitionerFactory> NewSstPartitionerHashPrefixFactory(
    uint32_t fanout) {
  return std::make_shared<SstPartitionerHashPrefixFactory>(fanout);
}

namespace {
static int RegisterSstPartitionerFactories(ObjectLibrary& library,
                                           const std::string& /*arg*/) {
  library.AddFactory<SstPartitionerFactory>(
      SstPartitionerFixedPrefixFactory::kClassName(),
      [](const std::string& /*uri*/,
         std::unique_ptr<SstPartitionerFactory>* guard,
         std::string* /* errmsg */) {
        guard->reset(new SstPartitionerFixedPrefixFactory(0));
        return guard->get();
      });

  library.AddFactory<SstPartitionerFactory>(
      SstPartitionerHashPrefixFactory::kClassName(),
      [](const std::string& /*uri*/,
         std::unique_ptr<SstPartitionerFactory>* guard,
         std::string* /* errmsg */) {
        guard->reset(new SstPartitionerHashPrefixFactory(0));
        return guard->get();
      });
  return 2;
}
}  // namespace

Status SstPartitionerFactory::CreateFromString(
    const ConfigOptions& options, const std::string& value,
    std::shared_ptr<SstPartitionerFactory>* result) {
  static std::once_flag once;
  std::call_once(once, [&]() {
    RegisterSstPartitionerFactories(*(ObjectLibrary::Default().get()), "");
  });
  return LoadSharedObject<SstPartitionerFactory>(options, value, result);
}
}  // namespace ROCKSDB_NAMESPACE
