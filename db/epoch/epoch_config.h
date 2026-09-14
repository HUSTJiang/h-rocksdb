#pragma once

#include <cstdint>
#include <string>

#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {
class Comparator;
struct EpochSlabOptions;
namespace epoch {

constexpr uint16_t kEpochConfigSchema = 1;

Status EncodeEpochConfig(uint32_t cf_id, const EpochSlabOptions& options,
                         const Comparator& comparator, std::string* output);
Status ValidateEpochConfig(const std::string& encoded, uint32_t cf_id,
                           const EpochSlabOptions& options,
                           const Comparator& comparator);

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE
