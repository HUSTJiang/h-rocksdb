#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "rocksdb/env.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "util/hash_filter_file_format.h"
#include "util/hash_filter_types.h"

namespace ROCKSDB_NAMESPACE {

class HashFilterMmapStore {
 public:
  struct MappedGeneration {
    uint64_t generation = 0;
    HashFilterFileFormat::Header header;
    std::vector<HashFilterFileFormat::PartitionEntry> partition_entries;
    Slice payload;
    std::unique_ptr<MemoryMappedFileBuffer> mmap_buffer;

    ~MappedGeneration();
  };

  HashFilterMmapStore(Env* env, std::string base_dir)
      : env_(env), base_dir_(std::move(base_dir)) {}

  Status Init() const;

  Status PublishGeneration(
      uint64_t generation,
      const std::vector<HashFilterFileFormat::PartitionEntry>& partition_entries,
      const Slice& payload) const;

  Status PublishPartitionSnapshots(
      uint64_t generation,
      const std::vector<HashFilterPartitionSnapshot>& partition_snapshots) const;

  Status OpenGeneration(uint64_t generation,
                        std::unique_ptr<MappedGeneration>* mapped) const;

 private:
  Status BuildGeneration(
      const std::vector<HashFilterPartitionSnapshot>& partition_snapshots,
      std::vector<HashFilterFileFormat::PartitionEntry>* partition_entries,
      std::string* payload) const;

  std::string GenerationFilePath(uint64_t generation) const;
  std::string TemporaryGenerationFilePath(uint64_t generation) const;

  Env* env_;
  std::string base_dir_;
};

}  // namespace ROCKSDB_NAMESPACE
