#include "util/hash_filter_mmap_store.h"

#include <utility>

namespace ROCKSDB_NAMESPACE {

HashFilterMmapStore::MappedGeneration::~MappedGeneration() {
  if (mmap_buffer != nullptr) {
    mmap_buffer.reset();
  }
}

Status HashFilterMmapStore::Init() const {
  if (env_ == nullptr) {
    return Status::InvalidArgument("env is null");
  }
  return env_->CreateDirIfMissing(base_dir_);
}

Status HashFilterMmapStore::PublishGeneration(
    const uint64_t generation,
    const std::vector<HashFilterFileFormat::PartitionEntry>& partition_entries,
    const Slice& payload) const {
  if (env_ == nullptr) {
    return Status::InvalidArgument("env is null");
  }

  Status s = Init();
  if (!s.ok()) {
    return s;
  }

  HashFilterFileFormat::Header header;
  header.generation = generation;

  std::string file_image;
  s = HashFilterFileFormat::Encode(header, partition_entries, payload,
                                   &file_image);
  if (!s.ok()) {
    return s;
  }

  const std::string tmp_file = TemporaryGenerationFilePath(generation);
  const std::string final_file = GenerationFilePath(generation);

  s = WriteStringToFile(env_, Slice(file_image), tmp_file, true);
  if (!s.ok()) {
    return s;
  }

  s = env_->RenameFile(tmp_file, final_file);
  if (!s.ok()) {
    env_->DeleteFile(tmp_file).PermitUncheckedError();
    return s;
  }
  return Status::OK();
}

Status HashFilterMmapStore::PublishPartitionSnapshots(
    const uint64_t generation,
    const std::vector<HashFilterPartitionSnapshot>& partition_snapshots) const {
  if (env_ == nullptr) {
    return Status::InvalidArgument("env is null");
  }

  std::vector<HashFilterFileFormat::PartitionEntry> partition_entries;
  std::string payload;
  Status s =
      BuildGeneration(partition_snapshots, &partition_entries, &payload);
  if (!s.ok()) {
    return s;
  }

  return PublishGeneration(generation, partition_entries, Slice(payload));
}

Status HashFilterMmapStore::BuildGeneration(
    const std::vector<HashFilterPartitionSnapshot>& partition_snapshots,
    std::vector<HashFilterFileFormat::PartitionEntry>* partition_entries,
    std::string* payload) const {
  if (partition_entries == nullptr) {
    return Status::InvalidArgument("partition entries output is null");
  }
  if (payload == nullptr) {
    return Status::InvalidArgument("payload output is null");
  }
  partition_entries->clear();
  partition_entries->reserve(partition_snapshots.size());
  payload->clear();
  payload->reserve(partition_snapshots.size() * 64);

  size_t offset = 0;
  for (const auto& partition_snapshot : partition_snapshots) {
    HashFilterFileFormat::PartitionEntry entry;
    entry.partition_id = partition_snapshot.partition_id;
    if (partition_snapshot.bucket_miss_bits) {
      if (partition_snapshot.unavailable) {
        return Status::InvalidArgument(
            "bucket miss bitmap entry cannot be marked unavailable");
      }
      entry.flags = HashFilterFileFormat::kPartitionEntryFlagBucketMissBits;
      entry.offset = offset;
      entry.length = partition_snapshot.snapshot.size();
      entry.checksum =
          HashFilterFileFormat::ComputeChecksum(partition_snapshot.snapshot);
      partition_entries->push_back(entry);
      payload->append(partition_snapshot.snapshot.data(),
                      partition_snapshot.snapshot.size());
      offset += partition_snapshot.snapshot.size();
      continue;
    }
    if (partition_snapshot.unavailable) {
      entry.flags = HashFilterFileFormat::kPartitionEntryFlagUnavailable;
      entry.offset = 0;
      entry.length = 0;
      entry.checksum = 0;
      partition_entries->push_back(entry);
      continue;
    }

    entry.flags = 0;
    entry.offset = offset;
    entry.length = partition_snapshot.snapshot.size();
    entry.checksum =
        HashFilterFileFormat::ComputeChecksum(partition_snapshot.snapshot);
    partition_entries->push_back(entry);
    payload->append(partition_snapshot.snapshot.data(),
                    partition_snapshot.snapshot.size());
    offset += partition_snapshot.snapshot.size();
  }
  return Status::OK();
}

Status HashFilterMmapStore::OpenGeneration(
    const uint64_t generation,
    std::unique_ptr<MappedGeneration>* mapped) const {
  if (env_ == nullptr) {
    return Status::InvalidArgument("env is null");
  }
  if (mapped == nullptr) {
    return Status::InvalidArgument("mapped output is null");
  }
  mapped->reset();

  std::unique_ptr<MemoryMappedFileBuffer> mmap_buffer;
  const std::string file_path = GenerationFilePath(generation);
  Status exists_status = env_->FileExists(file_path);
  if (exists_status.IsNotFound()) {
    return exists_status;
  }
  if (!exists_status.ok()) {
    return exists_status;
  }
  Status s = env_->NewMemoryMappedFileBuffer(file_path, &mmap_buffer);
  if (!s.ok()) {
    return s;
  }

  const Slice file_image(
      reinterpret_cast<const char*>(mmap_buffer->GetBase()),
      static_cast<size_t>(mmap_buffer->GetLen()));

  auto opened = std::make_unique<MappedGeneration>();
  s = HashFilterFileFormat::Decode(file_image, &opened->header,
                                   &opened->partition_entries,
                                   &opened->payload);
  if (!s.ok()) {
    return s;
  }
  if (opened->header.generation != generation) {
    return Status::Corruption("Generation mismatch in mmap file");
  }

  opened->generation = generation;
  opened->mmap_buffer = std::move(mmap_buffer);
  *mapped = std::move(opened);
  return Status::OK();
}

std::string HashFilterMmapStore::GenerationFilePath(
    const uint64_t generation) const {
  return base_dir_ + "/gen-" + std::to_string(generation) + ".evs";
}

std::string HashFilterMmapStore::TemporaryGenerationFilePath(
    const uint64_t generation) const {
  return base_dir_ + "/gen-" + std::to_string(generation) + ".tmp";
}

}  // namespace ROCKSDB_NAMESPACE
