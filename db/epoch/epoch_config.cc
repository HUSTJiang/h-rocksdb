#include "db/epoch/epoch_config.h"

#include "db/epoch/partition_map.h"
#include "rocksdb/comparator.h"
#include "rocksdb/epoch_slab_options.h"
#include "table/epoch_slab/route_side_block.h"
#include "util/coding.h"
#include "util/crc32c.h"

namespace ROCKSDB_NAMESPACE {
namespace epoch {

Status EncodeEpochConfig(uint32_t cf_id, const EpochSlabOptions& options,
                         const Comparator& comparator, std::string* output) {
  if (output == nullptr) return Status::InvalidArgument("null epoch config");
  PartitionMap map;
  Status s = PartitionMap::Create(options, &map);
  if (!s.ok()) return s;
  output->clear();
  PutFixed16(output, kEpochConfigSchema);
  PutFixed16(output, kRouteSideBlockSchema);
  PutFixed32(output, cf_id);
  PutFixed64(output, options.slab_hash_seed);
  PutFixed32(output, options.fanout);
  PutFixed32(output, options.non_bottom_stages);
  PutFixed64(output, map.BottomRangeCount());
  PutLengthPrefixedSlice(output, Slice(comparator.Name()));
  std::string encoded_map;
  map.Encode(&encoded_map);
  PutLengthPrefixedSlice(output, encoded_map);
  PutFixed32(output, crc32c::Value(output->data(), output->size()));
  return Status::OK();
}

Status ValidateEpochConfig(const std::string& encoded, uint32_t cf_id,
                           const EpochSlabOptions& options,
                           const Comparator& comparator) {
  std::string expected;
  Status s = EncodeEpochConfig(cf_id, options, comparator, &expected);
  if (!s.ok()) return s;
  if (encoded != expected) {
    return Status::InvalidArgument(
        "epoch config differs from the database creation configuration");
  }
  return Status::OK();
}

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE
