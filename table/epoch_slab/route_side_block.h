#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include "rocksdb/slice.h"
#include "rocksdb/status.h"
#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/comparator.h"
#include "table/epoch_slab/slab_types.h"

namespace ROCKSDB_NAMESPACE {
namespace epoch {

// The only route-side SST container in the new protocol.  It is deliberately
// independent from unrelated table properties.
extern const char kRouteSideBlockPropertyName[];
constexpr uint16_t kRouteSideBlockSchema = 1;
constexpr uint8_t kRouteSidePoint5B = 1;
constexpr uint8_t kRouteSideRangeFragment = 2;
constexpr uint8_t kRouteSideDirtyIdentity = 3;

struct RouteSidePointRecord {
  uint16_t fingerprint = 0;
  uint8_t handle_code = 0;
  uint16_t aux = 0;
  // Transient builder-only identity. These fields are never encoded in the
  // 5B wire record; they let compaction Finish probe the published Cuckoo
  // without retaining a key list or consulting a second database.
  SlabKeyHash hash{0, 0};
  bool point_tombstone = false;
};

enum class RouteSideRangeShape : uint8_t {
  kFullRoute = 0,
  kPrefix = 1,
  kSuffix = 2,
  kInterior = 3,
};

struct RouteSideRangeRecord {
  uint64_t route = 0;
  RouteSideRangeShape shape = RouteSideRangeShape::kInterior;
  uint64_t sequence = 0;
  std::string start;
  std::string end;
};

struct RouteSideSection {
  uint64_t route = 0;
  uint8_t kind = 0;
  bool complete = false;
  std::vector<RouteSidePointRecord> points;
  std::vector<RouteSideRangeRecord> ranges;
  std::vector<RouteSidePointRecord> dirty;
};

// Comparator-aware key normalization shared by the SST collector, decoder,
// and projection builder. Only fragments with the same sequence are merged;
// doing so preserves point-vs-range ordering while bounding lookup work.
Status NormalizeRouteSideRanges(uint64_t route,
                                const Comparator& user_comparator,
                                std::vector<RouteSideRangeRecord>* ranges);

// Encodes/decodes the closed route-side wire format. Decode never returns a
// partially valid object: any structural, ordering, or checksum error leaves
// `out` empty and returns Corruption.
Status EncodeRouteSideBlock(const std::vector<RouteSideSection>& sections,
                            uint32_t cf_id, uint64_t file_number,
                            const Comparator& user_comparator,
                            std::string* out);
Status DecodeRouteSideBlock(const Slice& bytes, uint32_t expected_cf_id,
                            uint64_t expected_file_number,
                            const Comparator& user_comparator,
                            std::vector<RouteSideSection>* out);

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE
