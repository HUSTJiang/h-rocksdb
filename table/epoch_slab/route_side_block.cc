#include "table/epoch_slab/route_side_block.h"

#include <algorithm>
#include <cstring>
#include <limits>
#include <unordered_map>
#include <set>

#include "rocksdb/slice.h"
#include "table/epoch_slab/handle_types.h"
#include "util/coding.h"
#include "util/crc32c.h"

namespace ROCKSDB_NAMESPACE {
namespace epoch {

const char kRouteSideBlockPropertyName[] = "epoch.route_side.v1";
namespace {
constexpr size_t kHeaderBytes = 48;
constexpr size_t kDirectoryBytes = 44;

bool ReadVarint32(Slice* in, uint32_t* value) {
  return GetVarint32(in, value);
}

void PutBytes(std::string* dst, const std::string& s) {
  PutVarint32(dst, static_cast<uint32_t>(s.size()));
  dst->append(s);
}

bool GetBytes(Slice* in, std::string* s) {
  uint32_t n = 0;
  if (!ReadVarint32(in, &n) || n > in->size()) return false;
  s->assign(in->data(), n);
  in->remove_prefix(n);
  return true;
}

uint32_t HeaderCrc(const std::string& h) {
  std::string tmp = h;
  std::fill(tmp.begin() + 44, tmp.begin() + 48, 0);
  return crc32c::Value(tmp.data(), tmp.size());
}

bool SameRange(const RouteSideRangeRecord& a,
               const RouteSideRangeRecord& b) {
  return a.route == b.route && a.shape == b.shape &&
         a.sequence == b.sequence && a.start == b.start && a.end == b.end;
}

}  // namespace

Status NormalizeRouteSideRanges(
    uint64_t route, const Comparator& user_comparator,
    std::vector<RouteSideRangeRecord>* ranges) {
  if (ranges == nullptr) {
    return Status::InvalidArgument("route side: null range collection");
  }
  for (const auto& r : *ranges) {
    if (r.route != route || r.sequence == 0 ||
        static_cast<uint8_t>(r.shape) >
            static_cast<uint8_t>(RouteSideRangeShape::kInterior) ||
        (r.shape == RouteSideRangeShape::kInterior &&
         user_comparator.Compare(Slice(r.start), Slice(r.end)) >= 0) ||
        (r.shape == RouteSideRangeShape::kPrefix && r.end.empty()) ||
        (r.shape == RouteSideRangeShape::kSuffix && r.start.empty())) {
      return Status::InvalidArgument("route side: invalid range fragment");
    }
  }

  auto left_unbounded = [](const RouteSideRangeRecord& r) {
    return r.shape == RouteSideRangeShape::kFullRoute ||
           r.shape == RouteSideRangeShape::kPrefix;
  };
  auto right_unbounded = [](const RouteSideRangeRecord& r) {
    return r.shape == RouteSideRangeShape::kFullRoute ||
           r.shape == RouteSideRangeShape::kSuffix;
  };
  std::sort(ranges->begin(), ranges->end(),
            [&](const RouteSideRangeRecord& a,
                const RouteSideRangeRecord& b) {
              if (a.sequence != b.sequence) return a.sequence > b.sequence;
              const bool au = left_unbounded(a);
              const bool bu = left_unbounded(b);
              if (au != bu) return au;
              if (!au) {
                const int c = user_comparator.Compare(Slice(a.start),
                                                      Slice(b.start));
                if (c != 0) return c < 0;
                if (a.start != b.start) return a.start < b.start;
              }
              const bool ar = right_unbounded(a);
              const bool br = right_unbounded(b);
              if (ar != br) return !ar;
              if (!ar) {
                const int c = user_comparator.Compare(Slice(a.end),
                                                      Slice(b.end));
                if (c != 0) return c < 0;
                if (a.end != b.end) return a.end < b.end;
              }
              return static_cast<uint8_t>(a.shape) <
                     static_cast<uint8_t>(b.shape);
            });

  std::vector<RouteSideRangeRecord> merged;
  for (const auto& r : *ranges) {
    if (merged.empty() || merged.back().sequence != r.sequence) {
      merged.push_back(r);
      continue;
    }
    RouteSideRangeRecord& back = merged.back();
    const bool back_right_unbounded = right_unbounded(back);
    const bool r_left_unbounded = left_unbounded(r);
    const bool overlaps = back_right_unbounded || r_left_unbounded ||
        user_comparator.Compare(Slice(r.start), Slice(back.end)) <= 0;
    if (!overlaps) {
      merged.push_back(r);
      continue;
    }

    const bool new_left_unbounded = left_unbounded(back) || r_left_unbounded;
    const bool new_right_unbounded =
        back_right_unbounded || right_unbounded(r);
    std::string start = back.start;
    std::string end = back.end;
    if (!new_left_unbounded &&
        user_comparator.Compare(Slice(r.start), Slice(start)) < 0) {
      start = r.start;
    }
    if (!new_right_unbounded &&
        user_comparator.Compare(Slice(r.end), Slice(end)) > 0) {
      end = r.end;
    }
    back.start = new_left_unbounded ? std::string() : std::move(start);
    back.end = new_right_unbounded ? std::string() : std::move(end);
    back.shape = new_left_unbounded
                     ? (new_right_unbounded ? RouteSideRangeShape::kFullRoute
                                            : RouteSideRangeShape::kPrefix)
                     : (new_right_unbounded ? RouteSideRangeShape::kSuffix
                                            : RouteSideRangeShape::kInterior);
  }
  ranges->swap(merged);
  return Status::OK();
}

Status EncodeRouteSideBlock(const std::vector<RouteSideSection>& sections,
                            uint32_t cf_id, uint64_t file_number,
                            const Comparator& user_comparator,
                            std::string* out) {
  if (out == nullptr) {
    return Status::InvalidArgument("route side: null output");
  }
  out->clear();
  if (sections.size() > std::numeric_limits<uint32_t>::max()) {
    return Status::InvalidArgument("route side: too many sections");
  }
  std::string directory;
  std::string payload;
  uint64_t prev_route = 0;
  uint8_t prev_kind = 0;
  bool first = true;
  for (const auto& s : sections) {
    if (s.kind < kRouteSidePoint5B || s.kind > kRouteSideDirtyIdentity ||
        (!first && (s.route < prev_route ||
                    (s.route == prev_route && s.kind <= prev_kind)))) {
      return Status::InvalidArgument("route side: invalid section order/kind");
    }
    if (!s.complete) {
      return Status::InvalidArgument("route side: incomplete section");
    }
    if (s.kind == kRouteSidePoint5B) {
      // At most one section of each kind per route is enforced by the
      // directory ordering below; no point section is required for a
      // range-only/bottom output.
    } else if (s.kind == kRouteSideRangeFragment) {
      // See point section comment above.
    } else {
      // Dirty identity is optional and may accompany either section kind.
    }
    first = false;
    prev_route = s.route;
    prev_kind = s.kind;
    const uint64_t offset = payload.size();
    uint64_t count = 0;
    if (s.kind == kRouteSidePoint5B) {
      for (const auto& r : s.points) {
        // Point records always retain the source handle so reads can perform
        // full-key verification in the SST. Marker code is reserved for
        // resident sink sealing and is never persisted as a point record.
        if (r.handle_code <= kHandleCodeMarker || r.fingerprint == 0)
          return Status::InvalidArgument("route side: invalid point");
        char b[5];
        EncodeFixed16(b, r.fingerprint);
        b[2] = static_cast<char>(r.handle_code);
        EncodeFixed16(b + 3, r.aux);
        payload.append(b, 5);
      }
      count = s.points.size();
    } else if (s.kind == kRouteSideDirtyIdentity) {
      if (s.dirty.empty()) {
        return Status::InvalidArgument("route side: empty dirty section");
      }
      for (const auto& r : s.dirty) {
        if (r.fingerprint == 0)
          return Status::InvalidArgument("route side: invalid dirty identity");
        char b[4];
        EncodeFixed16(b, r.fingerprint);
        EncodeFixed16(b + 2, r.aux);
        payload.append(b, 4);
      }
      count = s.dirty.size();
    } else {
      std::vector<RouteSideRangeRecord> canonical = s.ranges;
      Status normalized =
          NormalizeRouteSideRanges(s.route, user_comparator, &canonical);
      if (!normalized.ok() || canonical.size() != s.ranges.size() ||
          !std::equal(canonical.begin(), canonical.end(), s.ranges.begin(),
                      SameRange)) {
        return Status::InvalidArgument(
            "route side: non-canonical range section");
      }
      for (const auto& r : s.ranges) {
        if (static_cast<uint8_t>(r.shape) >
                static_cast<uint8_t>(RouteSideRangeShape::kInterior) ||
            r.sequence == 0)
          return Status::InvalidArgument("route side: invalid range");
        if (r.shape == RouteSideRangeShape::kInterior &&
            user_comparator.Compare(Slice(r.start), Slice(r.end)) >= 0) {
          return Status::InvalidArgument("route side: invalid interior range");
        }
        if ((r.shape == RouteSideRangeShape::kPrefix && r.end.empty()) ||
            (r.shape == RouteSideRangeShape::kSuffix && r.start.empty())) {
          return Status::InvalidArgument("route side: empty range bound");
        }
        if (r.route != s.route)
          return Status::InvalidArgument("route side: range route mismatch");
        payload.push_back(static_cast<char>(r.shape));
        PutFixed64(&payload, r.sequence);
        // Prefix covers the beginning of the route and therefore stores its
        // upper endpoint; suffix stores its lower endpoint.
        // Bounds are encoded in the documented start-then-end order.
        // Prefix has only an end bound; suffix has only a start bound.
        if (r.shape == RouteSideRangeShape::kSuffix ||
            r.shape == RouteSideRangeShape::kInterior) {
          PutBytes(&payload, r.start);
        }
        if (r.shape == RouteSideRangeShape::kPrefix ||
            r.shape == RouteSideRangeShape::kInterior) {
          PutBytes(&payload, r.end);
        }
      }
      count = s.ranges.size();
    }
    const uint64_t length = payload.size() - offset;
    char d[kDirectoryBytes] = {};
    EncodeFixed64(d, s.route);
    d[8] = static_cast<char>(s.kind);
    d[9] = static_cast<char>(s.complete ? 1 : 0);
    EncodeFixed64(d + 12, offset);
    EncodeFixed64(d + 20, length);
    EncodeFixed64(d + 28, count);
    EncodeFixed32(d + 36, crc32c::Value(payload.data() + offset, length));
    directory.append(d, sizeof(d));
  }
  std::string header(kHeaderBytes, '\0');
  std::memcpy(&header[0], "ERS1", 4);
  EncodeFixed16(&header[4], kRouteSideBlockSchema);
  EncodeFixed16(&header[6], kHeaderBytes);
  EncodeFixed32(&header[8], cf_id);
  EncodeFixed32(&header[12], sections.size());
  EncodeFixed64(&header[16], file_number);
  EncodeFixed64(&header[24], kHeaderBytes);
  EncodeFixed64(&header[32], payload.size());
  EncodeFixed32(&header[40], crc32c::Value(payload.data(), payload.size()));
  EncodeFixed32(&header[44], HeaderCrc(header));
  out->append(header);
  out->append(directory);
  out->append(payload);
  return Status::OK();
}

Status DecodeRouteSideBlock(const Slice& bytes, uint32_t expected_cf_id,
                            uint64_t expected_file_number,
                            const Comparator& user_comparator,
                            std::vector<RouteSideSection>* out) {
  if (out == nullptr) {
    return Status::InvalidArgument("route side: null decode output");
  }
  out->clear();
  std::vector<RouteSideSection> decoded;
  if (bytes.size() < kHeaderBytes)
    return Status::Corruption("route side: truncated header");
  if (std::memcmp(bytes.data(), "ERS1", 4) != 0 ||
      DecodeFixed16(bytes.data() + 4) != kRouteSideBlockSchema ||
      DecodeFixed16(bytes.data() + 6) != kHeaderBytes ||
      DecodeFixed32(bytes.data() + 8) != expected_cf_id ||
      DecodeFixed64(bytes.data() + 16) != expected_file_number ||
      DecodeFixed64(bytes.data() + 24) != kHeaderBytes ||
      DecodeFixed64(bytes.data() + 32) > std::numeric_limits<size_t>::max() ||
      HeaderCrc(bytes.ToString().substr(0, kHeaderBytes)) !=
          DecodeFixed32(bytes.data() + 44))
    return Status::Corruption("route side: invalid header");
  const uint32_t n = DecodeFixed32(bytes.data() + 12);
  const uint64_t payload_len = DecodeFixed64(bytes.data() + 32);
  if (n == 0 || n > 1000000 ||
      static_cast<uint64_t>(n) >
          std::numeric_limits<uint64_t>::max() / kDirectoryBytes)
    return Status::Corruption("route side: invalid directory count");
  const uint64_t dir_len = static_cast<uint64_t>(n) * kDirectoryBytes;
  if (dir_len > bytes.size() - kHeaderBytes ||
      payload_len != bytes.size() - kHeaderBytes - dir_len)
    return Status::Corruption("route side: invalid directory bounds");
  const char* dir = bytes.data() + kHeaderBytes;
  const char* payload = dir + dir_len;
  if (crc32c::Value(payload, payload_len) != DecodeFixed32(bytes.data() + 40))
    return Status::Corruption("route side: payload checksum");
  uint64_t prev_route = 0;
  uint8_t prev_kind = 0;
  uint64_t prev_end = 0;
  bool first = true;
  for (uint32_t i = 0; i < n; ++i) {
    const char* d = dir + i * kDirectoryBytes;
    const uint64_t route = DecodeFixed64(d);
    const uint8_t kind = static_cast<uint8_t>(d[8]);
    const uint8_t flags = static_cast<uint8_t>(d[9]);
    if ((flags & ~uint8_t{1}) != 0 || DecodeFixed16(d + 10) != 0 ||
        DecodeFixed32(d + 40) != 0)
      return Status::Corruption("route side: invalid directory flags/reserved/checksum");
    if (kind < kRouteSidePoint5B || kind > kRouteSideDirtyIdentity ||
        (!first && (route < prev_route ||
                    (route == prev_route && kind <= prev_kind))))
      return Status::Corruption("route side: invalid directory order");
    const bool first_section = first;
    first = false; prev_route = route; prev_kind = kind;
    const uint64_t off = DecodeFixed64(d + 12);
    const uint64_t len = DecodeFixed64(d + 20);
    const uint64_t count = DecodeFixed64(d + 28);
    if (off > payload_len || len > payload_len - off ||
        (!first_section && off < prev_end) ||
        crc32c::Value(payload + off, len) != DecodeFixed32(d + 36))
      return Status::Corruption("route side: invalid section bounds/checksum");
    prev_end = off + len;
    RouteSideSection s; s.route = route; s.kind = kind; s.complete = (flags & 1) != 0;
    Slice in(payload + off, len);
    if (kind == kRouteSidePoint5B) {
      if (count > std::numeric_limits<uint64_t>::max() / 5 ||
          len != count * 5)
        return Status::Corruption("route side: point size");
      for (uint64_t j = 0; j < count; ++j) {
        RouteSidePointRecord r;
        r.fingerprint = DecodeFixed16(in.data());
        r.handle_code = static_cast<uint8_t>(in.data()[2]);
        r.aux = DecodeFixed16(in.data() + 3);
        if (r.fingerprint == 0 || r.handle_code <= kHandleCodeMarker)
          return Status::Corruption("route side: invalid point handle code");
        s.points.push_back(r); in.remove_prefix(5);
      }
    } else if (kind == kRouteSideDirtyIdentity) {
      if (count > std::numeric_limits<uint64_t>::max() / 4 ||
          count == 0 || len != count * 4)
        return Status::Corruption("route side: dirty size");
      for (uint64_t j = 0; j < count; ++j) {
        RouteSidePointRecord r; r.fingerprint = DecodeFixed16(in.data()); r.aux = DecodeFixed16(in.data() + 2);
        if (r.fingerprint == 0) return Status::Corruption("route side: invalid dirty");
        s.dirty.push_back(r); in.remove_prefix(4);
      }
    } else {
      for (uint64_t j = 0; j < count; ++j) {
        if (in.size() < 9) return Status::Corruption("route side: range truncated");
        RouteSideRangeRecord r; r.route = route; r.shape = static_cast<RouteSideRangeShape>(static_cast<uint8_t>(in[0]));
        r.sequence = DecodeFixed64(in.data() + 1); in.remove_prefix(9);
        if (static_cast<uint8_t>(r.shape) > 3 || r.sequence == 0) return Status::Corruption("route side: range fields");
        if (r.shape == RouteSideRangeShape::kSuffix || r.shape == RouteSideRangeShape::kInterior) if (!GetBytes(&in, &r.start)) return Status::Corruption("route side: range start");
        if (r.shape == RouteSideRangeShape::kPrefix || r.shape == RouteSideRangeShape::kInterior) if (!GetBytes(&in, &r.end)) return Status::Corruption("route side: range end");
        if (r.shape == RouteSideRangeShape::kInterior && user_comparator.Compare(Slice(r.start), Slice(r.end)) >= 0) return Status::Corruption("route side: invalid interior range");
        if (r.shape == RouteSideRangeShape::kPrefix && r.end.empty()) return Status::Corruption("route side: empty prefix bound");
        if (r.shape == RouteSideRangeShape::kSuffix && r.start.empty()) return Status::Corruption("route side: empty suffix bound");
        s.ranges.push_back(std::move(r));
      }
      if (!in.empty()) return Status::Corruption("route side: range trailing bytes");
      std::vector<RouteSideRangeRecord> canonical = s.ranges;
      Status normalized =
          NormalizeRouteSideRanges(route, user_comparator, &canonical);
      if (!normalized.ok() || canonical.size() != s.ranges.size() ||
          !std::equal(canonical.begin(), canonical.end(), s.ranges.begin(),
                      SameRange)) {
        return Status::Corruption("route side: non-canonical range section");
      }
    }
    decoded.push_back(std::move(s));
  }
  // A route may be represented by a point-only or range-only section.  The
  // absence of a point section is meaningful for bottom/range-only outputs,
  // while an entirely absent route is represented by no container at all.
  for (const auto& s : decoded) {
    if (!s.complete) return Status::Corruption("route side: incomplete section");
  }
  out->swap(decoded);
  return Status::OK();
}

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE
