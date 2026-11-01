// Test workload codec, not a GaussDB on-disk tuple implementation.
#pragma once

#include <array>
#include <cstdint>
#include <fstream>
#include <string>

namespace ROCKSDB_NAMESPACE {
namespace delta_tpcc {
constexpr unsigned kLineRows = 500, kStockRows = 300, kOrderRows = 200;
constexpr unsigned kRowsPerBatch = 1200, kCuRows = 60000, kStockItems = 100000;
constexpr size_t kBatchBytes = 24224;

inline uint32_t Little32(const char* p) {
  uint32_t result = 0;
  for (unsigned i = 0; i < 4; ++i) result |= uint32_t(uint8_t(p[i])) << (8 * i);
  return result;
}
inline uint64_t Little64(const char* p) {
  return uint64_t(Little32(p)) | (uint64_t(Little32(p + 4)) << 32);
}
inline void Big(std::string* out, uint64_t value, unsigned bytes) {
  for (unsigned i = bytes; i; --i) out->push_back(char(value >> ((i - 1) * 8)));
}
inline uint64_t ReadBig(const char* p, unsigned bytes) {
  uint64_t result = 0;
  for (unsigned i = 0; i < bytes; ++i) result = (result << 8) | uint8_t(p[i]);
  return result;
}
struct Batch {
  std::array<char, kBatchBytes> data{};
  uint32_t warehouse() const { return Little32(data.data()); }
  uint32_t district() const { return Little32(data.data() + 4); }
  uint64_t order() const { return Little64(data.data() + 8); }
  uint32_t stock_first() const { return Little32(data.data() + 16); }
  uint32_t quantity_delta() const { return Little32(data.data() + 20); }
  const char* line(unsigned i) const { return data.data() + 24 + 40 * i; }
  const char* order(unsigned i) const { return data.data() + 20024 + 21 * i; }
};
inline std::string IndexKey(unsigned table, uint32_t warehouse,
                            uint32_t district, uint64_t order, uint32_t last) {
  std::string result;
  Big(&result, 1, 4);
  Big(&result, table, 4);
  Big(&result, warehouse, 4);
  if (table != 4) Big(&result, district, 4);
  if (table == 2) Big(&result, last, 4);  // orders PK includes o_c_id
  Big(&result, order, 4);
  if (table == 1) Big(&result, last, 4);  // order_line PK includes ol_number
  return result;
}
inline std::string DeltaKey(unsigned table, uint64_t cu, uint32_t offset,
                            uint64_t event = 1) {
  std::string result;
  Big(&result, 1, 4);
  Big(&result, 100 + table, 4);
  Big(&result, cu, 8);
  Big(&result, offset, 4);
  Big(&result, event, 8);
  return result;
}
inline std::string Tid(uint64_t cu, uint32_t offset) {
  std::string result;
  Big(&result, cu, 4);
  Big(&result, offset + 1, 4);
  return result;
}
// Canonical logical tuple fields retain the actual generator's widths/nulls.
// PG heap/MOR/bytea headers and numeric_send are deliberately not imitated.
inline std::string Value(unsigned table, uint64_t xid, const Batch& batch,
                         unsigned row) {
  std::string result;
  result.push_back(table == 4 ? 'U' : 'I');
  Big(&result, xid, 8);
  Big(&result, batch.warehouse(), 4);
  if (table != 4) Big(&result, batch.district(), 4);
  if (table == 1) {
    Big(&result, batch.order(), 4);
    Big(&result, row + 1, 4);
    const char* p = batch.line(row);
    for (unsigned i = 0; i < 4; ++i) Big(&result, Little32(p + 4 * i), 4);
    result.push_back(0);  // ol_delivery_d is NULL
    result.append(p + 16, 24);
  } else if (table == 2) {
    Big(&result, batch.order() + 500 + row, 4);
    const char* p = batch.order(row);
    Big(&result, Little32(p), 4);
    result.append(p + 8, 13);
    result.push_back(0);  // o_carrier_id is NULL
    Big(&result, Little32(p + 4), 4);
    Big(&result, 1, 4);
  } else if (table == 3) {
    Big(&result, batch.order() + 500 + row, 4);
  } else {
    Big(&result, batch.stock_first() + row, 4);
    // The SQL expression inputs, not fabricated absolute column values.
    Big(&result, batch.quantity_delta(), 4);
    Big(&result, batch.quantity_delta(), 4);
    Big(&result, 1, 4);
  }
  return result;
}
// ClsmCommon's xid/natts/length-delimited envelope, with a canonical logical
// inner tuple in place of the unavailable PG/MOR serializer. Not ABI bytes.
inline std::string Envelope(unsigned table, uint64_t xid, uint64_t cu,
                            uint32_t offset, uint64_t event,
                            const Batch& batch, unsigned row) {
  std::string result;
  Big(&result, xid, 8); Big(&result, 7, 2);
  auto integer = [&](uint64_t value, unsigned bytes) {
    Big(&result, bytes, 4); Big(&result, value, bytes);
  };
  integer(table == 4 ? 'U' : 'I', 1);
  integer(cu, 8); integer(offset, 4); integer(event, 8);
  Big(&result, UINT32_MAX, 4);  // no toast
  const auto inner = Value(table, xid, batch, row);
  Big(&result, inner.size(), 4); result += inner;
  Big(&result, UINT32_MAX, 4);  // canonical update-column metadata omitted
  return result;
}
}  // namespace delta_tpcc
}  // namespace ROCKSDB_NAMESPACE
