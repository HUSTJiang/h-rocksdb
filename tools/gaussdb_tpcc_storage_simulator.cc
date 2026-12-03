// Copyright (c) 2026. Licensed under Apache 2.0 / GPLv2.
// Reference SQL storage-call model, not a SQL executor or GaussDB tuple codec.
// Reuse the same real transaction manager, XLOG stand-in and engine options as
// the dense ingest control. RapidJSON is only a benchmark-input dependency.
#define ROCKSDB_GAUSSDB_SIMULATOR_LIBRARY
#include <rapidjson/document.h>
#include <rapidjson/stringbuffer.h>
#include <rapidjson/writer.h>
#include <sys/mman.h>

#include <charconv>
#include <iomanip>
#include <optional>
#include <regex>
#include <sstream>
#include <string_view>

#include "gaussdb_bulk_load_simulator.cc"

namespace ROCKSDB_NAMESPACE {
namespace gaussdb_sim {
namespace tpcc {
using Row = std::map<std::string, std::string>;
using Json = rapidjson::Document;
Json ParseJson(const std::string& text) {
  Json value;
  value.Parse(text.data(), text.size());
  Require(!value.HasParseError(), "invalid workload JSON");
  return value;
}
std::string Text(const rapidjson::Value& value) {
  if (value.IsString()) return value.GetString();
  if (value.IsNull()) return "NULL";
  Require(value.IsInt64(), "expected reference integer or string");
  return std::to_string(value.GetInt64());
}
std::string Encode(const Row& row) {
  rapidjson::StringBuffer buffer;
  rapidjson::Writer<rapidjson::StringBuffer> writer(buffer);
  writer.StartObject();
  for (const auto& field : row) {
    writer.Key(field.first.data(),
               static_cast<rapidjson::SizeType>(field.first.size()));
    writer.String(field.second.data(),
                  static_cast<rapidjson::SizeType>(field.second.size()));
  }
  writer.EndObject();
  return {buffer.GetString(), buffer.GetSize()};
}
Row Decode(const std::string& text) {
  auto doc = ParseJson(text);
  Row row;
  for (auto it = doc.MemberBegin(); it != doc.MemberEnd(); ++it)
    row.emplace(it->name.GetString(), Text(it->value));
  return row;
}
std::string ReadFile(const fs::path& path) {
  std::ifstream input(path);
  Require(input.good(), "open workload file: " + path.string());
  return {std::istreambuf_iterator<char>(input),
          std::istreambuf_iterator<char>()};
}
std::string Successor(std::string key) {
  for (size_t i = key.size(); i; --i)
    if (static_cast<unsigned char>(key[i - 1]) != 255) {
      ++key[i - 1];
      key.resize(i);
      return key;
    }
  throw std::runtime_error("unbounded model key");
}
bool Numeric(const std::string& text) {
  return !text.empty() &&
         text.find_first_not_of("-0123456789.") == std::string::npos;
}
int Compare(std::string left, std::string right) {
  // Reference base CSV uses T, generated SQL uses a space for timestamps.
  if (left.size() > 10 && left[10] == 'T') left[10] = ' ';
  if (right.size() > 10 && right[10] == 'T') right[10] = ' ';
  if (Numeric(left) && Numeric(right)) {
    const auto a = std::stold(left), b = std::stold(right);
    return a < b ? -1 : a > b;
  }
  return left.compare(right);
}
bool Matches(const Row& row, const rapidjson::Value& predicates) {
  if (row.empty()) return false;
  for (const auto& term : predicates.GetArray()) {
    auto field = row.find(term[0].GetString());
    Require(field != row.end(), "predicate field missing");
    const int cmp = Compare(field->second, Text(term[2]));
    const std::string op = term[1].GetString();
    if ((op == "=" && cmp != 0) || (op == ">" && cmp <= 0) ||
        (op == "<" && cmp >= 0) || (op == ">=" && cmp < 0) ||
        (op == "<=" && cmp > 0))
      return false;
  }
  return true;
}
Row Assign(Row* row, const std::string& assignments, const Row& excluded) {
  Row patch;
  std::istringstream stream(assignments);
  std::string term;
  static const std::regex expression(
      R"(^\s*(\w+)\s*=\s*(EXCLUDED\.(\w+)|(\w+)\s*([+-])\s*(\d+(?:\.\d+)?)|'([^']*)'|(-?\d+(?:\.\d+)?))\s*$)");
  while (std::getline(stream, term, ',')) {
    std::smatch match;
    Require(std::regex_match(term, match, expression),
            "unsupported assignment: " + term);
    const std::string column = match[1];
    std::string value;
    if (match[3].matched)
      value = excluded.at(match[3]);
    else if (match[4].matched) {
      const long double old = std::stold(row->at(match[4]));
      const long double increment = std::stold(match[6]);
      std::ostringstream number;
      number << std::fixed << std::setprecision(4)
             << (match[5] == "+" ? old + increment : old - increment);
      value = number.str();
    } else
      value = match[7].matched ? match[7].str() : match[8].str();
    (*row)[column] = value;
    patch[column] = value;
  }
  return patch;
}

struct Table {
  struct HistoryProjection {
    int64_t c_id = 0, d_id = 0, w_id = 0;
    std::array<char, 32> date{};
    uint8_t date_size = 0;
  };
  std::string name, csv;
  uint64_t id = 0, base_count = 0;
  std::vector<std::string> columns, pk;
  // The external CU file model has a fixed address for each base row. Only
  // offsets/lengths live outside RocksDB; row payload remains in the file.
  std::vector<std::pair<uint64_t, uint32_t>> base;
  // History filter scans project only the four SQL predicate columns. The
  // encoded base row remains authoritative and is materialized on matches.
  std::vector<HistoryProjection> history_base;
  std::atomic<uint64_t> next{0};
  std::atomic<uint64_t> index_puts{0}, index_deletes{0};
  int fd = -1;
  const char* mapped = nullptr;
  size_t mapped_bytes = 0;
  std::map<uint64_t, Row> oracle;
  std::mutex oracle_mutex;
  ~Table() {
    if (mapped) ::munmap(const_cast<char*>(mapped), mapped_bytes);
    if (fd >= 0) ::close(fd);
  }
};

class Workload {
 public:
  Workload(Config config, fs::path input)
      : sim(std::move(config)), input_(std::move(input)) {
    auto schema = ParseJson(ReadFile(input_ / "schema.json"));
    uint64_t id = 1000;
    for (auto it = schema.MemberBegin(); it != schema.MemberEnd(); ++it) {
      auto table = std::make_unique<Table>();
      table->name = it->name.GetString();
      table->id = id++;
      table->csv = it->value["csv"].GetString();
      for (const auto& column : it->value["columns"].GetArray())
        table->columns.emplace_back(column.GetString());
      for (const auto& column : it->value["primary_key"].GetArray())
        table->pk.emplace_back(column.GetString());
      tables.emplace(table->name, std::move(table));
    }
    for (const char* phase : {"load", "merge", "insert", "delete", "queries"})
      phases_.insert(phase);
  }
  void SetClients(unsigned clients) { clients_ = clients; }
  void SetMaxConcurrent(unsigned limit) { max_concurrent_ = limit; }
  void SetFlushBatchRows(unsigned rows) { flush_batch_rows_ = rows; }
  void SetOfflineIndexSkipUnique(bool skip) {
    offline_index_skip_unique_ = skip;
  }
  void SetPhases(const std::string& phases) {
    phases_.clear();
    std::istringstream stream(phases);
    std::string phase;
    while (std::getline(stream, phase, ',')) {
      if (!phase.empty()) phases_.insert(phase);
    }
    Require(!phases_.empty(), "--phases selects no phase");
  }
  unsigned clients() const { return clients_; }
  unsigned concurrent_clients() const {
    return max_concurrent_ == 0 ? clients_
                               : std::min(clients_, max_concurrent_);
  }
  bool has_phase(const std::string& phase) const {
    return phases_.count(phase) != 0;
  }
  std::string DeltaKey(const Table& table, uint64_t row,
                       uint64_t event = 1) const {
    auto key = Meta(table.id);
    Big(&key, row / sim.cfg.cu_rows + 1, 8);
    Big(&key, row % sim.cfg.cu_rows, 4);
    Big(&key, event, 8);
    return key;
  }
  std::string DescriptorKey(const Table& table, uint64_t row,
                            unsigned col) const {
    auto key = Meta(table.id);
    Big(&key, col, 4);
    Big(&key, row / sim.cfg.cu_rows + 1, 8);
    return key;
  }
  std::string IndexKey(const Table& table, const Row& row,
                       size_t count = SIZE_MAX) const {
    // Bytewise collapsed KVPack tail, fixed-width integer fields followed by
    // ISO timestamps. Schema decides key order, including timestamp PK tails.
    std::string key = Meta(table.id + 1000);
    key.push_back(char(test::KVPackPointComparator::kNoTag));
    key.append(2, '\0');
    for (size_t i = 0; i < std::min(count, table.pk.size()); ++i) {
      const auto& field = row.at(table.pk[i]);
      if (Numeric(field))
        Big(&key, std::stoull(field), 8);
      else {
        auto timestamp = field;
        if (timestamp.size() > 10 && timestamp[10] == 'T') timestamp[10] = ' ';
        key += timestamp;
        key.push_back('\0');
      }
    }
    return key;
  }
  unsigned Bucket(const Table& table, uint64_t row) const {
    // Deterministic CU-local bucket stand-in; exact distributed routing and
    // GaussDB SQL planner/CU codecs are outside this local storage simulator.
    return unsigned((table.id + row / sim.cfg.cu_rows) % sim.cfg.buckets);
  }
  void Put(SqlTxn& tx, Table& table, unsigned cf, uint64_t row,
           const std::string& key, const std::string& value) {
    const auto bucket = Bucket(table, row);
    Check(
        tx.Get(bucket)->PutUnlock(sim.buckets[bucket].handles[cf], key, value));
    ++sim.calls[cf].put;
  }
  void Flush(SqlTxn& tx, Table& table, uint64_t row) {
    Check(
        tx.Get(Bucket(table, row))->FlushWriteBufferToDB());
    flushes_.fetch_add(1);
  }
  void Unique(SqlTxn& tx, Table& table, uint64_t row, const Row& value,
              bool flush = true, bool check_unique = true) {
    const auto key = IndexKey(table, value);
    const auto bucket = Bucket(table, row);
    if (check_unique) {
      const auto upper = Successor(key);
      const Slice lo(key), hi(upper);
      auto options = sim.Read(tx, kIndex);
      options.iterate_lower_bound = &lo;
      options.iterate_upper_bound = &hi;
      options.prefix_same_as_start = true;
      options.auto_prefix_mode = true;
      std::unique_ptr<AllVersionsIterator> it(
          sim.buckets[bucket].db->GetAllVersionsForDelta(
              options, sim.buckets[bucket].handles[kIndex]));
      tx.Get(bucket)->RegisterAllversionIterator(it.get());
      it->SeekToFirst();
      Require(!it->Valid(),
              "unexpected primary-key conflict in generated insert");
      Check(it->status());
      it.reset();
      ++sim.calls[kIndex].all_versions;
    }
    std::string tid;
    Big(&tid, row, 8);
    Put(tx, table, kIndex, row, key, tid);
    table.index_puts.fetch_add(1, std::memory_order_relaxed);
    if (flush) Flush(tx, table, row);
  }
  template <class Function>
  void Parallel(unsigned clients, Function function, unsigned concurrency = 0) {
    std::vector<std::thread> workers;
    std::mutex mutex;
    std::exception_ptr failure;
    const unsigned worker_count =
        concurrency == 0 ? clients : std::min(clients, concurrency);
    std::atomic<unsigned> next_client{worker_count};
    workers.reserve(worker_count);
    for (unsigned worker = 0; worker < worker_count; ++worker)
      workers.emplace_back([&, worker] {
        try {
          // Assign an entire stream at once so its statement order and
          // generated keys stay the same at every concurrency setting.
          for (unsigned client = worker; client < clients;
               client = next_client.fetch_add(1, std::memory_order_relaxed)) {
            function(client);
          }
        } catch (...) {
          std::lock_guard<std::mutex> lock(mutex);
          if (!failure) failure = std::current_exception();
        }
      });
    for (auto& worker : workers) worker.join();
    if (failure) std::rethrow_exception(failure);
  }
  void Load() {
    const auto start = Clock::now();
    // CSV preparation creates the local stand-in for the eventual column CU
    // bytes. Loading those same bytes into Delta is measured separately.
    for (auto& entry : tables) {
      auto& table = *entry.second;
      const auto path = sim.cfg.root + "/cu-" + table.name + ".bin";
      table.fd = ::open(path.c_str(), O_CREAT | O_RDWR | O_EXCL, 0600);
      Require(table.fd >= 0, "create CU payload model");
      std::ifstream csv(input_ / "data" / table.csv);
      Require(csv.good(), "base CSV missing: " + table.csv);
      std::string line;
      uint64_t offset = 0;
      while (std::getline(csv, line)) {
        std::istringstream fields(line);
        std::string value;
        Row row;
        for (const auto& column : table.columns) {
          Require(bool(std::getline(fields, value, ',')),
                  "short reference CSV row");
          row[column] = value;
        }
        if (table.name == "history") {
          Table::HistoryProjection projected;
          projected.c_id = std::stoll(row.at("h_c_id"));
          projected.d_id = std::stoll(row.at("h_c_d_id"));
          projected.w_id = std::stoll(row.at("h_c_w_id"));
          auto date = row.at("h_date");
          if (date.size() > 10 && date[10] == 'T') date[10] = ' ';
          Require(date.size() < projected.date.size(), "history date too long");
          memcpy(projected.date.data(), date.data(), date.size());
          projected.date_size = static_cast<uint8_t>(date.size());
          table.history_base.push_back(projected);
        }
        const auto encoded = Encode(row);
        Require(::write(table.fd, encoded.data(), encoded.size()) ==
                    static_cast<ssize_t>(encoded.size()),
                "write CU payload");
        table.base.emplace_back(offset, static_cast<uint32_t>(encoded.size()));
        offset += encoded.size();
      }
      Require(::fsync(table.fd) == 0, "sync CU payload model");
      table.next = table.base_count = table.base.size();
      table.mapped_bytes = offset;
      void* mapped =
          ::mmap(nullptr, offset, PROT_READ, MAP_SHARED, table.fd, 0);
      Require(mapped != MAP_FAILED, "map CU payload model");
      table.mapped = static_cast<const char*>(mapped);
    }
    std::printf("phase=prepare_csv_model seconds=%.6f\n", Seconds(start));
    const auto ingest = Clock::now();
    for (auto& entry : tables) {
      auto& table = *entry.second;
      std::atomic<uint64_t> next{0};
      Parallel(16, [&](unsigned) {
        for (;;) {
          const uint64_t first = next.fetch_add(sim.cfg.cu_rows);
          if (first >= table.base_count) break;
          SqlTxn tx(&sim);
          const auto end = std::min(first + sim.cfg.cu_rows, table.base_count);
          for (uint64_t row = first; row < end; ++row)
            Put(tx, table, kDelta, row, DeltaKey(table, row), Base(table, row));
          tx.FlushCommand();
          tx.Commit("tpcc-copy-cu");
        }
      });
    }
    std::printf("phase=base_import seconds=%.6f\n", Seconds(ingest));
    const auto index = Clock::now();
    const auto index_flushes = flushes_.load();
    for (auto& entry : tables) {
      auto& table = *entry.second;
      if (table.pk.empty()) continue;
      std::atomic<uint64_t> next{0};
      Parallel(16, [&](unsigned) {
        for (;;) {
          const uint64_t first = next.fetch_add(sim.cfg.cu_rows);
          if (first >= table.base_count) break;
          SqlTxn tx(&sim);
          const auto end = std::min(first + sim.cfg.cu_rows, table.base_count);
          uint64_t pending = 0;
          for (uint64_t row = first; row < end; ++row) {
            if (flush_batch_rows_ == 0) {
              Unique(tx, table, row, Decode(Base(table, row)), true,
                     !offline_index_skip_unique_);
              continue;
            }
            Unique(tx, table, row, Decode(Base(table, row)), false,
                   !offline_index_skip_unique_);
            if (++pending >= flush_batch_rows_) {
              Flush(tx, table, row);
              pending = 0;
            }
          }
          if (pending != 0) Flush(tx, table, end - 1);
          tx.FlushCommand();
          tx.Commit("tpcc-post-load-pk");
        }
      });
    }
    std::printf(
        "phase=post_load_primary_keys seconds=%.6f flushes=%llu\n", 
        Seconds(index),
        (unsigned long long)(flushes_.load() - index_flushes));
  }
  std::string Base(const Table& table, uint64_t row) const {
    if (row >= table.base_count) return "{}";
    const auto& ref = table.base[row];
    return {table.mapped + ref.first, ref.second};
  }
  Row Read(SqlTxn& tx, Table& table, uint64_t row) {
    const auto bucket = Bucket(table, row);
    auto prefix = DeltaKey(table, row);
    prefix.resize(20);
    const Slice lo(prefix);
    auto options = sim.Read(tx, kDelta);
    options.prefix_same_as_start = true;
    options.auto_prefix_mode = true;
    std::unique_ptr<Iterator> it(tx.Get(bucket)->GetIterator(
        options, sim.buckets[bucket].handles[kDelta]));
    Row value =
        row < table.base_count && merged_ ? Decode(Base(table, row)) : Row{};
    for (it->Seek(lo); it->Valid() && it->key().starts_with(lo); it->Next()) {
      Row patch = Decode(it->value().ToString());
      if (patch.count("$delete"))
        value.clear();
      else
        for (auto& field : patch) value[field.first] = std::move(field.second);
    }
    Check(it->status());
    if (row < table.base_count && merged_) {
      std::string descriptor;
      Check(tx.Get(bucket)->Get(sim.Read(tx, kCudesc),
                                sim.buckets[bucket].handles[kCudesc],
                                DescriptorKey(table, row, 0), &descriptor));
    }
    ++sim.calls[kDelta].scan;
    return value;
  }
  enum class HistoryColumn : uint8_t {
    kCustomer,
    kDistrict,
    kWarehouse,
    kDate
  };
  enum class HistoryOperator : uint8_t {
    kEqual,
    kLess,
    kLessEqual,
    kGreater,
    kGreaterEqual
  };
  struct HistoryPredicateTerm {
    HistoryColumn column;
    HistoryOperator op;
    bool date = false;
    int64_t integer = 0;
    std::array<char, 32> text{};
    uint8_t text_size = 0;
  };
  static bool ParseInt64(std::string_view value, int64_t* result) {
    if (value.empty()) return false;
    const auto parsed =
        std::from_chars(value.data(), value.data() + value.size(), *result);
    return parsed.ec == std::errc() &&
           parsed.ptr == value.data() + value.size();
  }
  static bool SetDate(std::string value, std::array<char, 32>* result,
                      uint8_t* result_size) {
    if (value.size() > 10 && value[10] == 'T') value[10] = ' ';
    if (value.size() >= result->size()) return false;
    result->fill(0);
    memcpy(result->data(), value.data(), value.size());
    *result_size = static_cast<uint8_t>(value.size());
    return true;
  }
  static std::optional<std::vector<HistoryPredicateTerm>>
  CompileHistoryPredicate(const rapidjson::Value& predicates) {
    if (predicates.Empty()) return std::nullopt;
    std::vector<HistoryPredicateTerm> result;
    result.reserve(predicates.Size());
    for (const auto& term : predicates.GetArray()) {
      HistoryPredicateTerm compiled{};
      const std::string column = term[0].GetString();
      if (column == "h_c_id")
        compiled.column = HistoryColumn::kCustomer;
      else if (column == "h_c_d_id")
        compiled.column = HistoryColumn::kDistrict;
      else if (column == "h_c_w_id")
        compiled.column = HistoryColumn::kWarehouse;
      else if (column == "h_date")
        compiled.column = HistoryColumn::kDate;
      else
        return std::nullopt;

      const std::string op = term[1].GetString();
      if (op == "=")
        compiled.op = HistoryOperator::kEqual;
      else if (op == "<")
        compiled.op = HistoryOperator::kLess;
      else if (op == "<=")
        compiled.op = HistoryOperator::kLessEqual;
      else if (op == ">")
        compiled.op = HistoryOperator::kGreater;
      else if (op == ">=")
        compiled.op = HistoryOperator::kGreaterEqual;
      else
        return std::nullopt;

      const std::string value = Text(term[2]);
      compiled.date = compiled.column == HistoryColumn::kDate;
      if (compiled.date) {
        if (!SetDate(value, &compiled.text, &compiled.text_size))
          return std::nullopt;
      } else if (!ParseInt64(value, &compiled.integer)) {
        return std::nullopt;
      }
      result.push_back(compiled);
    }
    return result;
  }
  static const char* HistoryColumnName(HistoryColumn column) {
    switch (column) {
      case HistoryColumn::kCustomer:
        return "h_c_id";
      case HistoryColumn::kDistrict:
        return "h_c_d_id";
      case HistoryColumn::kWarehouse:
        return "h_c_w_id";
      case HistoryColumn::kDate:
        return "h_date";
    }
    return "";
  }
  static int CompareHistoryValues(const HistoryPredicateTerm& term,
                                  const Table::HistoryProjection& base,
                                  const Row* patch, bool have_base,
                                  bool* available) {
    *available = false;
    const auto field = patch ? patch->find(HistoryColumnName(term.column))
                             : Row::const_iterator{};
    if (patch && field != patch->end()) {
      *available = true;
      if (term.date) {
        std::array<char, 32> value{};
        uint8_t value_size;
        if (!SetDate(field->second, &value, &value_size)) return 1;
        return std::string_view(value.data(), value_size)
            .compare(std::string_view(term.text.data(), term.text_size));
      }
      int64_t value;
      if (!ParseInt64(field->second, &value)) return 1;
      return value < term.integer ? -1 : value > term.integer ? 1 : 0;
    }
    if (!have_base) return 0;
    *available = true;
    if (term.date) {
      return std::string_view(base.date.data(), base.date_size)
          .compare(std::string_view(term.text.data(), term.text_size));
    }
    int64_t value = 0;
    switch (term.column) {
      case HistoryColumn::kCustomer:
        value = base.c_id;
        break;
      case HistoryColumn::kDistrict:
        value = base.d_id;
        break;
      case HistoryColumn::kWarehouse:
        value = base.w_id;
        break;
      case HistoryColumn::kDate:
        break;
    }
    return value < term.integer ? -1 : value > term.integer ? 1 : 0;
  }
  static bool MatchesHistory(
      const Table& table, uint64_t row, const Row* patch, bool merged,
      const std::vector<HistoryPredicateTerm>& predicates) {
    if (patch && patch->count("$delete")) return false;
    const bool have_base = merged && row < table.history_base.size();
    static const Table::HistoryProjection empty{};
    const auto& base = have_base ? table.history_base[row] : empty;
    for (const auto& term : predicates) {
      bool available;
      const int cmp =
          CompareHistoryValues(term, base, patch, have_base, &available);
      if (!available) return false;
      switch (term.op) {
        case HistoryOperator::kEqual:
          if (cmp != 0) return false;
          break;
        case HistoryOperator::kLess:
          if (cmp >= 0) return false;
          break;
        case HistoryOperator::kLessEqual:
          if (cmp > 0) return false;
          break;
        case HistoryOperator::kGreater:
          if (cmp <= 0) return false;
          break;
        case HistoryOperator::kGreaterEqual:
          if (cmp < 0) return false;
          break;
      }
    }
    return true;
  }
  std::vector<uint64_t> Lookup(SqlTxn& tx, Table& table,
                               const rapidjson::Value& command,
                               std::map<uint64_t, Row>* fetched = nullptr) {
    std::vector<uint64_t> result;
    if (table.pk.empty()) {
      // History has no PK. This intentionally preserves the generator's
      // expensive filter scan and its nonmatching timestamp predicates.
      const auto compiled = CompileHistoryPredicate(command["predicate"]);
      const auto end = table.next.load();
      for (uint64_t first = 0; first < end; first += sim.cfg.cu_rows) {
        const auto bucket = Bucket(table, first);
        auto prefix = DeltaKey(table, first);
        prefix.resize(16);
        const Slice lo(prefix);
        auto options = sim.Read(tx, kDelta);
        options.prefix_same_as_start = true;
        options.auto_prefix_mode = true;
        std::unique_ptr<Iterator> it(tx.Get(bucket)->GetIterator(
            options, sim.buckets[bucket].handles[kDelta]));
        std::map<uint64_t, Row> patches;
        for (it->Seek(lo); it->Valid() && it->key().starts_with(lo);
             it->Next()) {
          const auto key = it->key();
          const auto row = first + Number(key.data() + 16, 4);
          Row patch = Decode(it->value().ToString());
          auto& combined = patches[row];
          if (patch.count("$delete"))
            combined = std::move(patch);
          else
            for (auto& field : patch)
              combined[field.first] = std::move(field.second);
        }
        Check(it->status());
        if (first < table.base_count && merged_) {
          std::string descriptor;
          Check(tx.Get(bucket)->Get(
              sim.Read(tx, kCudesc), sim.buckets[bucket].handles[kCudesc],
              DescriptorKey(table, first, 0), &descriptor));
        }
        auto patch = patches.begin();
        for (uint64_t row = first; row < std::min(first + sim.cfg.cu_rows, end);
             ++row) {
          while (patch != patches.end() && patch->first < row) ++patch;
          const Row* overlay = patch != patches.end() && patch->first == row
                                   ? &patch->second
                                   : nullptr;
          bool matched;
          if (compiled) {
            matched = MatchesHistory(table, row, overlay, merged_, *compiled);
          } else {
            Row value = row < table.base_count && merged_
                            ? Decode(Base(table, row))
                            : Row{};
            if (overlay) {
              if (overlay->count("$delete"))
                value.clear();
              else
                for (const auto& field : *overlay)
                  value[field.first] = field.second;
            }
            matched = Matches(value, command["predicate"]);
            if (matched && fetched) fetched->emplace(row, std::move(value));
          }
          if (matched) {
            result.push_back(row);
            if (compiled && fetched) {
              Row value = row < table.base_count && merged_
                              ? Decode(Base(table, row))
                              : Row{};
              if (overlay) {
                if (overlay->count("$delete"))
                  value.clear();
                else
                  for (const auto& field : *overlay)
                    value[field.first] = field.second;
              }
              fetched->emplace(row, std::move(value));
            }
          }
        }
        ++sim.calls[kDelta].scan;
      }
      return result;
    }
    const auto& lookup = command["lookup"];
    Row equal;
    for (const auto& field : lookup["equality_prefix"].GetArray())
      equal[field[0].GetString()] = Text(field[1]);
    const auto prefix = IndexKey(table, equal, equal.size());
    const Slice lo(prefix);
    for (unsigned bucket = 0; bucket < sim.cfg.buckets; ++bucket) {
      auto options = sim.Read(tx, kIndex);
      if (std::string(lookup["kind"].GetString()) == "get") {
        std::string tid;
        auto status = tx.Get(bucket)->Get(
            options, sim.buckets[bucket].handles[kIndex], prefix, &tid);
        if (status.IsNotFound()) continue;
        Check(status);
        Require(tid.size() == 8, "invalid model index TID");
        const auto row = Number(tid.data(), 8);
        auto value = Read(tx, table, row);
        if (Matches(value, command["predicate"])) {
          result.push_back(row);
          if (fetched) fetched->emplace(row, std::move(value));
        }
        ++sim.calls[kIndex].get;
      } else {
        options.auto_prefix_mode = true;
        std::unique_ptr<Iterator> it(tx.Get(bucket)->GetIterator(
            options, sim.buckets[bucket].handles[kIndex]));
        for (it->Seek(lo); it->Valid() && it->key().starts_with(lo);
             it->Next()) {
          Require(it->value().size() == 8, "invalid model index TID");
          const auto row = Number(it->value().data(), 8);
          auto value = Read(tx, table, row);
          if (Matches(value, command["predicate"])) {
            result.push_back(row);
            if (fetched) fetched->emplace(row, std::move(value));
          }
        }
        Check(it->status());
        ++sim.calls[kIndex].scan;
      }
    }
    return result;
  }
  void Merge() {
    const auto start = Clock::now();
    for (auto& entry : tables) {
      auto& table = *entry.second;
      for (uint64_t first = 0; first < table.base_count;
           first += sim.cfg.cu_rows) {
        SqlTxn tx(&sim);
        const auto end = std::min(first + sim.cfg.cu_rows, table.base_count);
        for (unsigned col = 0; col <= table.columns.size(); ++col)
          Put(tx, table, kCudesc, first, DescriptorKey(table, first, col),
              "model-cu:" + std::to_string(first));
        const auto bucket = Bucket(table, first);
        auto lower = DeltaKey(table, first);
        lower.resize(
            16);  // Delta all-version API treats lower bound as a prefix.
        const auto upper = Successor(lower);
        const Slice lo(lower), hi(upper);
        auto options = sim.Read(tx, kDelta);
        options.iterate_lower_bound = &lo;
        options.iterate_upper_bound = &hi;
        options.prefix_same_as_start = true;
        options.auto_prefix_mode = true;
        std::unique_ptr<AllVersionsIterator> it(
            sim.buckets[bucket].db->GetAllVersionsForDelta(
                options, sim.buckets[bucket].handles[kDelta]));
        tx.Get(bucket)->RegisterAllversionIterator(it.get());
        uint64_t count = 0;
        for (it->SeekToFirst(); it->Valid(); it->Next()) {
          const auto source = it->Entry();
          Require(source.key == Slice(DeltaKey(table, first + count)) &&
                      source.value == Slice(Base(table, first + count)) &&
                      source.xmin_type == SequenceType::CSN &&
                      source.xmin < tx.snapshot &&
                      source.xmax_type == SequenceType::UNKNOWN,
                  "base merge source identity/value/visibility mismatch");
          Check(tx.Get(bucket)->Delete(sim.buckets[bucket].handles[kDelta],
                                       source.key));
          ++count;
        }
        Check(it->status());
        Require(count == end - first,
                "base merge lost Delta rows: " + table.name +
                    " first=" + std::to_string(first) +
                    " expected=" + std::to_string(end - first) +
                    " actual=" + std::to_string(count));
        it.reset();
        tx.FlushCommand();
        tx.Commit("tpcc-base-merge");
      }
    }
    merged_ = true;
    sim.DrainFull();
    for (auto& bucket : sim.buckets) Check(bucket.db->ContinueBackgroundWork());
    std::printf("phase=base_merge_drain seconds=%.6f\n", Seconds(start));
  }
  void Execute(const rapidjson::Value& command, unsigned client) {
    auto& table = *tables.at(command["table"].GetString());
    const std::string operation = command["op"].GetString();
    // The warehouse is a real shared hotspot; serialize its row before taking
    // the command snapshot. Other generated clients have disjoint row domains.
    std::unique_lock<std::mutex> hotspot(warehouse_, std::defer_lock);
    if (table.name == "warehouse" && operation != "select") hotspot.lock();
    SqlTxn tx(&sim);
    std::vector<std::pair<uint64_t, Row>> changed;
    if (operation == "insert" || operation == "upsert") {
      uint64_t pending = 0, last_tid = 0;
      for (const auto& values : command["rows"].GetArray()) {
        Row row;
        for (rapidjson::SizeType i = 0; i < values.Size(); ++i)
          row[command["columns"][i].GetString()] = Text(values[i]);
        // Current reference UPSERT timestamps identify fresh rows. A conflict
        // must be explicitly handled rather than silently counted as insert.
        const uint64_t tid = table.next.fetch_add(1);
        last_tid = tid;
        Put(tx, table, kDelta, tid, DeltaKey(table, tid), Encode(row));
        if (flush_batch_rows_ == 0) {
          Flush(tx, table, tid);
          if (!table.pk.empty()) Unique(tx, table, tid, row, true, true);
        } else {
          if (!table.pk.empty()) Unique(tx, table, tid, row, false, true);
          if (++pending >= flush_batch_rows_) {
            Flush(tx, table, tid);
            pending = 0;
          }
        }
        changed.emplace_back(tid, std::move(row));
      }
      if (pending != 0) Flush(tx, table, last_tid);
    } else {
      std::map<uint64_t, Row> fetched;
      const auto rows = Lookup(tx, table, command, &fetched);
      for (uint64_t tid : rows) {
        if (operation == "select") continue;
        Row row = std::move(fetched.at(tid));
        Row patch;
        if (operation == "delete") {
          patch["$delete"] = "1";
          if (!table.pk.empty()) {
            const auto bucket = Bucket(table, tid);
            Check(tx.Get(bucket)->Delete(sim.buckets[bucket].handles[kIndex],
                                         IndexKey(table, row)));
            table.index_deletes.fetch_add(1, std::memory_order_relaxed);
          }
          row.clear();
        } else
          patch = Assign(&row, command["set"].GetString(), Row{});
        // SQL light UPDATE/DELETE appends a new event at the same CU/offset;
        // it is not merge's physical consume of the original Delta key.
        const uint64_t event = 2 + tx.xid * clients_ + client;
        Put(tx, table, kDelta, tid, DeltaKey(table, tid, event), Encode(patch));
        Flush(tx, table, tid);
        changed.emplace_back(tid, std::move(row));
      }
    }
    tx.FlushCommand();
    tx.Commit("tpcc-sql-autocommit");
    if (!changed.empty()) {
      std::lock_guard<std::mutex> lock(table.oracle_mutex);
      for (auto& row : changed) table.oracle[row.first] = std::move(row.second);
    }
  }
  void Phase(const std::string& phase) {
    // Parsing is outside the storage timing, just as SQL parsing is not part
    // of the RocksDB component. Preserve per-client original command order.
    std::vector<std::vector<Json>> commands(clients_);
    for (unsigned client = 0; client < clients_; ++client) {
      std::ifstream file(input_ / "trace" / phase /
                         ("client_" + std::to_string(client) + ".jsonl"));
      Require(file.good(), "missing client trace");
      std::string line;
      while (std::getline(file, line))
        commands[client].push_back(ParseJson(line));
    }
    const auto flushes = flushes_.load();
    const auto xlog_sync_before = sim.journal->GetSyncStats();
    const auto commit_before = sim.commit_ns.load();
    size_t statements = 0;
    for (const auto& stream : commands) statements += stream.size();
    const auto start = Clock::now();
    Parallel(
        clients_,
        [&](unsigned client) {
          for (const auto& command : commands[client]) Execute(command, client);
        },
        concurrent_clients());
    const auto elapsed = Seconds(start);
    const auto xlog_sync_after = sim.journal->GetSyncStats();
    std::printf(
        "phase=%s clients=%u statements_per_client=%zu seconds=%.6f "
        "flushes=%llu concurrent=%u statements=%zu commit_worker_seconds=%.6f "
        "xlog_syncs=%llu xlog_sync_seconds=%.6f\n",
        phase.c_str(), clients_, commands[0].size(), elapsed,
        (unsigned long long)(flushes_.load() - flushes), concurrent_clients(),
        statements, (sim.commit_ns.load() - commit_before) * 1e-9,
        static_cast<unsigned long long>(xlog_sync_after.calls -
                                        xlog_sync_before.calls),
        (xlog_sync_after.nanoseconds - xlog_sync_before.nanoseconds) * 1e-9);
  }
  void Queries(unsigned repeats) {
    auto queries = ParseJson(ReadFile(input_ / "queries.json"));
    const auto start = Clock::now();
    Parallel(
        clients_,
        [&](unsigned client) {
          for (unsigned repeat = 0; repeat < repeats; ++repeat)
            for (const auto& command : queries["point_queries"].GetArray())
              Execute(command, client);
        },
        concurrent_clients());
    std::printf(
        "phase=point_prefix_queries clients=%u repeats=%u seconds=%.6f\n",
        clients_, repeats, Seconds(start));
    // Explicit index-nested-loop Stock-Level plan. Orders are in the order_line
    // PK prefix; district bounds are read twice like the two scalar subqueries.
    // Independent COUNT(DISTINCT) oracle uses source CU bytes and committed
    // logical updates, rather than deriving the answer from index scan output.
    auto& district_table = *tables.at("district");
    const Row district_oracle = district_table.oracle.count(0)
                                    ? district_table.oracle.at(0)
                                    : Decode(Base(district_table, 0));
    const uint64_t expected_end =
        static_cast<uint64_t>(std::stold(district_oracle.at("d_next_o_id")));
    std::set<std::string> expected_items;
    auto& line_table = *tables.at("order_line");
    auto& stock_table = *tables.at("stock");
    for (uint64_t row = 0; row < line_table.next.load(); ++row) {
      const Row value = line_table.oracle.count(row)
                            ? line_table.oracle.at(row)
                            : Decode(Base(line_table, row));
      if (value.empty() || value.at("ol_w_id") != "1" ||
          value.at("ol_d_id") != "1")
        continue;
      const auto order = std::stoull(value.at("ol_o_id"));
      if (order < expected_end - 20 || order >= expected_end) continue;
      const auto& item = value.at("ol_i_id");
      const auto tid =
          std::stoull(item) - 1;  // Reference stock CSV: w, i order.
      const Row stock = stock_table.oracle.count(tid)
                            ? stock_table.oracle.at(tid)
                            : Decode(Base(stock_table, tid));
      Require(stock.at("s_w_id") == "1" && stock.at("s_i_id") == item,
              "reference stock CSV ordering changed");
      if (std::stold(stock.at("s_quantity")) < 15) expected_items.insert(item);
    }
    const auto stock_start = Clock::now();
    stock_count_.store(0);
    Parallel(clients_, [&](unsigned) {
      for (unsigned repeat = 0; repeat < repeats; ++repeat) {
        SqlTxn tx(&sim);
        auto district = ParseJson(
            R"({"lookup":{"kind":"get","equality_prefix":[["d_w_id",1],["d_id",1]]},"predicate":[["d_w_id","=",1],["d_id","=",1]]})");
        auto& districts = *tables.at("district");
        std::map<uint64_t, Row> fetched;
        auto rows = Lookup(tx, districts, district, &fetched);
        Require(rows.size() == 1, "district scalar subquery row count");
        const auto end = static_cast<uint64_t>(
            std::stold(fetched.at(rows[0]).at("d_next_o_id")));
        fetched.clear();
        rows = Lookup(tx, districts, district, &fetched);
        const auto begin = static_cast<uint64_t>(std::stold(
                               fetched.at(rows[0]).at("d_next_o_id"))) -
                           20;
        std::set<std::string> items;
        auto& lines = *tables.at("order_line");
        auto& stock = *tables.at("stock");
        for (uint64_t order = begin; order < end; ++order) {
          auto lookup = ParseJson(
              "{\"lookup\":{\"kind\":\"prefix\",\"equality_prefix\":[[\"ol_w_"
              "id\",1],[\"ol_d_id\",1],[\"ol_o_id\"," +
              std::to_string(order) +
              "]]},\"predicate\":[[\"ol_w_id\",\"=\",1],[\"ol_d_id\",\"=\",1],["
              "\"ol_o_id\",\"=\"," +
              std::to_string(order) + "]]}");
          std::map<uint64_t, Row> line_values;
          for (uint64_t row : Lookup(tx, lines, lookup, &line_values)) {
            const auto item = line_values.at(row).at("ol_i_id");
            auto point = ParseJson(
                "{\"lookup\":{\"kind\":\"get\",\"equality_prefix\":[[\"s_w_"
                "id\",1],[\"s_i_id\"," +
                item +
                "]]},\"predicate\":[[\"s_w_id\",\"=\",1],[\"s_i_id\",\"=\"," +
                item + "]]}");
            std::map<uint64_t, Row> stock_values;
            for (uint64_t tid : Lookup(tx, stock, point, &stock_values))
              if (std::stold(stock_values.at(tid).at("s_quantity")) < 15)
                items.insert(item);
          }
        }
        tx.Rollback();
        Require(items == expected_items,
                "Stock-Level DISTINCT result mismatch");
        stock_count_.fetch_add(items.size());
      }
    }, concurrent_clients());
    std::printf(
        "phase=stock_level plan=index_nested_loop clients=%u repeats=%u "
        "result_sum=%llu seconds=%.6f\n",
        clients_, repeats, (unsigned long long)stock_count_.load(),
        Seconds(stock_start));
  }
  void Verify(const char* label) {
    SqlTxn tx(&sim);
    uint64_t count = 0;
    for (auto& entry : tables) {
      auto& table = *entry.second;
      for (const auto& row : table.oracle) {
        const auto actual = Read(tx, table, row.first);
        Require(actual.size() == row.second.size(),
                "row shape mismatch: " + table.name);
        for (const auto& field : row.second)
          Require(Compare(actual.at(field.first), field.second) == 0,
                  "row value mismatch: " + table.name + "." + field.first);
        ++count;
      }
    }
    tx.Rollback();
    std::printf("verify=%s changed_rows=%llu PASS\n", label,
                (unsigned long long)count);
  }
  void VerifyIndex() {
    struct IndexCount {
      const Table* table;
      uint64_t keys = 0;
    };
    std::map<uint64_t, IndexCount> counts;
    for (const auto& entry : tables) {
      const auto& table = *entry.second;
      if (table.pk.empty()) continue;
      const auto prefix = Meta(table.id + 1000);
      counts.emplace(Number(prefix.data(), 8), IndexCount{&table});
    }

    uint64_t total = 0;
    for (unsigned bucket = 0; bucket < sim.cfg.buckets; ++bucket) {
      SqlTxn tx(&sim);
      auto options = sim.Read(tx, kIndex);
      options.total_order_seek = true;
      // A raw KVPack metadata prefix is not a seek key for the comparator.
      // Walk each bucket once and tally the relation prefix on full keys.
      std::unique_ptr<Iterator> it(tx.Get(bucket)->GetIterator(
          options, sim.buckets[bucket].handles[kIndex]));
      for (it->SeekToFirst(); it->Valid(); it->Next()) {
        const auto key = it->key();
        Require(key.size() >= 11, "invalid index key");
        const auto count = counts.find(Number(key.data(), 8));
        Require(count != counts.end(), "unexpected index relation");
        ++count->second.keys;
        ++total;
      }
      Check(it->status());
      it.reset();
      tx.Rollback();
    }
    for (const auto& entry : counts) {
      const auto& count = entry.second;
      const auto& table = *count.table;
      const uint64_t expected = table.index_puts.load(std::memory_order_relaxed) -
                                table.index_deletes.load(
                                    std::memory_order_relaxed);
      Require(count.keys == expected,
              "index key count mismatch: " + table.name +
                  " expected=" + std::to_string(expected) +
                  " actual=" + std::to_string(count.keys));
    }
    std::printf("verify=index keys=%llu PASS\n",
                static_cast<unsigned long long>(total));
  }
  Simulation sim;

 private:
  fs::path input_;
  std::map<std::string, std::unique_ptr<Table>> tables;
  std::mutex warehouse_;
  std::atomic<uint64_t> stock_count_{0};
  std::atomic<uint64_t> flushes_{0};
  std::set<std::string> phases_;
  unsigned clients_ = 16;
  unsigned max_concurrent_ = 0;
  unsigned flush_batch_rows_ = 0;
  bool offline_index_skip_unique_ = false;
  bool merged_ = false;
};

int Run(int argc, char** argv) {
  fs::path input;
  unsigned repeats = 3;
  unsigned clients_opt = 0;
  unsigned max_concurrent = 0;
  unsigned flush_batch_rows = 0;
  bool offline_index_skip_unique = false;
  bool verify_index = false;
  std::string phases;
  std::vector<char*> common{argv[0]};
  for (int i = 1; i < argc; ++i) {
    std::string option(argv[i]);
    if (option.rfind("--profile=", 0) == 0)
      input = option.substr(10);
    else if (option.rfind("--query-repeats=", 0) == 0)
      repeats = unsigned(std::stoul(option.substr(16)));
    else if (option.rfind("--clients=", 0) == 0)
      clients_opt = unsigned(std::stoul(option.substr(10)));
    else if (option.rfind("--max-concurrent=", 0) == 0) {
      const std::string_view value(option.data() + 17, option.size() - 17);
      const auto parsed = std::from_chars(value.begin(), value.end(),
                                          max_concurrent);
      Require(parsed.ec == std::errc() && parsed.ptr == value.end(),
              "--max-concurrent expects an unsigned integer");
    } else if (option.rfind("--flush_batch_rows=", 0) == 0)
      flush_batch_rows = unsigned(std::stoul(option.substr(19)));
    else if (option == "--offline_index_skip_unique")
      offline_index_skip_unique = true;
    else if (option == "--verify_index")
      verify_index = true;
    else if (option.rfind("--phases=", 0) == 0)
      phases = option.substr(9);
    else
      common.push_back(argv[i]);
  }
  Require(!input.empty(), "--profile=REFERENCE_PROFILE_WITH_BASE_CSV required");
  auto config = Parse(static_cast<int>(common.size()), common.data());
  config.threads = 16;
  config.full_ingest = true;
  Workload workload(config, input);
  if (clients_opt != 0) {
    workload.SetClients(clients_opt);
  } else {
    auto profile = ParseJson(ReadFile(input / "profile.json"));
    Require(profile.HasMember("config") &&
                profile["config"].HasMember("write_clients"),
            "profile.json has no config.write_clients");
    workload.SetClients(profile["config"]["write_clients"].GetUint());
  }
  workload.SetMaxConcurrent(max_concurrent);
  workload.SetFlushBatchRows(flush_batch_rows);
  workload.SetOfflineIndexSkipUnique(offline_index_skip_unique);
  if (!phases.empty()) workload.SetPhases(phases);
  const auto start = Clock::now();
  workload.sim.Open("primary");
  if (workload.has_phase("load")) workload.Load();
  if (workload.has_phase("merge")) workload.Merge();
  if (workload.has_phase("insert")) workload.Phase("insert");
  if (workload.has_phase("delete")) workload.Phase("delete");
  // The reference workload runs its query suite once, after both write phases.
  // Keep the stock-level query at that point so reads see the final DML state.
  if (workload.has_phase("queries")) workload.Queries(repeats);
  workload.sim.DrainFull();
  const double pipeline = Seconds(start);
  workload.Verify("after-drain");
  if (verify_index) workload.VerifyIndex();
  workload.sim.Close();
  workload.sim.Open("primary");
  workload.Verify("reopen");
  workload.sim.Close();
  std::printf(
      "RESULT PASS mode=tpcc-storage clients=%u flush_batch_rows=%u "
      "offline_index_skip_unique=%d phases=%s pipeline_seconds=%.6f "
      "total_seconds=%.6f concurrent=%u\n",
      workload.clients(), flush_batch_rows, offline_index_skip_unique ? 1 : 0,
      phases.empty() ? "all" : phases.c_str(), pipeline, Seconds(start),
      workload.concurrent_clients());
  return 0;
}
}  // namespace tpcc
}  // namespace gaussdb_sim
}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  std::setvbuf(stdout, nullptr, _IOLBF, 0);
  try {
    return ROCKSDB_NAMESPACE::gaussdb_sim::tpcc::Run(argc, argv);
  } catch (const std::exception& error) {
    std::fprintf(stderr, "RESULT FAIL: %s\n", error.what());
    return 1;
  }
}
