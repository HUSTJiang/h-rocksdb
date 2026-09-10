// Offline epoch MANIFEST inspector. Reads a MANIFEST file record by
// record (log framing + VersionEdit decode) and prints the embedded epoch
// records in a compact human-readable form. Read-only; never opens the DB.
//
// Usage: epoch_diag_tool <manifest_file> [--route=N] [--kind=NAME]
//        [--seq-lo=N] [--seq-hi=N]
//   NAME in {config,partition,routedelta,prestage,flush,scatter,sink,
//            snapshot}. Without filters every epoch record is printed.
#include <cinttypes>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <string>
#include <vector>

#include "db/epoch/epoch_manifest_records.h"
#include "db/log_reader.h"
#include "db/version_edit.h"
#include "env/composite_env_wrapper.h"
#include "file/sequence_file_reader.h"
#include "rocksdb/env.h"
#include "rocksdb/slice.h"
#include "rocksdb/status.h"

using namespace ROCKSDB_NAMESPACE;
using namespace ROCKSDB_NAMESPACE::epoch;

namespace {
class NullReporter : public log::Reader::Reporter {
 public:
  void Corruption(size_t /*bytes*/, const Status& /*status*/) override {}
};

const char* KindName(ManifestRecordKind k) {
  switch (k) {
    case ManifestRecordKind::kConfig:
      return "config";
    case ManifestRecordKind::kPartitionFiles:
      return "partition";
    case ManifestRecordKind::kRouteDelta:
      return "routedelta";
    case ManifestRecordKind::kPrestageDelta:
      return "prestage";
    case ManifestRecordKind::kHandleFlush:
      return "flush";
    case ManifestRecordKind::kHandleScatter:
      return "scatter";
    case ManifestRecordKind::kHandleSink:
      return "sink";
    case ManifestRecordKind::kHandleSnapshot:
      return "snapshot";
    default:
      return "?";
  }
}

bool KindMatches(ManifestRecordKind k, const std::string& f) {
  if (f.empty()) return true;
  return f == KindName(k);
}

uint64_t RecordRoute(const EpochManifestRecord& r) {
  switch (r.kind) {
    case ManifestRecordKind::kHandleFlush:
      return r.handle_flush.route;
    case ManifestRecordKind::kHandleScatter:
      return r.handle_scatter.route;
    case ManifestRecordKind::kHandleSink:
      return r.handle_sink.route;
    case ManifestRecordKind::kHandleSnapshot:
      return r.handle_snapshot.route;
    case ManifestRecordKind::kRouteDelta:
      return r.route_delta.route;
    default:
      return UINT64_MAX;
  }
}
}  // namespace

int main(int argc, char** argv) {
  if (argc < 2) {
    fprintf(stderr,
            "usage: %s <manifest_file> [--route=N] [--kind=NAME] "
            "[--seq-lo=N] [--seq-hi=N]\n",
            argv[0]);
    return 2;
  }
  const std::string path = argv[1];
  bool filter_route = false;
  uint64_t route = 0;
  std::string kind_filter;
  uint64_t seq_lo = 0, seq_hi = UINT64_MAX;
  for (int i = 2; i < argc; ++i) {
    if (strncmp(argv[i], "--route=", 8) == 0) {
      filter_route = true;
      route = strtoull(argv[i] + 8, nullptr, 10);
    } else if (strncmp(argv[i], "--kind=", 7) == 0) {
      kind_filter = argv[i] + 7;
    } else if (strncmp(argv[i], "--seq-lo=", 9) == 0) {
      seq_lo = strtoull(argv[i] + 9, nullptr, 10);
    } else if (strncmp(argv[i], "--seq-hi=", 9) == 0) {
      seq_hi = strtoull(argv[i] + 9, nullptr, 10);
    }
  }

  Env* env = Env::Default();
  std::unique_ptr<FSSequentialFile> file;
  Status s = env->GetFileSystem()->NewSequentialFile(
      path, FileOptions(), &file, /*dbg=*/nullptr);
  if (!s.ok()) {
    fprintf(stderr, "open failed: %s\n", s.ToString().c_str());
    return 1;
  }
  std::unique_ptr<SequentialFileReader> reader(
      new SequentialFileReader(std::move(file), path));
  NullReporter reporter;
  log::Reader log_reader(nullptr, std::move(reader), &reporter,
                         /*checksum=*/true, /*log_num=*/0);
  std::string scratch;
  Slice record;
  uint64_t edits = 0, epoch_edits = 0, printed = 0;
  while (log_reader.ReadRecord(&record, &scratch)) {
    ++edits;
    VersionEdit edit;
    s = edit.DecodeFrom(record);
    if (!s.ok()) {
      fprintf(stderr, "edit #%llu decode failed: %s\n",
              static_cast<unsigned long long>(edits), s.ToString().c_str());
      continue;
    }
    if (!edit.HasEpochSlabRecords()) continue;
    ++epoch_edits;
    std::vector<EpochManifestRecord> records;
    s = DecodeRecords(edit.GetEpochSlabRecords(), &records);
    if (!s.ok()) {
      fprintf(stderr, "edit #%llu epoch decode failed: %s\n",
              static_cast<unsigned long long>(edits), s.ToString().c_str());
      const std::string& blob = edit.GetEpochSlabRecords();
      fprintf(stderr, "epoch blob size=%zu hex=", blob.size());
      for (size_t i = 0; i < blob.size() && i < 256; ++i) {
        fprintf(stderr, "%02x", static_cast<unsigned char>(blob[i]));
      }
      fprintf(stderr, "\n");
      continue;
    }
    for (const auto& r : records) {
      if (r.record_seq < seq_lo || r.record_seq > seq_hi) continue;
      if (!KindMatches(r.kind, kind_filter)) continue;
      if (filter_route && RecordRoute(r) != route) continue;
      ++printed;
      printf("seq=%llu %s", static_cast<unsigned long long>(r.record_seq),
             KindName(r.kind));
      switch (r.kind) {
        case ManifestRecordKind::kConfig:
          printf(" version=%u seed=%llu", r.config.format_version,
                 static_cast<unsigned long long>(r.config.slab_hash_seed));
          break;
        case ManifestRecordKind::kPartitionFiles:
          printf(" L=%d P=%llu %s files=[",
                 r.partition_files.level,
                 static_cast<unsigned long long>(r.partition_files.partition),
                 r.partition_files.add ? "add" : "del");
          for (const auto& f : r.partition_files.files) {
            printf("%llu,", static_cast<unsigned long long>(f.file_number));
          }
          printf("]");
          break;
        case ManifestRecordKind::kHandleFlush: {
          printf(" route=%llu base=%llu allocs=[",
                 static_cast<unsigned long long>(r.handle_flush.route),
                 static_cast<unsigned long long>(r.handle_flush.base_generation));
          for (const auto& a : r.handle_flush.allocations) {
            printf("%u->%llu,", a.handle,
                   static_cast<unsigned long long>(a.file_number));
          }
          printf("] nkeys=%zu", r.handle_flush.key_updates.size());
          break;
        }
        case ManifestRecordKind::kHandleScatter: {
          printf(" route=%llu base=%llu remaps=[",
                 static_cast<unsigned long long>(r.handle_scatter.route),
                 static_cast<unsigned long long>(r.handle_scatter.base_generation));
          for (const auto& m : r.handle_scatter.remaps) {
            if (m.empty) {
              printf("%u->empty,", m.handle);
            } else {
              printf("%u->%llu,", m.handle,
                     static_cast<unsigned long long>(m.file_number));
            }
          }
          printf("]");
          break;
        }
        case ManifestRecordKind::kHandleSink:
          printf(" route=%llu base=%llu ndel=%zu retired=[",
                 static_cast<unsigned long long>(r.handle_sink.route),
                 static_cast<unsigned long long>(r.handle_sink.base_generation),
                 r.handle_sink.deleted_keys.size());
          for (Handle h : r.handle_sink.retired_handles) printf("%u,", h);
          printf("]");
          break;
        case ManifestRecordKind::kHandleSnapshot: {
          printf(" route=%llu gen=%llu next=%u files=[",
                 static_cast<unsigned long long>(r.handle_snapshot.route),
                 static_cast<unsigned long long>(r.handle_snapshot.generation),
                 r.handle_snapshot.next_handle);
          size_t retired = 0;
          for (const auto& e : r.handle_snapshot.handles) {
            if (e.state == HandleLocatorState::kFile) {
              printf("%u->%llu,", e.handle,
                     static_cast<unsigned long long>(e.file_number));
            } else {
              ++retired;
            }
          }
          printf("] retired=%zu nkeys=%zu", retired,
                 r.handle_snapshot.key_updates.size());
          break;
        }
        default:
          break;
      }
      printf("\n");
    }
  }
  fprintf(stderr, "edits=%llu epoch_edits=%llu printed=%llu\n",
          static_cast<unsigned long long>(edits),
          static_cast<unsigned long long>(epoch_edits),
          static_cast<unsigned long long>(printed));
  return 0;
}
