// Standalone model validation; link with librocksdb and pthread.
#include "tools/sst_delay_env.h"

#include <cassert>
#include <filesystem>
#include <iostream>
#include <vector>

using namespace ROCKSDB_NAMESPACE;

int main(int argc, char** argv) {
  assert(argc == 2);  // Caller supplies a new temporary directory.
  const std::string root = argv[1];
  assert(!std::filesystem::exists(root));
  std::filesystem::create_directories(root);
  sst_delay::Config config;
  config.read_us = 2000;
  config.upload_us = 3000;
  config.chunk_kib = 512;
  config.cache_mib = 1;
  auto state = std::make_shared<sst_delay::State>(config);
  sst_delay::FileSystem fs(Env::Default()->GetFileSystem(), state);
  IOOptions io;
  FileOptions file_options;
  const size_t chunk = config.chunk_kib << 10;
  const std::string payload(chunk, 'x');
  for (const char* suffix : {"000001.log", "MANIFEST-000001"}) {
    std::unique_ptr<FSWritableFile> file;
    assert(fs.NewWritableFile(root + "/" + suffix, file_options, &file, nullptr)
               .ok());
    assert(file->Append(payload, io, nullptr).ok());
    assert(file->Sync(io, nullptr).ok());
    assert(file->Close(io, nullptr).ok());
  }
  assert(state->Snapshot().upload_requests == 0);
  std::unique_ptr<FSWritableFile> output;
  const auto sst = root + "/000002.sst";
  assert(fs.NewWritableFile(sst, file_options, &output, nullptr).ok());
  for (int i = 0; i < 3; ++i) assert(output->Append(payload, io, nullptr).ok());
  assert(state->Snapshot().upload_requests == 0);
  assert(output->Sync(io, nullptr).ok());
  assert(output->Fsync(io, nullptr).ok());
  assert(output->Close(io, nullptr).ok());
  output.reset();
  assert(state->Snapshot().upload_requests == 1);
  assert(state->Snapshot().upload_bytes == chunk * 3);

  std::unique_ptr<FSRandomAccessFile> input;
  assert(fs.NewRandomAccessFile(sst, file_options, &input, nullptr).ok());
  char scratch[32];
  Slice result;
  const auto read = [&](uint64_t offset) {
    assert(input->Read(offset, 16, io, &result, scratch, nullptr).ok());
    assert(result == Slice(std::string(16, 'x')));
  };
  read(0);
  read(16);
  assert(state->Snapshot().get_requests == 1);  // Cache hit costs no GET.
  read(chunk - 8);
  assert(state->Snapshot().get_requests == 2);  // Cross-range read.
  read(chunk * 2);
  read(0);
  assert(state->Snapshot().get_requests == 4);  // Capacity eviction.
  FSReadRequest requests[2];
  char a[16], b[16];
  requests[0].offset = chunk;
  requests[0].len = 16;
  requests[0].scratch = a;
  requests[1].offset = chunk * 2;
  requests[1].len = 16;
  requests[1].scratch = b;
  assert(input->MultiRead(requests, 2, io, nullptr).ok());
  for (auto& request : requests) {
    assert(request.status.ok());
    assert(request.result == Slice(std::string(16, 'x')));
  }
  assert(input->Prefetch(0, chunk, io, nullptr).IsNotSupported());
  input.reset();
  std::unique_ptr<FSSequentialFile> sequential;
  assert(fs.NewSequentialFile(sst, file_options, &sequential, nullptr).ok());
  assert(sequential->Skip(chunk).ok());
  assert(sequential->Read(16, io, &result, scratch, nullptr).ok());
  assert(result == Slice(std::string(16, 'x')));
  sequential.reset();
  const auto before_local_reads = state->Snapshot().read_calls;
  assert(fs.NewRandomAccessFile(root + "/MANIFEST-000001", file_options, &input,
                                nullptr)
             .ok());
  assert(input->Read(0, 16, io, &result, scratch, nullptr).ok());
  assert(state->Snapshot().read_calls == before_local_reads);
  input.reset();

  // Concurrent readers must share the same in-flight GET.
  config.read_us = 20000;
  auto shared = std::make_shared<sst_delay::State>(config);
  const auto id = shared->FileId(sst);
  const auto ready1 = shared->ReadReady(id, chunk, 0, 16);
  const auto ready2 = shared->ReadReady(id, chunk, 0, 16);
  assert(ready1 == ready2 && shared->Snapshot().get_requests == 1);
  std::thread first([&] { shared->WaitRead(ready1); });
  std::thread second([&] { shared->WaitRead(ready2); });
  first.join();
  second.join();

  // Shared bandwidth must bound aggregate upload throughput, not each writer.
  config.upload_us = 0;
  config.bandwidth_mib = 128;
  sst_delay::State limited(config);
  const auto start = sst_delay::State::Clock::now();
  std::thread upload1([&] { limited.Upload(4 << 20); });
  std::thread upload2([&] { limited.Upload(4 << 20); });
  upload1.join();
  upload2.join();
  const auto elapsed = sst_delay::State::Clock::now() - start;
  assert(elapsed >= std::chrono::milliseconds(60));  // 8 MiB / 128 MiB/s.
  assert(limited.Snapshot().upload_bytes == (8 << 20));
  assert(limited.Snapshot().upload_requests == 2);
  std::filesystem::remove_all(root);
  std::cout << "SST delay model checks passed: scope, upload-once, cache hits, "
               "range boundaries, eviction, MultiRead, sequential reads, "
               "shared GET and aggregate bandwidth.\n";
}
