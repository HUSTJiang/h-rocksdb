// Included inside ROCKSDB_NAMESPACE by tiered_sst_file_system_test.cc.
// Model the supplied access OBS contract: metadata uses the local filesystem,
// SST payloads use object storage, cloud SST directories omit local payloads,
// cloud hardlinks are unsupported, and OBS deletion also removes local cache.
namespace {
class AccessObsSemanticFileSystem : public FileSystemWrapper {
 public:
  AccessObsSemanticFileSystem(const std::shared_ptr<TestBackend>& remote,
                             const std::shared_ptr<TestBackend>& local)
      : FileSystemWrapper(local), remote_(remote), local_(local) {
    remote_->delete_local_copy = local_;
  }
  const char* Name() const override { return "AccessObsSemanticFileSystem"; }
  IOStatus NewWritableFile(const std::string& f, const FileOptions& options,
                           std::unique_ptr<FSWritableFile>* out,
                           IODebugContext* dbg) override {
    if (!IsTable(f)) return local_->NewWritableFile(f, options, out, dbg);
    // OBS creates object prefixes implicitly. The object-store stand-in uses
    // directories only to keep its bytes in an isolated POSIX namespace.
    for (size_t pos = 1; (pos = f.find('/', pos)) != std::string::npos; ++pos) {
      auto s = remote_->CreateDirIfMissing(f.substr(0, pos), IOOptions(), dbg);
      if (!s.ok()) return s;
    }
    return remote_->NewWritableFile(f, options, out, dbg);
  }
  IOStatus NewRandomAccessFile(const std::string& f, const FileOptions& options,
                               std::unique_ptr<FSRandomAccessFile>* out,
                               IODebugContext* dbg) override {
    return (IsTable(f) ? remote_ : local_)
        ->NewRandomAccessFile(f, options, out, dbg);
  }
  IOStatus NewSequentialFile(const std::string& f, const FileOptions& options,
                             std::unique_ptr<FSSequentialFile>* out,
                             IODebugContext* dbg) override {
    return (IsTable(f) ? remote_ : local_)
        ->NewSequentialFile(f, options, out, dbg);
  }
  IOStatus GetFileSize(const std::string& f, const IOOptions& options,
                       uint64_t* size, IODebugContext* dbg) override {
    return (IsTable(f) ? remote_ : local_)->GetFileSize(f, options, size, dbg);
  }
  IOStatus DeleteFile(const std::string& f, const IOOptions& options,
                      IODebugContext* dbg) override {
    return (IsTable(f) ? remote_ : local_)->DeleteFile(f, options, dbg);
  }
  IOStatus RenameFile(const std::string& a, const std::string& b,
                      const IOOptions& options, IODebugContext* dbg) override {
    return (IsTable(a) ? remote_ : local_)->RenameFile(a, b, options, dbg);
  }
  IOStatus LinkFile(const std::string& a, const std::string& b,
                    const IOOptions& options, IODebugContext* dbg) override {
    if (IsTable(a)) return IOStatus::NotSupported("OBS has no hardlinks");
    return local_->LinkFile(a, b, options, dbg);
  }
  IOStatus GetChildren(const std::string& dir, const IOOptions& options,
                        std::vector<std::string>* out,
                        IODebugContext* dbg) override {
    const auto slash = dir.find_last_of('/');
    const auto name = dir.substr(slash == std::string::npos ? 0 : slash + 1);
    if (name != "index" && name != "delta" && name != "cudesc")
      return local_->GetChildren(dir, options, out, dbg);
    auto s = remote_->GetChildren(dir, options, out, dbg);
    if (s.IsNotFound()) { out->clear(); return IOStatus::OK(); }
    return s;
  }
 private:
  std::shared_ptr<TestBackend> remote_, local_;
};
}  // namespace

TEST_F(TieredSstTest, DbPushSyncErrorRecoversWithOldManifestPlacement) {
  options_.sst_local_storage = true;
  ASSERT_NO_FATAL_FAILURE(Open());
  for (int i = 0; i < 200; ++i) {
    ASSERT_OK(db_->Put(WriteOptions(), "k" + std::to_string(i),
                       "v" + std::to_string(i)));
  }
  ASSERT_OK(db_->Flush(FlushOptions()));
  const auto files = Files();
  ASSERT_EQ(files.size(), 1U);
  const auto& file = files[0];
  const auto path = file.db_path + "/" + file.relative_filename;
  local_->fail_next_journal_sync = true;
  SstTransferResult result;
  ASSERT_TRUE(TransferSstFile(db_.get(), db_->DefaultColumnFamily(),
                            file.file_number, SstFilePlacement::kRemote,
                            &result).IsIOError());
  // The failed publication acknowledgement leaves the local route active and
  // both complete copies intact, so cleanup is safe and the DB stays usable.
  ASSERT_OK(RetrySstTransferCleanup(db_->GetFileSystem(), path, &result));
  ASSERT_NO_FATAL_FAILURE(Verify());
  db_.reset();
  ASSERT_NO_FATAL_FAILURE(ColdReloadRoutes());
  ASSERT_NO_FATAL_FAILURE(Open());
  ASSERT_NO_FATAL_FAILURE(Verify());
  ASSERT_OK(db_->VerifyChecksum());
  // The old MANIFEST still says local; the durable journal record wins and
  // points the reopened DB at the remote payload.
  SstFilePlacement placement;
  ASSERT_OK(GetSstFilePlacement(db_->GetFileSystem(), path, &placement));
  ASSERT_EQ(placement, SstFilePlacement::kRemote);
}

TEST_F(TieredSstTest, AccessObsSeededThreeCfRoutingModel) {
  fs_.reset();
  auto make_env = [&] {
    auto obs = std::make_shared<AccessObsSemanticFileSystem>(remote_, local_);
    remote_env_ = NewCompositeEnv(obs);
    options_.env = remote_env_.get();
    options_.sst_local_file_system = local_;
    fs_ = NewTieredSstFileSystem(obs, local_);
  };
  make_env();
  options_.enable_delta_cf_acceleration = false;
  options_.enable_index_cf_acceleration = false;
  options_.enable_cudesc_cf_acceleration = false;
  options_.compression = kLZ4HCCompression;
  options_.create_missing_column_families = true;
  const std::array<std::string, 3> names{{"index", "delta", "cudesc"}};
  std::vector<ColumnFamilyDescriptor> descriptors{
      {kDefaultColumnFamilyName, ColumnFamilyOptions(options_)}};
  for (const auto& name : names) {
    ColumnFamilyOptions cf(options_);
    cf.cf_paths = {{"/db/" + name, 0}};
    descriptors.emplace_back(name, cf);
  }
  std::vector<ColumnFamilyHandle*> handles;
  auto close = [&] {
    for (auto* handle : handles) delete handle;
    handles.clear();
    db_.reset();
  };
  auto guard = MakeScopeGuard(close);
  auto open = [&] {
    DB* raw = nullptr;
    ASSERT_OK(DB::Open(options_, "/db", descriptors, &handles, &raw));
    db_.reset(raw);
  };
  ASSERT_NO_FATAL_FAILURE(open());
  auto storage_scope = [&](unsigned cf) {
    const std::string path = options_.db_paths.empty()
                                 ? std::string("/db")
                                 : options_.db_paths[0].path;
    return path + ":" + std::to_string(handles[cf + 1]->GetID());
  };
  std::array<std::map<std::string, std::string>, 3> model;
  auto verify = [&] {
    for (unsigned cf = 0; cf < 3; ++cf) {
      std::unique_ptr<Iterator> it(db_->NewIterator(ReadOptions(), handles[cf + 1]));
      it->SeekToFirst();
      for (const auto& item : model[cf]) {
        ASSERT_TRUE(it->Valid());
        ASSERT_EQ(it->key(), Slice(item.first));
        ASSERT_EQ(it->value(), Slice(item.second));
        std::string value;
        ASSERT_OK(db_->Get(ReadOptions(), handles[cf + 1], item.first, &value));
        ASSERT_EQ(value, item.second);
        it->Next();
      }
      ASSERT_FALSE(it->Valid());
      ASSERT_OK(it->status());
    }
    ASSERT_OK(db_->VerifyChecksum());
  };
  unsigned flushes = 0, moves = 0, reopenings = 0;
  for (uint32_t seed : {7U, 31U, 127U, 1021U, 8191U}) {
    SCOPED_TRACE(seed);
    std::mt19937 random(seed);
    for (unsigned step = 0; step < 200; ++step) {
      SCOPED_TRACE(step);
      const unsigned cf = random() % 3;
      std::string key(28, '\0');
      key[15] = static_cast<char>(cf + 1);
      key[19] = static_cast<char>(random() % 64);
      key[27] = 1;
      if (random() % 4 == 0) {
        ASSERT_OK(db_->Delete(WriteOptions(), handles[cf + 1], key));
        model[cf].erase(key);
      } else {
        const std::string value = std::to_string(seed) + "/" + std::to_string(step)
                                  + std::string(512, char('a' + random() % 26));
        ASSERT_OK(db_->Put(WriteOptions(), handles[cf + 1], key, value));
        model[cf][key] = value;
      }
      if (step % 5 == 4) {
        const bool local = random() % 2;
        const uint64_t budget = std::array<uint64_t, 3>{{0, 1, 65536}}[random() % 3];
        descriptors[cf + 1].options.sst_local_storage = local;
        descriptors[cf + 1].options.sst_local_storage_budget = budget;
        ASSERT_OK(db_->SetOptions(handles[cf + 1],
            {{"sst_local_storage", local ? "true" : "false"},
             {"sst_local_storage_budget", std::to_string(budget)}}));
        // Capacity-triggered migration is asynchronous. Let the previous
        // scope settle, then predict admission from the per-CF active local
        // bytes. Retired reader-pinned copies do not consume capacity.
        SstDrainStatus drain;
        const auto scope = storage_scope(cf);
        ASSERT_OK(WaitForSstDrain(db_->GetFileSystem(), scope, 5000, &drain));
        ASSERT_FALSE(drain.draining);
        const auto expected =
            local && (budget == 0 ||
                      (!drain.remote_only && drain.active_bytes < budget))
                ? SstFilePlacement::kLocal
                : SstFilePlacement::kRemote;
        const auto old_files = Files();
        std::set<uint64_t> old_numbers;
        for (const auto& file : old_files) old_numbers.insert(file.file_number);
        ASSERT_OK(db_->Flush(FlushOptions(), handles[cf + 1]));
        ++flushes;
        for (const auto& file : Files()) {
          if (old_numbers.count(file.file_number)) continue;
          ASSERT_EQ(file.column_family_name, names[cf]);
          const auto path = file.db_path + "/" + file.relative_filename;
          SstFilePlacement where;
          ASSERT_OK(GetSstFilePlacement(db_->GetFileSystem(), path, &where));
          ASSERT_EQ(where, expected);
          ASSERT_OK((where == SstFilePlacement::kLocal ? local_ : remote_)
                        ->FileExists(path, IOOptions(), nullptr));
        }
      }
      if (step % 17 == 16) {
        const auto files = Files();
        if (!files.empty()) {
          const auto& file = files[random() % files.size()];
          unsigned owner = 0;
          while (owner < 3 && names[owner] != file.column_family_name) ++owner;
          ASSERT_LT(owner, 3U);
          std::unique_ptr<Iterator> pinned(db_->NewIterator(ReadOptions(), handles[owner + 1]));
          pinned->SeekToFirst();
          const auto path = file.db_path + "/" + file.relative_filename;
          SstFilePlacement where;
          ASSERT_OK(GetSstFilePlacement(db_->GetFileSystem(), path, &where));
          SstTransferResult moved;
          // Remote placement is irreversible. A local SST moves to the shared
          // backend; an already-remote SST takes the idempotent no-copy path.
          ASSERT_OK(TransferSstFile(db_.get(), handles[owner + 1], file.file_number,
                                    SstFilePlacement::kRemote, &moved));
          ASSERT_EQ(moved.active_placement, SstFilePlacement::kRemote);
          for (const auto& item : model[owner]) {
            ASSERT_TRUE(pinned->Valid());
            ASSERT_EQ(pinned->key(), Slice(item.first));
            ASSERT_EQ(pinned->value(), Slice(item.second));
            pinned->Next();
          }
          ASSERT_FALSE(pinned->Valid());
          ASSERT_OK(pinned->status());
          pinned.reset();
          // The in-flight iterator pinned the old local copy; once it closes,
          // cleanup must remove it so only the remote payload remains.
          ASSERT_OK(RetrySstTransferCleanup(db_->GetFileSystem(), path, &moved));
          ASSERT_TRUE(local_->FileExists(path, IOOptions(), nullptr)
                          .IsNotFound());
          ASSERT_OK(remote_->FileExists(path, IOOptions(), nullptr));
          ++moves;
        }
      }
      if (step % 50 == 49) {
        CompactRangeOptions compact;
        compact.bottommost_level_compaction = BottommostLevelCompaction::kForce;
        ASSERT_OK(db_->CompactRange(compact, handles[cf + 1], nullptr, nullptr));
        ASSERT_NO_FATAL_FAILURE(verify());
      }
      if (step % 100 == 99) {
        for (unsigned c = 1; c <= 3; ++c)
          ASSERT_OK(db_->Flush(FlushOptions(), handles[c]));
        ASSERT_NO_FATAL_FAILURE(verify());
        close();
        fs_.reset();
        local_ = std::make_shared<TestBackend>(local_->backend());
        remote_ = std::make_shared<TestBackend>(remote_->backend());
        make_env();
        ASSERT_NO_FATAL_FAILURE(open());
        ASSERT_NO_FATAL_FAILURE(verify());
        ++reopenings;
      }
    }
  }
  ASSERT_OK(local_->FileExists("/db/CURRENT", IOOptions(), nullptr));
  ASSERT_TRUE(remote_->FileExists("/db/CURRENT", IOOptions(), nullptr).IsNotFound());
  fprintf(stdout, "sst_route_model seeds=5 operations=1000 flushes=%u transfers=%u cold_reopens=%u\n",
          flushes, moves, reopenings);
}

TEST_F(TieredSstTest, AccessObsConcurrentCapacityMigrationAndColdRecovery) {
  fs_.reset();
  auto make_env = [&] {
    auto obs = std::make_shared<AccessObsSemanticFileSystem>(remote_, local_);
    remote_env_ = NewCompositeEnv(obs);
    options_.env = remote_env_.get();
    options_.sst_local_file_system = local_;
    fs_ = NewTieredSstFileSystem(obs, local_);
  };
  make_env();
  options_.compression = kLZ4HCCompression;
  options_.disable_auto_compactions = true;
  options_.create_missing_column_families = true;
  options_.enable_delta_cf_acceleration = false;
  options_.enable_index_cf_acceleration = false;
  options_.enable_cudesc_cf_acceleration = false;
  const std::array<std::string, 3> names{{"index", "delta", "cudesc"}};
  std::vector<ColumnFamilyDescriptor> descriptors{
      {kDefaultColumnFamilyName, ColumnFamilyOptions(options_)}};
  for (const auto& name : names) {
    ColumnFamilyOptions cf(options_);
    cf.cf_paths = {{"/db/" + name, 0}};
    cf.sst_local_storage = true;
    cf.sst_local_storage_budget = 1;
    descriptors.emplace_back(name, cf);
  }
  std::vector<ColumnFamilyHandle*> handles;
  auto close = [&] {
    for (auto* handle : handles) delete handle;
    handles.clear();
    db_.reset();
  };
  auto guard = MakeScopeGuard(close);
  auto open = [&] {
    DB* raw = nullptr;
    ASSERT_OK(DB::Open(options_, "/db", descriptors, &handles, &raw));
    db_.reset(raw);
  };
  ASSERT_NO_FATAL_FAILURE(open());
  auto scope_for = [&](unsigned cf) {
    const std::string path =
        options_.db_paths.empty() ? std::string("/db") : options_.db_paths[0].path;
    return path + ":" + std::to_string(handles[cf + 1]->GetID());
  };
  auto key_for = [](unsigned cf, unsigned i) {
    std::string key(28, '\0');
    key[15] = static_cast<char>(cf + 1);
    key[16] = static_cast<char>(i >> 24);
    key[17] = static_cast<char>(i >> 16);
    key[18] = static_cast<char>(i >> 8);
    key[19] = static_cast<char>(i);
    key[27] = 1;
    return key;
  };
  auto value_for = [](unsigned cf) { return std::string(512, 'a' + cf); };
  std::atomic<bool> stop{false};
  std::atomic<unsigned> failures{0};
  std::vector<std::thread> threads;
  for (unsigned cf = 0; cf < 3; ++cf) {
    threads.emplace_back([&, cf] {
      for (unsigned i = 0; i < 240; ++i) {
        Status s = db_->Put(WriteOptions(), handles[cf + 1], key_for(cf, i),
                            value_for(cf));
        if (!s.ok()) ++failures;
        if (i % 48 == 47) {
          s = db_->Flush(FlushOptions(), handles[cf + 1]);
          if (!s.ok()) ++failures;
        }
      }
    });
    threads.emplace_back([&, cf] {
      for (unsigned round = 0; round < 40 && !stop.load(); ++round) {
        std::unique_ptr<Iterator> it(
            db_->NewIterator(ReadOptions(), handles[cf + 1]));
        for (it->SeekToFirst(); it->Valid(); it->Next()) {
          const std::string key = it->key().ToString();
          if (key.size() != 28 ||
              key[15] != static_cast<char>(cf + 1) ||
              it->value() != Slice(value_for(cf))) {
            ++failures;
            break;
          }
        }
        if (!it->status().ok()) ++failures;
        std::this_thread::yield();
      }
    });
  }
  for (auto& thread : threads) thread.join();
  stop.store(true);
  for (auto* handle : handles) {
    if (handle->GetName() != kDefaultColumnFamilyName) {
      ASSERT_OK(db_->Flush(FlushOptions(), handle));
    }
  }
  ASSERT_EQ(failures.load(), 0U);
  SstDrainStatus status;
  ASSERT_OK(WaitForSstDrain(db_->GetFileSystem(), "", 20000, &status));
  ASSERT_FALSE(status.draining);
  ASSERT_FALSE(status.remote_only);
  ASSERT_GE(status.completed_drains, 1U);
  ASSERT_EQ(status.failed_transfers, 0U);
  ASSERT_GT(local_->writes.load(), 0U);
  ASSERT_GT(remote_->writes.load(), 0U);
  ASSERT_GT(local_->delta_payload_bytes.load(), 0U);
  ASSERT_GT(remote_->delta_payload_bytes.load(), 0U);
  ASSERT_OK(db_->VerifyChecksum());

  // Quiesce one scope at a time: an active local SST makes the next flush go
  // remote and drain it. After the drain, active capacity is zero again.
  for (unsigned cf = 0; cf < 3; ++cf) {
    const auto scope = scope_for(cf);
    ASSERT_OK(WaitForSstDrain(db_->GetFileSystem(), scope, 20000, &status));
    if (status.active_bytes == 0) continue;
    std::string trigger = key_for(cf, 10000 + cf);
    ASSERT_OK(db_->Put(WriteOptions(), handles[cf + 1], trigger,
                       value_for(cf)));
    ASSERT_OK(db_->Flush(FlushOptions(), handles[cf + 1]));
    ASSERT_OK(WaitForSstDrain(db_->GetFileSystem(), scope, 20000, &status));
    ASSERT_FALSE(status.draining);
    ASSERT_FALSE(status.remote_only);
    ASSERT_EQ(status.active_bytes, 0U);
    ASSERT_GE(status.local_bytes, status.active_bytes);
  }
  // Capacity was reset by the drains above, so this flush must be local.
  std::set<uint64_t> old_numbers;
  for (const auto& file : Files()) old_numbers.insert(file.file_number);
  const auto local_before = local_->writes.load();
  ASSERT_OK(db_->Put(WriteOptions(), handles[2], key_for(1, 20000),
                     value_for(1)));
  ASSERT_OK(db_->Flush(FlushOptions(), handles[2]));
  ASSERT_EQ(local_->writes.load(), local_before + 1);
  bool reset_file_found = false;
  for (const auto& file : Files()) {
    if (old_numbers.count(file.file_number)) continue;
    const auto path = file.db_path + "/" + file.relative_filename;
    SstFilePlacement where;
    ASSERT_OK(GetSstFilePlacement(db_->GetFileSystem(), path, &where));
    ASSERT_EQ(where, SstFilePlacement::kLocal);
    ASSERT_OK(local_->FileExists(path, IOOptions(), nullptr));
    reset_file_found = true;
  }
  ASSERT_TRUE(reset_file_found);
  ASSERT_OK(WaitForSstDrain(db_->GetFileSystem(), "", 20000, &status));
  ASSERT_FALSE(status.draining);
  const uint64_t total_drains = status.completed_drains;
  const uint64_t local_payload = local_->payload_bytes.load();
  const uint64_t remote_payload = remote_->payload_bytes.load();

  // Cold recovery: metadata stays local, payloads follow their journal
  // placement, and every value/checksum survives concurrent migration.
  for (auto* handle : handles) delete handle;
  handles.clear();
  db_.reset();
  fs_.reset();
  local_ = std::make_shared<TestBackend>(local_->backend());
  remote_ = std::make_shared<TestBackend>(remote_->backend());
  make_env();
  ASSERT_NO_FATAL_FAILURE(open());
  ASSERT_OK(db_->VerifyChecksum());
  std::array<unsigned, 3> recovered{};
  for (unsigned cf = 0; cf < 3; ++cf) {
    std::unique_ptr<Iterator> it(
        db_->NewIterator(ReadOptions(), handles[cf + 1]));
    for (it->SeekToFirst(); it->Valid(); it->Next()) {
      const std::string key = it->key().ToString();
      ASSERT_EQ(key.size(), 28U);
      ASSERT_EQ(key[15], static_cast<char>(cf + 1));
      ASSERT_EQ(it->value(), Slice(value_for(cf)));
      ++recovered[cf];
    }
    ASSERT_OK(it->status());
    ASSERT_GE(recovered[cf], 240U);
  }
  ASSERT_OK(local_->FileExists("/db/CURRENT", IOOptions(), nullptr));
  ASSERT_TRUE(remote_->FileExists("/db/CURRENT", IOOptions(), nullptr)
                  .IsNotFound());
  for (const auto& file : Files()) {
    const auto path = file.db_path + "/" + file.relative_filename;
    SstFilePlacement where;
    ASSERT_OK(GetSstFilePlacement(db_->GetFileSystem(), path, &where));
    ASSERT_OK((where == SstFilePlacement::kLocal ? local_ : remote_)
                  ->FileExists(path, IOOptions(), nullptr));
  }
  ASSERT_OK(WaitForSstDrain(db_->GetFileSystem(), "", 20000, &status));
  ASSERT_FALSE(status.draining);
  fprintf(stdout,
          "access_obs_capacity drains=%llu values=%u local_payload=%llu remote_payload=%llu\n",
          static_cast<unsigned long long>(total_drains),
          recovered[0] + recovered[1] + recovered[2],
          static_cast<unsigned long long>(local_payload),
          static_cast<unsigned long long>(remote_payload));
}

class SstRouteCrashChild : public TieredSstTest {
 public:
  void TestBody() override {}
  void Run(const std::string& root, const std::string& action) {
    ASSERT_NE(root.find("/sst-route-crash-"), std::string::npos);
    ASSERT_EQ(root.find(".."), std::string::npos);
    ASSERT_NO_FATAL_FAILURE(SetUpAtRoot(root));
    const std::string file = "/db/delta/000991.sst";
    const std::string payload = "immutable-sst-crash-payload";
    const bool verify = action.find("verify-") == 0;
    const auto scenario = verify ? action.substr(7) : action;
    const bool after = scenario.find("after") != std::string::npos;
    if (verify) {
      std::vector<std::string> children;
      ASSERT_OK(fs_->GetChildren("/db/delta", IOOptions(), &children, nullptr));
      SstFilePlacement where;
      ASSERT_OK(GetSstFilePlacement(fs_.get(), file, &where));
      // Before publication acknowledgement the local route is still active;
      // after it the journal has already selected the remote payload.
      ASSERT_EQ(where, after ? SstFilePlacement::kRemote
                             : SstFilePlacement::kLocal);
      ASSERT_EQ(ReadFile(file), payload);
      SstTransferResult result;
      ASSERT_OK(RetrySstTransferCleanup(fs_.get(), file, &result));
      ASSERT_EQ(ReadFile(file), payload);
      // No TearDown: the owning parent alone removes this private namespace.
      return;
    }
    PutFile(file, SstFilePlacement::kLocal, payload);
    auto die = [] { kill(getpid(), SIGKILL); _exit(98); };
    if (after) {
      local_->on_before_payload_delete = die;
    } else {
      remote_->on_payload_close = die;
    }
    remote_->delete_local_copy = local_;
    SstTransferResult result;
    const auto status = PushSstFileToRemote(fs_.get(), file, &result);
    FAIL() << "Crash point was not reached: " << status.ToString();
  }
};

int RunSstRouteCrashChild(const std::string& root, const std::string& action) {
  // A fresh exec has no DB to start the default pool. Drain recovery cleanup
  // before returning from this short-lived verifier; Env shutdown cancels jobs.
  Env::Default()->SetBackgroundThreads(1, Env::LOW);
  SstRouteCrashChild child;
  child.Run(root, action);
  std::promise<void> drained;
  auto ready = drained.get_future();
  Env::Default()->Schedule(
      [](void* p) { static_cast<std::promise<void>*>(p)->set_value(); }, &drained);
  ready.wait();
  return testing::Test::HasFailure() ? 1 : 0;
}

TEST_F(TieredSstTest, ExecCrashBeforeAndAfterRemotePublication) {
  for (const auto* scenario : {"push-before", "push-after"}) {
    SCOPED_TRACE(scenario);
    const std::string path = root_ + "/sst-route-crash-" + scenario;
    const std::string verify = std::string("verify-") + scenario;
    for (bool recovering : {false, true}) {
      const char* action = recovering ? verify.c_str() : scenario;
      const pid_t pid = fork();
      ASSERT_GE(pid, 0);
      if (pid == 0) {
        // Only async-signal-safe exec/_exit occur in the forked child. All DB
        // and filesystem work happens after exec in a clean process.
        execl("/proc/self/exe", "tiered_sst_file_system_test", "--sst-route-crash",
              path.c_str(), action, static_cast<char*>(nullptr));
        _exit(127);
      }
      int status;
      pid_t waited;
      do { waited = waitpid(pid, &status, 0); } while (waited < 0 && errno == EINTR);
      ASSERT_EQ(waited, pid);
      if (recovering) {
        ASSERT_TRUE(WIFEXITED(status));
        ASSERT_EQ(WEXITSTATUS(status), 0);
      } else {
        ASSERT_TRUE(WIFSIGNALED(status));
        ASSERT_EQ(WTERMSIG(status), SIGKILL);
      }
    }
  }
}

TEST_F(DeltaLifecycleTest, AccessObsThreeCfCheckpointAndColdRecovery) {
  auto configure_obs = [&] {
    fs_.reset();
    auto obs = std::make_shared<AccessObsSemanticFileSystem>(remote_, local_);
    remote_env_ = NewCompositeEnv(obs);
    options_.env = remote_env_.get();
    options_.sst_local_file_system = local_;
    fs_ = NewTieredSstFileSystem(obs, local_);
  };
  configure_obs();
  options_.compression = kLZ4HCCompression;
  cu_index_ = true;
  ASSERT_NO_FATAL_FAILURE(OpenEngine(true, 1,
                                      TxnDBKeepMinLogPolicy::kDoNotKeepLog));
  CloseEngine();
  // Reproduce access's separate per-CF directories, not the ordinary fixture's
  // shared root for index/cudesc. No payload exists before this initial reopen.
  for (unsigned cf = 1; cf <= 3; ++cf) {
    const auto directory = path_ + "/" + descriptors_[cf].name;
    ASSERT_OK(fs_->CreateDirIfMissing(directory, IOOptions(), nullptr));
    descriptors_[cf].options.cf_paths = {{directory, 0}};
  }
  ASSERT_NO_FATAL_FAILURE(ReopenEngine());
  uint64_t local_delta_bytes = 0, remote_delta_bytes = 0;
  for (unsigned round = 0; round < 3; ++round) {
    auto writer = NewTxn(false, 8);
    for (unsigned row = 0; row < 64; ++row) {
      for (unsigned cf = 1; cf <= 3; ++cf) {
        ASSERT_OK(writer->PutUnlock(handles_[cf], DeltaBinaryKeyForTest(42, row),
            std::to_string(round) + "/" + std::to_string(cf) + "/" + std::to_string(row)));
      }
    }
    ASSERT_NO_FATAL_FAILURE(Commit(writer.get()));
    writer.reset();
    uint64_t redo = 1;
    ASSERT_OK(engine_->Checkpoint(&redo, handles_, false));
    ASSERT_OK(engine_->VerifyChecksum());
    local_delta_bytes += local_->delta_payload_bytes.load();
    remote_delta_bytes += remote_->delta_payload_bytes.load();
    CloseEngine();
    local_ = std::make_shared<TestBackend>(local_->backend());
    remote_ = std::make_shared<TestBackend>(remote_->backend());
    configure_obs();
    engine_options_.env = options_.env;
    engine_options_.sst_local_file_system = local_;
    ASSERT_NO_FATAL_FAILURE(ReopenEngine());
    auto reader = NewTxn();
    ReadOptions read;
    read.xmin = oldest_.load();
    read.snapshot_csn = next_csn_;
    for (unsigned row = 0; row < 64; ++row) {
      for (unsigned cf = 1; cf <= 3; ++cf) {
        std::string value;
        ASSERT_OK(reader->Get(read, handles_[cf], DeltaBinaryKeyForTest(42, row), &value));
        ASSERT_EQ(value, std::to_string(round) + "/" + std::to_string(cf) + "/" + std::to_string(row));
      }
    }
    ASSERT_OK(reader->Rollback());
    reader.reset();
    ASSERT_OK(engine_->VerifyChecksum());
  }
  ASSERT_GT(local_delta_bytes, 0U);
  ASSERT_GT(remote_delta_bytes, 0U);
  fprintf(stdout, "access_obs_checkpoint rounds=3 verified_values=576 local_delta_bytes=%llu remote_delta_bytes=%llu\n",
          static_cast<unsigned long long>(local_delta_bytes),
          static_cast<unsigned long long>(remote_delta_bytes));
}

TEST_F(TieredSstTest, SharedMetadataDirectoryRenamePreservesRoutes) {
  // Distinct FS objects sharing the same physical metadata paths, as access
  // OBS and the local filesystem do. Pointer equality cannot detect this.
  auto original = std::make_shared<AccessObsSemanticFileSystem>(remote_, local_);
  fs_ = NewTieredSstFileSystem(original, local_);
  ASSERT_OK(fs_->CreateDirIfMissing("/db/export.tmp", IOOptions(), nullptr));
  const std::string from = "/db/export.tmp/000992.sst";
  const std::string to = "/db/export/000992.sst";
  PutFile(from, SstFilePlacement::kLocal, "exported-payload");
  ASSERT_OK(fs_->RenameFile("/db/export.tmp", "/db/export", IOOptions(), nullptr));
  ASSERT_EQ(ReadFile(to), "exported-payload");
  ASSERT_TRUE(local_->FileExists("/db/export.tmp", IOOptions(), nullptr).IsNotFound());
  ASSERT_OK(fs_->DeleteFile(to, IOOptions(), nullptr));
  ASSERT_OK(fs_->DeleteDir("/db/export", IOOptions(), nullptr));
}
