// Included inside ROCKSDB_NAMESPACE, in the POSIX test binary only.
// Each invocation is a fresh exec. Never fork a process with DB threads, run
// fixture TearDown, or remove a crash namespace from this helper.
class DeltaLifecycleCrashChild : public DeltaLifecycleTest {
 public:
  void TestBody() override {}

  void CloseChild() {
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
    CloseEngine();
  }

  void Run(const std::string& action) {
    const char* root = std::getenv("DELTA_LIFECYCLE_CRASH_ROOT");
    const char* scenario = std::getenv("DELTA_LIFECYCLE_CRASH_SCENARIO");
    const char* phase = std::getenv("DELTA_LIFECYCLE_CRASH_PHASE");
    const char* policy = std::getenv("DELTA_LIFECYCLE_CRASH_POLICY");
    ASSERT_NE(nullptr, root);
    ASSERT_NE(nullptr, scenario);
    ASSERT_NE(nullptr, phase);
    ASSERT_NE(nullptr, policy);
    scenario_ = scenario;
    phase_ = phase;
    policy_name_ = policy;
    ASSERT_TRUE(scenario_ == "joint" || scenario_ == "overlap" ||
                scenario_ == "snapshot" || scenario_ == "prepared");
    ASSERT_TRUE(action == "create" || action == "recover-crash" ||
                action == "final");
    // The runner owns this exact prefix; reject accidental paths elsewhere.
    ASSERT_EQ(0U, std::string(root).find(
                      "/tmp/delta-tpcc-ingest/process-crash-"));
    ASSERT_EQ(std::string::npos, std::string(root).find(".."));
    TxnDBKeepMinLogPolicy retention;
    if (policy_name_ == "wal") {
      retention = TxnDBKeepMinLogPolicy::kKeepEarliestWalLog;
    } else if (policy_name_ == "prepare") {
      retention = TxnDBKeepMinLogPolicy::kKeepEarliestPrepareLog;
    } else {
      ASSERT_EQ("state", policy_name_);
      retention = TxnDBKeepMinLogPolicy::kDoNotKeepLog;
    }
    ASSERT_NO_FATAL_FAILURE(SetUpAtRoot(root));
    const char* enabled = std::getenv("DELTA_LIFECYCLE_CRASH_ACCELERATION");
    const char* cu_memtable = std::getenv("DELTA_LIFECYCLE_CRASH_CU_MEMTABLE");
    options_.enable_delta_cf_acceleration = !enabled || std::string(enabled) == "1";
    options_.delta_cf_use_cu_memtable = !cu_memtable || std::string(cu_memtable) == "1";
    cu_index_ = options_.delta_cf_use_cu_memtable;
    ASSERT_NO_FATAL_FAILURE(OpenEngine(options_.enable_delta_cf_acceleration,
                                     64U << 20, retention));
    if (action == "create") {
      ASSERT_NO_FATAL_FAILURE(Create());
      FAIL() << "Requested crash point was not reached: " << phase_;
    } else {
      next_xid_ = 200001;
      // GaussDB visibility is strict: commit_csn < snapshot_csn. A fresh
      // final verifier must read above the recovered commit at CSN 1000.
      next_csn_ = action == "final" ? 2000 : 1000;
      auto recovered = engine_->GetAllRecoveredPreparedTransactions();
      if (scenario_ == "prepared" && action == "recover-crash") {
        ASSERT_EQ(1U, recovered.size());
        ASSERT_EQ("100002", recovered[0]->GetName());
        if (AbortPrepared()) {
          ASSERT_OK(recovered[0]->Rollback());
        } else {
          ASSERT_OK(recovered[0]->CommitWithCsn(next_csn_++));
        }
        delete recovered[0];
      } else {
        ASSERT_TRUE(recovered.empty());
      }
      ASSERT_NO_FATAL_FAILURE(Verify());
      ASSERT_OK(engine_->VerifyChecksum());
      if (action == "recover-crash") {
        CompactRangeOptions compact;
        compact.bottommost_level_compaction = BottommostLevelCompaction::kForce;
        ASSERT_OK(engine_->CompactRange(compact, handles_[2], nullptr, nullptr));
        uint64_t redo = 1;
        ASSERT_OK(engine_->Checkpoint(&redo, handles_, false));
        ASSERT_OK(static_cast<DBImpl*>(engine_->GetRootDB())
                      ->TEST_WaitForBackgroundWork());
        ASSERT_OK(engine_->FlushWAL(true));
        ASSERT_NO_FATAL_FAILURE(Verify());
        Kill("post-checkpoint");
      } else {
        CloseEngine();
        ASSERT_NO_FATAL_FAILURE(ReopenEngine());
        ASSERT_NO_FATAL_FAILURE(Verify());
        ASSERT_OK(engine_->VerifyChecksum());
        CloseEngine();
        fprintf(stdout, "delta_crash_verified scenario=%s policy=%s phase=%s\n",
                scenario_.c_str(), policy_name_.c_str(), phase_.c_str());
      }
    }
  }

 private:
  static constexpr unsigned kRows = 300;

  std::string Key(unsigned off) const {
    return DeltaBinaryKeyForTest(771, off, 1000 + off);
  }
  std::string Payload(unsigned off) const {
    return "payload/" + std::to_string(off) + std::string(128, 'p');
  }
  bool AbortPrepared() const {
    const char* result = std::getenv("DELTA_LIFECYCLE_CRASH_RESOLUTION");
    return result && std::string(result) == "abort";
  }

  void Create() {
    const unsigned rows = scenario_ == "snapshot" ? 2 * kRows : kRows;
    auto writer = NewTxn(false, 8);
    for (unsigned off = 0; off < rows; ++off) {
      ASSERT_OK(writer->PutUnlock(handles_[2], Key(off), Payload(off)));
      ASSERT_OK(writer->PutUnlock(handles_[1], Key(off),
                                  "tid/" + std::to_string(off)));
      if (scenario_ == "snapshot" && off < kRows) {
        ASSERT_OK(writer->PutUnlock(handles_[2],
            DeltaBinaryKeyForTest(771, off, 9000), "unrelated"));
      }
    }
    ASSERT_NO_FATAL_FAILURE(Commit(writer.get()));
    writer.reset();
    ASSERT_OK(engine_->Flush(FlushOptions(), handles_[1]));
    if (scenario_ == "overlap") {
      // Start the overlap case from a fully checkpointed old SST, rather
      // than exposing the independent pre-checkpoint native CSNLOG gap.
      uint64_t redo = 1;
      ASSERT_OK(engine_->Checkpoint(&redo, handles_, false));
    }
    const Snapshot* retained =
        scenario_ == "snapshot" ? engine_->GetSnapshot() : nullptr;
    SyncPoint::GetInstance()->SetCallBack(
        "DeltaCuConsumeIndex::Affine:Installed", [&](void*) { ++installed_; });
    SyncPoint::GetInstance()->SetCallBack(
        "BuildTable::DeltaConsumeElidedEntries",
        [&](void* p) { elided_ += *static_cast<uint64_t*>(p); });
    SyncPoint::GetInstance()->SetCallBack(
        "BlockBasedTableBuilder::AffineConsumeEntries",
        [&](void* p) { encoded_ += *static_cast<uint64_t*>(p); });
    SyncPoint::GetInstance()->SetCallBack(
        "GaussdbTxn::DeltaCleanupPublished", [&](void*) {
          if (scenario_ != "prepared") oldest_ = next_xid_;
        });
    SyncPoint::GetInstance()->EnableProcessing();
    auto cleanup = NewTxn(false, 8);
    for (unsigned off = 0; off < kRows; ++off) {
      ASSERT_OK(cleanup->Delete(handles_[2], Key(off)));
    }
    ASSERT_OK(cleanup->FlushWriteBufferToDB());
    ASSERT_OK(cleanup->Prepare());
    // In native-WAL mode this is a log number. The state-file policy
    // transfers only prepares strictly before the supplied checkpoint redo.
    checkpoint_redo_ =
        static_cast<GaussdbTxn*>(cleanup.get())->GetPrepareLogNumber() + 1;
    if (scenario_ != "prepared") {
      ASSERT_OK(cleanup->CommitWithCsn(next_csn_++));
      cleanup.reset();
    }
    // This is a process crash, not a power-loss simulation. Flush/sync the
    // native WAL explicitly; do not invent a CSNLOG device durability promise.
    ASSERT_OK(engine_->FlushWAL(true));
    if (options_.enable_delta_cf_acceleration &&
        options_.delta_cf_use_cu_memtable) {
      ASSERT_GT(installed_, 0U);
    }
    if (retained) {
      ReadOptions read;
      read.snapshot = retained;
      for (unsigned off = 0; off < rows; ++off) {
        std::string value;
        ASSERT_OK(engine_->GetRootDB()->Get(read, handles_[2], Key(off), &value));
        ASSERT_EQ(Payload(off), value);
      }
    }
    if (phase_ == "wal-synced") Kill(phase_);
    const std::map<std::string, std::string> hooks = {
        {"before-install", "FlushJob::InstallResults"},
        {"manifest-start", "VersionSet::LogAndApply:WriteManifestStart"},
        {"manifest-sync", "VersionSet::ProcessManifestWrites:AfterSyncManifest"},
        {"manifest-done", "VersionSet::LogAndApply:WriteManifestDone"}};
    auto hook = hooks.find(phase_);
    ASSERT_TRUE(hook != hooks.end() || phase_ == "checkpoint" ||
                phase_ == "state-file-synced");
    if (hook != hooks.end()) {
      SyncPoint::GetInstance()->SetCallBack(hook->second, [&](void* status) {
        if (phase_ == "manifest-sync") {
          ASSERT_OK(*static_cast<IOStatus*>(status));
        }
        if (options_.enable_delta_cf_acceleration &&
            options_.delta_cf_use_cu_memtable) {
          if (scenario_ == "joint") {
            ASSERT_EQ(kRows, elided_);
            ASSERT_EQ(0U, local_->delta_payload_bytes);
          } else {
            ASSERT_GE(encoded_, kRows);
          }
        }
        Kill(phase_);
      });
    }
    if (phase_ == "state-file-synced") {
      ASSERT_EQ("prepared", scenario_);
      ASSERT_EQ("state", policy_name_);
      SyncPoint::GetInstance()->SetCallBack(
          "TwoPhaseTxnManager::CheckpointTwoPhaseTxns:AfterStateFileDirectorySync",
          [&](void* status) {
            ASSERT_OK(*static_cast<IOStatus*>(status));
            Kill(phase_);
          });
    }
    const char* operation = std::getenv("DELTA_LIFECYCLE_CRASH_OPERATION");
    if (operation && std::string(operation) == "checkpoint") {
      // Use the public operation's real CSNLOG-before-flush ordering. Do not
      // repair or bypass the native-WAL protocol in this test harness.
      uint64_t redo = checkpoint_redo_;
      ASSERT_OK(engine_->Checkpoint(&redo, handles_, false));
    } else {
      ASSERT_OK(engine_->Flush(FlushOptions(), handles_[2]));
    }
    if (phase_ == "checkpoint") {
      uint64_t redo = checkpoint_redo_;
      ASSERT_OK(engine_->Checkpoint(&redo, handles_, false));
      ASSERT_OK(static_cast<DBImpl*>(engine_->GetRootDB())
                    ->TEST_WaitForBackgroundWork());
      ASSERT_OK(engine_->FlushWAL(true));
      if (std::getenv("DELTA_LIFECYCLE_CRASH_EXPECT_LOCAL")) {
        ASSERT_EQ(0U, remote_->writes.load());
        ASSERT_EQ(0U, remote_->payload_bytes.load());
      }
      Kill(phase_);
    }
    // Deliberately leave any retained snapshot/prepared transaction alive
    // until SIGKILL. Returning is an error, not successful crash coverage.
  }

  void Verify() {
    const unsigned rows = scenario_ == "snapshot" ? 2 * kRows : kRows;
    auto reader = NewTxn(false, 8);
    ReadOptions read;
    read.xmin = oldest_;
    read.snapshot_csn = next_csn_;
    unsigned expected_delta = 0;
    for (unsigned off = 0; off < rows; ++off) {
      std::string value;
      const bool present = off >= kRows ||
                           (scenario_ == "prepared" && AbortPrepared());
      const auto status = reader->Get(read, handles_[2], Key(off), &value);
      if (present) {
        ASSERT_OK(status);
        ASSERT_EQ(Payload(off), value);
        ++expected_delta;
      } else {
        ASSERT_TRUE(status.IsNotFound()) << status.ToString();
      }
      ASSERT_OK(reader->Get(read, handles_[1], Key(off), &value));
      ASSERT_EQ("tid/" + std::to_string(off), value);
      if (scenario_ == "snapshot" && off < kRows) {
        ASSERT_OK(reader->Get(read, handles_[2],
            DeltaBinaryKeyForTest(771, off, 9000), &value));
        ASSERT_EQ("unrelated", value);
        ++expected_delta;
      }
    }
    for (unsigned cf : {1U, 2U}) {
      std::unique_ptr<Iterator> iter(reader->GetIterator(read, handles_[cf]));
      unsigned count = 0;
      for (iter->SeekToFirst(); iter->Valid(); iter->Next()) ++count;
      ASSERT_OK(iter->status());
      ASSERT_EQ(cf == 1 ? rows : expected_delta, count);
    }
    ASSERT_OK(reader->Rollback());
  }

  void Kill(const std::string& window) {
    ASSERT_FALSE(HasFailure());
    const auto marker = root_ + "/crash-" + window + ".txt";
    FILE* out = fopen(marker.c_str(), "wx");
    ASSERT_NE(nullptr, out);
    fprintf(out,
            "window=%s\nscenario=%s\npolicy=%s\npid=%ld\n"
            "installed=%llu\nelided=%llu\nencoded=%llu\ndelta_bytes=%llu\n"
            "remote_writes=%u\nremote_bytes=%llu\n",
            window.c_str(), scenario_.c_str(), policy_name_.c_str(),
            static_cast<long>(getpid()),
            static_cast<unsigned long long>(installed_),
            static_cast<unsigned long long>(elided_),
            static_cast<unsigned long long>(encoded_),
            static_cast<unsigned long long>(local_->delta_payload_bytes.load()),
            remote_->writes.load(),
            static_cast<unsigned long long>(remote_->payload_bytes.load()));
    ASSERT_EQ(0, fflush(out));
    ASSERT_EQ(0, fsync(fileno(out)));
    ASSERT_EQ(0, fclose(out));
    kill(getpid(), SIGKILL);
    _exit(99);
  }

  std::string scenario_, phase_, policy_name_;
  uint64_t checkpoint_redo_ = 1;
  std::atomic<uint64_t> installed_{0}, elided_{0}, encoded_{0};
};

int RunDeltaLifecycleCrashChild(const std::string& action) {
  DeltaLifecycleCrashChild child;
  child.Run(action);
  child.CloseChild();
  return testing::Test::HasFailure() ? 1 : 0;
}
