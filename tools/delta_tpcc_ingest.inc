// Included in Simulation: keep all host/filesystem/transaction setup identical
// to the existing access-call benchmark. This is not a SQL server replay.
  void RunTpccIngest(const std::string& directory) {
    namespace tp = delta_tpcc;
    unsigned clients = 0, batches = 0, warehouses = 0, seed = 0;
    std::ifstream config(directory + "/config.txt");
    Require(bool(config >> clients >> batches >> warehouses >> seed), "TPC-C trace config");
    Require(clients && clients <= 64 && batches && batches <= 10000 &&
                warehouses && warehouses <= 10000, "bounded TPC-C trace config");
    const uint64_t transactions = uint64_t(clients) * batches;
    const uint64_t base_rows = uint64_t(warehouses) * tp::kStockItems;
    track_active_ = true;
    track_snapshot_xmin_ = true;
    struct Cu {
      unsigned table;
      uint64_t id;
      uint32_t rows = 0, active = 0, updates = 0;
      bool closed = false, queued = false, processing = false, merged = false;
      std::chrono::steady_clock::time_point ready;
      Cu(unsigned t, uint64_t n) : table(t), id(n) {}
    };
    struct Allocation { std::shared_ptr<Cu> cu; uint32_t offset = 0; };
    struct Record {
      std::array<Allocation, 3> allocation;
      uint64_t xid = 0, event = 0, snapshot_xmin = 0;
    };
    // Fixture/oracle metadata only. It never answers an engine read or proves
    // reclamation: consume keys always come from a real AllVersions scan.
    std::vector<Record> records(transactions);
    std::vector<uint8_t> consumed_stock(transactions * tp::kStockRows, 0);
    std::vector<std::shared_ptr<Cu>> stock((base_rows + tp::kCuRows - 1) / tp::kCuRows);
    for (size_t n = 0; n < stock.size(); ++n)
      stock[n] = std::make_shared<Cu>(4, 100000 + n);
    std::array<std::shared_ptr<Cu>, 3> current;
    std::vector<std::shared_ptr<Cu>> insert_cus;
    std::deque<std::shared_ptr<Cu>> queue;
    std::mutex state_mutex;
    std::condition_variable state_changed;
    bool start = false, writers_done = false;
    unsigned ready = 0;
    std::atomic<uint64_t> next_event{2}, puts{0}, index_puts{0}, probes{0};
    std::atomic<uint64_t> stock_gets{0}, stock_scans{0}, buffer_flushes{0};
    std::atomic<uint64_t> consumed{0}, merge_jobs{0}, merge_retries{0}, desc_puts{0};
    std::atomic<uint64_t> insert_consumed{0}, stock_consumed{0};
    std::atomic<uint64_t> insert_jobs{0}, stock_jobs{0}, unresolved_stock{0};
    auto desc_key = [&](unsigned table, uint64_t cu, unsigned column) {
      std::string key;
      tp::Big(&key, 1, 4); tp::Big(&key, 200 + table, 4);
      tp::Big(&key, column, 4); tp::Big(&key, cu, 8);
      return key;
    };
    auto stock_tid = [&](uint32_t warehouse, uint32_t item) {
      const uint64_t n = uint64_t(warehouse - 1) * tp::kStockItems + item - 1;
      return std::make_pair(100000 + n / tp::kCuRows, uint32_t(n % tp::kCuRows));
    };
    auto flush_buffer = [&](Transaction* tx) {
      Check(tx->FlushWriteBufferToDB()); ++buffer_flushes;
    };
    auto queue_cu = [&](const std::shared_ptr<Cu>& cu) {
      if (!cu->queued && !cu->processing) {
        cu->queued = true;
        cu->ready = std::chrono::steady_clock::now();
        queue.push_back(cu);
      }
    };
    auto reserve = [&](unsigned table, unsigned count) {
      std::lock_guard<std::mutex> lock(state_mutex);
      auto& cu = current[table - 1];
      if (!cu || cu->rows + count > tp::kCuRows) {
        const uint64_t next = cu ? cu->id + 1 : 1;
        if (cu) { cu->closed = true; queue_cu(cu); }
        cu = std::make_shared<Cu>(table, next);
        insert_cus.push_back(cu);
      }
      Allocation result{cu, cu->rows};
      cu->rows += count; ++cu->active;
      state_changed.notify_all();
      return result;
    };
    auto open_trace = [&](unsigned client) {
      std::ifstream input(directory + "/client_" + std::to_string(client) + ".trace",
                          std::ios::binary);
      std::array<char, 24> header{};
      Require(bool(input.read(header.data(), header.size())), "TPC-C trace header");
      Require(memcmp(header.data(), "DTPCI001", 8) == 0 &&
                  tp::Little32(header.data() + 8) == client &&
                  tp::Little32(header.data() + 12) == batches &&
                  tp::Little32(header.data() + 16) == warehouses &&
                  tp::Little32(header.data() + 20) == seed, "TPC-C trace identity");
      return input;
    };
    // A projected, already-columnar stock baseline: every stock PK/CTID is
    // present, not just the touched keys. Seed work is outside timed metrics.
    printf("delta_tpcc_prepare stock_index_rows=%llu\n", (unsigned long long)base_rows);
    fflush(stdout);
    for (unsigned w = 1; w <= warehouses; ++w) {
      auto tx = Begin();
      for (unsigned item = 1; item <= tp::kStockItems; ++item) {
        auto tid = stock_tid(w, item);
        Check(tx->PutUnlock(handles_[1], tp::IndexKey(4, w, 0, item, 0),
                            tp::Tid(tid.first, tid.second)));
        if (item % tp::kCuRows == 0) Check(tx->FlushWriteBufferToDB());
      }
      Commit(tx.get());
    }
    uint64_t redo = 1;
    Check(db_->Checkpoint(&redo, handles_, false));
    CompactRangeOptions compact;
    Check(db_->CompactRange(compact, handles_[1], nullptr, nullptr));
    Check(db_->PauseBackgroundWork());
    Check(db_->ContinueBackgroundWork());
    struct Counts { uint64_t delta, sst, wal, engine, entries, deletes, compact; };
    auto counts = [&] {
      return Counts{local_->bytes.load() + remote_->bytes.load(), local_->sst_bytes + remote_->sst_bytes,
                    local_->wal_bytes + remote_->wal_bytes,
                    local_->engine_bytes + remote_->engine_bytes,
                    job_stats_->sst_entries.load(), job_stats_->sst_deletions.load(),
                    job_stats_->compaction_input_records.load()};
    };
    const Counts before = counts();
#ifdef DELTA_TPCC_IO_ATTRIBUTION
    const auto initial_io = job_stats_->GetIO();
    const auto manifest_bytes = [&] {
      return local_->manifest_bytes.load() + remote_->manifest_bytes.load();
    };
    const uint64_t initial_manifest = manifest_bytes();
    const uint64_t initial_compact_read = statistics_->getTickerCount(COMPACT_READ_BYTES);
    const uint64_t initial_compact_write = statistics_->getTickerCount(COMPACT_WRITE_BYTES);
    const uint64_t initial_flush_write = statistics_->getTickerCount(FLUSH_WRITE_BYTES);
    auto report_io = [&](const char* phase, const Counts& phase_counts) {
      const auto io = job_stats_->GetIO();
      printf("delta_tpcc_io phase=%s delta_sst_append_bytes=%" PRIu64
             " data_sst_bytes=%" PRIu64 " consume_sst_bytes=%" PRIu64
             " mixed_sst_bytes=%" PRIu64 " consume_page_bytes=%" PRIu64
             " flush_output_bytes=%" PRIu64 " compaction_input_file_bytes=%" PRIu64
             " compaction_output_file_bytes=%" PRIu64 " wal_append_bytes=%" PRIu64
             " manifest_append_bytes=%" PRIu64 " sst_created=%" PRIu64
             " sst_deleted=%" PRIu64 " all_cf_compaction_read_bytes=%" PRIu64
             " all_cf_compaction_write_bytes=%" PRIu64
             " all_cf_flush_write_bytes=%" PRIu64 " vacuum_jobs=%" PRIu64
             " vacuum_input_file_bytes=%" PRIu64
             " vacuum_output_file_bytes=%" PRIu64 "\n",
             phase, phase_counts.delta - before.delta, io.data_sst - initial_io.data_sst,
             io.consume_sst - initial_io.consume_sst, io.mixed_sst - initial_io.mixed_sst,
             io.consume_pages - initial_io.consume_pages, io.flush_output - initial_io.flush_output,
             io.compaction_input - initial_io.compaction_input,
             io.compaction_output - initial_io.compaction_output,
             phase_counts.wal - before.wal, manifest_bytes() - initial_manifest,
             io.files_created - initial_io.files_created, io.files_deleted - initial_io.files_deleted,
             statistics_->getTickerCount(COMPACT_READ_BYTES) - initial_compact_read,
             statistics_->getTickerCount(COMPACT_WRITE_BYTES) - initial_compact_write,
             statistics_->getTickerCount(FLUSH_WRITE_BYTES) - initial_flush_write,
             io.vacuum_jobs - initial_io.vacuum_jobs, io.vacuum_input - initial_io.vacuum_input,
             io.vacuum_output - initial_io.vacuum_output);
    };
    auto report_live_sst = [&](const char* phase) {
      std::vector<LiveFileMetaData> files;
      db_->GetLiveFilesMetaData(&files);
      uint64_t bytes = 0, partial_debt = 0, count = 0;
      for (const auto& file : files) {
        if (file.column_family_name != "delta") continue;
        ++count;
        bytes += file.size;
        if (file.delta_retired_extents.empty()) continue;
        std::shared_ptr<const DeltaRetiredExtents> extents;
        Require(DeltaRetiredExtents::Decode(file.delta_retired_extents, &extents),
                "Delta live extent mask");
        partial_debt += extents->retired_bytes;
      }
      printf("delta_tpcc_live_sst phase=%s files=%" PRIu64 " bytes=%" PRIu64
             " partial_extent_debt_bytes=%" PRIu64 "\n",
             phase, count, bytes, partial_debt);
    };
#endif
    printf("delta_tpcc_config clients=%u batches_per_client=%u warehouses=%u "
           "logical_rows_per_batch=1200 delta_puts_per_batch=1200 index_puts_per_batch=900 "
           "stock_update=partial_event stock_base=columnar index_baseline=full "
           "auto_merge=1 insert_queue_age_seconds=3 update_queue_rows=1000 "
           "merge_workers=1 command_snapshot=1 protection=8 indexed=0 "
           "tuple_codec=logical sql_server=0 base_wal_recovery_verified=0\n",
           clients, batches, warehouses);
    fflush(stdout);
    // Each client owns its disjoint slice; record complete transaction latency
    // without a shared histogram or sampled-operation bias.
    std::vector<uint64_t> transaction_latency_ns(transactions);
    std::vector<std::thread> threads;
    for (unsigned client = 1; client <= clients; ++client) {
      threads.emplace_back([&, client] {
        auto input = open_trace(client);
        { std::unique_lock<std::mutex> lock(state_mutex);
          ++ready; state_changed.notify_all();
          state_changed.wait(lock, [&] { return start; }); }
        for (unsigned batch_no = 0; batch_no < batches; ++batch_no) {
          tp::Batch batch;
          Require(bool(input.read(batch.data.data(), batch.data.size())), "TPC-C batch input");
          Require(batch.warehouse() && batch.warehouse() <= warehouses &&
                      batch.district() && batch.district() <= 10 &&
                      batch.stock_first() && batch.stock_first() + 299 <= tp::kStockItems,
                  "TPC-C SQL batch domain");
          const auto transaction_begin = std::chrono::steady_clock::now();
          auto tx = Begin();
          auto& record = records[uint64_t(client - 1) * batches + batch_no];
          record.xid = std::stoull(tx->GetName());
          // The backend's PG snapshot holds this locally. Do not introduce
          // an application-global map lookup/lock for every unique-key probe.
          record.snapshot_xmin = ReadXmin(tx.get());
          record.event = next_event.fetch_add(tp::kStockRows);
          record.allocation[0] = reserve(1, tp::kLineRows);
          auto insert_rows = [&](unsigned table, unsigned count, const Allocation& allocation) {
            // Delta batch publication occurs before the per-row PK checks.
            for (unsigned row = 0; row < count; ++row) {
              Check(tx->PutUnlock(handles_[2],
                    tp::DeltaKey(table, allocation.cu->id, allocation.offset + row),
                    tp::Envelope(table, record.xid, allocation.cu->id,
                                 allocation.offset + row, 1, batch, row)));
              ++puts;
            }
            flush_buffer(tx.get());
            for (unsigned row = 0; row < count; ++row) {
              const unsigned last = table == 1 ? row + 1 :
                                    (table == 2 ? tp::Little32(batch.order(row)) : 0);
              const uint64_t oid = batch.order() + (table == 1 ? 0 : 500 + row);
              const auto key = tp::IndexKey(table, batch.warehouse(), batch.district(), oid, last);
              ProbeAtXmin(tx.get(), handles_[1], key, record.snapshot_xmin); ++probes;
              Check(tx->PutUnlock(handles_[1], key,
                                  tp::Tid(allocation.cu->id, allocation.offset + row)));
              ++index_puts; flush_buffer(tx.get());
            }
          };
          insert_rows(1, tp::kLineRows, record.allocation[0]);
          ReadOptions read;
          read.xmin = record.snapshot_xmin; read.snapshot_csn = csn_.load();
          for (unsigned row = 0; row < tp::kStockRows; ++row) {
            const unsigned item = batch.stock_first() + row;
            const auto tid = stock_tid(batch.warehouse(), item);
            std::string found;
            Check(tx->Get(read, handles_[1], tp::IndexKey(4, batch.warehouse(), 0, item, 0), &found));
            Require(found == tp::Tid(tid.first, tid.second), "stock PK points to base CU");
            ++stock_gets;
            auto lower_key = tp::DeltaKey(4, tid.first, tid.second, 0).substr(0, 20);
            auto upper_key = tp::DeltaKey(4, tid.first, tid.second + 1, 0).substr(0, 20);
            Slice lower(lower_key), upper(upper_key);
            ReadOptions history = read;
            history.iterate_lower_bound = &lower; history.iterate_upper_bound = &upper;
            std::unique_ptr<AllVersionsIterator> it(db_->GetAllVersionsForDelta(history, handles_[2]));
            tx->RegisterAllversionIterator(it.get());
            for (it->SeekToFirst(); it->Valid(); it->Next()) {
              Require(it->Entry().key.starts_with(lower), "stock history exact offset");
            }
            Check(it->status()); ++stock_scans; it.reset();
            Check(tx->PutUnlock(handles_[2], tp::DeltaKey(4, tid.first, tid.second, record.event + row),
                                tp::Envelope(4, record.xid, tid.first, tid.second,
                                             record.event + row, batch, row)));
            ++puts; flush_buffer(tx.get());
            { std::lock_guard<std::mutex> lock(state_mutex);
              auto cu = stock[tid.first - 100000];
              if (++cu->updates % 1000 == 0) queue_cu(cu); }
          }
          record.allocation[1] = reserve(2, tp::kOrderRows);
          insert_rows(2, tp::kOrderRows, record.allocation[1]);
          record.allocation[2] = reserve(3, tp::kOrderRows);
          insert_rows(3, tp::kOrderRows, record.allocation[2]);
          Commit(tx.get()); tx.reset();
          transaction_latency_ns[uint64_t(client - 1) * batches + batch_no] =
              std::chrono::duration_cast<std::chrono::nanoseconds>(
                  std::chrono::steady_clock::now() - transaction_begin).count();
          { std::lock_guard<std::mutex> lock(state_mutex);
            for (auto& a : record.allocation) --a.cu->active; }
          state_changed.notify_all();
        }
        Require(input.peek() == std::char_traits<char>::eof(), "TPC-C trace has no extra batches");
      });
    }
    std::thread merger([&] {
      { std::unique_lock<std::mutex> lock(state_mutex);
        state_changed.wait(lock, [&] { return start; }); }
      while (true) {
        std::shared_ptr<Cu> cu;
        { std::unique_lock<std::mutex> lock(state_mutex);
          while (!cu) {
            const auto now = std::chrono::steady_clock::now();
            for (auto it = queue.begin(); it != queue.end(); ++it) {
              // Access checks integral seconds > 2 and no longer-current CU.
              if ((*it)->table == 4 || ((*it)->closed && (*it)->active == 0 &&
                  now - (*it)->ready >= std::chrono::seconds(3))) {
                cu = *it; queue.erase(it); cu->queued = false; cu->processing = true;
                if (cu->table == 4) cu->updates = 0;
                break;
              }
            }
            if (cu) break;
            if (writers_done && queue.empty()) return;
            state_changed.wait_for(lock, std::chrono::milliseconds(50));
          }
        }
        auto tx = Begin();
        auto low_key = tp::DeltaKey(cu->table, cu->id, 0, 0).substr(0, 16);
        auto high_key = tp::DeltaKey(cu->table, cu->id + 1, 0, 0).substr(0, 16);
        Slice lower(low_key), upper(high_key);
        ReadOptions read;
        read.xmin = ReadXmin(tx.get()); read.snapshot_csn = csn_.load();
        read.iterate_lower_bound = &lower; read.iterate_upper_bound = &upper;
        std::unique_ptr<AllVersionsIterator> it(db_->GetAllVersionsForDelta(read, handles_[2]));
        tx->RegisterAllversionIterator(it.get());
        std::vector<std::string> keys;
        bool unresolved = false;
        for (it->SeekToFirst(); it->Valid(); it->Next()) {
          const auto entry = it->Entry();
          Require(entry.key.starts_with(lower) && entry.key.size() == 28, "merge exact CU prefix");
          if (entry.xmin_type != SequenceType::CSN) {
            unresolved = true;
            if (cu->table == 4) ++unresolved_stock;
            continue;
          }
          if (entry.xmin > read.snapshot_csn) continue;
          if (entry.xmax_type == SequenceType::CSN && entry.xmax <= read.snapshot_csn) continue;
          if (entry.xmax_type == SequenceType::XID) { unresolved = true; continue; }
          keys.push_back(entry.key.ToString());
        }
        Check(it->status()); it.reset();
        if (cu->table != 4 && (unresolved || keys.size() != cu->rows)) {
          Check(tx->Rollback()); tx.reset(); ++merge_retries;
          { std::lock_guard<std::mutex> lock(state_mutex);
            cu->processing = false; queue_cu(cu); }
          continue;
        }
        if (!keys.empty()) {
          // Canonical metadata replaces CStore's unlinked column-file work;
          // it is not a durable base-generation witness or a SQL WAL test.
          const unsigned columns = cu->table == 1 ? 11 : (cu->table == 2 ? 9 : (cu->table == 3 ? 4 : 1));
          for (unsigned col = 0; col < columns; ++col) {
            const auto key = desc_key(cu->table, cu->id, col);
            if (cu->table != 4) { ProbeAtXmin(tx.get(), handles_[3], key, read.xmin); ++probes; }
            std::string value = "model-cu:" + std::to_string(keys.size());
            Check(tx->PutUnlock(handles_[3], key, value)); ++desc_puts;
            flush_buffer(tx.get());
          }
          // Match HtapMergeCleanCU: delete only exact scanned key/event pairs.
          for (const auto& key : keys) Check(tx->Delete(handles_[2], key));
          Commit(tx.get()); tx.reset();
          if (cu->table == 4) {
            for (const auto& key : keys) {
              const uint64_t event = tp::ReadBig(key.data() + 20, 8);
              Require(event >= 2 && event - 2 < consumed_stock.size(), "known consumed stock event");
              Require(!consumed_stock[event - 2], "stock event consumed only once");
              consumed_stock[event - 2] = 1;
            }
          }
          consumed += keys.size(); ++merge_jobs;
          if (cu->table == 4) { stock_consumed += keys.size(); ++stock_jobs; }
          else { insert_consumed += keys.size(); ++insert_jobs; }
        } else { Check(tx->Rollback()); tx.reset(); }
        { std::lock_guard<std::mutex> lock(state_mutex);
          cu->processing = false;
          if (cu->table != 4) cu->merged = true;
          else if (cu->updates >= 1000) queue_cu(cu);
        }
        state_changed.notify_all();
      }
    });
    { std::unique_lock<std::mutex> lock(state_mutex);
      state_changed.wait(lock, [&] { return ready == clients; }); }
    const auto begin = std::chrono::steady_clock::now();
    const auto cpu = CpuNanos();
    { std::lock_guard<std::mutex> lock(state_mutex); start = true; }
    state_changed.notify_all();
    for (auto& thread : threads) thread.join();
    const double ingest_seconds = std::chrono::duration<double>(
        std::chrono::steady_clock::now() - begin).count();
#ifdef DELTA_TPCC_IO_ATTRIBUTION
    report_io("ingest_end", counts());
    report_live_sst("ingest_end");
    fflush(stdout);
#endif
    { std::lock_guard<std::mutex> lock(state_mutex); writers_done = true; }
    state_changed.notify_all(); merger.join();
    const double drain_seconds = std::chrono::duration<double>(
        std::chrono::steady_clock::now() - begin).count() - ingest_seconds;
    uint64_t closed_insert_cus = 0, merged_insert_cus = 0, current_insert_rows = 0;
    Require(queue.empty(), "naturally scheduled merge queue drained");
    for (const auto& cu : insert_cus) {
      Require(!cu->active && !cu->processing && !cu->queued, "insert CU writers/merge finished");
      if (cu->closed) { ++closed_insert_cus; merged_insert_cus += cu->merged; }
      else { Require(!cu->merged, "current insert CU is not force merged"); current_insert_rows += cu->rows; }
    }
    Require(closed_insert_cus == merged_insert_cus && merged_insert_cus == insert_jobs,
            "every naturally closed insert CU merged exactly once");
    Require(puts == transactions * 1200 && index_puts == transactions * 900 &&
                stock_gets == transactions * 300 && stock_scans == stock_gets,
            "exact upper workload API operation totals");
    Check(db_->Checkpoint(&redo, handles_, false));
    // Pause waits for running jobs, but may leave queued jobs unstarted. Drain
    // those too before comparing append volume; never force a compaction.
    const auto background_deadline = std::chrono::steady_clock::now() +
                                     std::chrono::seconds(120);
    for (;;) {
      Check(db_->PauseBackgroundWork());
      bool pending = false;
      const bool expired = std::chrono::steady_clock::now() >= background_deadline;
      for (unsigned cf = 0; cf < handles_.size(); ++cf) {
        for (const auto* name : {&DB::Properties::kCompactionPending,
                                 &DB::Properties::kMemTableFlushPending}) {
          uint64_t value = 0;
          Require(db_->GetIntProperty(handles_[cf], *name, &value),
                  "TPC-C background drain property");
          if (expired && value != 0) {
            fprintf(stderr, "TPC-C drain pending cf=%s property=%s value=%llu\n",
                    handles_[cf]->GetName().c_str(), name->c_str(),
                    static_cast<unsigned long long>(value));
          }
          pending |= value != 0;
        }
      }
      if (!pending) break;
      Check(db_->ContinueBackgroundWork());
      Require(!expired, "TPC-C background work failed to drain");
      std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    uint64_t delta_compaction_debt = 0, index_compaction_debt = 0;
    uint64_t delta_compaction_pending = 0, index_compaction_pending = 0;
    uint64_t delta_live_sst_bytes = 0, all_live_sst_bytes = 0;
    auto property = [&](unsigned cf, const std::string& name, uint64_t* value) {
      Require(db_->GetIntProperty(handles_[cf], name, value), "TPC-C final LSM debt property");
    };
    property(2, DB::Properties::kEstimatePendingCompactionBytes, &delta_compaction_debt);
    property(1, DB::Properties::kEstimatePendingCompactionBytes, &index_compaction_debt);
    property(2, DB::Properties::kCompactionPending, &delta_compaction_pending);
    property(1, DB::Properties::kCompactionPending, &index_compaction_pending);
    property(2, DB::Properties::kLiveSstFilesSize, &delta_live_sst_bytes);
    for (unsigned cf = 0; cf < handles_.size(); ++cf) {
      uint64_t live_bytes = 0;
      property(cf, DB::Properties::kLiveSstFilesSize, &live_bytes);
      all_live_sst_bytes += live_bytes;
    }
#ifdef DELTA_TPCC_IO_ATTRIBUTION
    report_live_sst("drained");
#endif
    CloseEngine();
    const double seconds = std::chrono::duration<double>(
        std::chrono::steady_clock::now() - begin).count();
    const uint64_t cpu_ns = CpuNanos() - cpu;
    const Counts after = counts();
#ifdef DELTA_TPCC_IO_ATTRIBUTION
    report_io("drained", after);
#endif
    OpenEngine();
    auto reader = Begin();
    ReadOptions read;
    read.xmin = ReadXmin(reader.get()); read.snapshot_csn = csn_.load();
    uint64_t expected_live = 0, checked = 0;
    for (unsigned client = 1; client <= clients; ++client) {
      auto input = open_trace(client);
      for (unsigned b = 0; b < batches; ++b) {
        tp::Batch batch;
        Require(bool(input.read(batch.data.data(), batch.data.size())), "oracle input");
        const auto& record = records[uint64_t(client - 1) * batches + b];
        for (unsigned table = 1; table <= 4; ++table) {
          const unsigned count = table == 1 ? 500 : (table == 4 ? 300 : 200);
          for (unsigned row = 0; row < count; ++row) {
            uint64_t cu; uint32_t offset; uint64_t event = 1; bool gone;
            if (table == 4) {
              const auto tid = stock_tid(batch.warehouse(), batch.stock_first() + row);
              cu = tid.first; offset = tid.second; event = record.event + row;
              gone = consumed_stock[event - 2] != 0;
            } else {
              const auto& a = record.allocation[table - 1];
              cu = a.cu->id; offset = a.offset + row; gone = a.cu->merged;
            }
            std::string value;
            const auto status = reader->Get(read, handles_[2], tp::DeltaKey(table, cu, offset, event), &value);
            if (gone) Require(status.IsNotFound(), "consumed key stays absent after reopen");
            else {
              Check(status);
              Require(value == tp::Envelope(table, record.xid, cu, offset, event,
                                            batch, row), "exact unconsumed payload");
              ++expected_live;
            }
            ++checked;
            if (table != 4) {
              const unsigned last = table == 1 ? row + 1 :
                                    (table == 2 ? tp::Little32(batch.order(row)) : 0);
              const uint64_t oid = batch.order() + (table == 1 ? 0 : 500 + row);
              Check(reader->Get(read, handles_[1],
                    tp::IndexKey(table, batch.warehouse(), batch.district(), oid, last), &value));
              Require(value == tp::Tid(cu, offset), "exact recovered insert PK/CTID");
            }
          }
        }
      }
    }
    std::unique_ptr<Iterator> live(reader->GetIterator(read, handles_[2]));
    uint64_t live_count = 0;
    for (live->SeekToFirst(); live->Valid(); live->Next()) ++live_count;
    Check(live->status()); live.reset();
    Require(live_count == expected_live && checked == transactions * 1200 &&
                expected_live + consumed == checked, "exact recovered Delta live set");
    Check(reader->Rollback()); reader.reset(); Check(db_->VerifyChecksum());
    printf("delta_tpcc_ingest_bench transactions=%llu rows=%llu ingest_seconds=%.9f "
           "seconds=%.9f drain_seconds=%.9f checkpoint_close_seconds=%.9f "
           "rows_per_s=%.3f ingest_rows_per_s=%.3f cpu_ns_per_row=%.3f "
           "delta_puts=%llu index_puts=%llu unique_probes=%llu stock_index_gets=%llu "
           "stock_history_scans=%llu explicit_buffer_flushes=%llu merge_jobs=%llu merge_retries=%llu "
           "consume_deletes=%llu cudesc_puts=%llu live_delta_keys=%llu "
           "insert_merge_jobs=%llu stock_merge_jobs=%llu insert_consume_deletes=%llu "
           "stock_consume_deletes=%llu unresolved_stock_observations=%llu "
           "closed_insert_cus=%llu merged_insert_cus=%llu current_insert_rows=%llu "
           "remaining_stock_events=%llu delta_flush_entries=%llu delta_flush_deletions=%llu "
           "delta_pending_compaction_bytes=%llu index_pending_compaction_bytes=%llu "
           "delta_compaction_pending=%llu index_compaction_pending=%llu "
           "delta_live_sst_bytes=%llu all_live_sst_bytes=%llu "
           "local_delta_written=%llu all_sst_append_bytes=%llu wal_append_bytes=%llu "
           "tracked_engine_append_bytes=%llu delta_sst_entries=%llu delta_sst_deletions=%llu "
           "delta_compaction_input_records=%llu delta_affine_entries=%llu "
           "delta_affine_runs=%llu durable_final=1 data_errors=0\n",
           (unsigned long long)transactions, (unsigned long long)(transactions * 1200),
           ingest_seconds, seconds, drain_seconds, seconds - ingest_seconds - drain_seconds,
           transactions * 1200.0 / seconds,
           transactions * 1200.0 / ingest_seconds, double(cpu_ns) / (transactions * 1200),
           (unsigned long long)puts.load(), (unsigned long long)index_puts.load(),
           (unsigned long long)probes.load(), (unsigned long long)stock_gets.load(),
           (unsigned long long)stock_scans.load(), (unsigned long long)buffer_flushes.load(),
           (unsigned long long)merge_jobs.load(), (unsigned long long)merge_retries.load(),
           (unsigned long long)consumed.load(), (unsigned long long)desc_puts.load(),
           (unsigned long long)expected_live,
           (unsigned long long)insert_jobs.load(), (unsigned long long)stock_jobs.load(),
           (unsigned long long)insert_consumed.load(), (unsigned long long)stock_consumed.load(),
           (unsigned long long)unresolved_stock.load(),
           (unsigned long long)closed_insert_cus, (unsigned long long)merged_insert_cus,
           (unsigned long long)current_insert_rows,
           (unsigned long long)(transactions * 300 - stock_consumed.load()),
           (unsigned long long)job_stats_->flush_entries.load(),
           (unsigned long long)job_stats_->flush_deletions.load(),
           (unsigned long long)delta_compaction_debt, (unsigned long long)index_compaction_debt,
           (unsigned long long)delta_compaction_pending, (unsigned long long)index_compaction_pending,
           (unsigned long long)delta_live_sst_bytes, (unsigned long long)all_live_sst_bytes,
           (unsigned long long)(after.delta - before.delta),
           (unsigned long long)(after.sst - before.sst), (unsigned long long)(after.wal - before.wal),
           (unsigned long long)(after.engine - before.engine),
           (unsigned long long)(after.entries - before.entries),
           (unsigned long long)(after.deletes - before.deletes),
           (unsigned long long)(after.compact - before.compact),
           (unsigned long long)job_stats_->affine_entries.load(),
           (unsigned long long)job_stats_->affine_runs.load());
    std::sort(transaction_latency_ns.begin(), transaction_latency_ns.end());
    printf("delta_tpcc_latency transactions=%llu p50_us=%.3f p99_us=%.3f\n",
           (unsigned long long)transactions,
           transaction_latency_ns[transactions / 2] / 1000.0,
           transaction_latency_ns[(transactions * 99 - 1) / 100] / 1000.0);
    fflush(stdout);
  }
