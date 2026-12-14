
    for (unsigned arm = 0; arm < 3; ++arm) {
      std::cout << "edit " << checkpoint << " " << phase << " " << arm << " "
                << edits << " " << edit_ns[arm] << " " << arenas[arm]->peak_bytes()
                << " " << arenas[arm]->live_bytes() << " " << checked[arm] << " "
                << clean[arm] << " " << retired[arm] << " " << hints[arm] << " "
                << ep::suffix_edits << " " << ep::suffix_erased << "\n";
    }
    if (selected) {
      size_t pool_index = 0;
      for (const auto& group : pools) {
        Require(!group.second.empty(), "no test keys");
        for (unsigned slot = 0; slot < 3; ++slot) {
          const unsigned arm = posbench::order(round_index, pool_index, slot);
          engine->TEST_SetReadAblation(true, false);
          posbench::comparing = int(arm);
          posbench::routed = 0;
          epoch::SetEpochGetStatsSamplingShift(0);
          const auto before = engine->GetMetrics();
          const size_t n = group.second.size();
          ReadQueries(db.get(), group.second, n);
          const auto after = engine->GetMetrics();
          Require(posbench::routed == n, "lookup coverage");
          epoch::SetEpochGetStatsSamplingShift(31);
          const uint64_t start = cpu();
          ReadQueries(db.get(), group.second, n * rep_count);
          const uint64_t ns = cpu() - start;
          Require(posbench::routed == n * (1 + rep_count), "timed lookup coverage");
          posbench::comparing = -1;
          std::cout << "read " << checkpoint << " " << group.first << " "
                    << arm << " " << slot << " " << n << " "
                    << (after.get_source_proven - before.get_source_proven +
                        after.get_fallback_sst_probes - before.get_fallback_sst_probes)
                    << " " << (after.get_probe_clean_miss - before.get_probe_clean_miss)
                    << " " << ns << " " << rep_count << "\n";
        }
        ++pool_index;
      }
      epoch::SetEpochGetStatsSamplingShift(0);
    }
