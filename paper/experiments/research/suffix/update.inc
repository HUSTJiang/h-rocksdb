
    const auto allfiles = files_of(frozen);
    std::set<uint64_t> needed;
    for (unsigned r = 0; r < 4; ++r) {
      for (auto f : canonical(frozen, r)) {
        needed.insert(f);
        if (!cached.count(f))
          check(engine->TEST_LoadReadCapsule(allfiles.at(f), &cached[f]));
      }
    }
    const std::string fs(phase);
    for (unsigned r = 0; r < 4; ++r) {
      const auto current = canonical(frozen,r);
      auto& dir = posbench::images[r];
      dir.owner = frozen->route_state(r)->read_source.get();
      const bool cold = fs == "after_reopen";
      if (prior[r] == current && dir.lookup[0] && !cold) continue;
      Files added, removed;
      for (auto f : current) if (!has(prior[r], f)) added.push_back(f);
      for (auto f : prior[r]) if (!has(current, f)) removed.push_back(f);
      auto evidence = [&](const Files& files) {
        std::vector<Editor::Evidence> result;
        for (auto f : files) {
          const auto& c = cached.at(f);
          result.push_back({f, &c->view, c->binding.coverage_begin,
                            c->binding.coverage_count});
        }
        return result;
      };
      const auto inputs = evidence(removed);
      const auto outputs = evidence(added);
      const auto full = evidence(current);
      auto spec = ep::ReadClassSpec{
          static_cast<uint32_t>(table.hash_keys[2] ^ table.hash_keys[3]), 22};
      auto count_ids = [&](const auto& es) {
        uint64_t n = 0;
        for (const auto& e : es) {
          check(e.capsule->Visit([&](uint32_t s, const Slice& points) {
            if (s == r) n += points.size() / 4;
            return Status::OK();
          }));
        }
        return n;
      };
      for (unsigned slot = 0; slot < 3; ++slot) {
        const unsigned arm = posbench::order(round_index, edits, slot);
        ep::keep_markers = arm == 0;
        ep::record_suffix = arm == 1;
        const uint64_t start = cpu();
        if (arm < 2) {
          Editor edit;
          auto& image = dir.lookup[arm];
          if (!image || image->singleton() || current.size() <= 1 || cold) {
            ep::ReadPackedClasses::Options opts;
            opts.bucket_salt = table.hash_keys[3] ^ (uint64_t(r) * UINT64_C(0x9e3779b97f4a7c15));
            opts.half_buckets = uint32_t((count_ids(full) * 10 + 71) / 72);
            check(edit.Rebuild(r, spec, opts, {cfd->GetID(), table.hash_generation, 4},
                               full, arenas[arm], true));
          } else if (fs == "after_flush") {
            edit.Begin(image);
            auto estimated = image->classes().entries() + 8 + count_ids(outputs);
            check(edit.Flush(r, outputs, uint32_t((estimated * 10 + 71) / 72)));
          } else {
            edit.Begin(image);
            check(edit.Compact(r, inputs, outputs, current));
          }
          image = edit.Seal();
        } else {
          dir.mask = update(cold ? posbench::Snapshot{} : dir.mask, current, removed, added,
                            cached, r, spec, arenas[arm], pm);
        }
        edit_ns[arm] += cpu() - start;
        ep::record_suffix = ep::keep_markers = false;
      }
      prior[r] = current;
      ++edits;
    }
    for (auto it = cached.begin(); it != cached.end();) {
      if (!needed.count(it->first)) it = cached.erase(it);
      else ++it;
    }
