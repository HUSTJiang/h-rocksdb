
      using B = Projection::Branch;
      const auto id = protocol.Hash(key).identity();
      for (unsigned arm = 0; arm < 3; ++arm) {
        auto replica = posbench::images[route].find(arm, id);
        if (arm == 1) {
          Require(replica.branch == p.branch && replica.file_number == p.file_number &&
                  replica.canonical_position == p.canonical_position, "replay mismatch");
        }
        Require(!file || replica.branch != B::kCleanMiss, "false absence");
        Require(!file || replica.branch != B::kProven ||
                replica.canonical_position <= position, "late match");
        ++checked[arm];
        clean[arm] += replica.branch == B::kCleanMiss;
        retired[arm] += replica.branch == B::kRetired;
        hints[arm] += replica.branch == B::kHint;
      }
