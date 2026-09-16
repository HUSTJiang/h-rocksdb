// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
// This source code is licensed under both the GPLv2 (found in the
// COPYING file in the root directory) and Apache 2.0 License
// (found in the LICENSE.Apache file in the root directory).
//
// Native epoch install hook (docs/epoch_simple_unified_design.md section 8).
// VersionSet::ProcessManifestWrites calls the hook with the manifest writer
// slot held, before the VersionBuilder seals the new VersionStorageInfo and
// before the MANIFEST write. The hook computes the next immutable
// EpochSnapshot by applying the batch's epoch deltas in commit order; the
// snapshot is attached to the new Version and therefore becomes visible with
// exactly the same release that publishes the native Version. There is no
// writer gate, no separate snapshot publication and no second visibility
// path.

#pragma once

#include <memory>

#include "rocksdb/status.h"
#include "util/autovector.h"

namespace ROCKSDB_NAMESPACE {

class ColumnFamilyData;
class VersionEdit;

namespace epoch {

class EpochSnapshot;

class EpochInstallHook {
 public:
  virtual ~EpochInstallHook() = default;

  // Applies the epoch deltas attached to `edits` (batch commit order) on top
  // of `base` and returns the resulting snapshot. Called with the DB mutex
  // held but the MANIFEST writer slot owned, so `base` (the current Version's
  // snapshot) cannot change under the hook: concurrent installs wait for the
  // slot. The hook may release and re-acquire the DB mutex internally around
  // heavy per-route work; it must leave it held when it returns. `edits` is
  // mutable: the hook appends the derived MANIFEST records (file additions,
  // route capacity tiers) that belong to this same commit.
  //
  // `derived_facts` is an empty VersionEdit of the same column family owned
  // by the caller. The hook writes every MANIFEST fact derived from the
  // applied deltas (file additions/deletions, route capacity tiers) into it;
  // the caller applies it to the VersionBuilder and appends it to the batch,
  // so the native Version and the MANIFEST see exactly the epoch facts of
  // this commit.
  //
  // A failure aborts the whole batch before any MANIFEST write; the caller
  // rolls back staged state through EpochInstallRolledBack().
  virtual Status ApplyEpochDeltas(
      ColumnFamilyData* cfd, const std::shared_ptr<const EpochSnapshot>& base,
      const autovector<VersionEdit*>& edits, VersionEdit* derived_facts,
      std::shared_ptr<const EpochSnapshot>* next) = 0;

  // The batch's VersionEdits are durable: commit staged capacity tiers,
  // consume claims and release pending-output guards. Called with the DB
  // mutex held, once per applied batch.
  virtual void EpochInstallCommitted() = 0;

  // The batch's new Versions are current: every locator entry adopted by this
  // batch is now visible to lock-free readers. Only at this point may the
  // handle reservations that protected those entries against concurrent
  // claims be released. Deferring the release to this call is what keeps a
  // handle from being re-issued in the window between consumption and
  // publication (two live files would share one handle and a later sink would
  // clear the other file's resident entries). Called with the DB mutex held,
  // once per batch that installed Versions.
  virtual void EpochVersionsPublished() = 0;

  // The batch never reached the MANIFEST: drop staged state, reclaim
  // abandoned worker outputs and restore deferred bookkeeping. Called with
  // the DB mutex held, once per batch that was applied and then failed.
  virtual void EpochInstallRolledBack() = 0;
};

}  // namespace epoch
}  // namespace ROCKSDB_NAMESPACE
