//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).
//
// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.
//
// Thread safety
// -------------
//
// Writes require external synchronization, most likely a mutex.
// Reads require a guarantee that the SkipList will not be destroyed
// while the read is in progress.  Apart from that, reads progress
// without any internal locking or synchronization.
//
// Invariants:
//
// (1) Allocated nodes are never deleted until the SkipList is
// destroyed.  This is trivially guaranteed by the code since we
// never delete any skip list nodes.
//
// (2) The contents of a Node except for the next/prev pointers are
// immutable after the Node has been linked into the SkipList.
// Only Insert() modifies the list, and it is careful to initialize
// a node and use release-stores to publish the nodes in one or
// more lists.
//
// ... prev vs. next pointer ordering ...
//

#pragma once
#include <assert.h>
#include <stdlib.h>

#include <atomic>

#include "memory/allocator.h"
#include "port/port.h"
#include "port/likely.h"
#include "util/random.h"
#include "monitoring/perf_context_imp.h"

namespace ROCKSDB_NAMESPACE {

struct skiplist_concurrency_enable : std::true_type {};
struct skiplist_concurrency_disable : std::false_type {};

template <typename Key, class Comparator, typename EnableConcurrency=skiplist_concurrency_disable>
class FastSkipList {
  template <typename T>
  using ATOMIC = std::conditional_t<EnableConcurrency::value, std::atomic<T>, T>;

 public:
  struct KeyPrefix {};

  private:
  struct KeyWrapper : public KeyPrefix {
    KeyWrapper() : key(0) {}
    KeyWrapper(const Key& k) : key(k) {}
    KeyWrapper(const Key& k, const Comparator& cmp) : key(k) { (void)cmp; }
    KeyWrapper(const Key& k, const KeyPrefix& key_prefix) : KeyPrefix(key_prefix), key(k) {}
    constexpr size_t GetPrefixLen() const
    {
      if constexpr (std::is_empty_v<KeyPrefix>) {
        return key_prefix() & 0x0f;
      } else {
        return 0;
      }
    }

    const KeyPrefix& key_prefix() const
    {
      return *this;
    }

    Key const key;
  };
  struct ComparatorWrapper {
    explicit ComparatorWrapper(const Comparator& cmp) : compare_(cmp) {}
    int operator()(const KeyWrapper& key1, const KeyWrapper& key2) const
    {
      PERF_COUNTER_ADD(writebatch_prefix_comparison_count, 1)
      if constexpr (std::is_empty_v<KeyPrefix>) {
        return compare_(key1.key, key2.key);
      } else {
        if (LIKELY(key1.key_prefix() != key2.key_prefix())) {
          return (key1.key_prefix() > key2.key_prefix()) - (key1.key_prefix() < key2.key_prefix());
        }
        return compare_(key1.key, key2.key, key1.GetPrefixLen());
      }
    }
    Comparator compare_;
  };
  struct Node;

 public:
  struct InsertionLocation {
    Node** prev_;
    KeyPrefix key_prefix_;
    int32_t height_;
    Key prev_key_;
  };

 public:
  // Create a new SkipList object that will use "cmp" for comparing keys,
  // and will allocate memory using "*allocator".  Objects allocated in the
  // allocator must remain allocated for the lifetime of the skiplist object.
  explicit FastSkipList(Comparator cmp, Allocator* allocator,
                    int32_t max_height = 12, int32_t branching_factor = 4);
  // No copying allowed
  FastSkipList(const FastSkipList&) = delete;
  void operator=(const FastSkipList&) = delete;

  // Insert key into the list.
  // REQUIRES: nothing that compares equal to key is currently in the list.
  void Insert(const Key& raw_key, Key* prev_key = nullptr);

  // Insert raw_key behind the location
  void Insert(const Key& raw_key, InsertionLocation& location);
  void Insert(size_t key_num, const Key* raw_keys,
              InsertionLocation* location_begin, InsertionLocation* location_end);

  // Returns true iff an entry that compares equal to key is in the list.
  bool Contains(const Key& raw_key) const;

  // Return estimated number of entries smaller than `key`.
  uint64_t EstimateCount(const Key& raw_key) const;

  // Iteration over the contents of a skip list
  class Iterator {
   public:
    // Initialize an iterator over the specified list.
    // The returned iterator is not valid.
    explicit Iterator(const FastSkipList* list);

    // Change the underlying skiplist used for this iterator
    // This enables us not changing the iterator without deallocating
    // an old one and then allocating a new one
    void SetList(const FastSkipList* list);

    // Returns true iff the iterator is positioned at a valid node.
    bool Valid() const;

    // Returns the key at the current position.
    // REQUIRES: Valid()
    const Key& key() const;

    // Advances to the next position.
    // REQUIRES: Valid()
    void Next();

    // Advances to the previous position.
    // REQUIRES: Valid()
    void Prev();

    // Advance to the first entry with a key >= target
    void Seek(const Key& raw_target);

    // Retreat to the last entry with a key <= target
    void SeekForPrev(const Key& raw_target);
    InsertionLocation SeekToLessThan(const Key& raw_target);
    void MoveForwardInsertLocationToCurrent(InsertionLocation* location);
    void SeekToLocation(const InsertionLocation& location);

    // Position at the first entry in list.
    // Final state of iterator is Valid() iff list is not empty.
    void SeekToFirst();

    // Position at the last entry in list.
    // Final state of iterator is Valid() iff list is not empty.
    void SeekToLast();

    // Returns true if iterator is same as another iterator
    bool operator==(const Iterator& another);

   private:
    const FastSkipList* list_;
    Node* node_;
    // Intentionally copyable
  };

 private:
  const uint16_t kMaxHeight_;
  const uint16_t kBranching_;
  const uint32_t kScaledInverseBranching_;

  // Immutable after construction
  ComparatorWrapper const compare_;
  Allocator* const allocator_;  // Allocator used for allocations of nodes

  Node* const head_;

  // Modified only by Insert().  Read racily by readers, but stale
  // values are ok.
  ATOMIC<int> max_height_;  // Height of the entire list

  // Used for optimizing sequential insert patterns.  Tricky.  prev_[i] for
  // i up to max_height_ is the predecessor of prev_[0] and prev_height_
  // is the height of prev_[0].  prev_[0] can only be equal to head before
  // insertion, in which case max_height_ and prev_height_ are 1.
  Node** prev_;
  int32_t prev_height_;

  inline int GetMaxHeight() const {
    if constexpr (EnableConcurrency::value) {
      return max_height_.load(std::memory_order_relaxed);
    } else {
      return max_height_;
    }
  }

  Node* NewNode(int height);
  Node* NewNode(const KeyWrapper& key, int height);
  int RandomHeight();
  bool Equal(const KeyWrapper& a, const KeyWrapper& b) const { return (compare_(a, b) == 0); }
  bool LessThan(const KeyWrapper& a, const KeyWrapper& b) const {
    return (compare_(a, b) < 0);
  }

  // Return true if key is greater than the data stored in "n"
  bool KeyIsAfterNode(const KeyWrapper& key, Node* n) const;

  // Returns the earliest node with a key >= key.
  // Return nullptr if there is no such node.
  Node* FindGreaterOrEqual(const KeyWrapper& key) const;

  // Return the latest node with a key < key.
  // Return head_ if there is no such node.
  // Fills prev[level] with pointer to previous node at "level" for every
  // level in [0..max_height_-1], if prev is non-null.
  Node* FindLessThan(const KeyWrapper& key, Node** prev = nullptr) const;

  Node* LocateLessThan(const KeyWrapper& key);
  void MoveForwardPrevTo(Node* node);

  // Return the last node in the list.
  // Return head_ if list is empty.
  Node* FindLast() const;
};

// Implementation details follow
template <typename Key, class Comparator, typename EnableConcurrency>
struct FastSkipList<Key, Comparator, EnableConcurrency>::Node {
  Node(const Key& raw_k, const Comparator& cmp) : key(raw_k, cmp) {}
  explicit Node(const KeyWrapper& k) : key(k) {}

  KeyWrapper const key;

  // Accessors/mutators for links.  Wrapped in methods so we can
  // add the appropriate barriers as necessary.
  Node* Next(int n) {
    assert(n >= 0);
    // Use an 'acquire load' so that we observe a fully initialized
    // version of the returned Node.
    if constexpr (EnableConcurrency::value) {
      return (next_[n].load(std::memory_order_acquire));
    } else {
      return next_[n];
    }
  }
  void SetNext(int n, Node* x) {
    assert(n >= 0);
    // Use a 'release store' so that anybody who reads through this
    // pointer observes a fully initialized version of the inserted node.
    if constexpr (EnableConcurrency::value) {
      next_[n].store(x, std::memory_order_release);
    } else {
      next_[n] = x;
    }
  }

  // No-barrier variants that can be safely used in a few locations.
  Node* NoBarrier_Next(int n) {
    assert(n >= 0);
    if constexpr (EnableConcurrency::value) {
      return next_[n].load(std::memory_order_relaxed);
    } else {
      return next_[n];
    }
  }
  void NoBarrier_SetNext(int n, Node* x) {
    assert(n >= 0);
    if constexpr (EnableConcurrency::value) {
      next_[n].store(x, std::memory_order_relaxed);
    } else {
      next_[n] = x;
    }
  }

 private:
  // Array of length equal to the node height.  next_[0] is lowest level link.
  ATOMIC<Node*> next_[1];
};

template <typename Key, class Comparator, typename EnableConcurrency>
typename FastSkipList<Key, Comparator, EnableConcurrency>::Node* FastSkipList<Key, Comparator, EnableConcurrency>::NewNode(int height) {
  char* mem = allocator_->AllocateAligned(
      sizeof(Node) + sizeof(ATOMIC<Node*>) * (height - 1));
  return new (mem) Node(KeyWrapper());
}

template <typename Key, class Comparator, typename EnableConcurrency>
typename FastSkipList<Key, Comparator, EnableConcurrency>::Node* FastSkipList<Key, Comparator, EnableConcurrency>::NewNode(
    const KeyWrapper& key, int height) {
  char* mem = allocator_->AllocateAligned(
      sizeof(Node) + sizeof(ATOMIC<Node*>) * (height - 1));
  return new (mem) Node(key);
}

template <typename Key, class Comparator, typename EnableConcurrency>
inline FastSkipList<Key, Comparator, EnableConcurrency>::Iterator::Iterator(const FastSkipList* list) {
  SetList(list);
}

template <typename Key, class Comparator, typename EnableConcurrency>
inline void FastSkipList<Key, Comparator, EnableConcurrency>::Iterator::SetList(const FastSkipList* list) {
  list_ = list;
  node_ = nullptr;
}

template <typename Key, class Comparator, typename EnableConcurrency>
inline bool FastSkipList<Key, Comparator, EnableConcurrency>::Iterator::Valid() const {
  return node_ != nullptr;
}

template <typename Key, class Comparator, typename EnableConcurrency>
inline const Key& FastSkipList<Key, Comparator, EnableConcurrency>::Iterator::key() const {
  assert(Valid());
  return node_->key.key;
}

template <typename Key, class Comparator, typename EnableConcurrency>
inline void FastSkipList<Key, Comparator, EnableConcurrency>::Iterator::Next() {
  assert(Valid());
  node_ = node_->Next(0);
}

template <typename Key, class Comparator, typename EnableConcurrency>
inline void FastSkipList<Key, Comparator, EnableConcurrency>::Iterator::Prev() {
  // Instead of using explicit "prev" links, we just search for the
  // last node that falls before key.
  assert(Valid());
  node_ = list_->FindLessThan(node_->key);
  if (node_ == list_->head_) {
    node_ = nullptr;
  }
}

template <typename Key, class Comparator, typename EnableConcurrency>
inline void FastSkipList<Key, Comparator, EnableConcurrency>::Iterator::Seek(const Key& raw_target) {
  KeyWrapper target(raw_target, list_->compare_.compare_);
  node_ = list_->FindGreaterOrEqual(target);
}

template <typename Key, class Comparator, typename EnableConcurrency>
inline void FastSkipList<Key, Comparator, EnableConcurrency>::Iterator::SeekForPrev(
    const Key& raw_target) {
  Seek(raw_target);
  if (!Valid()) {
    SeekToLast();
  }
  KeyWrapper target(raw_target, list_->compare_.compare_);
  while (Valid() && list_->LessThan(target, node_->key)) {
    Prev();
  }
}

template <typename Key, class Comparator, typename EnableConcurrency>
inline typename FastSkipList<Key, Comparator, EnableConcurrency>::InsertionLocation
FastSkipList<Key, Comparator, EnableConcurrency>::Iterator::SeekToLessThan(const Key& raw_target) {
  KeyWrapper target(raw_target, list_->compare_.compare_);
  node_ = const_cast<FastSkipList *>(list_)->LocateLessThan(target);
  return {list_->prev_, target.key_prefix(), list_->GetMaxHeight()};
}

template <typename Key, class Comparator, typename EnableConcurrency>
void FastSkipList<Key, Comparator, EnableConcurrency>::Iterator::MoveForwardInsertLocationToCurrent(
    typename FastSkipList<Key, Comparator, EnableConcurrency>::InsertionLocation* location) {
  const_cast<FastSkipList *>(list_)->MoveForwardPrevTo(node_);
  location->prev_ = list_->prev_;
}

template <typename Key, class Comparator, typename EnableConcurrency>
inline void FastSkipList<Key, Comparator, EnableConcurrency>::Iterator::SeekToLocation(
    const typename FastSkipList<Key, Comparator, EnableConcurrency>::InsertionLocation& location) {
  node_ = location.prev_[0];
}

template <typename Key, class Comparator, typename EnableConcurrency>
inline void FastSkipList<Key, Comparator, EnableConcurrency>::Iterator::SeekToFirst() {
  node_ = list_->head_->Next(0);
}

template <typename Key, class Comparator, typename EnableConcurrency>
inline void FastSkipList<Key, Comparator, EnableConcurrency>::Iterator::SeekToLast() {
  node_ = list_->FindLast();
  if (node_ == list_->head_) {
    node_ = nullptr;
  }
}

template <typename Key, class Comparator, typename EnableConcurrency>
inline bool FastSkipList<Key, Comparator, EnableConcurrency>::Iterator::
operator==(const Iterator& another) {
  return list_ == another.list_ && node_ == another.node_;
}

template <typename Key, class Comparator, typename EnableConcurrency>
int FastSkipList<Key, Comparator, EnableConcurrency>::RandomHeight() {
  auto rnd = Random::GetTLSInstance();

  // Increase height with probability 1 in kBranching
  int height = 1;
  while (height < kMaxHeight_ && rnd->Next() < kScaledInverseBranching_) {
    height++;
  }
  assert(height > 0);
  assert(height <= kMaxHeight_);
  return height;
}

template <typename Key, class Comparator, typename EnableConcurrency>
bool FastSkipList<Key, Comparator, EnableConcurrency>::KeyIsAfterNode(const KeyWrapper& key, Node* n) const {
  // nullptr n is considered infinite
  return (n != nullptr) && (compare_(n->key, key) < 0);
}

template <typename Key, class Comparator, typename EnableConcurrency>
typename FastSkipList<Key, Comparator, EnableConcurrency>::Node*
FastSkipList<Key, Comparator, EnableConcurrency>::FindGreaterOrEqual(const KeyWrapper& key) const {
  // Note: It looks like we could reduce duplication by implementing
  // this function as FindLessThan(key)->Next(0), but we wouldn't be able
  // to exit early on equality and the result wouldn't even be correct.
  // A concurrent insert might occur after FindLessThan(key) but before
  // we get a chance to call Next(0).
  Node* x = head_;
  int level = GetMaxHeight() - 1;
  Node* last_bigger = nullptr;
  while (true) {
    assert(x != nullptr);
    Node* next = x->Next(level);
    if (LIKELY(next != nullptr)) {
      PREFETCH(next->NoBarrier_Next(level), 0, 1);
    }

    // Make sure the lists are sorted
    assert(x == head_ || next == nullptr || KeyIsAfterNode(next->key, x));
    // Make sure we haven't overshot during our search
    assert(x == head_ || KeyIsAfterNode(key, x));
    int cmp =
        (next == nullptr || next == last_bigger) ? 1 : compare_(next->key, key);
    if (cmp == 0 || (cmp > 0 && level == 0)) {
      return next;
    } else if (cmp < 0) {
      // Keep searching in this list
      x = next;
    } else {
      // Switch to next list, reuse compare_() result
      last_bigger = next;
      level--;
    }
  }
}

template <typename Key, class Comparator, typename EnableConcurrency>
typename FastSkipList<Key, Comparator, EnableConcurrency>::Node*
FastSkipList<Key, Comparator, EnableConcurrency>::FindLessThan(const KeyWrapper& key, Node** prev) const {
  Node* x = head_;
  int level = GetMaxHeight() - 1;
  // KeyIsAfter(key, last_not_after) is definitely false
  Node* last_not_after = nullptr;
  while (true) {
    assert(x != nullptr);
    Node* next = x->Next(level);
    if (LIKELY(next != nullptr)) {
      PREFETCH(next->NoBarrier_Next(level), 0, 1);
    }

    assert(x == head_ || next == nullptr || KeyIsAfterNode(next->key, x));
    assert(x == head_ || KeyIsAfterNode(key, x));
    if (next != last_not_after && KeyIsAfterNode(key, next)) {
      // Keep searching in this list
      x = next;
    } else {
      if (prev != nullptr) {
        prev[level] = x;
      }
      if (level == 0) {
        return x;
      } else {
        // Switch to next list, reuse KeyIUsAfterNode() result
        last_not_after = next;
        level--;
      }
    }
  }
}

template <typename Key, class Comparator, typename EnableConcurrency>
typename FastSkipList<Key, Comparator, EnableConcurrency>::Node*
FastSkipList<Key, Comparator, EnableConcurrency>::LocateLessThan(const KeyWrapper& key)
{
  // fast path for sequential insertion
  if (!KeyIsAfterNode(key, prev_[0]->NoBarrier_Next(0)) &&
      (prev_[0] == head_ || KeyIsAfterNode(key, prev_[0]))) {
    // Outside of this method prev_[1..max_height_] is the predecessor
    // of prev_[0], and prev_height_ refers to prev_[0].  Inside Insert
    // prev_[0..max_height - 1] is the predecessor of key.  Switch from
    // the external state to the internal
    for (int i = 1; i < prev_height_; i++) {
      prev_[i] = prev_[0];
    }
    return prev_[0];
  } else {
    // TODO(opt): we could use a NoBarrier predecessor search as an
    // optimization for architectures where memory_order_acquire needs
    // a synchronization instruction.  Doesn't matter on x86
    auto* prev = FindLessThan(key, prev_);
    // update prev_height_, ensure prev_[0..prev_height_] point to the same prev node
    prev_height_ = 1;
    if (prev_[0] != head_) {
      while (prev_height_ < kMaxHeight_ && prev_[prev_height_] == prev_[0]) {
        ++prev_height_;
      }
    }

    return prev;
  }
}

template <typename Key, class Comparator, typename EnableConcurrency>
void FastSkipList<Key, Comparator, EnableConcurrency>::MoveForwardPrevTo(Node* node)
{
  assert((prev_[0] == head_) || ((node == nullptr) || KeyIsAfterNode(KeyWrapper(node->key), prev_[0])));

  for (int level = GetMaxHeight() - 1; level >= 0; --level) {
    do {
      auto next = prev_[level]->Next(level);
      if (next == nullptr) {
        break;
      }

      if (KeyIsAfterNode(KeyWrapper(next->key), node)) {
        break;
      }
      prev_[level] = next;
    } while (true);
  }

  // update prev_height_, ensure prev_[0..prev_height_] point to the same prev node
  prev_height_ = 1;
  if (prev_[0] != head_) {
    while (prev_height_ < kMaxHeight_ && prev_[prev_height_] == prev_[0]) {
      ++prev_height_;
    }
  }
}

template <typename Key, class Comparator, typename EnableConcurrency>
typename FastSkipList<Key, Comparator, EnableConcurrency>::Node* FastSkipList<Key, Comparator, EnableConcurrency>::FindLast()
    const {
  Node* x = head_;
  int level = GetMaxHeight() - 1;
  while (true) {
    Node* next = x->Next(level);
    if (next == nullptr) {
      if (level == 0) {
        return x;
      } else {
        // Switch to next list
        level--;
      }
    } else {
      x = next;
    }
  }
}

template <typename Key, class Comparator, typename EnableConcurrency>
uint64_t FastSkipList<Key, Comparator, EnableConcurrency>::EstimateCount(const Key& raw_key) const {
  KeyWrapper key(raw_key, compare_.compare_);
  uint64_t count = 0;

  Node* x = head_;
  int level = GetMaxHeight() - 1;
  while (true) {
    assert(x == head_ || compare_(x->key, key) < 0);
    Node* next = x->Next(level);
    if (LIKELY(next != nullptr)) {
      PREFETCH(next->NoBarrier_Next(level), 0, 1);
    }

    if (next == nullptr || compare_(next->key, key) >= 0) {
      if (level == 0) {
        return count;
      } else {
        // Switch to next list
        count *= kBranching_;
        level--;
      }
    } else {
      x = next;
      count++;
    }
  }
}

template <typename Key, class Comparator, typename EnableConcurrency>
FastSkipList<Key, Comparator, EnableConcurrency>::FastSkipList(const Comparator cmp, Allocator* allocator,
                                    int32_t max_height,
                                    int32_t branching_factor)
    : kMaxHeight_(static_cast<uint16_t>(max_height)),
      kBranching_(static_cast<uint16_t>(branching_factor)),
      kScaledInverseBranching_((Random::kMaxNext + 1) / kBranching_),
      compare_(cmp),
      allocator_(allocator),
      head_(NewNode(max_height)),
      max_height_(1),
      prev_height_(1) {
  assert(max_height > 0 && kMaxHeight_ == static_cast<uint32_t>(max_height));
  assert(branching_factor > 0 &&
         kBranching_ == static_cast<uint32_t>(branching_factor));
  assert(kScaledInverseBranching_ > 0);
  // Allocate the prev_ Node* array, directly from the passed-in allocator.
  // prev_ does not need to be freed, as its life cycle is tied up with
  // the allocator as a whole.
  prev_ = reinterpret_cast<Node**>(
      allocator_->AllocateAligned(sizeof(Node*) * kMaxHeight_));
  for (int i = 0; i < kMaxHeight_; i++) {
    head_->SetNext(i, nullptr);
    prev_[i] = head_;
  }
}

template <typename Key, class Comparator, typename EnableConcurrency>
void FastSkipList<Key, Comparator, EnableConcurrency>::Insert(const Key& raw_key, Key* prev_key) {
  KeyWrapper key(raw_key, compare_.compare_);
  // fast path for sequential insertion
  if (!KeyIsAfterNode(key, prev_[0]->NoBarrier_Next(0)) &&
      (prev_[0] == head_ || KeyIsAfterNode(key, prev_[0]))) {
    assert(prev_[0] != head_ || (GetMaxHeight() >= prev_height_));

    // Outside of this method prev_[1..max_height_] is the predecessor
    // of prev_[0], and prev_height_ refers to prev_[0].  Inside Insert
    // prev_[0..max_height - 1] is the predecessor of key.  Switch from
    // the external state to the internal
    for (int i = 1; i < prev_height_; i++) {
      prev_[i] = prev_[0];
    }
  } else {
    // TODO(opt): we could use a NoBarrier predecessor search as an
    // optimization for architectures where memory_order_acquire needs
    // a synchronization instruction.  Doesn't matter on x86
    FindLessThan(key, prev_);
  }

  // Our data structure does not allow duplicate insertion
  assert(prev_[0]->Next(0) == nullptr || !Equal(key, prev_[0]->Next(0)->key));

  int height = RandomHeight();
  if (height > GetMaxHeight()) {
    for (int i = GetMaxHeight(); i < height; i++) {
      prev_[i] = head_;
    }
    // fprintf(stderr, "Change height from %d to %d\n", max_height_, height);

    // It is ok to mutate max_height_ without any synchronization
    // with concurrent readers.  A concurrent reader that observes
    // the new value of max_height_ will see either the old value of
    // new level pointers from head_ (nullptr), or a new value set in
    // the loop below.  In the former case the reader will
    // immediately drop to the next level since nullptr sorts after all
    // keys.  In the latter case the reader will use the new node.
    if constexpr (EnableConcurrency::value) {
      max_height_.store(height, std::memory_order_relaxed);
    } else {
      max_height_ = height;
    }
  }

  Node* x = NewNode(key, height);
  for (int i = 0; i < height; i++) {
    // NoBarrier_SetNext() suffices since we will add a barrier when
    // we publish a pointer to "x" in prev[i].
    x->NoBarrier_SetNext(i, prev_[i]->NoBarrier_Next(i));
    prev_[i]->SetNext(i, x);
  }
  if (prev_key) {
    if (prev_[0] == head_) {
      *prev_key = nullptr;
    } else {
      *prev_key = prev_[0]->key.key;
    }
  }
  prev_[0] = x;
  prev_height_ = height;
}

template <typename Key, class Comparator, typename EnableConcurrency>
void FastSkipList<Key, Comparator, EnableConcurrency>::Insert(const Key& raw_key, InsertionLocation& location)
{
  KeyWrapper key(raw_key, location.key_prefix_);
  assert((prev_ == location.prev_) && (GetMaxHeight() >= location.height_));
  assert(!KeyIsAfterNode(key, prev_[0]->NoBarrier_Next(0)) &&
        (prev_[0] == head_ || KeyIsAfterNode(key, prev_[0])));

  int height = RandomHeight();
  if (height > GetMaxHeight()) {
    for (int i = GetMaxHeight(); i < height; i++) {
      prev_[i] = head_;
    }
    // fprintf(stderr, "Change height from %d to %d\n", max_height_, height);

    // It is ok to mutate max_height_ without any synchronization
    // with concurrent readers.  A concurrent reader that observes
    // the new value of max_height_ will see either the old value of
    // new level pointers from head_ (nullptr), or a new value set in
    // the loop below.  In the former case the reader will
    // immediately drop to the next level since nullptr sorts after all
    // keys.  In the latter case the reader will use the new node.
    if constexpr (EnableConcurrency::value) {
      max_height_.store(height, std::memory_order_relaxed);
    } else {
      max_height_ = height;
    }
  }

  Node* x = NewNode(key, height);
  for (int i = 0; i < height; i++) {
    // NoBarrier_SetNext() suffices since we will add a barrier when
    // we publish a pointer to "x" in prev[i].
    x->NoBarrier_SetNext(i, prev_[i]->NoBarrier_Next(i));
    prev_[i]->SetNext(i, x);
  }
  if (prev_[0] == head_) {
    location.prev_key_ = nullptr;
  } else {
    location.prev_key_ = prev_[0]->key.key;
  }
  prev_[0] = x;
  prev_height_ = height;
}

template <typename Key, class Comparator, typename EnableConcurrency>
void FastSkipList<Key, Comparator, EnableConcurrency>::Insert(
    size_t key_num, const Key* raw_keys,
    InsertionLocation* location_begin, InsertionLocation* location_end)
{
  // restore prev_
  auto last_max_height = location_begin->height_;
  memcpy(prev_, location_begin->prev_, sizeof(prev_[0])*last_max_height);
  Node** prev_begin = location_begin->prev_;

  // insert
  for (size_t i = 0; i < key_num; ++i) {
    location_begin[i].prev_ = prev_;
    Insert(raw_keys[i], location_begin[i]);

    // update prev_
    for (int32_t h = 1; h < prev_height_; ++h) {
      prev_[h] = prev_[0];
    }
  }

  // update location
  for (auto* location = location_begin+key_num; location < location_end;) {
    int32_t height = 1;
    for (; height < last_max_height; ++height) {
      if (location->prev_[height] == prev_begin[height]) {
        break;
      }
    }

    if (height >= last_max_height) {
      break;
    }

    for (; height < last_max_height; ++height) {
      location->prev_[height] = prev_[height];
    }

    // skip same location
    auto* same_location_start = location;
    for (++location; (location < location_end) && (location->prev_ == same_location_start->prev_); ++location);
  }
}

template <typename Key, class Comparator, typename EnableConcurrency>
bool FastSkipList<Key, Comparator, EnableConcurrency>::Contains(const Key& raw_key) const {
  KeyWrapper key(raw_key, compare_.compare_);
  Node* x = FindGreaterOrEqual(key);
  if (x != nullptr && Equal(key, x->key)) {
    return true;
  } else {
    return false;
  }
}

}  // namespace ROCKSDB_NAMESPACE
