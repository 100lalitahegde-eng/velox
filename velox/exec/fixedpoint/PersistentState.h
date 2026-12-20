/*
 * Copyright (c) Facebook, Inc. and its affiliates.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
#pragma once

#include <array>

#include <folly/Hash.h>
#include <folly/Synchronized.h>
#include <folly/Utility.h>
#include <folly/container/F14Map.h>

#include "velox/common/memory/Memory.h"
#include "velox/vector/ComplexVector.h"

namespace facebook::velox::exec {

class BaseHashTable;

/// A join hash table built once and reused across iterations (the hash-table
/// reuse optimization).  'buildType' is the build row schema with key columns
/// first; 'numKeys' is how many leading columns are keys.  Dependent (payload)
/// columns occupy RowContainer indices [numKeys, buildType->size()).
struct HashTableEntry {
  std::shared_ptr<exec::BaseHashTable> table;
  RowTypePtr buildType;
  int32_t numKeys{0};
};

class Task;

/// Holds the named state entries of a fixed point computation that survive
/// across iterations.  Entries are stored in dedicated memory pools that
/// outlive the per-iteration sub-tasks, so the vectors and hash table remain
/// valid after the task that produced them is destroyed.
class PersistentState {
 public:
  /// The pools the entries are allocated in, in one of two layouts: 'state'
  /// is a leaf pool that every other member also names, so all entries share
  /// it, or 'state' is an aggregate pool whose usage is the whole state's and
  /// the other members are three distinct leaf children of it.
  struct Pools {
    /// The pool of the whole state.
    std::shared_ptr<memory::MemoryPool> state;
    /// Holds initial values, append entries' values and hash tables.
    std::shared_ptr<memory::MemoryPool> initial;
    /// Hold the values written to replace entries, which alternate between
    /// them (see writePool()).
    std::array<std::shared_ptr<memory::MemoryPool>, 2> written;
  };

  /// Keeps every entry in 'pool', a leaf pool.
  explicit PersistentState(std::shared_ptr<memory::MemoryPool> pool);

  /// Fails unless 'pools' has one of the layouts Pools describes.
  explicit PersistentState(Pools pools);

  /// The state the fixed-point state operators of 'task' read (see
  /// Task::fixedPointState()).  Fails if 'task' has none.
  static std::shared_ptr<PersistentState> ofSubTask(const Task& task);

  /// Returns the pool that accounts for the whole state, Pools::state.
  /// Copying this handle keeps all the state's pools alive after the state is
  /// destroyed, and with them the vectors and hash tables taken from it.
  /// State buffers are allocated in initialPool() or writePool(), not here.
  const std::shared_ptr<memory::MemoryPool>& pool() const {
    return pool_;
  }

  /// The pool initial values and hash tables are allocated in.
  memory::MemoryPool* initialPool() const {
    return pools_->initial.get();
  }

  /// Returns the pool to allocate the next value of Vector entry 'name' in,
  /// so that writeVector() keeps it without another copy.  A replace entry's
  /// values alternate between the two written pools.  When those differ, the
  /// next value is never in the pool of the value it replaces: a copy within
  /// one pool shares the string buffers of its source, which would keep the
  /// replaced value's buffers.  An append entry keeps all its values in the
  /// initial pool.  The answer holds until the next write of 'name'; only the
  /// loop writes.  Fails if 'name' is not declared.
  memory::MemoryPool* writePool(std::string_view name) const;

  /// Registers Vector entry 'name' with its schema and append mode (from its
  /// VectorStateDeclaration), creating it empty.  Append entries accumulate
  /// across iterations; replace entries (the default) are overwritten by each
  /// write.  Call once, before any write.
  void declareVector(std::string_view name, RowTypePtr schema, bool append);

  /// The declared schema of Vector entry 'name'.  Fails if it is not declared.
  RowTypePtr vectorSchema(std::string_view name) const;

  /// Replaces the Vector entry 'name' with 'batches', regardless of the
  /// entry's mode, kept in the initial pool: a batch allocated there is kept as
  /// is, any other is deep-copied there.  A batch kept as is must hold all its
  /// memory in that pool, its children, dictionary indices and string buffers
  /// included.  Null and empty batches are dropped.  Used to seed the initial
  /// value.
  void setVector(
      std::string_view name,
      const std::vector<RowVectorPtr>& batches);

  /// Writes 'batches' to entry 'name' honoring its declared mode: appends to an
  /// append entry (accumulate across iterations), replaces otherwise.  A batch
  /// allocated in writePool(name) is kept as is, any other is deep-copied
  /// there.  A batch kept as is must hold all its memory in that pool, its
  /// children, dictionary indices and string buffers included.  Null and empty
  /// batches are dropped.  Used by the framework to write each iteration's
  /// output entry.  Fails if 'name' is not declared.
  void writeVector(
      std::string_view name,
      const std::vector<RowVectorPtr>& batches);

  /// Returns a snapshot (shared_ptr copy) of the full contents of Vector entry
  /// 'name' (an append entry's whole accumulation).  The returned batches are
  /// owned by this store and stay valid for its lifetime.  Returns an empty
  /// vector if the entry is absent.  Used to emit the fixed point's output.
  std::vector<RowVectorPtr> getVector(std::string_view name) const;

  /// Returns what an in-loop StateSource reads from entry 'name': an append
  /// entry's latest delta (the frontier written in the most recent write), or a
  /// replace entry's full contents.  Empty if absent.
  std::vector<RowVectorPtr> readVector(std::string_view name) const;

  /// Returns the total number of rows across all batches of the Vector entry
  /// 'name', or 0 if absent.
  vector_size_t numRows(std::string_view name) const;

  /// Stores the HashTable entry 'name'.  The table must be built in
  /// initialPool() so it outlives the sub-tasks that probe it.
  void setHashTable(std::string_view name, HashTableEntry entry);

  /// Returns the HashTable entry 'name', or std::nullopt if absent.  Hash
  /// tables are written once during initialization and only read during
  /// iterations.
  std::optional<HashTableEntry> getHashTable(std::string_view name) const;

  /// Returns whether a hash table is stored under 'name'.
  bool hasHashTable(std::string_view name) const;

 private:
  // Owns the pools.  Declared before the entries, so that their vectors and
  // hash tables are freed before the pools.
  const std::shared_ptr<const Pools> pools_;

  // Points at pools_->state and owns pools_.
  const std::shared_ptr<memory::MemoryPool> pool_;

  // A Vector state entry.  'batches' is the full contents: for a replace entry
  // the current value, for an append entry the accumulation that forms the
  // output.  'frontier' is meaningful only for an append entry -- the rows of
  // the most recent write, the delta an in-loop StateSource reads (e.g. a
  // recursive CTE's working frontier).  'schema' is the declared row type,
  // which StateSource resolves column names against.
  struct VectorEntry {
    RowTypePtr schema;
    bool append{false};
    std::vector<RowVectorPtr> batches;
    std::vector<RowVectorPtr> frontier;
    // The pool of a replace entry's 'batches', which its next value avoids.
    memory::MemoryPool* pool{nullptr};
  };

  // The pool the next value of 'entry' goes in (see writePool()).
  memory::MemoryPool* nextPool(const VectorEntry& entry) const;

  // Transparent hash/equal so a std::string_view name looks an entry up without
  // materializing a std::string.
  template <typename T>
  using EntryMap = folly::F14FastMap<
      std::string,
      T,
      folly::transparent<folly::hasher<std::string_view>>,
      folly::transparent<std::equal_to<std::string_view>>>;

  folly::Synchronized<EntryMap<VectorEntry>> vectors_;

  folly::Synchronized<EntryMap<HashTableEntry>> hashTables_;
};

} // namespace facebook::velox::exec
