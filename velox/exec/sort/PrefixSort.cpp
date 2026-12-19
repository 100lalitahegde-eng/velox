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
#include "velox/exec/sort/PrefixSort.h"

#include "velox/exec/sort/EntryQuickSort.h"
#include "velox/exec/sort/KeyNormalizer.h"
#include "velox/exec/sort/NormalizedKeyBuffer.h"
#include "velox/exec/sort/RowSorter.h"

namespace facebook::velox::exec {

FOLLY_ALWAYS_INLINE int PrefixSort::compareTieBreakKeys(
    const char* leftRow,
    const char* rightRow) const {
  int result = 0;
  for (auto i = sortLayout_.firstTieBreakKey; i < sortLayout_.numKeys; ++i) {
    result = rowContainer_->compare(
        leftRow, rightRow, i, sortLayout_.compareFlags[i]);
    if (result != 0) {
      return result;
    }
  }
  return result;
}

PrefixSort::PrefixSort(
    const RowContainer* rowContainer,
    const NormalizedKeyLayout& sortLayout,
    memory::MemoryPool* pool)
    : rowContainer_(rowContainer), sortLayout_(sortLayout), pool_(pool) {
  VELOX_CHECK(
      sortLayout_.hasNormalizedKeys,
      "The prefix sort layout must normalize at least one key");
}

// static.
void PrefixSort::sort(
    const RowContainer* rowContainer,
    const std::vector<CompareFlags>& compareFlags,
    const velox::common::PrefixSortConfig& config,
    memory::MemoryPool* pool,
    std::span<char*> rows,
    const folly::CancellationToken& cancellationToken) {
  RowSorter(
      rowContainer,
      {.compareFlags = compareFlags, .prefixSortConfig = config},
      pool)
      .sort(rows, cancellationToken);
}

// static.
uint64_t PrefixSort::maxRequiredBytes(
    const RowContainer* rowContainer,
    const std::vector<CompareFlags>& compareFlags,
    const velox::common::PrefixSortConfig& config,
    memory::MemoryPool* pool) {
  return RowSorter(
             rowContainer,
             {.compareFlags = compareFlags, .prefixSortConfig = config},
             pool)
      .maxRequiredBytes();
}

uint64_t PrefixSort::maxRequiredBytes() const {
  // The entry buffer and the swap buffer of the quicksort.
  return NormalizedKeyBuffer::requiredBytes(
             sortLayout_, rowContainer_->numRows()) +
      pool_->preferredSize(
          checkedPlus<size_t>(
              sortLayout_.entrySize, AlignedBuffer::kPaddedSize)) +
      2 * pool_->alignment();
}

void PrefixSort::sort(
    std::span<char*> rows,
    const folly::CancellationToken& cancellationToken) {
  // Fewer than two rows are in order, and no buffer can be allocated for no
  // rows.
  if (rows.size() < 2) {
    return;
  }

  const auto numRows = rows.size();
  const auto entrySize = sortLayout_.entrySize;
  const auto checkCancellation = [&](size_t row) {
    if (cancellationToken.canBeCancelled() &&
        row % detail::CancellationChecker::kCheckInterval == 0 &&
        FOLLY_UNLIKELY(cancellationToken.isCancellationRequested())) {
      VELOX_USER_FAIL("Task cancelled");
    }
  };

  // Write the normalized keys and the row pointer of each row into its entry,
  // checking for cancellation between chunks of rows.
  NormalizedKeyBuffer buffer(sortLayout_, numRows, pool_);
  const KeyNormalizer normalizer(sortLayout_);
  for (size_t start = 0; start < numRows;
       start += detail::CancellationChecker::kCheckInterval) {
    checkCancellation(start);
    const auto numChunkRows = std::min<size_t>(
        detail::CancellationChecker::kCheckInterval, numRows - start);
    normalizer.normalizeRows(
        *rowContainer_,
        rows.subspan(start, numChunkRows),
        buffer.begin() + start * entrySize);
  }

  // Sort the entries. Unless the normalized keys hold all keys in full, entries
  // that tie on them compare the remaining keys in the container. A sort that
  // can be cancelled checks the token as it compares.
  {
    const auto swapBuffer = AlignedBuffer::allocate<char>(entrySize, pool_);
    EntryQuickSort quickSort(entrySize, swapBuffer->asMutable<char>());
    if (sortLayout_.numNormalizedKeys > 0) {
      addThreadLocalRuntimeStat(
          PrefixSort::kNumPrefixSortKeys,
          RuntimeCounter(
              sortLayout_.numNormalizedKeys, RuntimeCounter::Unit::kNone));
    }
    const auto sortEntries = [&](const auto& compare) {
      if (!cancellationToken.canBeCancelled()) {
        quickSort.quickSort(buffer.begin(), buffer.end(), compare);
        return;
      }
      detail::CancellationChecker cancellationChecker{cancellationToken};
      quickSort.quickSort(
          buffer.begin(), buffer.end(), [&](char* left, char* right) {
            cancellationChecker.tick();
            return compare(left, right);
          });
    };
    if (sortLayout_.hasNonNormalizedKey ||
        sortLayout_.firstTieBreakKey < sortLayout_.numNormalizedKeys) {
      sortEntries([&](char* left, char* right) {
        if (const auto result = buffer.compareKeys(left, right)) {
          return result;
        }
        return compareTieBreakKeys(buffer.rowAt(left), buffer.rowAt(right));
      });
    } else {
      sortEntries([&](char* left, char* right) {
        return buffer.compareKeys(left, right);
      });
    }
  }

  // Write the row pointers back in entry order.
  for (size_t i = 0; i < numRows; ++i) {
    checkCancellation(i);
    rows[i] = buffer.rowAt(buffer.entryAt(i));
  }
}

} // namespace facebook::velox::exec
