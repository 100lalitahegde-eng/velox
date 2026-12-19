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

#include "velox/exec/sort/KeyNormalizer.h"
#include "velox/exec/sort/RowSorter.h"

using namespace facebook::velox::exec::prefixsort;

namespace facebook::velox::exec {

namespace {

FOLLY_ALWAYS_INLINE int
compareByWord(uint64_t* left, uint64_t* right, int32_t bytes) {
  while (bytes != 0) {
    if (*left == *right) {
      ++left;
      ++right;
      bytes -= NormalizedKeyLayout::kAlignment;
      continue;
    }
    if (*left > *right) {
      return 1;
    } else {
      return -1;
    }
  }
  return 0;
}

} // namespace

FOLLY_ALWAYS_INLINE int PrefixSort::compareAllNormalizedKeys(
    char* left,
    char* right) {
  return compareByWord(
      (uint64_t*)left, (uint64_t*)right, sortLayout_.normalizedBufferSize);
}

FOLLY_ALWAYS_INLINE int PrefixSort::comparePartNormalizedKeys(
    char* left,
    char* right) {
  int result = compareAllNormalizedKeys(left, right);
  if (result != 0) {
    return result;
  }

  // If prefixes are equal, compare the remaining sort keys with rowContainer.
  char* leftRow = getRowAddrFromPrefixBuffer(left);
  char* rightRow = getRowAddrFromPrefixBuffer(right);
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
  const auto numRows = rowContainer_->numRows();
  const auto numPages =
      memory::AllocationTraits::numPages(numRows * sortLayout_.entrySize);
  // Prefix data size + swap buffer size.
  return memory::AllocationTraits::pageBytes(numPages) +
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
  memory::ContiguousAllocation prefixBufferAlloc;
  // Allocates prefix sort buffer.
  {
    const auto numPages =
        memory::AllocationTraits::numPages(numRows * entrySize);
    pool_->allocateContiguous(numPages, prefixBufferAlloc);
  }
  char* prefixBuffer = prefixBufferAlloc.data<char>();
  const auto checkCancellation = [&](size_t row) {
    if (cancellationToken.canBeCancelled() &&
        row % detail::CancellationChecker::kCheckInterval == 0 &&
        FOLLY_UNLIKELY(cancellationToken.isCancellationRequested())) {
      VELOX_USER_FAIL("Task cancelled");
    }
  };

  // Write the normalized keys and the row pointer of each row into its entry,
  // checking for cancellation between chunks of rows.
  const KeyNormalizer normalizer(sortLayout_);
  for (size_t start = 0; start < numRows;
       start += detail::CancellationChecker::kCheckInterval) {
    checkCancellation(start);
    const auto numChunkRows = std::min<size_t>(
        detail::CancellationChecker::kCheckInterval, numRows - start);
    normalizer.normalizeRows(
        *rowContainer_,
        rows.subspan(start, numChunkRows),
        prefixBuffer + start * entrySize);
  }

  // Sort rows with the normalized prefix keys.
  {
    const auto swapBuffer = AlignedBuffer::allocate<char>(entrySize, pool_);
    PrefixSortRunner sortRunner(entrySize, swapBuffer->asMutable<char>());
    auto* prefixBufferStart = prefixBuffer;
    auto* prefixBufferEnd = prefixBuffer + numRows * entrySize;
    if (sortLayout_.numNormalizedKeys > 0) {
      addThreadLocalRuntimeStat(
          PrefixSort::kNumPrefixSortKeys,
          RuntimeCounter(
              sortLayout_.numNormalizedKeys, RuntimeCounter::Unit::kNone));
    }
    const auto quickSort = [&](auto compare) {
      if (!cancellationToken.canBeCancelled()) {
        sortRunner.quickSort(prefixBufferStart, prefixBufferEnd, compare);
        return;
      }
      detail::CancellationChecker cancellationChecker{cancellationToken};
      sortRunner.quickSort(
          prefixBufferStart, prefixBufferEnd, [&](char* lhs, char* rhs) {
            cancellationChecker.tick();
            return compare(lhs, rhs);
          });
    };
    if (sortLayout_.hasNonNormalizedKey ||
        sortLayout_.firstTieBreakKey < sortLayout_.numNormalizedKeys) {
      quickSort([&](char* lhs, char* rhs) {
        return comparePartNormalizedKeys(lhs, rhs);
      });
    } else {
      quickSort([&](char* lhs, char* rhs) {
        return compareAllNormalizedKeys(lhs, rhs);
      });
    }
  }

  // Output sorted row addresses.
  for (auto i = 0; i < rows.size(); ++i) {
    checkCancellation(i);
    rows[i] = getRowAddrFromPrefixBuffer(prefixBuffer + i * entrySize);
  }
}

} // namespace facebook::velox::exec
