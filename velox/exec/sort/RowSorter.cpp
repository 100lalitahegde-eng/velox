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

#include "velox/exec/sort/RowSorter.h"

#include <algorithm>

#include "velox/common/base/RuntimeMetrics.h"
#include "velox/exec/sort/PrefixSort.h"
#include "velox/external/timsort/TimSort.hpp"

namespace facebook::velox::exec {

RowSorter::RowSorter(
    const RowContainer* rowContainer,
    Options options,
    memory::MemoryPool* pool)
    : rowContainer_(rowContainer), options_(std::move(options)), pool_(pool) {
  VELOX_CHECK_EQ(
      rowContainer_->keyTypes().size(), options_.compareFlags.size());
}

namespace {

// Returns true if 'rows' are in the order of 'compareFlags'. Ties may be in any
// order.
bool isSorted(
    const RowContainer& data,
    const std::vector<CompareFlags>& compareFlags,
    std::span<char* const> rows) {
  // Compares rows spread across 'rows' before comparing every neighbor, so
  // that most input that is not in order is rejected after a few comparisons.
  // Any small number works. 10 costs 9 comparisons, which is little next to a
  // sort or a full scan.
  constexpr size_t kNumSamples{10};
  if (rows.size() > kNumSamples) {
    for (size_t i = 1; i < kNumSamples; ++i) {
      if (data.compareRows(
              rows[rows.size() * (i - 1) / kNumSamples],
              rows[rows.size() * i / kNumSamples],
              compareFlags) > 0) {
        return false;
      }
    }
  }

  // Compare every row with the next.
  for (size_t i = 1; i < rows.size(); ++i) {
    if (data.compareRows(rows[i - 1], rows[i], compareFlags) > 0) {
      return false;
    }
  }
  return true;
}

} // namespace

void RowSorter::sort(
    std::span<char*> rows,
    const folly::CancellationToken& cancellationToken) const {
  // Rows already in order stay as they are.
  if (options_.checkPresorted &&
      isSorted(*rowContainer_, options_.compareFlags, rows)) {
    addThreadLocalRuntimeStat(
        kNumPresortedRows,
        RuntimeCounter(
            static_cast<int64_t>(rows.size()), RuntimeCounter::Unit::kNone));
    return;
  }

  // Fewer than two rows are in order, and prefix sort cannot allocate a buffer
  // for no rows.
  if (rows.size() < 2) {
    return;
  }

  // Normalized keys, when the config allows them.
  if (options_.prefixSortConfig.has_value()) {
    PrefixSort::sort(
        rowContainer_,
        options_.compareFlags,
        options_.prefixSortConfig.value(),
        pool_,
        rows,
        cancellationToken);
    return;
  }

  // Otherwise compare rows directly.
  const auto lessThan = [&](const char* left, const char* right) {
    return rowContainer_->compareRows(left, right, options_.compareFlags) < 0;
  };
  switch (options_.compareAlgorithm) {
    case RowCompareAlgorithm::kStdSort:
      std::sort(rows.begin(), rows.end(), lessThan);
      return;
    case RowCompareAlgorithm::kTimSort:
      gfx::timsort(rows.begin(), rows.end(), lessThan);
      return;
  }
  VELOX_UNREACHABLE();
}

uint64_t RowSorter::maxRequiredBytes() const {
  if (!options_.prefixSortConfig.has_value()) {
    return 0;
  }
  return PrefixSort::maxRequiredBytes(
      rowContainer_,
      options_.compareFlags,
      options_.prefixSortConfig.value(),
      pool_);
}

} // namespace facebook::velox::exec
