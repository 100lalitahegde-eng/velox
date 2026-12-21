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

#include <folly/dynamic.h>
#include <optional>
#include <vector>

#include "velox/vector/ComplexVector.h"

namespace facebook::velox::connector::paimon {

/// The layout of the rows that a Paimon data file holds: the channels of the
/// table columns, of the primary key and, in primary-key files, of the
/// sequence number and row kind.
struct PaimonFileLayout {
  /// Channels of the table columns, in table schema order.
  std::vector<column_index_t> valueChannels;
  /// Channels of the primary key columns, in key order; empty for append
  /// files.
  std::vector<column_index_t> keyChannels;
  std::optional<column_index_t> sequenceNumberChannel;
  std::optional<column_index_t> rowKindChannel;
};

/// Statistics of a Paimon data file that its DataFileMeta records: row count,
/// sequence number range, rows that retract (-U, -D), the minimum and maximum
/// keys, and the minimum, maximum and null count of each table column. The
/// coordinator turns them into Paimon's SimpleStats.
class PaimonFileStats {
 public:
  PaimonFileStats(
      const RowTypePtr& rowType,
      const PaimonFileLayout& layout,
      memory::MemoryPool* pool);

  /// Adds rows 'rows' of 'input', a vector in the file's layout.
  void add(const RowVector& input, folly::Range<const vector_size_t*> rows);

  /// Adds all rows of 'input'.
  void addAll(const RowVector& input);

  int64_t rowCount() const {
    return rowCount_;
  }

  /// JSON of the statistics for the commit message.
  folly::dynamic toJson() const;

  /// Whether statistics track the minimum and maximum of a column of 'type'.
  static bool hasMinMax(const Type& type);

  /// JSON of the value at 'index' of 'vector', as the coordinator reads it
  /// back into a Paimon value.
  static folly::dynamic valueToJson(
      const BaseVector& vector,
      vector_size_t index);

 private:
  struct ColumnStats {
    VectorPtr min;
    VectorPtr max;
    bool hasMinMax{false};
    int64_t nullCount{0};
  };

  void addKey(const RowVector& input, vector_size_t row);

  // Compares the key at 'row' of 'input' with the key at row 0 of 'key'.
  int32_t compareKey(
      const RowVector& input,
      vector_size_t row,
      const RowVectorPtr& key) const;

  const PaimonFileLayout layout_;
  memory::MemoryPool* const pool_;
  std::vector<ColumnStats> columns_;
  RowVectorPtr minKey_;
  RowVectorPtr maxKey_;
  int64_t rowCount_{0};
  int64_t deleteRowCount_{0};
  std::optional<int64_t> minSequenceNumber_;
  std::optional<int64_t> maxSequenceNumber_;
};

} // namespace facebook::velox::connector::paimon
