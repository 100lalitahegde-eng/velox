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

#include <string>
#include <string_view>
#include <vector>

#include "velox/connectors/paimon/PaimonBinaryRow.h"

namespace facebook::velox::connector::paimon {

/// Formats the partition directories of a Paimon table as Paimon Java's
/// FileStorePathFactory does: 'key=value/' per partition key, with values as
/// InternalRowPartitionComputer formats them and escaped as
/// PartitionPathUtils.escapePathName escapes them. Paimon finds the files of a
/// partition under this directory, so it must match exactly.
class PaimonPartitionPath {
 public:
  PaimonPartitionPath(
      std::vector<std::string> names,
      std::vector<PaimonRowField> fields,
      std::string defaultName,
      bool legacyName);

  /// Returns the directory of row 'row' of 'values', one decoded vector per
  /// partition key, ending with '/'.
  std::string path(
      const std::vector<const DecodedVector*>& values,
      vector_size_t row) const;

  /// Returns the unescaped value of partition key 'field' at row 'row' of
  /// 'value'.
  std::string formatValue(
      size_t field,
      const DecodedVector& value,
      vector_size_t row) const;

 private:
  const std::vector<std::string> names_;
  const std::vector<PaimonRowField> fields_;
  const std::string defaultName_;
  const bool legacyName_;
};

/// PartitionPathUtils.escapePathName: escapes the characters that are not
/// allowed in a partition directory as '%XX'.
std::string escapePaimonPathName(std::string_view name);

/// Java's LocalDate.toString of 'daysSinceEpoch'.
std::string formatPaimonDate(int32_t daysSinceEpoch);

/// Java's LocalDateTime.toString of 'timestamp', which Paimon's legacy
/// partition names use.
std::string formatPaimonLegacyTimestamp(const Timestamp& timestamp);

/// 'yyyy-MM-dd HH:mm:ss' and 'precision' fraction digits, which Paimon's
/// partition names use when 'partition.legacy-name' is false.
std::string formatPaimonTimestamp(
    const Timestamp& timestamp,
    int32_t precision);

/// Java's BigDecimal.toPlainString of 'unscaled' with 'scale'.
std::string formatPaimonDecimal(int128_t unscaled, int32_t scale);

} // namespace facebook::velox::connector::paimon
