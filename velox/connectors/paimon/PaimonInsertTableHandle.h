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

#include <optional>
#include <string>
#include <vector>

#include "velox/common/compression/Compression.h"
#include "velox/connectors/Connector.h"
#include "velox/connectors/paimon/PaimonBinaryRow.h"
#include "velox/connectors/paimon/PaimonBucketFunction.h"
#include "velox/dwio/common/Options.h"
#include "velox/dwio/common/ParquetFieldId.h"

namespace facebook::velox::connector::paimon {

/// A column of a Paimon table that a write produces, in table schema order,
/// or a field nested in one.
struct PaimonWriteColumn {
  std::string name;
  /// Paimon field ID of the column. Elements of arrays and keys and values of
  /// maps have no field ID of their own; Paimon derives theirs.
  int32_t fieldId;
  TypePtr type;
  /// Precision of a TIMESTAMP column, as Paimon declares it.
  int32_t timestampPrecision{6};
  /// Length of a Paimon CHAR column, or 0.
  int32_t charLength{0};
  /// The element of an ARRAY, the key and value of a MAP and the fields of a
  /// ROW.
  std::vector<PaimonWriteColumn> children;

  PaimonRowField rowField() const {
    return {type, timestampPrecision, charLength};
  }

  /// The Parquet field IDs of the column and its nested fields, as Paimon's
  /// ParquetSchemaConverter assigns them.
  dwio::common::ParquetFieldId parquetFieldId() const;

  folly::dynamic serialize() const;
  static PaimonWriteColumn create(const folly::dynamic& obj, void* context);
};

/// What a Paimon data sink writes.
enum class PaimonWriteKind {
  /// New data files: rows of INSERT, or the change rows of DELETE, UPDATE and
  /// MERGE on a primary-key table.
  kData,
  /// Deletion vectors of rows deleted from an append table.
  kDeletionVector,
  /// The rows of a MERGE, routed to data files and deletion vectors.
  kMerge,
};

/// SpecialFields of Paimon Java: the field IDs of the system columns of
/// primary-key files and of the fields nested in arrays and maps.
struct PaimonSpecialFields {
  static constexpr int32_t kKeyFieldIdStart = 1'073'741'823;
  static constexpr int32_t kSequenceNumberFieldId = 2'147'483'646;
  static constexpr int32_t kValueKindFieldId = 2'147'483'645;
  static constexpr int32_t kStructuredTypeFieldIdBase = 536'870'911;
  static constexpr int32_t kStructuredTypeFieldDepthLimit = 1 << 10;

  static int32_t arrayElementFieldId(int32_t arrayFieldId, int32_t depth) {
    return kStructuredTypeFieldIdBase +
        arrayFieldId * kStructuredTypeFieldDepthLimit + depth;
  }

  static int32_t mapKeyFieldId(int32_t mapFieldId, int32_t depth) {
    return kStructuredTypeFieldIdBase -
        mapFieldId * kStructuredTypeFieldDepthLimit - depth;
  }

  static int32_t mapValueFieldId(int32_t mapFieldId, int32_t depth) {
    return kStructuredTypeFieldIdBase +
        mapFieldId * kStructuredTypeFieldDepthLimit + depth;
  }
};

std::string paimonWriteKindName(PaimonWriteKind kind);
PaimonWriteKind paimonWriteKindFromName(const std::string& name);

/// Describes a write into a Paimon table, as the coordinator pinned it when
/// the write began. Workers write data files in Paimon's layout and report
/// them in commit messages; the coordinator commits them.
class PaimonInsertTableHandle : public ConnectorInsertTableHandle {
 public:
  struct Options {
    std::vector<PaimonWriteColumn> columns;
    std::string tableLocation;
    std::vector<std::string> partitionKeys;
    std::vector<std::string> primaryKeys;
    std::vector<std::string> bucketKeys;
    /// Number of fixed buckets, or -1 for an append table without buckets.
    int32_t bucketCount{-1};
    PaimonBucketFunctionType bucketFunctionType{
        PaimonBucketFunctionType::kDefault};
    dwio::common::FileFormat fileFormat{dwio::common::FileFormat::PARQUET};
    std::optional<common::CompressionKind> compressionKind;
    /// First sequence number of the rows written, above every sequence number
    /// of the table's snapshot when the write began.
    int64_t sequenceNumberBase{0};
    /// 'data-file.thin-mode': primary-key files omit their _KEY_ columns.
    bool thinMode{false};
    /// 'partition.default-name'.
    std::string partitionDefaultName{"__DEFAULT_PARTITION__"};
    /// 'partition.legacy-name'.
    bool legacyPartitionName{true};
    /// 'changelog-producer' = 'input': each data file has a changelog file.
    bool changelogProducerInput{false};
    /// 'data-file.prefix'.
    std::string dataFilePrefix{"data-"};
    /// 'changelog-file.prefix'.
    std::string changelogFilePrefix{"changelog-"};
    PaimonWriteKind writeKind{PaimonWriteKind::kData};
    /// Whether the input of a data write ends with a TINYINT column holding
    /// the PaimonRowKind of each row. Without it, every row is an insert.
    bool hasRowKindColumn{false};
    /// 'target-file-size': a writer starts a new file after this many bytes.
    int64_t targetFileSize{128L << 20};
    /// Most partitions that a sink writes.
    int32_t maxPartitionsPerWriter{128};
  };

  explicit PaimonInsertTableHandle(Options options);

  const std::vector<PaimonWriteColumn>& columns() const {
    return options_.columns;
  }

  const std::string& tableLocation() const {
    return options_.tableLocation;
  }

  const std::vector<std::string>& partitionKeys() const {
    return options_.partitionKeys;
  }

  const std::vector<std::string>& primaryKeys() const {
    return options_.primaryKeys;
  }

  const std::vector<std::string>& bucketKeys() const {
    return options_.bucketKeys;
  }

  int32_t bucketCount() const {
    return options_.bucketCount;
  }

  PaimonBucketFunctionType bucketFunctionType() const {
    return options_.bucketFunctionType;
  }

  dwio::common::FileFormat fileFormat() const {
    return options_.fileFormat;
  }

  std::optional<common::CompressionKind> compressionKind() const {
    return options_.compressionKind;
  }

  int64_t sequenceNumberBase() const {
    return options_.sequenceNumberBase;
  }

  bool thinMode() const {
    return options_.thinMode;
  }

  const std::string& partitionDefaultName() const {
    return options_.partitionDefaultName;
  }

  bool legacyPartitionName() const {
    return options_.legacyPartitionName;
  }

  bool changelogProducerInput() const {
    return options_.changelogProducerInput;
  }

  const std::string& dataFilePrefix() const {
    return options_.dataFilePrefix;
  }

  const std::string& changelogFilePrefix() const {
    return options_.changelogFilePrefix;
  }

  PaimonWriteKind writeKind() const {
    return options_.writeKind;
  }

  bool hasRowKindColumn() const {
    return options_.hasRowKindColumn;
  }

  int64_t targetFileSize() const {
    return options_.targetFileSize;
  }

  int32_t maxPartitionsPerWriter() const {
    return options_.maxPartitionsPerWriter;
  }

  /// Primary key columns that are not partition keys: the keys of the rows in
  /// primary-key data files.
  std::vector<std::string> trimmedPrimaryKeys() const;

  const Options& options() const {
    return options_;
  }

  bool isPrimaryKeyTable() const {
    return !options_.primaryKeys.empty();
  }

  bool isBucketed() const {
    return options_.bucketCount > 0;
  }

  /// Index in columns() of the column named 'name'.
  column_index_t columnIndex(const std::string& name) const;

  /// The row type of the table columns.
  RowTypePtr rowType() const;

  bool supportsMultiThreading() const override {
    return true;
  }

  std::string toString() const override;

  folly::dynamic serialize() const override;

  static std::shared_ptr<PaimonInsertTableHandle> create(
      const folly::dynamic& obj,
      void* context);

  static void registerSerDe();

 private:
  const Options options_;
};

using PaimonInsertTableHandlePtr =
    std::shared_ptr<const PaimonInsertTableHandle>;

} // namespace facebook::velox::connector::paimon
