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

#include <memory>
#include <string>
#include <vector>

#include "velox/connectors/paimon/PaimonBinaryRow.h"
#include "velox/core/PlanNode.h"
#include "velox/vector/DecodedVector.h"

namespace facebook::velox::connector::paimon {

/// Paimon Java's MemorySegmentUtils.hashByWords, which BinaryRow.hashCode
/// uses: Murmur3 with seed 42 over the 4-byte little-endian words of 'bytes',
/// whose size is a multiple of 4.
int32_t hashByWords(std::string_view bytes);

/// A field of a BinaryRow that a PaimonBinaryRowWriter writes from a vector.
struct PaimonRowField {
  TypePtr type;
  /// Precision of a TIMESTAMP field, as Paimon declares it.
  int32_t timestampPrecision{6};
  /// Length of a Paimon CHAR field, whose values Paimon pads with spaces, or 0
  /// for other fields.
  int32_t charLength{0};
};

/// Writes rows of decoded vectors as BinaryRows, for bucket keys, partitions
/// and the minimum and maximum keys of files.
class PaimonBinaryRowWriter {
 public:
  explicit PaimonBinaryRowWriter(std::vector<PaimonRowField> fields);

  /// Returns the BinaryRow of row 'row' of 'values', one decoded vector per
  /// field.
  std::string write(
      const std::vector<const DecodedVector*>& values,
      vector_size_t row) const;

  const std::vector<PaimonRowField>& fields() const {
    return fields_;
  }

  /// Whether Paimon can write a field of 'type' to a BinaryRow key.
  static bool isSupported(const Type& type);

 private:
  const std::vector<PaimonRowField> fields_;
};

/// Paimon's 'bucket-function.type' table option.
enum class PaimonBucketFunctionType {
  /// Math.abs(BinaryRow(bucketKey).hashCode() % numBuckets).
  kDefault,
  /// Math.floorMod(key, numBuckets) of a single INT or BIGINT bucket key.
  kMod,
};

PaimonBucketFunctionType paimonBucketFunctionTypeFromName(
    const std::string& name);

std::string paimonBucketFunctionTypeName(PaimonBucketFunctionType type);

/// Assigns rows to the fixed buckets of a Paimon table exactly as Paimon
/// Java's FixedBucketRowKeyExtractor and its BucketFunction do, so that files
/// written here merge with the files Paimon Java writes.
class PaimonBucketFunction {
 public:
  PaimonBucketFunction(
      PaimonBucketFunctionType type,
      int32_t numBuckets,
      std::vector<PaimonRowField> bucketKeyFields);

  /// Returns the bucket of row 'row' of 'bucketKeys', one decoded vector per
  /// bucket key field.
  int32_t bucket(
      const std::vector<const DecodedVector*>& bucketKeys,
      vector_size_t row) const;

  /// The bucket of a BinaryRow whose hashCode is 'hashCode' under the default
  /// bucket function.
  static int32_t defaultBucket(int32_t hashCode, int32_t numBuckets);

  int32_t numBuckets() const {
    return numBuckets_;
  }

  PaimonBucketFunctionType type() const {
    return type_;
  }

  const std::vector<PaimonRowField>& bucketKeyFields() const {
    return writer_.fields();
  }

 private:
  const PaimonBucketFunctionType type_;
  const int32_t numBuckets_;
  const PaimonBinaryRowWriter writer_;
};

/// Routes rows to the partitions that own their Paimon buckets, so that one
/// writer writes each bucket of a table.
class PaimonBucketPartitionFunction : public core::PartitionFunction {
 public:
  PaimonBucketPartitionFunction(
      PaimonBucketFunction bucketFunction,
      std::vector<int32_t> bucketToPartition,
      std::vector<column_index_t> keyChannels);

  std::optional<uint32_t> partition(
      const RowVector& input,
      std::vector<uint32_t>& partitions) override;

 private:
  const PaimonBucketFunction bucketFunction_;
  const std::vector<int32_t> bucketToPartition_;
  const std::vector<column_index_t> keyChannels_;
  std::vector<DecodedVector> decoded_;
};

class PaimonBucketPartitionFunctionSpec : public core::PartitionFunctionSpec {
 public:
  /// With an empty 'bucketToPartition', buckets go round-robin to the
  /// partitions that create() is given.
  PaimonBucketPartitionFunctionSpec(
      PaimonBucketFunctionType type,
      int32_t numBuckets,
      std::vector<int32_t> bucketToPartition,
      std::vector<column_index_t> keyChannels,
      std::vector<PaimonRowField> keyFields);

  std::unique_ptr<core::PartitionFunction> create(
      int numPartitions,
      bool localExchange) const override;

  std::string toString() const override;

  folly::dynamic serialize() const override;

  static core::PartitionFunctionSpecPtr deserialize(
      const folly::dynamic& obj,
      void* context);

  static void registerSerDe();

 private:
  const PaimonBucketFunctionType type_;
  const int32_t numBuckets_;
  const std::vector<int32_t> bucketToPartition_;
  const std::vector<column_index_t> keyChannels_;
  const std::vector<PaimonRowField> keyFields_;
};

/// Serializes the fields of BinaryRow keys for plan and handle serde.
folly::dynamic serializeRowFields(const std::vector<PaimonRowField>& fields);

std::vector<PaimonRowField> deserializeRowFields(
    const folly::dynamic& obj,
    void* context);

} // namespace facebook::velox::connector::paimon
