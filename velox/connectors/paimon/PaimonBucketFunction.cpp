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

#include "velox/connectors/paimon/PaimonBucketFunction.h"

#include <fmt/format.h>
#include <algorithm>
#include <cstdlib>
#include <random>

#include "velox/common/base/Exceptions.h"
#include "velox/vector/ComplexVector.h"

namespace facebook::velox::connector::paimon {
namespace {

// Java's Math.floorMod.
template <typename T>
T floorMod(T value, T divisor) {
  const T remainder = value % divisor;
  return (remainder != 0 && ((remainder < 0) != (divisor < 0)))
      ? remainder + divisor
      : remainder;
}

} // namespace

PaimonBucketFunctionType paimonBucketFunctionTypeFromName(
    const std::string& name) {
  if (name.empty() || name == "default") {
    return PaimonBucketFunctionType::kDefault;
  }
  if (name == "mod") {
    return PaimonBucketFunctionType::kMod;
  }
  VELOX_USER_FAIL("Unsupported Paimon bucket function type: {}", name);
}

std::string paimonBucketFunctionTypeName(PaimonBucketFunctionType type) {
  switch (type) {
    case PaimonBucketFunctionType::kDefault:
      return "default";
    case PaimonBucketFunctionType::kMod:
      return "mod";
  }
  VELOX_UNREACHABLE();
}

PaimonBucketFunction::PaimonBucketFunction(
    PaimonBucketFunctionType type,
    int32_t numBuckets,
    std::vector<PaimonRowField> bucketKeyFields)
    : type_(type),
      numBuckets_(numBuckets),
      writer_(std::move(bucketKeyFields)) {
  VELOX_USER_CHECK_GT(numBuckets_, 0, "Paimon bucket count must be positive");
  VELOX_USER_CHECK(
      !writer_.fields().empty(), "A Paimon bucket key needs at least a field");
  if (type_ == PaimonBucketFunctionType::kMod) {
    VELOX_USER_CHECK_EQ(
        writer_.fields().size(),
        1,
        "bucket key must have exactly one field in mod bucket function");
    const auto kind = writer_.fields()[0].type->kind();
    VELOX_USER_CHECK(
        kind == TypeKind::INTEGER || kind == TypeKind::BIGINT,
        "bucket key type must be INT or BIGINT in mod bucket function, but got {}",
        writer_.fields()[0].type->toString());
  }
}

int32_t PaimonBucketFunction::defaultBucket(
    int32_t hashCode,
    int32_t numBuckets) {
  // Java's Math.abs(hashCode % numBuckets): the remainder is never
  // Integer.MIN_VALUE, so its absolute value fits.
  return std::abs(hashCode % numBuckets);
}

int32_t PaimonBucketFunction::bucket(
    const std::vector<const DecodedVector*>& bucketKeys,
    vector_size_t row) const {
  if (type_ == PaimonBucketFunctionType::kMod) {
    const auto& key = *bucketKeys[0];
    // A null key reads as 0 from the BinaryRow slot.
    if (key.isNullAt(row)) {
      return 0;
    }
    if (writer_.fields()[0].type->kind() == TypeKind::INTEGER) {
      return floorMod<int32_t>(key.valueAt<int32_t>(row), numBuckets_);
    }
    return static_cast<int32_t>(floorMod<int64_t>(
        key.valueAt<int64_t>(row), static_cast<int64_t>(numBuckets_)));
  }
  return defaultBucket(
      hashByWords(writer_.write(bucketKeys, row)), numBuckets_);
}

PaimonBucketPartitionFunction::PaimonBucketPartitionFunction(
    PaimonBucketFunction bucketFunction,
    std::vector<int32_t> bucketToPartition,
    std::vector<column_index_t> keyChannels)
    : bucketFunction_(std::move(bucketFunction)),
      bucketToPartition_(std::move(bucketToPartition)),
      keyChannels_(std::move(keyChannels)),
      decoded_(keyChannels_.size()) {
  VELOX_CHECK_EQ(
      bucketToPartition_.size(),
      static_cast<size_t>(bucketFunction_.numBuckets()));
  VELOX_CHECK_EQ(keyChannels_.size(), bucketFunction_.bucketKeyFields().size());
}

std::optional<uint32_t> PaimonBucketPartitionFunction::partition(
    const RowVector& input,
    std::vector<uint32_t>& partitions) {
  const auto numRows = input.size();
  partitions.resize(numRows);
  std::vector<const DecodedVector*> keys(keyChannels_.size());
  for (size_t i = 0; i < keyChannels_.size(); ++i) {
    decoded_[i].decode(*input.childAt(keyChannels_[i]));
    keys[i] = &decoded_[i];
  }
  for (vector_size_t row = 0; row < numRows; ++row) {
    partitions[row] = bucketToPartition_[bucketFunction_.bucket(keys, row)];
  }
  return std::nullopt;
}

PaimonBucketPartitionFunctionSpec::PaimonBucketPartitionFunctionSpec(
    PaimonBucketFunctionType type,
    int32_t numBuckets,
    std::vector<int32_t> bucketToPartition,
    std::vector<column_index_t> keyChannels,
    std::vector<PaimonRowField> keyFields)
    : type_(type),
      numBuckets_(numBuckets),
      bucketToPartition_(std::move(bucketToPartition)),
      keyChannels_(std::move(keyChannels)),
      keyFields_(std::move(keyFields)) {}

std::unique_ptr<core::PartitionFunction>
PaimonBucketPartitionFunctionSpec::create(int numPartitions, bool localExchange)
    const {
  std::vector<int32_t> bucketToPartition = bucketToPartition_;
  if (bucketToPartition.empty()) {
    bucketToPartition.resize(numBuckets_);
    for (int32_t bucket = 0; bucket < numBuckets_; ++bucket) {
      bucketToPartition[bucket] = bucket % numPartitions;
    }
    if (localExchange) {
      // Shuffle within aligned runs of numPartitions buckets, as Hive does,
      // so that consecutive buckets spread over the local writers.
      std::mt19937 rng{0};
      for (int32_t start = 0; start < numBuckets_; start += numPartitions) {
        std::shuffle(
            bucketToPartition.begin() + start,
            bucketToPartition.begin() +
                std::min(start + numPartitions, numBuckets_),
            rng);
      }
    }
  }
  return std::make_unique<PaimonBucketPartitionFunction>(
      PaimonBucketFunction(type_, numBuckets_, keyFields_),
      std::move(bucketToPartition),
      keyChannels_);
}

std::string PaimonBucketPartitionFunctionSpec::toString() const {
  std::string keys;
  for (size_t i = 0; i < keyChannels_.size(); ++i) {
    keys += fmt::format("{}{}", i > 0 ? ", " : "", keyChannels_[i]);
  }
  return fmt::format(
      "PAIMON(({}) buckets: {}, function: {})",
      keys,
      numBuckets_,
      paimonBucketFunctionTypeName(type_));
}

folly::dynamic serializeRowFields(const std::vector<PaimonRowField>& fields) {
  folly::dynamic array = folly::dynamic::array;
  for (const auto& field : fields) {
    folly::dynamic obj = folly::dynamic::object;
    obj["type"] = field.type->serialize();
    obj["timestampPrecision"] = field.timestampPrecision;
    obj["charLength"] = field.charLength;
    array.push_back(std::move(obj));
  }
  return array;
}

std::vector<PaimonRowField> deserializeRowFields(
    const folly::dynamic& obj,
    void* context) {
  std::vector<PaimonRowField> fields;
  fields.reserve(obj.size());
  for (const auto& field : obj) {
    fields.push_back(
        {ISerializable::deserialize<Type>(field.at("type"), context),
         static_cast<int32_t>(field.at("timestampPrecision").asInt()),
         static_cast<int32_t>(field.at("charLength").asInt())});
  }
  return fields;
}

folly::dynamic PaimonBucketPartitionFunctionSpec::serialize() const {
  folly::dynamic obj = folly::dynamic::object;
  obj["name"] = "PaimonBucketPartitionFunctionSpec";
  obj["bucketFunctionType"] = paimonBucketFunctionTypeName(type_);
  obj["numBuckets"] = numBuckets_;
  obj["bucketToPartition"] = ISerializable::serialize(bucketToPartition_);
  obj["keys"] = ISerializable::serialize(keyChannels_);
  obj["keyFields"] = serializeRowFields(keyFields_);
  return obj;
}

// static
core::PartitionFunctionSpecPtr PaimonBucketPartitionFunctionSpec::deserialize(
    const folly::dynamic& obj,
    void* context) {
  return std::make_shared<PaimonBucketPartitionFunctionSpec>(
      paimonBucketFunctionTypeFromName(obj.at("bucketFunctionType").asString()),
      static_cast<int32_t>(obj.at("numBuckets").asInt()),
      ISerializable::deserialize<std::vector<int32_t>>(
          obj.at("bucketToPartition"), context),
      ISerializable::deserialize<std::vector<column_index_t>>(
          obj.at("keys"), context),
      deserializeRowFields(obj.at("keyFields"), context));
}

void PaimonBucketPartitionFunctionSpec::registerSerDe() {
  DeserializationWithContextRegistryForSharedPtr().Register(
      "PaimonBucketPartitionFunctionSpec",
      PaimonBucketPartitionFunctionSpec::deserialize);
}

} // namespace facebook::velox::connector::paimon
