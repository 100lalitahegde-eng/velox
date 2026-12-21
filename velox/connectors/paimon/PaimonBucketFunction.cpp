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
#include <cstring>
#include <optional>
#include <random>

#include "velox/common/base/Exceptions.h"
#include "velox/vector/ComplexVector.h"

namespace facebook::velox::connector::paimon {
namespace {

uint32_t mixK1(uint32_t k1) {
  k1 *= 0xcc9e2d51;
  k1 = (k1 << 15) | (k1 >> 17);
  return k1 * 0x1b873593;
}

uint32_t mixH1(uint32_t h1, uint32_t k1) {
  h1 ^= k1;
  h1 = (h1 << 13) | (h1 >> 19);
  return h1 * 5 + 0xe6546b64;
}

// Returns the number of characters of 'text', as Paimon Java's
// BinaryString.numChars() counts them: UTF-8 code points, not bytes. "日本"
// has 6 bytes and 2 characters.
size_t numChars(std::string_view text) {
  size_t count{0};
  for (const auto byte : text) {
    // Counts the first byte of each character and skips its continuation
    // bytes, which UTF-8 marks as 10xxxxxx.
    if ((static_cast<uint8_t>(byte) & 0xC0) != 0x80) {
      ++count;
    }
  }
  return count;
}

// Java's Math.floorMod.
template <typename T>
T floorMod(T value, T divisor) {
  const T remainder = value % divisor;
  return (remainder != 0 && ((remainder < 0) != (divisor < 0)))
      ? remainder + divisor
      : remainder;
}

} // namespace

int32_t hashByWords(std::string_view bytes) {
  VELOX_CHECK_EQ(bytes.size() % 4, 0, "BinaryRow size must be whole words");
  uint32_t h1{42};
  for (size_t i = 0; i < bytes.size(); i += 4) {
    uint32_t word;
    std::memcpy(&word, bytes.data() + i, sizeof(word));
    h1 = mixH1(h1, mixK1(word));
  }
  h1 ^= static_cast<uint32_t>(bytes.size());
  h1 ^= h1 >> 16;
  h1 *= 0x85ebca6b;
  h1 ^= h1 >> 13;
  h1 *= 0xc2b2ae35;
  h1 ^= h1 >> 16;
  return static_cast<int32_t>(h1);
}

PaimonBinaryRowWriter::PaimonBinaryRowWriter(std::vector<PaimonRowField> fields)
    : fields_(std::move(fields)) {
  VELOX_USER_CHECK(
      !fields_.empty(), "A Paimon BinaryRow key must have at least one field.");
  for (const auto& field : fields_) {
    VELOX_USER_CHECK(
        isSupported(*field.type),
        "Unsupported type of a Paimon key field: {}",
        field.type->toString());
  }
}

bool PaimonBinaryRowWriter::isSupported(const Type& type) {
  if (type.isDecimal()) {
    return true;
  }
  switch (type.kind()) {
    case TypeKind::BOOLEAN:
    case TypeKind::TINYINT:
    case TypeKind::SMALLINT:
    case TypeKind::INTEGER:
    case TypeKind::BIGINT:
    case TypeKind::REAL:
    case TypeKind::DOUBLE:
    case TypeKind::VARCHAR:
    case TypeKind::VARBINARY:
    case TypeKind::TIMESTAMP:
      return true;
    default:
      return false;
  }
}

std::string PaimonBinaryRowWriter::write(
    const std::vector<const DecodedVector*>& values,
    vector_size_t row) const {
  VELOX_CHECK_EQ(values.size(), fields_.size());
  auto writer = PaimonBinaryWriter::row(static_cast<int32_t>(fields_.size()));
  for (size_t i = 0; i < fields_.size(); ++i) {
    const auto pos = static_cast<int32_t>(i);
    const auto& field = fields_[i];
    const auto& type = *field.type;
    const auto& decoded = *values[i];
    if (type.isDecimal()) {
      const auto precision = getDecimalPrecisionScale(type).first;
      if (decoded.isNullAt(row)) {
        if (type.isShortDecimal()) {
          writer.setNullAt(pos);
        } else {
          writer.writeDecimal(pos, std::nullopt, precision);
        }
      } else if (type.isShortDecimal()) {
        writer.writeDecimal(pos, decoded.valueAt<int64_t>(row), precision);
      } else {
        writer.writeDecimal(pos, decoded.valueAt<int128_t>(row), precision);
      }
      continue;
    }
    if (decoded.isNullAt(row)) {
      if (type.kind() == TypeKind::TIMESTAMP && field.timestampPrecision > 3) {
        writer.writeTimestamp(pos, std::nullopt, field.timestampPrecision);
      } else {
        writer.setNullAt(pos);
      }
      continue;
    }
    switch (type.kind()) {
      case TypeKind::BOOLEAN:
        writer.writeBoolean(pos, decoded.valueAt<bool>(row));
        break;
      case TypeKind::TINYINT:
        writer.writeByte(pos, decoded.valueAt<int8_t>(row));
        break;
      case TypeKind::SMALLINT:
        writer.writeShort(pos, decoded.valueAt<int16_t>(row));
        break;
      case TypeKind::INTEGER:
        writer.writeInt(pos, decoded.valueAt<int32_t>(row));
        break;
      case TypeKind::BIGINT:
        writer.writeLong(pos, decoded.valueAt<int64_t>(row));
        break;
      case TypeKind::REAL:
        writer.writeFloat(pos, decoded.valueAt<float>(row));
        break;
      case TypeKind::DOUBLE:
        writer.writeDouble(pos, decoded.valueAt<double>(row));
        break;
      case TypeKind::VARCHAR: {
        const auto value = decoded.valueAt<StringView>(row);
        const std::string_view text(value.data(), value.size());
        if (field.charLength == 0) {
          writer.writeBinary(pos, text);
          break;
        }
        // Paimon Java stores a CHAR(n) value padded with spaces to n
        // characters (BinaryStringUtils.toCharacterString), and Velox has no
        // CHAR type to keep the padding, so pad here to write and hash the
        // bytes Java does. 'charLength' is n, in characters, so compare it
        // with the characters of the value, not its bytes.
        const auto length = numChars(text);
        if (length >= static_cast<size_t>(field.charLength)) {
          writer.writeBinary(pos, text);
          break;
        }
        std::string padded(text);
        padded.append(field.charLength - length, ' ');
        writer.writeBinary(pos, padded);
        break;
      }
      case TypeKind::VARBINARY: {
        const auto value = decoded.valueAt<StringView>(row);
        writer.writeBinary(pos, std::string_view(value.data(), value.size()));
        break;
      }
      case TypeKind::TIMESTAMP:
        writer.writeTimestamp(
            pos, decoded.valueAt<Timestamp>(row), field.timestampPrecision);
        break;
      default:
        VELOX_UNREACHABLE("Unsupported type: {}", type.toString());
    }
  }
  return std::string(writer.complete());
}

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
