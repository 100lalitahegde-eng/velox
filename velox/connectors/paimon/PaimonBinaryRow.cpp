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

#include "velox/connectors/paimon/PaimonBinaryRow.h"

#include <array>
#include <cstring>

#include "velox/common/base/BitUtil.h"
#include "velox/common/base/Exceptions.h"
#include "velox/type/DecimalUtil.h"

namespace facebook::velox::connector::paimon {
namespace {

constexpr int64_t kMillisPerSecond = 1'000;
constexpr int64_t kNanosPerMilli = 1'000'000;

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

// Number of UTF-8 code points of 'text'.
size_t numCodePoints(std::string_view text) {
  size_t count = 0;
  for (const auto byte : text) {
    if ((static_cast<uint8_t>(byte) & 0xC0) != 0x80) {
      ++count;
    }
  }
  return count;
}

} // namespace

PaimonBinaryRowBuilder::PaimonBinaryRowBuilder(size_t numFields)
    : nullBitsSize_(nullBitsSize(numFields)),
      bytes_(nullBitsSize_ + 8 * numFields, '\0') {}

void PaimonBinaryRowBuilder::putLong(size_t offset, uint64_t value) {
  std::memcpy(bytes_.data() + offset, &value, sizeof(value));
}

void PaimonBinaryRowBuilder::appendVariable(
    size_t field,
    std::string_view data,
    size_t size) {
  const auto offset = bytes_.size();
  bytes_.resize(offset + size, '\0');
  if (!data.empty()) {
    std::memcpy(bytes_.data() + offset, data.data(), data.size());
  }
  putLong(slot(field), (static_cast<uint64_t>(offset) << 32) | data.size());
}

void PaimonBinaryRowBuilder::setNull(size_t field, bool longDecimal) {
  const auto bit = field + 8;
  bytes_[bit / 8] = static_cast<char>(bytes_[bit / 8] | (1 << (bit % 8)));
  if (longDecimal) {
    appendVariable(field, {}, 16);
  }
}

void PaimonBinaryRowBuilder::setBoolean(size_t field, bool value) {
  bytes_[slot(field)] = value ? 1 : 0;
}

void PaimonBinaryRowBuilder::setByte(size_t field, int8_t value) {
  bytes_[slot(field)] = static_cast<char>(value);
}

void PaimonBinaryRowBuilder::setShort(size_t field, int16_t value) {
  std::memcpy(bytes_.data() + slot(field), &value, sizeof(value));
}

void PaimonBinaryRowBuilder::setInt(size_t field, int32_t value) {
  std::memcpy(bytes_.data() + slot(field), &value, sizeof(value));
}

void PaimonBinaryRowBuilder::setLong(size_t field, int64_t value) {
  putLong(slot(field), static_cast<uint64_t>(value));
}

void PaimonBinaryRowBuilder::setFloat(size_t field, float value) {
  std::memcpy(bytes_.data() + slot(field), &value, sizeof(value));
}

void PaimonBinaryRowBuilder::setDouble(size_t field, double value) {
  std::memcpy(bytes_.data() + slot(field), &value, sizeof(value));
}

void PaimonBinaryRowBuilder::setBytes(size_t field, std::string_view value) {
  if (value.size() <= 7) {
    // The bytes, then the length with the top bit set in the last byte.
    if (!value.empty()) {
      std::memcpy(bytes_.data() + slot(field), value.data(), value.size());
    }
    bytes_[slot(field) + 7] = static_cast<char>(0x80 | value.size());
    return;
  }
  appendVariable(field, value, bits::roundUp(value.size(), 8));
}

void PaimonBinaryRowBuilder::setShortDecimal(size_t field, int64_t unscaled) {
  setLong(field, unscaled);
}

void PaimonBinaryRowBuilder::setLongDecimal(size_t field, int128_t unscaled) {
  std::array<char, sizeof(int128_t)> bytes{};
  const auto size = DecimalUtil::toByteArray(unscaled, bytes.data());
  appendVariable(field, std::string_view(bytes.data(), size), 16);
}

void PaimonBinaryRowBuilder::setTimestamp(
    size_t field,
    const Timestamp& value,
    int32_t precision) {
  const auto nanos = static_cast<int64_t>(value.getNanos());
  const int64_t millis =
      value.getSeconds() * kMillisPerSecond + nanos / kNanosPerMilli;
  if (precision <= 3) {
    setLong(field, millis);
    return;
  }
  const auto offset = bytes_.size();
  bytes_.resize(offset + 8, '\0');
  putLong(offset, static_cast<uint64_t>(millis));
  putLong(
      slot(field),
      (static_cast<uint64_t>(offset) << 32) |
          static_cast<uint32_t>(nanos % kNanosPerMilli));
}

std::string PaimonBinaryRowBuilder::finish() && {
  return std::move(bytes_);
}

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
  PaimonBinaryRowBuilder builder(fields_.size());
  for (size_t i = 0; i < fields_.size(); ++i) {
    const auto& field = fields_[i];
    const auto& type = *field.type;
    const auto& decoded = *values[i];
    if (decoded.isNullAt(row)) {
      builder.setNull(i, type.isLongDecimal());
      continue;
    }
    if (type.isShortDecimal()) {
      builder.setShortDecimal(i, decoded.valueAt<int64_t>(row));
      continue;
    }
    if (type.isLongDecimal()) {
      builder.setLongDecimal(i, decoded.valueAt<int128_t>(row));
      continue;
    }
    switch (type.kind()) {
      case TypeKind::BOOLEAN:
        builder.setBoolean(i, decoded.valueAt<bool>(row));
        break;
      case TypeKind::TINYINT:
        builder.setByte(i, decoded.valueAt<int8_t>(row));
        break;
      case TypeKind::SMALLINT:
        builder.setShort(i, decoded.valueAt<int16_t>(row));
        break;
      case TypeKind::INTEGER:
        builder.setInt(i, decoded.valueAt<int32_t>(row));
        break;
      case TypeKind::BIGINT:
        builder.setLong(i, decoded.valueAt<int64_t>(row));
        break;
      case TypeKind::REAL:
        builder.setFloat(i, decoded.valueAt<float>(row));
        break;
      case TypeKind::DOUBLE:
        builder.setDouble(i, decoded.valueAt<double>(row));
        break;
      case TypeKind::VARCHAR: {
        const auto value = decoded.valueAt<StringView>(row);
        const std::string_view text(value.data(), value.size());
        const auto length = numCodePoints(text);
        if (field.charLength > 0 &&
            length < static_cast<size_t>(field.charLength)) {
          std::string padded(text);
          padded.append(field.charLength - length, ' ');
          builder.setBytes(i, padded);
        } else {
          builder.setBytes(i, text);
        }
        break;
      }
      case TypeKind::VARBINARY: {
        const auto value = decoded.valueAt<StringView>(row);
        builder.setBytes(i, std::string_view(value.data(), value.size()));
        break;
      }
      case TypeKind::TIMESTAMP:
        builder.setTimestamp(
            i, decoded.valueAt<Timestamp>(row), field.timestampPrecision);
        break;
      default:
        VELOX_UNREACHABLE("Unsupported type: {}", type.toString());
    }
  }
  return std::move(builder).finish();
}

} // namespace facebook::velox::connector::paimon
