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

#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

#include "velox/type/Timestamp.h"
#include "velox/type/Type.h"
#include "velox/vector/DecodedVector.h"

namespace facebook::velox::connector::paimon {

/// Builds the bytes of a Paimon BinaryRow, as Paimon Java's BinaryRowWriter
/// writes them: a header byte (the row kind, always INSERT here) and the null
/// bits, padded to 8-byte words, then an 8-byte slot per field, then the
/// variable-length data of the fields that do not fit a slot, each padded to
/// 8 bytes. Slots and words are little-endian.
class PaimonBinaryRowBuilder {
 public:
  explicit PaimonBinaryRowBuilder(size_t numFields);

  /// Sets field 'field' to null. Java writes a null decimal wider than 18
  /// digits with its 16 reserved bytes, so pass 'longDecimal' for those.
  void setNull(size_t field, bool longDecimal = false);

  void setBoolean(size_t field, bool value);
  void setByte(size_t field, int8_t value);
  void setShort(size_t field, int16_t value);
  void setInt(size_t field, int32_t value);
  void setLong(size_t field, int64_t value);
  void setFloat(size_t field, float value);
  void setDouble(size_t field, double value);

  /// Sets a string or binary: in the slot if it has at most 7 bytes, else in
  /// the variable part.
  void setBytes(size_t field, std::string_view value);

  /// Sets a decimal of at most 18 digits, as its unscaled value.
  void setShortDecimal(size_t field, int64_t unscaled);

  /// Sets a decimal wider than 18 digits, as the bytes of Java's
  /// BigInteger.toByteArray of its unscaled value in 16 reserved bytes.
  void setLongDecimal(size_t field, int128_t unscaled);

  /// Sets a timestamp of precision 'precision'. Up to millisecond precision
  /// Java stores the epoch milliseconds in the slot; above, the milliseconds
  /// in the variable part and the nanoseconds of the millisecond in the slot.
  void setTimestamp(size_t field, const Timestamp& value, int32_t precision);

  /// Returns the bytes of the row. The builder can't be used afterwards.
  std::string finish() &&;

  /// Number of bytes of the null bits and header of a row of 'numFields'.
  static size_t nullBitsSize(size_t numFields) {
    return (numFields + 63 + 8) / 64 * 8;
  }

 private:
  size_t slot(size_t field) const {
    return nullBitsSize_ + 8 * field;
  }

  void putLong(size_t offset, uint64_t value);

  // Appends 'data' in 'size' zeroed bytes, and puts its offset and length in
  // the slot of 'field'.
  void appendVariable(size_t field, std::string_view data, size_t size);

  const size_t nullBitsSize_;
  std::string bytes_;
};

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

} // namespace facebook::velox::connector::paimon
