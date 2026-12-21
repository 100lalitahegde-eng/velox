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

#include "velox/connectors/paimon/PaimonPartitionPath.h"

#include <fmt/format.h>

#include "velox/common/base/Exceptions.h"

namespace facebook::velox::connector::paimon {
namespace {

constexpr int64_t kSecondsPerDay = 86'400;

int64_t floorDiv(int64_t value, int64_t divisor) {
  const auto quotient = value / divisor;
  return (value % divisor != 0 && (value < 0) != (divisor < 0)) ? quotient - 1
                                                                : quotient;
}

bool needsEscape(unsigned char c) {
  if (c < 0x20 || c == 0x7F) {
    return true;
  }
  switch (c) {
    case '"':
    case '#':
    case '%':
    case '\'':
    case '*':
    case '/':
    case ':':
    case '=':
    case '?':
    case '\\':
    case '{':
    case '}':
    case '[':
    case ']':
    case '^':
      return true;
    default:
      return false;
  }
}

// Splits 'timestamp' into the date and the 'HH:mm' and seconds of the day.
struct DateTimeParts {
  std::string date;
  int64_t hour;
  int64_t minute;
  int64_t second;
  int64_t nanos;
};

DateTimeParts splitTimestamp(const Timestamp& timestamp) {
  const auto seconds = timestamp.getSeconds();
  const auto days = floorDiv(seconds, kSecondsPerDay);
  const auto secondOfDay = seconds - days * kSecondsPerDay;
  return {
      formatPaimonDate(static_cast<int32_t>(days)),
      secondOfDay / 3600,
      secondOfDay / 60 % 60,
      secondOfDay % 60,
      static_cast<int64_t>(timestamp.getNanos())};
}

} // namespace

std::string escapePaimonPathName(std::string_view name) {
  std::string escaped;
  escaped.reserve(name.size());
  for (const auto c : name) {
    const auto byte = static_cast<unsigned char>(c);
    if (needsEscape(byte)) {
      escaped += fmt::format("%{:02X}", byte);
    } else {
      escaped += c;
    }
  }
  return escaped;
}

std::string formatPaimonDate(int32_t daysSinceEpoch) {
  return DATE()->toString(daysSinceEpoch);
}

std::string formatPaimonLegacyTimestamp(const Timestamp& timestamp) {
  const auto parts = splitTimestamp(timestamp);
  auto result =
      fmt::format("{}T{:02}:{:02}", parts.date, parts.hour, parts.minute);
  if (parts.second == 0 && parts.nanos == 0) {
    return result;
  }
  result += fmt::format(":{:02}", parts.second);
  if (parts.nanos == 0) {
    return result;
  }
  // LocalTime prints the fraction in groups of 3 digits, as few as it needs.
  if (parts.nanos % 1'000'000 == 0) {
    return result + fmt::format(".{:03}", parts.nanos / 1'000'000);
  }
  if (parts.nanos % 1'000 == 0) {
    return result + fmt::format(".{:06}", parts.nanos / 1'000);
  }
  return result + fmt::format(".{:09}", parts.nanos);
}

std::string formatPaimonTimestamp(
    const Timestamp& timestamp,
    int32_t precision) {
  const auto parts = splitTimestamp(timestamp);
  auto result = fmt::format(
      "{} {:02}:{:02}:{:02}",
      parts.date,
      parts.hour,
      parts.minute,
      parts.second);
  if (precision <= 0) {
    return result;
  }
  const auto fraction = fmt::format("{:09}", parts.nanos);
  return result + "." + fraction.substr(0, std::min(precision, 9));
}

std::string formatPaimonDecimal(int128_t unscaled, int32_t scale) {
  const bool negative = unscaled < 0;
  std::string digits;
  // Digits of the absolute value, least significant first.
  auto magnitude = negative ? -static_cast<uint128_t>(unscaled)
                            : static_cast<uint128_t>(unscaled);
  do {
    digits += static_cast<char>('0' + static_cast<int>(magnitude % 10));
    magnitude /= 10;
  } while (magnitude != 0);
  while (digits.size() <= static_cast<size_t>(scale)) {
    digits += '0';
  }
  std::string result = negative ? "-" : "";
  for (size_t i = digits.size(); i > 0; --i) {
    result += digits[i - 1];
    if (scale > 0 && i - 1 == static_cast<size_t>(scale)) {
      result += '.';
    }
  }
  return result;
}

PaimonPartitionPath::PaimonPartitionPath(
    std::vector<std::string> names,
    std::vector<PaimonRowField> fields,
    std::string defaultName,
    bool legacyName)
    : names_(std::move(names)),
      fields_(std::move(fields)),
      defaultName_(std::move(defaultName)),
      legacyName_(legacyName) {
  VELOX_CHECK_EQ(names_.size(), fields_.size());
  for (size_t i = 0; i < fields_.size(); ++i) {
    const auto& type = *fields_[i].type;
    const auto kind = type.kind();
    VELOX_USER_CHECK(
        kind != TypeKind::REAL && kind != TypeKind::DOUBLE,
        "Writes into Paimon tables partitioned by a floating-point column are not supported: {}",
        names_[i]);
    VELOX_USER_CHECK(
        type.isDecimal() || type.isPrimitiveType(),
        "Unsupported type of a Paimon partition key: {} {}",
        names_[i],
        type.toString());
  }
}

std::string PaimonPartitionPath::formatValue(
    size_t field,
    const DecodedVector& value,
    vector_size_t row) const {
  const auto& rowField = fields_[field];
  const auto& type = *rowField.type;
  if (value.isNullAt(row)) {
    return defaultName_;
  }
  if (type.isShortDecimal()) {
    return formatPaimonDecimal(
        value.valueAt<int64_t>(row), getDecimalPrecisionScale(type).second);
  }
  if (type.isLongDecimal()) {
    return formatPaimonDecimal(
        value.valueAt<int128_t>(row), getDecimalPrecisionScale(type).second);
  }
  if (type.isDate()) {
    const auto days = value.valueAt<int32_t>(row);
    return legacyName_ ? std::to_string(days) : formatPaimonDate(days);
  }
  switch (type.kind()) {
    case TypeKind::BOOLEAN:
      return value.valueAt<bool>(row) ? "true" : "false";
    case TypeKind::TINYINT:
      return std::to_string(value.valueAt<int8_t>(row));
    case TypeKind::SMALLINT:
      return std::to_string(value.valueAt<int16_t>(row));
    case TypeKind::INTEGER:
      return std::to_string(value.valueAt<int32_t>(row));
    case TypeKind::BIGINT:
      return std::to_string(value.valueAt<int64_t>(row));
    case TypeKind::VARCHAR:
    case TypeKind::VARBINARY: {
      const auto text = value.valueAt<StringView>(row);
      std::string result(text.data(), text.size());
      if (rowField.charLength > 0) {
        size_t length = 0;
        for (const auto c : result) {
          length += (static_cast<uint8_t>(c) & 0xC0) != 0x80;
        }
        if (length < static_cast<size_t>(rowField.charLength)) {
          result.append(rowField.charLength - length, ' ');
        }
      }
      // InternalRowPartitionComputer uses the default name for an empty
      // value too.
      return result.empty() ? defaultName_ : result;
    }
    case TypeKind::TIMESTAMP: {
      const auto timestamp = value.valueAt<Timestamp>(row);
      return legacyName_
          ? formatPaimonLegacyTimestamp(timestamp)
          : formatPaimonTimestamp(timestamp, rowField.timestampPrecision);
    }
    default:
      VELOX_UNREACHABLE("Unexpected partition key type: {}", type.toString());
  }
}

std::string PaimonPartitionPath::path(
    const std::vector<const DecodedVector*>& values,
    vector_size_t row) const {
  VELOX_CHECK_EQ(values.size(), names_.size());
  std::string result;
  for (size_t i = 0; i < names_.size(); ++i) {
    result += escapePaimonPathName(names_[i]);
    result += '=';
    result += escapePaimonPathName(formatValue(i, *values[i], row));
    result += '/';
  }
  return result;
}

} // namespace facebook::velox::connector::paimon
