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

#include "velox/connectors/paimon/PaimonFileStats.h"

#include "velox/common/base/Exceptions.h"
#include "velox/common/encode/Base64.h"
#include "velox/connectors/paimon/PaimonPartitionPath.h"
#include "velox/connectors/paimon/PaimonRowKind.h"
#include "velox/vector/FlatVector.h"

namespace facebook::velox::connector::paimon {
namespace {

constexpr CompareFlags kCompareFlags{
    true,
    true,
    false,
    CompareFlags::NullHandlingMode::kNullAsValue};

VectorPtr copyValue(
    const BaseVector& source,
    vector_size_t row,
    memory::MemoryPool* pool) {
  auto copy = BaseVector::create(source.type(), 1, pool);
  copy->copy(&source, 0, row, 1);
  return copy;
}

} // namespace

PaimonFileStats::PaimonFileStats(
    const RowTypePtr& rowType,
    const PaimonFileLayout& layout,
    memory::MemoryPool* pool)
    : layout_(layout), pool_(pool) {
  VELOX_CHECK_EQ(layout_.valueChannels.size(), rowType->size());
  columns_.resize(rowType->size());
  for (size_t i = 0; i < rowType->size(); ++i) {
    columns_[i].hasMinMax = hasMinMax(*rowType->childAt(i));
  }
}

bool PaimonFileStats::hasMinMax(const Type& type) {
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
    case TypeKind::TIMESTAMP:
      return true;
    default:
      return false;
  }
}

void PaimonFileStats::addAll(const RowVector& input) {
  std::vector<vector_size_t> rows(input.size());
  std::iota(rows.begin(), rows.end(), 0);
  add(input, rows);
}

void PaimonFileStats::add(
    const RowVector& input,
    folly::Range<const vector_size_t*> rows) {
  if (rows.empty()) {
    return;
  }
  rowCount_ += rows.size();
  for (size_t i = 0; i < columns_.size(); ++i) {
    auto& stats = columns_[i];
    const auto& column = *input.childAt(layout_.valueChannels[i]);
    for (const auto row : rows) {
      if (column.isNullAt(row)) {
        ++stats.nullCount;
        continue;
      }
      if (!stats.hasMinMax) {
        continue;
      }
      // NaN is neither the minimum nor the maximum in Paimon's statistics.
      if (column.typeKind() == TypeKind::DOUBLE ||
          column.typeKind() == TypeKind::REAL) {
        const auto* flat = column.wrappedVector();
        const auto index = column.wrappedIndex(row);
        const bool nan = column.typeKind() == TypeKind::DOUBLE
            ? std::isnan(flat->as<SimpleVector<double>>()->valueAt(index))
            : std::isnan(flat->as<SimpleVector<float>>()->valueAt(index));
        if (nan) {
          continue;
        }
      }
      if (stats.min == nullptr ||
          column.compare(stats.min.get(), row, 0, kCompareFlags).value() < 0) {
        stats.min = copyValue(column, row, pool_);
      }
      if (stats.max == nullptr ||
          column.compare(stats.max.get(), row, 0, kCompareFlags).value() > 0) {
        stats.max = copyValue(column, row, pool_);
      }
    }
  }

  if (!layout_.keyChannels.empty()) {
    for (const auto row : rows) {
      addKey(input, row);
    }
  }

  if (layout_.sequenceNumberChannel.has_value()) {
    const auto& sequence = *input.childAt(*layout_.sequenceNumberChannel)
                                ->as<SimpleVector<int64_t>>();
    for (const auto row : rows) {
      const auto value = sequence.valueAt(row);
      minSequenceNumber_ = std::min(minSequenceNumber_.value_or(value), value);
      maxSequenceNumber_ = std::max(maxSequenceNumber_.value_or(value), value);
    }
  }

  if (layout_.rowKindChannel.has_value()) {
    const auto& kinds =
        *input.childAt(*layout_.rowKindChannel)->as<SimpleVector<int8_t>>();
    for (const auto row : rows) {
      if (isRetract(paimonRowKindFromValue(kinds.valueAt(row)))) {
        ++deleteRowCount_;
      }
    }
  }
}

int32_t PaimonFileStats::compareKey(
    const RowVector& input,
    vector_size_t row,
    const RowVectorPtr& key) const {
  for (size_t i = 0; i < layout_.keyChannels.size(); ++i) {
    const auto result =
        input.childAt(layout_.keyChannels[i])
            ->compare(key->childAt(i).get(), row, 0, kCompareFlags)
            .value();
    if (result != 0) {
      return result;
    }
  }
  return 0;
}

void PaimonFileStats::addKey(const RowVector& input, vector_size_t row) {
  const auto copyKey = [&]() {
    std::vector<VectorPtr> children;
    std::vector<std::string> names;
    std::vector<TypePtr> types;
    for (const auto channel : layout_.keyChannels) {
      children.push_back(copyValue(*input.childAt(channel), row, pool_));
      names.push_back(input.type()->asRow().nameOf(channel));
      types.push_back(input.childAt(channel)->type());
    }
    return std::make_shared<RowVector>(
        pool_, ROW(std::move(names), std::move(types)), nullptr, 1, children);
  };
  if (minKey_ == nullptr || compareKey(input, row, minKey_) < 0) {
    minKey_ = copyKey();
  }
  if (maxKey_ == nullptr || compareKey(input, row, maxKey_) > 0) {
    maxKey_ = copyKey();
  }
}

folly::dynamic PaimonFileStats::valueToJson(
    const BaseVector& vector,
    vector_size_t index) {
  if (vector.isNullAt(index)) {
    return nullptr;
  }
  const auto& type = *vector.type();
  const auto* base = vector.wrappedVector();
  const auto row = vector.wrappedIndex(index);
  if (type.isShortDecimal()) {
    return formatPaimonDecimal(
        base->as<SimpleVector<int64_t>>()->valueAt(row),
        getDecimalPrecisionScale(type).second);
  }
  if (type.isLongDecimal()) {
    return formatPaimonDecimal(
        base->as<SimpleVector<int128_t>>()->valueAt(row),
        getDecimalPrecisionScale(type).second);
  }
  switch (type.kind()) {
    case TypeKind::BOOLEAN:
      return base->as<SimpleVector<bool>>()->valueAt(row);
    case TypeKind::TINYINT:
      return base->as<SimpleVector<int8_t>>()->valueAt(row);
    case TypeKind::SMALLINT:
      return base->as<SimpleVector<int16_t>>()->valueAt(row);
    case TypeKind::INTEGER:
      return base->as<SimpleVector<int32_t>>()->valueAt(row);
    case TypeKind::BIGINT:
      return base->as<SimpleVector<int64_t>>()->valueAt(row);
    case TypeKind::REAL:
      return static_cast<double>(base->as<SimpleVector<float>>()->valueAt(row));
    case TypeKind::DOUBLE:
      return base->as<SimpleVector<double>>()->valueAt(row);
    case TypeKind::VARCHAR: {
      const auto value = base->as<SimpleVector<StringView>>()->valueAt(row);
      return std::string(value.data(), value.size());
    }
    case TypeKind::VARBINARY: {
      const auto value = base->as<SimpleVector<StringView>>()->valueAt(row);
      return encoding::Base64::encode(value.data(), value.size());
    }
    case TypeKind::TIMESTAMP: {
      const auto value = base->as<SimpleVector<Timestamp>>()->valueAt(row);
      const auto millis = value.toMillis();
      return folly::dynamic::object("millis", millis)(
          "nanosOfMilli", static_cast<int64_t>(value.getNanos() % 1'000'000));
    }
    default:
      VELOX_UNSUPPORTED(
          "No JSON for a Paimon value of type {}", type.toString());
  }
}

folly::dynamic PaimonFileStats::toJson() const {
  folly::dynamic columns = folly::dynamic::array;
  for (const auto& stats : columns_) {
    folly::dynamic column =
        folly::dynamic::object("nullCount", stats.nullCount);
    if (stats.min != nullptr) {
      column["min"] = valueToJson(*stats.min, 0);
      column["max"] = valueToJson(*stats.max, 0);
    }
    columns.push_back(std::move(column));
  }
  folly::dynamic result = folly::dynamic::object("rowCount", rowCount_)(
      "deleteRowCount", deleteRowCount_)("columns", std::move(columns));
  if (minSequenceNumber_.has_value()) {
    result["minSequenceNumber"] = *minSequenceNumber_;
    result["maxSequenceNumber"] = *maxSequenceNumber_;
  }
  if (minKey_ != nullptr) {
    folly::dynamic minKey = folly::dynamic::array;
    folly::dynamic maxKey = folly::dynamic::array;
    for (size_t i = 0; i < layout_.keyChannels.size(); ++i) {
      minKey.push_back(valueToJson(*minKey_->childAt(i), 0));
      maxKey.push_back(valueToJson(*maxKey_->childAt(i), 0));
    }
    result["minKey"] = std::move(minKey);
    result["maxKey"] = std::move(maxKey);
  }
  return result;
}

} // namespace facebook::velox::connector::paimon
