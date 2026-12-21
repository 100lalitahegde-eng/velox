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

#include "velox/connectors/paimon/PaimonInsertTableHandle.h"

#include <algorithm>

#include <fmt/format.h>
#include <folly/String.h>

#include "velox/common/base/Exceptions.h"

namespace facebook::velox::connector::paimon {
namespace {

constexpr int kSerdeVersion = 1;

folly::dynamic serializeStrings(const std::vector<std::string>& values) {
  folly::dynamic array = folly::dynamic::array;
  for (const auto& value : values) {
    array.push_back(value);
  }
  return array;
}

std::vector<std::string> deserializeStrings(const folly::dynamic& array) {
  std::vector<std::string> values;
  values.reserve(array.size());
  for (const auto& value : array) {
    values.push_back(value.asString());
  }
  return values;
}

} // namespace

namespace {

// Field IDs of 'column', where 'topFieldId' and 'depth' locate the nearest
// enclosing column with a field ID of its own, as Paimon does for the
// elements of arrays and keys and values of maps.
dwio::common::ParquetFieldId toParquetFieldId(
    const PaimonWriteColumn& column,
    int32_t fieldId,
    int32_t topFieldId,
    int32_t depth) {
  dwio::common::ParquetFieldId result{fieldId, {}};
  switch (column.type->kind()) {
    case TypeKind::ARRAY:
      VELOX_CHECK_EQ(column.children.size(), 1, "{}", column.name);
      result.children.push_back(toParquetFieldId(
          column.children[0],
          PaimonSpecialFields::arrayElementFieldId(topFieldId, depth + 1),
          topFieldId,
          depth + 1));
      break;
    case TypeKind::MAP:
      VELOX_CHECK_EQ(column.children.size(), 2, "{}", column.name);
      result.children.push_back(toParquetFieldId(
          column.children[0],
          PaimonSpecialFields::mapKeyFieldId(topFieldId, depth + 1),
          topFieldId,
          depth + 1));
      result.children.push_back(toParquetFieldId(
          column.children[1],
          PaimonSpecialFields::mapValueFieldId(topFieldId, depth + 1),
          topFieldId,
          depth + 1));
      break;
    case TypeKind::ROW:
      VELOX_CHECK_EQ(
          column.children.size(), column.type->size(), "{}", column.name);
      for (const auto& child : column.children) {
        result.children.push_back(
            toParquetFieldId(child, child.fieldId, child.fieldId, 0));
      }
      break;
    default:
      break;
  }
  return result;
}

} // namespace

dwio::common::ParquetFieldId PaimonWriteColumn::parquetFieldId() const {
  return toParquetFieldId(*this, fieldId, fieldId, 0);
}

folly::dynamic PaimonWriteColumn::serialize() const {
  folly::dynamic obj = folly::dynamic::object;
  obj["name"] = name;
  obj["fieldId"] = fieldId;
  obj["type"] = type->serialize();
  obj["timestampPrecision"] = timestampPrecision;
  obj["charLength"] = charLength;
  folly::dynamic serializedChildren = folly::dynamic::array;
  for (const auto& child : children) {
    serializedChildren.push_back(child.serialize());
  }
  obj["children"] = std::move(serializedChildren);
  return obj;
}

PaimonWriteColumn PaimonWriteColumn::create(
    const folly::dynamic& obj,
    void* context) {
  PaimonWriteColumn column{
      obj.at("name").asString(),
      static_cast<int32_t>(obj.at("fieldId").asInt()),
      ISerializable::deserialize<Type>(obj.at("type"), context),
      static_cast<int32_t>(obj.at("timestampPrecision").asInt()),
      static_cast<int32_t>(obj.at("charLength").asInt()),
      {}};
  for (const auto& child : obj.at("children")) {
    column.children.push_back(create(child, context));
  }
  return column;
}

std::string paimonWriteKindName(PaimonWriteKind kind) {
  switch (kind) {
    case PaimonWriteKind::kData:
      return "DATA";
    case PaimonWriteKind::kDeletionVector:
      return "DELETION_VECTOR";
    case PaimonWriteKind::kMerge:
      return "MERGE";
  }
  VELOX_UNREACHABLE();
}

PaimonWriteKind paimonWriteKindFromName(const std::string& name) {
  if (name == "DATA") {
    return PaimonWriteKind::kData;
  }
  if (name == "DELETION_VECTOR") {
    return PaimonWriteKind::kDeletionVector;
  }
  if (name == "MERGE") {
    return PaimonWriteKind::kMerge;
  }
  VELOX_USER_FAIL("Unknown Paimon write kind: {}", name);
}

PaimonInsertTableHandle::PaimonInsertTableHandle(Options options)
    : options_(std::move(options)) {
  VELOX_USER_CHECK(
      !options_.columns.empty(), "A Paimon write needs at least a column");
  VELOX_USER_CHECK(
      !options_.tableLocation.empty(), "A Paimon write needs a table location");
  VELOX_USER_CHECK_EQ(
      options_.fileFormat,
      dwio::common::FileFormat::PARQUET,
      "Paimon writes support only Parquet data files");
  VELOX_USER_CHECK(
      options_.bucketCount > 0 || options_.bucketCount == -1,
      "Unsupported Paimon bucket count for writes: {}",
      options_.bucketCount);
  VELOX_USER_CHECK(
      options_.primaryKeys.empty() || options_.bucketCount > 0,
      "Writes into primary-key tables need fixed buckets");
  VELOX_USER_CHECK_EQ(
      options_.bucketKeys.empty(),
      options_.bucketCount == -1,
      "Fixed buckets need bucket keys, and only fixed buckets have them");
  VELOX_USER_CHECK(
      !options_.changelogProducerInput || !options_.primaryKeys.empty(),
      "Only primary-key tables produce changelog files");
  VELOX_USER_CHECK(
      !options_.hasRowKindColumn || !options_.primaryKeys.empty(),
      "Only primary-key tables take rows of every kind");
  VELOX_USER_CHECK_GT(
      options_.targetFileSize, 0, "Paimon target file size must be positive");
  VELOX_USER_CHECK_GT(
      options_.maxPartitionsPerWriter,
      0,
      "Paimon max partitions per writer must be positive");
  VELOX_USER_CHECK(
      options_.primaryKeys.empty() || !trimmedPrimaryKeys().empty(),
      "A Paimon primary key must have a column that is not a partition key");
  for (const auto& names :
       {options_.partitionKeys, options_.primaryKeys, options_.bucketKeys}) {
    for (const auto& name : names) {
      columnIndex(name);
    }
  }
}

column_index_t PaimonInsertTableHandle::columnIndex(
    const std::string& name) const {
  for (column_index_t i = 0; i < options_.columns.size(); ++i) {
    if (options_.columns[i].name == name) {
      return i;
    }
  }
  VELOX_USER_FAIL("Unknown column of a Paimon write: {}", name);
}

std::vector<std::string> PaimonInsertTableHandle::trimmedPrimaryKeys() const {
  std::vector<std::string> keys;
  for (const auto& key : options_.primaryKeys) {
    if (std::find(
            options_.partitionKeys.begin(),
            options_.partitionKeys.end(),
            key) == options_.partitionKeys.end()) {
      keys.push_back(key);
    }
  }
  return keys;
}

RowTypePtr PaimonInsertTableHandle::rowType() const {
  std::vector<std::string> names;
  std::vector<TypePtr> types;
  for (const auto& column : options_.columns) {
    names.push_back(column.name);
    types.push_back(column.type);
  }
  return ROW(std::move(names), std::move(types));
}

std::string PaimonInsertTableHandle::toString() const {
  return fmt::format(
      "PaimonInsertTableHandle[location: {}, columns: {}, partitionKeys: [{}], "
      "primaryKeys: [{}], buckets: {}, kind: {}]",
      options_.tableLocation,
      rowType()->toString(),
      folly::join(", ", options_.partitionKeys),
      folly::join(", ", options_.primaryKeys),
      options_.bucketCount,
      paimonWriteKindName(options_.writeKind));
}

folly::dynamic PaimonInsertTableHandle::serialize() const {
  folly::dynamic obj = folly::dynamic::object;
  obj["name"] = "PaimonInsertTableHandle";
  obj["version"] = kSerdeVersion;
  folly::dynamic columns = folly::dynamic::array;
  for (const auto& column : options_.columns) {
    columns.push_back(column.serialize());
  }
  obj["columns"] = std::move(columns);
  obj["tableLocation"] = options_.tableLocation;
  obj["partitionKeys"] = serializeStrings(options_.partitionKeys);
  obj["primaryKeys"] = serializeStrings(options_.primaryKeys);
  obj["bucketKeys"] = serializeStrings(options_.bucketKeys);
  obj["bucketCount"] = options_.bucketCount;
  obj["bucketFunctionType"] =
      paimonBucketFunctionTypeName(options_.bucketFunctionType);
  obj["fileFormat"] =
      std::string(dwio::common::FileFormatName::toName(options_.fileFormat));
  if (options_.compressionKind.has_value()) {
    obj["compressionKind"] =
        common::compressionKindToString(options_.compressionKind.value());
  }
  obj["sequenceNumberBase"] = options_.sequenceNumberBase;
  obj["thinMode"] = options_.thinMode;
  obj["partitionDefaultName"] = options_.partitionDefaultName;
  obj["legacyPartitionName"] = options_.legacyPartitionName;
  obj["changelogProducerInput"] = options_.changelogProducerInput;
  obj["dataFilePrefix"] = options_.dataFilePrefix;
  obj["changelogFilePrefix"] = options_.changelogFilePrefix;
  obj["writeKind"] = paimonWriteKindName(options_.writeKind);
  obj["hasRowKindColumn"] = options_.hasRowKindColumn;
  obj["targetFileSize"] = options_.targetFileSize;
  obj["maxPartitionsPerWriter"] = options_.maxPartitionsPerWriter;
  return obj;
}

std::shared_ptr<PaimonInsertTableHandle> PaimonInsertTableHandle::create(
    const folly::dynamic& obj,
    void* context) {
  VELOX_USER_CHECK_EQ(
      obj.at("version").asInt(),
      kSerdeVersion,
      "Unsupported Paimon insert table handle wire version");
  Options options;
  for (const auto& column : obj.at("columns")) {
    options.columns.push_back(PaimonWriteColumn::create(column, context));
  }
  options.tableLocation = obj.at("tableLocation").asString();
  options.partitionKeys = deserializeStrings(obj.at("partitionKeys"));
  options.primaryKeys = deserializeStrings(obj.at("primaryKeys"));
  options.bucketKeys = deserializeStrings(obj.at("bucketKeys"));
  options.bucketCount = static_cast<int32_t>(obj.at("bucketCount").asInt());
  options.bucketFunctionType =
      paimonBucketFunctionTypeFromName(obj.at("bucketFunctionType").asString());
  options.fileFormat =
      dwio::common::toFileFormat(obj.at("fileFormat").asString());
  if (obj.count("compressionKind") > 0) {
    options.compressionKind =
        common::stringToCompressionKind(obj.at("compressionKind").asString());
  }
  options.sequenceNumberBase = obj.at("sequenceNumberBase").asInt();
  options.thinMode = obj.at("thinMode").asBool();
  options.partitionDefaultName = obj.at("partitionDefaultName").asString();
  options.legacyPartitionName = obj.at("legacyPartitionName").asBool();
  options.changelogProducerInput = obj.at("changelogProducerInput").asBool();
  options.dataFilePrefix = obj.at("dataFilePrefix").asString();
  options.changelogFilePrefix = obj.at("changelogFilePrefix").asString();
  options.writeKind = paimonWriteKindFromName(obj.at("writeKind").asString());
  options.hasRowKindColumn = obj.at("hasRowKindColumn").asBool();
  options.targetFileSize = obj.at("targetFileSize").asInt();
  options.maxPartitionsPerWriter =
      static_cast<int32_t>(obj.at("maxPartitionsPerWriter").asInt());
  return std::make_shared<PaimonInsertTableHandle>(std::move(options));
}

void PaimonInsertTableHandle::registerSerDe() {
  DeserializationWithContextRegistryForSharedPtr().Register(
      "PaimonInsertTableHandle", create);
}

} // namespace facebook::velox::connector::paimon
