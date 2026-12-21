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

#include <gtest/gtest.h>

#include "velox/common/base/tests/GTestUtils.h"

namespace facebook::velox::connector::paimon {
namespace {

class PaimonInsertTableHandleTest : public testing::Test {
 protected:
  static void SetUpTestCase() {
    Type::registerSerDe();
    PaimonInsertTableHandle::registerSerDe();
  }

  static PaimonInsertTableHandle::Options options() {
    PaimonInsertTableHandle::Options options;
    options.columns = {
        {"id", 0, BIGINT(), 6, 0, {}},
        {"dt", 1, VARCHAR(), 6, 0, {}},
        {"name", 2, VARCHAR(), 6, 10, {}}};
    options.tableLocation = "/warehouse/db.db/t";
    return options;
  }

  static std::string fieldIdString(const dwio::common::ParquetFieldId& id) {
    std::string result = std::to_string(id.fieldId);
    if (!id.children.empty()) {
      result += "(";
      for (size_t i = 0; i < id.children.size(); ++i) {
        result += (i > 0 ? "," : "") + fieldIdString(id.children[i]);
      }
      result += ")";
    }
    return result;
  }
};

TEST_F(PaimonInsertTableHandleTest, serde) {
  auto opts = options();
  opts.partitionKeys = {"dt"};
  opts.primaryKeys = {"id", "dt"};
  opts.bucketKeys = {"id"};
  opts.bucketCount = 4;
  opts.bucketFunctionType = PaimonBucketFunctionType::kMod;
  opts.compressionKind = common::CompressionKind_ZSTD;
  opts.sequenceNumberBase = 77;
  opts.thinMode = true;
  opts.partitionDefaultName = "__NULL__";
  opts.legacyPartitionName = false;
  opts.changelogProducerInput = true;
  opts.dataFilePrefix = "d-";
  opts.changelogFilePrefix = "c-";
  opts.hasRowKindColumn = true;
  opts.targetFileSize = 1024;
  opts.maxPartitionsPerWriter = 9;
  opts.columns[0].children = {};
  opts.columns.push_back(
      {"tags",
       3,
       ARRAY(TIMESTAMP()),
       6,
       0,
       {{"element", 0, TIMESTAMP(), 3, 0, {}}}});
  const PaimonInsertTableHandle handle(opts);
  const auto copy = ISerializable::deserialize<PaimonInsertTableHandle>(
      handle.serialize(), nullptr);
  EXPECT_EQ(copy->serialize(), handle.serialize());
  EXPECT_EQ(copy->toString(), handle.toString());
  EXPECT_EQ(copy->sequenceNumberBase(), 77);
  EXPECT_EQ(copy->bucketFunctionType(), PaimonBucketFunctionType::kMod);
  EXPECT_EQ(copy->compressionKind(), common::CompressionKind_ZSTD);
  EXPECT_EQ(copy->columns()[2].charLength, 10);
  EXPECT_EQ(copy->columns()[3].children[0].timestampPrecision, 3);
  EXPECT_EQ(copy->trimmedPrimaryKeys(), std::vector<std::string>{"id"});
  EXPECT_TRUE(copy->hasRowKindColumn());
  EXPECT_EQ(
      handle.toString(),
      "PaimonInsertTableHandle[location: /warehouse/db.db/t, columns: "
      "ROW<id:BIGINT,dt:VARCHAR,name:VARCHAR,tags:ARRAY<TIMESTAMP>>, "
      "partitionKeys: [dt], primaryKeys: [id, dt], buckets: 4, kind: DATA]");
}

// Expected IDs are those of Paimon Java 1.4.1's ParquetSchemaConverter.
TEST_F(PaimonInsertTableHandleTest, parquetFieldIds) {
  const PaimonWriteColumn nestedArray{
      "arr",
      7,
      ARRAY(ARRAY(INTEGER())),
      6,
      0,
      {{"element",
        0,
        ARRAY(INTEGER()),
        6,
        0,
        {{"element", 0, INTEGER(), 6, 0, {}}}}}};
  EXPECT_EQ(
      fieldIdString(nestedArray.parquetFieldId()), "7(536878080(536878081))");

  const PaimonWriteColumn map{
      "m",
      8,
      MAP(VARCHAR(), ARRAY(BIGINT())),
      6,
      0,
      {{"key", 0, VARCHAR(), 6, 0, {}},
       {"value",
        0,
        ARRAY(BIGINT()),
        6,
        0,
        {{"element", 0, BIGINT(), 6, 0, {}}}}}};
  EXPECT_EQ(
      fieldIdString(map.parquetFieldId()), "8(536862718,536879104(536879105))");

  const PaimonWriteColumn row{
      "r",
      9,
      ROW({"x", "y"}, {INTEGER(), ARRAY(INTEGER())}),
      6,
      0,
      {{"x", 10, INTEGER(), 6, 0, {}},
       {"y",
        11,
        ARRAY(INTEGER()),
        6,
        0,
        {{"element", 0, INTEGER(), 6, 0, {}}}}}};
  EXPECT_EQ(fieldIdString(row.parquetFieldId()), "9(10,11(536882176))");
}

TEST_F(PaimonInsertTableHandleTest, validation) {
  auto noColumns = options();
  noColumns.columns.clear();
  VELOX_ASSERT_USER_THROW(
      PaimonInsertTableHandle(noColumns),
      "A Paimon write needs at least a column");

  auto orc = options();
  orc.fileFormat = dwio::common::FileFormat::ORC;
  VELOX_ASSERT_USER_THROW(
      PaimonInsertTableHandle(orc),
      "Paimon writes support only Parquet data files");

  auto unbucketedKey = options();
  unbucketedKey.primaryKeys = {"id"};
  VELOX_ASSERT_USER_THROW(
      PaimonInsertTableHandle(unbucketedKey),
      "Writes into primary-key tables need fixed buckets");

  auto postpone = options();
  postpone.bucketCount = -2;
  VELOX_ASSERT_USER_THROW(
      PaimonInsertTableHandle(postpone),
      "Unsupported Paimon bucket count for writes: -2");

  auto missingBucketKeys = options();
  missingBucketKeys.bucketCount = 2;
  VELOX_ASSERT_USER_THROW(
      PaimonInsertTableHandle(missingBucketKeys),
      "Fixed buckets need bucket keys");

  auto unknownKey = options();
  unknownKey.partitionKeys = {"nope"};
  VELOX_ASSERT_USER_THROW(
      PaimonInsertTableHandle(unknownKey),
      "Unknown column of a Paimon write: nope");

  auto keyIsPartition = options();
  keyIsPartition.partitionKeys = {"dt"};
  keyIsPartition.primaryKeys = {"dt"};
  keyIsPartition.bucketKeys = {"dt"};
  keyIsPartition.bucketCount = 2;
  VELOX_ASSERT_USER_THROW(
      PaimonInsertTableHandle(keyIsPartition),
      "A Paimon primary key must have a column that is not a partition key");

  auto appendChangelog = options();
  appendChangelog.changelogProducerInput = true;
  VELOX_ASSERT_USER_THROW(
      PaimonInsertTableHandle(appendChangelog),
      "Only primary-key tables produce changelog files");

  auto appendRowKinds = options();
  appendRowKinds.hasRowKindColumn = true;
  VELOX_ASSERT_USER_THROW(
      PaimonInsertTableHandle(appendRowKinds),
      "Only primary-key tables take rows of every kind");

  VELOX_ASSERT_USER_THROW(
      paimonWriteKindFromName("COMPACT"), "Unknown Paimon write kind: COMPACT");
}

} // namespace
} // namespace facebook::velox::connector::paimon
