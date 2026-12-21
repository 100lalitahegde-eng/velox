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

#include <gtest/gtest.h>

#include "velox/common/base/tests/GTestUtils.h"
#include "velox/vector/tests/utils/VectorTestBase.h"

namespace facebook::velox::connector::paimon {
namespace {

class PaimonBucketFunctionTest : public testing::Test,
                                 public test::VectorTestBase {
 protected:
  static void SetUpTestCase() {
    memory::MemoryManager::testingSetInstance(memory::MemoryManager::Options{});
    PaimonBucketPartitionFunctionSpec::registerSerDe();
    Type::registerSerDe();
  }

  static std::vector<int32_t> buckets(
      const PaimonBucketFunction& function,
      const VectorPtr& keys) {
    DecodedVector decoded(*keys);
    std::vector<int32_t> result;
    for (vector_size_t row = 0; row < keys->size(); ++row) {
      result.push_back(function.bucket({&decoded}, row));
    }
    return result;
  }
};

TEST_F(PaimonBucketFunctionTest, defaultBucketIsAbsOfRemainder) {
  EXPECT_EQ(PaimonBucketFunction::defaultBucket(-1208253949, 7), 0);
  EXPECT_EQ(PaimonBucketFunction::defaultBucket(-101922419, 3), 2);
  EXPECT_EQ(PaimonBucketFunction::defaultBucket(907821237, 128), 53);
  EXPECT_EQ(
      PaimonBucketFunction::defaultBucket(
          std::numeric_limits<int32_t>::min(), 3),
      2);
}

TEST_F(PaimonBucketFunctionTest, nullTimestamps) {
  const auto timestamps = makeNullableFlatVector<Timestamp>({std::nullopt});
  const DecodedVector decoded(*timestamps);
  const PaimonBinaryRowWriter writer({{TIMESTAMP(), 3}, {TIMESTAMP(), 6}});

  auto expected = PaimonBinaryWriter::row(2);
  expected.setNullAt(0);
  expected.writeTimestamp(1, std::nullopt, 6);
  EXPECT_EQ(writer.write({&decoded, &decoded}, 0), expected.complete());
}

TEST_F(PaimonBucketFunctionTest, charPadding) {
  const auto strings = makeFlatVector<std::string>({"ab", "日本", "abcde"});
  const DecodedVector decoded(*strings);
  // A CHAR(4) field and a VARCHAR field.
  const PaimonBinaryRowWriter writer({{VARCHAR(), 6, 4}, {VARCHAR()}});

  struct TestParam {
    vector_size_t row;
    std::string expectedChar;
    std::string expectedVarchar;

    std::string debugString() const {
      return fmt::format(
          "row {}, expectedChar '{}', expectedVarchar '{}'",
          row,
          expectedChar,
          expectedVarchar);
    }
  };
  const std::vector<TestParam> testSettings = {
      {0, "ab  ", "ab"},
      {1, "日本  ", "日本"},
      {2, "abcde", "abcde"},
  };
  for (const auto& testData : testSettings) {
    SCOPED_TRACE(testData.debugString());
    auto expected = PaimonBinaryWriter::row(2);
    expected.writeBinary(0, testData.expectedChar);
    expected.writeBinary(1, testData.expectedVarchar);
    EXPECT_EQ(
        writer.write({&decoded, &decoded}, testData.row), expected.complete());
  }
}

TEST_F(PaimonBucketFunctionTest, modOfInteger) {
  const PaimonBucketFunction function(
      PaimonBucketFunctionType::kMod, 4, {{INTEGER()}});
  EXPECT_EQ(
      buckets(
          function,
          makeNullableFlatVector<int32_t>({10, -7, 0, 3, std::nullopt})),
      (std::vector<int32_t>{2, 1, 0, 3, 0}));
}

TEST_F(PaimonBucketFunctionTest, modOfBigint) {
  const PaimonBucketFunction function(
      PaimonBucketFunctionType::kMod, 3, {{BIGINT()}});
  EXPECT_EQ(
      buckets(function, makeFlatVector<int64_t>({-7, 5'000'000'000L, 9})),
      (std::vector<int32_t>{2, 2, 0}));
}

TEST_F(PaimonBucketFunctionTest, modRejectsOtherKeys) {
  VELOX_ASSERT_USER_THROW(
      PaimonBucketFunction(
          PaimonBucketFunctionType::kMod, 3, {{INTEGER()}, {INTEGER()}}),
      "bucket key must have exactly one field in mod bucket function");
  VELOX_ASSERT_USER_THROW(
      PaimonBucketFunction(PaimonBucketFunctionType::kMod, 3, {{VARCHAR()}}),
      "bucket key type must be INT or BIGINT in mod bucket function, but got VARCHAR");
}

TEST_F(PaimonBucketFunctionTest, invalidArguments) {
  VELOX_ASSERT_USER_THROW(
      PaimonBucketFunction(
          PaimonBucketFunctionType::kDefault, 0, {{INTEGER()}}),
      "Paimon bucket count must be positive");
  VELOX_ASSERT_USER_THROW(
      PaimonBucketFunction(PaimonBucketFunctionType::kDefault, 3, {}),
      "A Paimon BinaryRow key must have at least one field.");
  VELOX_ASSERT_USER_THROW(
      paimonBucketFunctionTypeFromName("hive"),
      "Unsupported Paimon bucket function type: hive");
}

TEST_F(PaimonBucketFunctionTest, typeNames) {
  EXPECT_EQ(
      paimonBucketFunctionTypeFromName("default"),
      PaimonBucketFunctionType::kDefault);
  EXPECT_EQ(
      paimonBucketFunctionTypeFromName(""), PaimonBucketFunctionType::kDefault);
  EXPECT_EQ(
      paimonBucketFunctionTypeFromName("mod"), PaimonBucketFunctionType::kMod);
  EXPECT_EQ(
      paimonBucketFunctionTypeName(PaimonBucketFunctionType::kMod), "mod");
}

TEST_F(PaimonBucketFunctionTest, partitionFunctionRoutesByBucket) {
  // Buckets of 42, -7 and 'abc' are 5, 11 and 3 of 16 (Paimon Java golden).
  const auto input = makeRowVector(
      {makeFlatVector<std::string>({"a", "b", "c"}),
       makeFlatVector<int32_t>({42, -7, 42})});
  std::vector<int32_t> bucketToPartition(16);
  for (int32_t bucket = 0; bucket < 16; ++bucket) {
    bucketToPartition[bucket] = 100 + bucket;
  }
  PaimonBucketPartitionFunction function(
      PaimonBucketFunction(
          PaimonBucketFunctionType::kDefault, 16, {{INTEGER()}}),
      bucketToPartition,
      {1});
  std::vector<uint32_t> partitions;
  EXPECT_EQ(function.partition(*input, partitions), std::nullopt);
  EXPECT_EQ(partitions, (std::vector<uint32_t>{105, 111, 105}));
}

TEST_F(PaimonBucketFunctionTest, specRoundRobinsBuckets) {
  const PaimonBucketPartitionFunctionSpec spec(
      PaimonBucketFunctionType::kDefault, 16, {}, {0}, {{INTEGER()}});
  const auto function = spec.create(4, false);
  const auto input = makeRowVector({makeFlatVector<int32_t>({42, -7})});
  std::vector<uint32_t> partitions;
  function->partition(*input, partitions);
  // Buckets 5 and 11 of 16 go to partitions 5 % 4 and 11 % 4.
  EXPECT_EQ(partitions, (std::vector<uint32_t>{1, 3}));
}

TEST_F(PaimonBucketFunctionTest, specSerde) {
  const PaimonBucketPartitionFunctionSpec spec(
      PaimonBucketFunctionType::kMod,
      8,
      {0, 1, 2, 3, 0, 1, 2, 3},
      {2},
      {{BIGINT(), 6, 0}});
  const auto serialized = spec.serialize();
  const auto copy = ISerializable::deserialize<core::PartitionFunctionSpec>(
      serialized, pool());
  EXPECT_EQ(copy->toString(), spec.toString());
  EXPECT_EQ(copy->serialize(), serialized);
  EXPECT_EQ(spec.toString(), "PAIMON((2) buckets: 8, function: mod)");
}

TEST_F(PaimonBucketFunctionTest, rowFieldsSerde) {
  const std::vector<PaimonRowField> fields{
      {TIMESTAMP(), 3, 0}, {VARCHAR(), 6, 10}, {DECIMAL(38, 2), 6, 0}};
  const auto copy = deserializeRowFields(serializeRowFields(fields), pool());
  ASSERT_EQ(copy.size(), fields.size());
  for (size_t i = 0; i < fields.size(); ++i) {
    EXPECT_EQ(*copy[i].type, *fields[i].type);
    EXPECT_EQ(copy[i].timestampPrecision, fields[i].timestampPrecision);
    EXPECT_EQ(copy[i].charLength, fields[i].charLength);
  }
}

} // namespace
} // namespace facebook::velox::connector::paimon
