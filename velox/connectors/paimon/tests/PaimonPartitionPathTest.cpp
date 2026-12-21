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

#include <gtest/gtest.h>

#include "velox/common/base/tests/GTestUtils.h"
#include "velox/vector/tests/utils/VectorTestBase.h"

namespace facebook::velox::connector::paimon {
namespace {

// Expected paths are those of Paimon Java 1.4.1's
// InternalRowPartitionComputer and PartitionPathUtils.generatePartitionPath.
class PaimonPartitionPathTest : public testing::Test,
                                public test::VectorTestBase {
 protected:
  static void SetUpTestCase() {
    memory::MemoryManager::testingSetInstance(memory::MemoryManager::Options{});
  }

  std::string
  path(const VectorPtr& value, PaimonRowField field, bool legacy = true) {
    const PaimonPartitionPath partitionPath(
        {"p"}, {std::move(field)}, "__DEFAULT_PARTITION__", legacy);
    DecodedVector decoded(*value);
    return partitionPath.path({&decoded}, 0);
  }

  void checkBoth(
      const VectorPtr& value,
      const PaimonRowField& field,
      const std::string& expected) {
    EXPECT_EQ(path(value, field, true), expected);
    EXPECT_EQ(path(value, field, false), expected);
  }
};

TEST_F(PaimonPartitionPathTest, integers) {
  checkBoth(makeFlatVector<int32_t>({42}), {INTEGER()}, "p=42/");
  checkBoth(makeFlatVector<int64_t>({-5}), {BIGINT()}, "p=-5/");
  checkBoth(makeFlatVector<int16_t>({7}), {SMALLINT()}, "p=7/");
  checkBoth(makeFlatVector<int8_t>({1}), {TINYINT()}, "p=1/");
  checkBoth(makeFlatVector<bool>({true}), {BOOLEAN()}, "p=true/");
}

TEST_F(PaimonPartitionPathTest, strings) {
  checkBoth(
      makeFlatVector<std::string>({"us-east"}), {VARCHAR()}, "p=us-east/");
  checkBoth(
      makeFlatVector<std::string>({"a/b=c d%#:?*\"<>|\\{}[]^'\x01x"}),
      {VARCHAR()},
      "p=a%2Fb%3Dc d%25%23%3A%3F%2A%22<>|%5C%7B%7D%5B%5D%5E%27%01x/");
  checkBoth(makeFlatVector<std::string>({"ab"}), {VARCHAR(), 6, 4}, "p=ab  /");
  checkBoth(
      makeFlatVector<std::string>({""}),
      {VARCHAR()},
      "p=__DEFAULT_PARTITION__/");
}

TEST_F(PaimonPartitionPathTest, nulls) {
  checkBoth(
      makeNullableFlatVector<int32_t>({std::nullopt}),
      {INTEGER()},
      "p=__DEFAULT_PARTITION__/");
}

TEST_F(PaimonPartitionPathTest, dates) {
  EXPECT_EQ(
      path(makeFlatVector<int32_t>({19723}, DATE()), {DATE()}), "p=19723/");
  EXPECT_EQ(
      path(makeFlatVector<int32_t>({19723}, DATE()), {DATE()}, false),
      "p=2024-01-01/");
  EXPECT_EQ(path(makeFlatVector<int32_t>({-1}, DATE()), {DATE()}), "p=-1/");
  EXPECT_EQ(
      path(makeFlatVector<int32_t>({-1}, DATE()), {DATE()}, false),
      "p=1969-12-31/");
}

TEST_F(PaimonPartitionPathTest, timestamps) {
  struct Case {
    Timestamp value;
    int32_t precision;
    std::string legacy;
    std::string current;
  };
  const std::vector<Case> cases{
      {Timestamp(1700000000, 123'000'000),
       3,
       "p=2023-11-14T22%3A13%3A20.123/",
       "p=2023-11-14 22%3A13%3A20.123/"},
      {Timestamp(1700000000, 0),
       0,
       "p=2023-11-14T22%3A13%3A20/",
       "p=2023-11-14 22%3A13%3A20/"},
      {Timestamp(1700000000, 123'456'000),
       6,
       "p=2023-11-14T22%3A13%3A20.123456/",
       "p=2023-11-14 22%3A13%3A20.123456/"},
      {Timestamp(1700000000, 120'000'000),
       6,
       "p=2023-11-14T22%3A13%3A20.120/",
       "p=2023-11-14 22%3A13%3A20.120000/"},
      {Timestamp(1700000000, 0),
       3,
       "p=2023-11-14T22%3A13%3A20/",
       "p=2023-11-14 22%3A13%3A20.000/"},
      {Timestamp(1699999980, 0),
       3,
       "p=2023-11-14T22%3A13/",
       "p=2023-11-14 22%3A13%3A00.000/"},
      {Timestamp(1700000000, 123'456'789),
       9,
       "p=2023-11-14T22%3A13%3A20.123456789/",
       "p=2023-11-14 22%3A13%3A20.123456789/"},
      {Timestamp(-1, 999'000'000),
       3,
       "p=1969-12-31T23%3A59%3A59.999/",
       "p=1969-12-31 23%3A59%3A59.999/"},
  };
  for (const auto& testCase : cases) {
    const auto value = makeFlatVector<Timestamp>({testCase.value});
    const PaimonRowField field{TIMESTAMP(), testCase.precision, 0};
    EXPECT_EQ(path(value, field, true), testCase.legacy)
        << testCase.value.toString();
    EXPECT_EQ(path(value, field, false), testCase.current)
        << testCase.value.toString();
  }
}

TEST_F(PaimonPartitionPathTest, decimals) {
  checkBoth(
      makeFlatVector<int64_t>({-1250}, DECIMAL(10, 2)),
      {DECIMAL(10, 2)},
      "p=-12.50/");
  checkBoth(
      makeFlatVector<int64_t>({42}, DECIMAL(5, 0)), {DECIMAL(5, 0)}, "p=42/");
  checkBoth(
      makeFlatVector<int64_t>({1}, DECIMAL(10, 4)),
      {DECIMAL(10, 4)},
      "p=0.0001/");
  checkBoth(
      makeFlatVector<int128_t>(
          {HugeInt::parse("-12345678901234567890123456789")}, DECIMAL(38, 10)),
      {DECIMAL(38, 10)},
      "p=-1234567890123456789.0123456789/");
}

TEST_F(PaimonPartitionPathTest, multipleKeys) {
  const PaimonPartitionPath partitionPath(
      {"dt", "hour"},
      {{VARCHAR()}, {INTEGER()}},
      "__DEFAULT_PARTITION__",
      true);
  const auto dtValues = makeFlatVector<std::string>({"2024-01-01"});
  const auto hourValues = makeFlatVector<int32_t>({7});
  DecodedVector dt(*dtValues);
  DecodedVector hour(*hourValues);
  EXPECT_EQ(partitionPath.path({&dt, &hour}, 0), "dt=2024-01-01/hour=7/");
}

TEST_F(PaimonPartitionPathTest, rejectsFloatingPoint) {
  VELOX_ASSERT_USER_THROW(
      PaimonPartitionPath({"p"}, {{DOUBLE()}}, "__DEFAULT_PARTITION__", true),
      "Writes into Paimon tables partitioned by a floating-point column are not supported: p");
}

} // namespace
} // namespace facebook::velox::connector::paimon
