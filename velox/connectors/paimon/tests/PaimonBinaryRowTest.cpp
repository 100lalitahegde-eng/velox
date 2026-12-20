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

#include <folly/String.h>
#include <gtest/gtest.h>

#include "velox/common/base/tests/GTestUtils.h"
#include "velox/connectors/paimon/PaimonBucketFunction.h"
#include "velox/vector/tests/utils/VectorTestBase.h"

namespace facebook::velox::connector::paimon {
namespace {

// A BinaryRow written by Paimon Java 1.4.1's generated projection, its
// hashCode, and its buckets under DefaultBucketFunction for 1, 3, 7, 16 and
// 128 buckets.
struct Golden {
  std::string hex;
  int32_t hashCode;
  std::array<int32_t, 5> buckets;
};

constexpr std::array<int32_t, 5> kNumBuckets{1, 3, 7, 16, 128};

class PaimonBinaryRowTest : public testing::Test, public test::VectorTestBase {
 protected:
  static void SetUpTestCase() {
    memory::MemoryManager::testingSetInstance(memory::MemoryManager::Options{});
  }

  // Writes the first row of 'columns' with 'fields' and checks it against
  // 'golden'.
  void check(
      const std::vector<VectorPtr>& columns,
      std::vector<PaimonRowField> fields,
      const Golden& golden) {
    std::vector<DecodedVector> decoded(columns.size());
    std::vector<const DecodedVector*> values;
    for (size_t i = 0; i < columns.size(); ++i) {
      decoded[i].decode(*columns[i]);
      values.push_back(&decoded[i]);
    }
    const PaimonBinaryRowWriter writer(fields);
    const auto bytes = writer.write(values, 0);
    EXPECT_EQ(folly::hexlify(bytes), golden.hex);
    EXPECT_EQ(hashByWords(bytes), golden.hashCode);
    for (size_t i = 0; i < kNumBuckets.size(); ++i) {
      const PaimonBucketFunction function(
          PaimonBucketFunctionType::kDefault, kNumBuckets[i], fields);
      EXPECT_EQ(function.bucket(values, 0), golden.buckets[i])
          << "buckets: " << kNumBuckets[i];
    }
  }

  void check(
      const VectorPtr& column,
      const TypePtr& type,
      const Golden& golden,
      int32_t timestampPrecision = 6,
      int32_t charLength = 0) {
    check({column}, {{type, timestampPrecision, charLength}}, golden);
  }
};

TEST_F(PaimonBinaryRowTest, integers) {
  check(
      makeFlatVector<int32_t>({42}),
      INTEGER(),
      {"00000000000000002a00000000000000", 907821237, {0, 0, 1, 5, 53}});
  check(
      makeFlatVector<int32_t>({-7}),
      INTEGER(),
      {"0000000000000000f9ffffff00000000", 1485184587, {0, 0, 5, 11, 75}});
  check(
      makeFlatVector<int64_t>({1234567890123L}),
      BIGINT(),
      {"0000000000000000cb04fb711f010000", -1873221036, {0, 0, 1, 12, 44}});
  check(
      makeFlatVector<int8_t>({-3}),
      TINYINT(),
      {"0000000000000000fd00000000000000", -1390933618, {0, 1, 4, 2, 114}});
  check(
      makeFlatVector<int16_t>({300}),
      SMALLINT(),
      {"00000000000000002c01000000000000", 690796707, {0, 0, 6, 3, 35}});
  check(
      makeFlatVector<bool>({true}),
      BOOLEAN(),
      {"00000000000000000100000000000000", 1465514398, {0, 1, 5, 14, 30}});
  check(
      makeFlatVector<int32_t>({19000}, DATE()),
      DATE(),
      {"0000000000000000384a000000000000", -1241043695, {0, 2, 3, 15, 111}});
}

TEST_F(PaimonBinaryRowTest, floatingPoint) {
  check(
      makeFlatVector<float>({1.5f}),
      REAL(),
      {"00000000000000000000c03f00000000", -173842779, {0, 0, 5, 11, 91}});
  check(
      makeFlatVector<double>({-2.25}),
      DOUBLE(),
      {"000000000000000000000000000002c0", -413435051, {0, 2, 1, 11, 43}});
}

TEST_F(PaimonBinaryRowTest, strings) {
  check(
      makeFlatVector<std::string>({"abc"}),
      VARCHAR(),
      {"00000000000000006162630000000083", -101922419, {0, 2, 4, 3, 115}});
  check(
      makeFlatVector<std::string>({"abcdefg"}),
      VARCHAR(),
      {"00000000000000006162636465666787", -1431907323, {0, 0, 0, 11, 123}});
  check(
      makeFlatVector<std::string>({"hello paimon bucket"}),
      VARCHAR(),
      {"0000000000000000130000001000000068656c6c6f207061696d6f6e206275636b65740000000000",
       -1208253949,
       {0, 1, 0, 13, 125}});
  check(
      makeFlatVector<std::string>({"caf\xc3\xa9-\xe6\x97\xa5\xe6\x9c\xac"}),
      VARCHAR(),
      {"00000000000000000c00000010000000636166c3a92de697a5e69cac00000000",
       -1497842785,
       {0, 1, 5, 1, 97}});
}

TEST_F(PaimonBinaryRowTest, charIsPadded) {
  // Presto stores CHAR(5) 'ab' without its trailing spaces; Paimon pads it.
  check(
      makeFlatVector<std::string>({"ab"}),
      VARCHAR(),
      {"00000000000000006162202020000085", -1458748284, {0, 0, 0, 12, 124}},
      6,
      5);
  check(
      makeFlatVector<std::string>({"ab   "}),
      VARCHAR(),
      {"00000000000000006162202020000085", -1458748284, {0, 0, 0, 12, 124}},
      6,
      5);
}

TEST_F(PaimonBinaryRowTest, binaries) {
  check(
      makeFlatVector<std::string>(
          {std::string("\x01\x02\x03", 3)}, VARBINARY()),
      VARBINARY(),
      {"00000000000000000102030000000083", 1066645297, {0, 1, 4, 1, 49}});
  check(
      makeFlatVector<std::string>(
          {std::string("\x01\x02\x03\x04\x05\x06\x07\x08\x09\x0a", 10)},
          VARBINARY()),
      VARBINARY(),
      {"00000000000000000a000000100000000102030405060708090a000000000000",
       835277419,
       {0, 1, 4, 11, 107}});
}

TEST_F(PaimonBinaryRowTest, decimals) {
  check(
      makeFlatVector<int64_t>({1234567}, DECIMAL(10, 2)),
      DECIMAL(10, 2),
      {"000000000000000087d6120000000000", 754928256, {0, 0, 5, 0, 0}});
  check(
      makeFlatVector<int128_t>(
          {HugeInt::parse("-12345678901234567890123456789")}, DECIMAL(38, 10)),
      DECIMAL(38, 10),
      {"00000000000000000c00000010000000d81be4cdb941364e91c67eeb00000000",
       322429197,
       {0, 0, 6, 13, 13}});
  check(
      makeNullableFlatVector<int128_t>({std::nullopt}, DECIMAL(38, 10)),
      DECIMAL(38, 10),
      {"0001000000000000000000001000000000000000000000000000000000000000",
       -1380280760,
       {0, 2, 5, 8, 56}});
}

TEST_F(PaimonBinaryRowTest, timestamps) {
  const Timestamp millis(1700000000, 123'000'000);
  check(
      makeFlatVector<Timestamp>({millis}),
      TIMESTAMP(),
      {"00000000000000007b68e5cf8b010000", -1285420957, {0, 1, 2, 13, 29}},
      3);
  const Timestamp micros(1700000000, 123'456'000);
  check(
      makeFlatVector<Timestamp>({micros}),
      TIMESTAMP(),
      {"000000000000000040f50600100000007b68e5cf8b010000",
       1196670069,
       {0, 0, 0, 5, 117}},
      6);
}

TEST_F(PaimonBinaryRowTest, nulls) {
  check(
      makeNullableFlatVector<int32_t>({std::nullopt}),
      INTEGER(),
      {"00010000000000000000000000000000", -1748325344, {0, 2, 3, 0, 96}});
  check(
      {makeFlatVector<int32_t>({3}),
       makeNullableFlatVector<std::string>({std::nullopt})},
      {{INTEGER()}, {VARCHAR()}},
      {"000200000000000003000000000000000000000000000000",
       2018665652,
       {0, 2, 3, 4, 52}});
}

TEST_F(PaimonBinaryRowTest, multipleFields) {
  check(
      {makeFlatVector<int32_t>({5}), makeFlatVector<std::string>({"x"})},
      {{INTEGER()}, {VARCHAR()}},
      {"000000000000000005000000000000007800000000000081",
       369293497,
       {0, 1, 6, 9, 57}});
  check(
      {makeFlatVector<int64_t>({9}),
       makeFlatVector<std::string>({"a longer string value"})},
      {{BIGINT()}, {VARCHAR()}},
      {"00000000000000000900000000000000150000001800000061206c6f6e67657220737472696e672076616c7565000000",
       -1147101877,
       {0, 1, 5, 5, 53}});
  std::vector<VectorPtr> nine;
  std::vector<PaimonRowField> nineFields;
  for (int32_t i = 1; i <= 9; ++i) {
    nine.push_back(makeFlatVector<int32_t>({i}));
    nineFields.push_back({INTEGER()});
  }
  check(
      nine,
      nineFields,
      {"0000000000000000010000000000000002000000000000000300000000000000040000000000000005000000000000000600000000000000070000000000000008000000000000000900000000000000",
       1107406473,
       {0, 0, 5, 9, 9}});
}

TEST_F(PaimonBinaryRowTest, nullBitsSpanWords) {
  // 60 fields and the header need 68 bits: two words of null bits.
  std::vector<VectorPtr> columns;
  std::vector<PaimonRowField> fields;
  for (int32_t i = 0; i < 59; ++i) {
    columns.push_back(makeFlatVector<int32_t>({i}));
    fields.push_back({INTEGER()});
  }
  columns.push_back(makeNullableFlatVector<int32_t>({std::nullopt}));
  fields.push_back({INTEGER()});
  std::string expected = "00000000000000000800000000000000";
  for (int32_t i = 0; i < 59; ++i) {
    expected += fmt::format("{:02x}00000000000000", i);
  }
  expected += "0000000000000000";
  check(columns, fields, {expected, 1243544721, {0, 0, 6, 1, 17}});
}

TEST_F(PaimonBinaryRowTest, unsupportedType) {
  VELOX_ASSERT_USER_THROW(
      PaimonBinaryRowWriter({{ARRAY(INTEGER())}}),
      "Unsupported type of a Paimon key field: ARRAY<INTEGER>");
}

TEST_F(PaimonBinaryRowTest, hashByWordsNeedsWholeWords) {
  VELOX_ASSERT_THROW(hashByWords("abc"), "BinaryRow size must be whole words");
}

} // namespace
} // namespace facebook::velox::connector::paimon
