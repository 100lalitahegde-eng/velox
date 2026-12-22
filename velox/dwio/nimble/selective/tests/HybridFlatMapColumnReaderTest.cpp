/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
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

#include "velox/dwio/nimble/selective/SelectiveNimbleReader.h"

#include "velox/common/file/File.h"
#include "velox/common/io/IoStatistics.h"
#include "velox/common/testutil/TestValue.h"
#include "velox/dwio/common/Mutation.h"
#include "velox/dwio/nimble/common/HybridFlatMap.h"
#include "velox/dwio/nimble/common/SchemaUtils.h"
#include "velox/dwio/nimble/common/tests/GTestUtils.h"
#include "velox/dwio/nimble/common/tests/NimbleFileWriter.h"
#include "velox/dwio/nimble/reader/BatchReader.h"
#include "velox/dwio/nimble/tests/HybridFlatMapGroup.h"
#include "velox/vector/LazyVector.h"
#include "velox/vector/SelectivityVector.h"
#include "velox/vector/VectorEncoding.h"
#include "velox/vector/tests/utils/VectorTestBase.h"

#include <algorithm>
#include <functional>
#include <limits>
#include <random>

#include <fmt/format.h>
#include <folly/Random.h>
#include <gtest/gtest.h>

namespace facebook::nimble {
namespace {

using namespace facebook::velox;

// Builds a scan spec over 'rowType' carrying a map-key filter on 'column',
// the shape a query engine produces for subfield (map key) pruning.
std::shared_ptr<common::ScanSpec> makeKeyFilterScanSpec(
    const TypePtr& rowType,
    std::unique_ptr<common::Filter> keyFilter,
    const std::string& column = "c0") {
  auto scanSpec = std::make_shared<common::ScanSpec>("root");
  scanSpec->addAllChildFields(*rowType);
  scanSpec->childByName(column)
      ->childByName(common::ScanSpec::kMapKeysFieldName)
      ->setFilter(std::move(keyFilter));
  return scanSpec;
}

// Builds a scan spec over 'rowType' that reads the map 'column' as the struct
// that 'rowType' gives it, with one field spec per struct field.
std::shared_ptr<common::ScanSpec> makeStructScanSpec(
    const TypePtr& rowType,
    const std::string& column = "c0") {
  auto scanSpec = std::make_shared<common::ScanSpec>("root");
  scanSpec->addAllChildFields(*rowType);
  scanSpec->childByName(column)->setFlatMapAsStruct(true);
  return scanSpec;
}

struct HybridFlatMapColumnReaderTestParam {
  bool skipConstantFlatMapInMapStreams;
  // Puts every key in the Default group instead of a grouping with explicit
  // groups.
  bool defaultOnlyGrouping;
  // How each stripe records its Default keys.
  HybridFlatMap::KeyPresenceMode keyPresenceMode;
};

std::string testName(const HybridFlatMapColumnReaderTestParam& param) {
  return fmt::format(
      "{}_{}",
      param.defaultOnlyGrouping ? "defaultOnly" : "explicitGroups",
      toString(param.keyPresenceMode));
}

using MapRow =
    std::optional<std::vector<std::pair<int64_t, std::optional<int64_t>>>>;

// A field of a map read as a struct: its name, and the key it reads, or
// std::nullopt when the name names no key.
using StructField = std::pair<std::string, std::optional<int64_t>>;

// Returns 'numRows' maps over 'keys'. A non-null, non-empty map in row 'r'
// holds key 'k' unless (r + k) % 4 is 0, with value r * 100 + k, or null when
// (r + k) % 13 is 0.
std::vector<MapRow> makeMapRows(
    vector_size_t numRows,
    const std::vector<int64_t>& keys,
    const std::function<bool(vector_size_t)>& isNullAt,
    const std::function<bool(vector_size_t)>& isEmptyAt) {
  std::vector<MapRow> rows;
  rows.reserve(numRows);
  for (vector_size_t row = 0; row < numRows; ++row) {
    if (isNullAt(row)) {
      rows.emplace_back(std::nullopt);
      continue;
    }
    std::vector<std::pair<int64_t, std::optional<int64_t>>> entries;
    if (!isEmptyAt(row)) {
      for (auto key : keys) {
        if ((row + key) % 4 == 0) {
          continue;
        }
        entries.emplace_back(
            key,
            (row + key) % 13 == 0 ? std::nullopt
                                  : std::optional<int64_t>(row * 100 + key));
      }
    }
    rows.emplace_back(std::move(entries));
  }
  return rows;
}

// One fuzzed map: null, or its entries as (key index, value) pairs. The key
// index picks a key from the fuzzed column's key list.
using FuzzMapRow =
    std::optional<std::vector<std::pair<size_t, std::optional<int64_t>>>>;

// A field of a fuzzed struct read: its name, and the index of the key it reads
// in the fuzzed column's key list, or std::nullopt when it reads no key.
using FuzzStructField = std::pair<std::string, std::optional<size_t>>;

// Returns 'numRows' fuzzed maps over 'numKeys' keys. A map is null or empty
// with probability 1/10 each. Otherwise it holds each key with a probability
// drawn per key for the call, so some keys are rare or absent, and each value
// is null with probability 1/10.
std::vector<FuzzMapRow>
makeFuzzMapRows(vector_size_t numRows, size_t numKeys, std::mt19937& rng) {
  std::uniform_real_distribution<double> uniform{0.0, 1.0};
  std::vector<double> keyProbabilities(numKeys);
  for (auto& probability : keyProbabilities) {
    probability = uniform(rng);
  }
  std::vector<FuzzMapRow> rows;
  rows.reserve(numRows);
  for (vector_size_t row = 0; row < numRows; ++row) {
    if (uniform(rng) < 0.1) {
      rows.emplace_back(std::nullopt);
      continue;
    }
    auto& entries = rows.emplace_back(std::in_place).value();
    if (uniform(rng) < 0.1) {
      continue;
    }
    for (size_t key = 0; key < numKeys; ++key) {
      if (uniform(rng) >= keyProbabilities[key]) {
        continue;
      }
      entries.emplace_back(
          key,
          uniform(rng) < 0.1
              ? std::nullopt
              : std::optional<int64_t>(static_cast<int64_t>(rng() % 1'000)));
    }
  }
  return rows;
}

// Tests for HybridFlatMapColumnReader. Each test runs with explicit groups and
// with every key in the Default group, each with a key-presence bitmap and
// with a Default key list.
class HybridFlatMapColumnReaderTest
    : public ::testing::TestWithParam<HybridFlatMapColumnReaderTestParam>,
      public velox::test::VectorTestBase {
 protected:
  static void SetUpTestCase() {
    memory::MemoryManager::testingSetInstance(
        velox::memory::MemoryManager::Options{});
    registerSelectiveNimbleReaderFactory();
    common::testutil::TestValue::enable();
  }

  static void TearDownTestCase() {
    common::testutil::TestValue::disable();
    unregisterSelectiveNimbleReaderFactory();
  }

  memory::MemoryPool* rootPool() {
    return rootPool_.get();
  }

  struct Readers {
    std::unique_ptr<dwio::common::Reader> reader;
    std::unique_ptr<dwio::common::RowReader> rowReader;
  };

  // Returns writer options that write 'mapColumns' as Hybrid FlatMaps. The
  // explicit groups hold keys that many tests write, other keys go to
  // Default, and no test writes key -1, so every stripe also has an explicit
  // group without data.
  WriterOptions hybridFlatMapWriterOptions(
      const velox::RowType& type,
      const std::vector<std::string>& mapColumns) const {
    WriterOptions writerOptions;
    writerOptions.skipConstantFlatMapInMapStreams =
        GetParam().skipConstantFlatMapInMapStreams;
    for (const auto& column : mapColumns) {
      const auto keyKind =
          hybridFlatMapKeyKind(*type.findChild(column)->childAt(0));
      writerOptions.hybridFlatMapColumns.emplace(
          column,
          test::makeHybridFlatMap(
              keyKind,
              GetParam().defaultOnlyGrouping
                  ? std::vector<std::vector<std::string>>{}
                  : std::vector<std::vector<
                        std::string>>{{"-1"}, {"1", "5"}, {"2", "3"}},
              GetParam().keyPresenceMode));
    }
    return writerOptions;
  }

  std::string writeHybridFlatMapFile(
      const VectorPtr& input,
      const std::string& column = "c0") {
    return test::createNimbleFile(
        *rootPool(),
        input,
        hybridFlatMapWriterOptions(*asRowType(input->type()), {column}));
  }

  // Writes one stripe per vector, so later stripes can hold key sets that
  // differ from the first.
  std::string writeMultiStripeHybridFlatMapFile(
      const std::vector<VectorPtr>& stripes,
      const std::string& column = "c0") {
    return test::createNimbleFile(
        *rootPool(),
        stripes,
        hybridFlatMapWriterOptions(
            *asRowType(stripes.front()->type()), {column}));
  }

  // Uses the type of 'expected' as the requested type.
  Readers makeReaders(
      const RowVectorPtr& expected,
      const std::string& file,
      const std::shared_ptr<common::ScanSpec>& scanSpec,
      bool preserveFlatMapsInMemory = false,
      bool lazyColumnIo = false) {
    auto readFile = std::make_shared<InMemoryReadFile>(file);
    auto factory =
        dwio::common::getReaderFactory(dwio::common::FileFormat::NIMBLE);
    dwio::common::ReaderOptions options(pool(), scanSpec);
    options.setDataIoStats(dataIoStats_);
    options.setMetadataIoStats(metadataIoStats_);
    Readers readers;
    readers.reader = factory->createReader(
        std::make_unique<dwio::common::BufferedInput>(
            readFile, FileIoContext{.pool = pool()}),
        options);
    dwio::common::RowReaderOptions rowOptions;
    rowOptions.setRequestedType(asRowType(expected->type()));
    rowOptions.setPreserveFlatMapsInMemory(preserveFlatMapsInMemory);
    rowOptions.setLazyColumnIo(lazyColumnIo);
    readers.rowReader = readers.reader->createRowReader(rowOptions);
    return readers;
  }

  // Reads every batch of 'batchSize' rows and checks that the rows match
  // 'expected'.
  void validate(
      const RowVector& expected,
      int batchSize,
      dwio::common::RowReader& rowReader) {
    auto result = BaseVector::create(asRowType(expected.type()), 0, pool());
    vector_size_t numScanned{0};
    vector_size_t offset{0};
    while (numScanned < expected.size()) {
      numScanned +=
          static_cast<vector_size_t>(rowReader.next(batchSize, result));
      result->validate();
      for (vector_size_t i = 0; i < result->size(); ++i) {
        ASSERT_TRUE(equalRow(
            *result->asUnchecked<RowVector>(), i, expected, offset + i));
      }
      offset += result->size();
    }
    ASSERT_EQ(numScanned, expected.size());
    ASSERT_EQ(rowReader.next(1, result), 0);
  }

  // Returns whether row 'row' of 'result' equals row 'expectedRow' of
  // 'expected'. Also compares the fields of each struct column, because a row
  // compare stops at a null row, where a map read as a struct has null fields.
  static ::testing::AssertionResult equalRow(
      const RowVector& result,
      vector_size_t row,
      const RowVector& expected,
      vector_size_t expectedRow) {
    if (!result.equalValueAt(&expected, row, expectedRow)) {
      return ::testing::AssertionFailure()
          << "Mismatch at row " << expectedRow << ": expected "
          << expected.toString(expectedRow) << " got " << result.toString(row);
    }
    for (column_index_t column = 0; column < expected.childrenSize();
         ++column) {
      const auto* expectedFields = expected.childAt(column)->as<RowVector>();
      if (expectedFields == nullptr) {
        continue;
      }
      const auto& resultStruct = result.childAt(column);
      const auto* resultFields =
          resultStruct->wrappedVector()->asChecked<RowVector>();
      const auto resultRow = resultStruct->wrappedIndex(row);
      for (column_index_t field = 0; field < expectedFields->childrenSize();
           ++field) {
        const auto& expectedField = expectedFields->childAt(field);
        const auto& resultField = resultFields->childAt(field);
        if (!resultField->equalValueAt(
                expectedField.get(), resultRow, expectedRow)) {
          return ::testing::AssertionFailure()
              << "Mismatch at row " << expectedRow << " in field "
              << expectedFields->type()->asRow().nameOf(field) << ": expected "
              << expectedField->toString(expectedRow) << " got "
              << resultField->toString(resultRow);
        }
      }
    }
    return ::testing::AssertionSuccess();
  }

  // Returns 'values' as ARRAY(BIGINT) values: a null array for a null value,
  // otherwise value % 4 elements, with value * 10 + i at index i.
  VectorPtr makeArrayValues(const std::vector<std::optional<int64_t>>& values) {
    // Passes 'isNullAt' only when some array is null, because VectorMaker
    // allocates a nulls buffer whenever 'isNullAt' is set. Batches without a
    // null array then reach the writer without a nulls buffer, like scalar
    // values from makeNullableFlatVector().
    std::function<bool(vector_size_t)> isNullAt;
    if (std::any_of(values.begin(), values.end(), [](const auto& value) {
          return !value.has_value();
        })) {
      isNullAt = [&](vector_size_t i) { return !values[i].has_value(); };
    }
    return makeArrayVector<int64_t>(
        static_cast<vector_size_t>(values.size()),
        [&](vector_size_t i) {
          return static_cast<vector_size_t>(*values[i] % 4);
        },
        [&](vector_size_t i, vector_size_t element) {
          return *values[i] * 10 + element;
        },
        isNullAt);
  }

  // Returns 'maps' read as a struct with 'fields', each a name and the key it
  // reads, or std::nullopt. A field holds the values of its key, and is null
  // where the map is null or lacks the key. The struct is null where the map
  // is null. With 'arrayValues', the fields hold the arrays that
  // makeArrayValues() makes of the values.
  template <typename Key>
  VectorPtr makeStructVector(
      const std::vector<std::optional<
          std::vector<std::pair<Key, std::optional<int64_t>>>>>& maps,
      const std::vector<std::pair<std::string, std::optional<Key>>>& fields,
      bool arrayValues) {
    const auto numRows = static_cast<vector_size_t>(maps.size());
    std::vector<std::string> names;
    std::vector<VectorPtr> children;
    for (const auto& [name, key] : fields) {
      std::vector<std::optional<int64_t>> values(numRows);
      for (vector_size_t row = 0; row < numRows; ++row) {
        if (!maps[row].has_value() || !key.has_value()) {
          continue;
        }
        for (const auto& [entryKey, value] : *maps[row]) {
          if (entryKey == *key) {
            values[row] = value;
          }
        }
      }
      names.push_back(name);
      children.push_back(
          arrayValues ? makeArrayValues(values)
                      : makeNullableFlatVector<int64_t>(values));
    }
    return makeRowVector(names, children, [&](vector_size_t row) {
      return !maps[row].has_value();
    });
  }

  // Returns 'rows' over 'keys' as a MAP(K, BIGINT), or with 'arrayValues' as a
  // MAP(K, ARRAY(BIGINT)) whose arrays hold value % 4 elements.
  template <typename K>
  VectorPtr makeFuzzMapVector(
      const std::vector<FuzzMapRow>& rows,
      const std::vector<K>& keys,
      bool arrayValues) {
    std::vector<vector_size_t> offsets;
    std::vector<vector_size_t> nullRows;
    std::vector<K> mapKeys;
    std::vector<std::optional<int64_t>> values;
    for (vector_size_t row = 0; row < static_cast<vector_size_t>(rows.size());
         ++row) {
      offsets.push_back(static_cast<vector_size_t>(mapKeys.size()));
      if (!rows[row].has_value()) {
        nullRows.push_back(row);
        continue;
      }
      for (const auto& [key, value] : *rows[row]) {
        mapKeys.push_back(keys[key]);
        values.push_back(value);
      }
    }
    if (!arrayValues) {
      return makeMapVector(
          offsets,
          makeFlatVector<K>(mapKeys),
          makeNullableFlatVector<int64_t>(values),
          nullRows);
    }
    return makeMapVector(
        offsets, makeFlatVector<K>(mapKeys), makeArrayValues(values), nullRows);
  }

  // Returns a keys filter that passes exactly 'values'.
  template <typename K>
  static std::unique_ptr<common::Filter> makeKeyValuesFilter(
      const std::vector<K>& values) {
    if constexpr (std::is_same_v<K, std::string>) {
      return std::make_unique<common::BytesValues>(values, false);
    } else {
      return common::createBigintValues(
          std::vector<int64_t>(values.begin(), values.end()), false);
    }
  }

  // Checks that the batch reader reads 'written' back from 'file'.
  void verifyBatchReader(const RowVector& written, const std::string& file) {
    InMemoryReadFile readFile{file};
    BatchReader reader{&readFile, *pool()};
    VectorPtr result;
    vector_size_t offset{0};
    while (reader.next(37, result)) {
      for (vector_size_t i = 0; i < result->size(); ++i) {
        ASSERT_LT(offset + i, written.size());
        ASSERT_TRUE(result->equalValueAt(&written, i, offset + i))
            << "Batch reader mismatch at row " << offset + i << ": expected "
            << written.toString(offset + i) << " got " << result->toString(i);
      }
      offset += result->size();
    }
    EXPECT_EQ(offset, written.size());
  }

  // Returns the fields of a fuzzed struct read over 'keys', in random order:
  // some of the keys, one of 'absentKeys', and for integer keys a
  // non-canonical name of a key, which names no key. For INTEGER keys it also
  // adds "4294967297", 2^32 + 1, which is out of their range and names no key.
  // A parse that narrows an int64_t would read it as key 1.
  template <typename K>
  static std::vector<FuzzStructField> makeFuzzStructFields(
      const std::vector<K>& keys,
      const std::vector<K>& absentKeys,
      std::mt19937& rng) {
    const auto nameOf = [](const K& key) {
      if constexpr (std::is_same_v<K, std::string>) {
        return key;
      } else {
        return std::to_string(key);
      }
    };
    std::vector<FuzzStructField> fields;
    for (size_t key = 0; key < keys.size(); ++key) {
      if (rng() % 2 == 0) {
        fields.emplace_back(nameOf(keys[key]), key);
      }
    }
    fields.emplace_back(
        nameOf(absentKeys[rng() % absentKeys.size()]), std::nullopt);
    if constexpr (!std::is_same_v<K, std::string>) {
      fields.emplace_back(
          "0" + nameOf(keys[rng() % keys.size()]), std::nullopt);
    }
    if constexpr (std::is_same_v<K, int32_t>) {
      fields.emplace_back("4294967297", std::nullopt);
    }
    std::shuffle(fields.begin(), fields.end(), rng);
    return fields;
  }

  // Writes fuzzed maps over 'keys' in several write batches of random size,
  // each its own stripe. Then reads the file with random key, map null and id
  // filters, batch sizes and read options. Key filters list some of 'keys' and
  // one of 'absentKeys', which no row holds. Some reads read the maps as
  // structs, whose fields are some of 'keys', one of 'absentKeys' and names
  // that name no key.
  template <typename K>
  void fuzzReads(
      const std::vector<K>& keys,
      const std::vector<K>& absentKeys,
      std::mt19937& rng) {
    const bool arrayValues = rng() % 2 == 0;
    std::vector<FuzzMapRow> rows;
    std::vector<VectorPtr> batches;
    const auto numBatches = 2 + rng() % 5;
    for (size_t batch = 0; batch < numBatches; ++batch) {
      const auto numRows = static_cast<vector_size_t>(1 + rng() % 80);
      const auto firstRow = static_cast<int64_t>(rows.size());
      auto batchRows = makeFuzzMapRows(numRows, keys.size(), rng);
      batches.push_back(makeRowVector({
          makeFuzzMapVector(batchRows, keys, arrayValues),
          makeFlatVector<int64_t>(
              numRows, [&](auto row) { return firstRow + row; }),
      }));
      rows.insert(rows.end(), batchRows.begin(), batchRows.end());
    }
    const auto& rowType = asRowType(batches.front()->type());
    auto writerOptions = hybridFlatMapWriterOptions(*rowType, {"c0"});
    const bool chunked = rng() % 2 == 0;
    if (chunked) {
      writerOptions.minStreamChunkRawSize = 1;
      writerOptions.maxStreamChunkRawSize = 64;
    }
    SCOPED_TRACE(
        fmt::format(
            "arrayValues {}, chunked {}, rows {}",
            arrayValues,
            chunked,
            rows.size()));
    const auto file =
        test::createNimbleFile(*rootPool(), batches, writerOptions);

    const auto written = makeRowVector({
        makeFuzzMapVector(rows, keys, arrayValues),
        makeFlatIdentityVector<int64_t>(
            static_cast<vector_size_t>(rows.size())),
    });
    verifyBatchReader(*written, file);

    constexpr int kNumReads{4};
    for (int read = 0; read < kNumReads; ++read) {
      SCOPED_TRACE(fmt::format("read {}", read));

      // A struct read has no keys filter.
      const bool asStruct = rng() % 3 == 0;
      std::vector<FuzzStructField> fields;
      if (asStruct) {
        fields = makeFuzzStructFields(keys, absentKeys, rng);
      }
      std::vector<bool> keepKey(keys.size(), true);
      std::unique_ptr<common::Filter> keyFilter;
      const auto keyFilterKind = asStruct ? 0 : rng() % 3;
      if (keyFilterKind == 1 ||
          (keyFilterKind == 2 && std::is_same_v<K, std::string>)) {
        std::vector<K> values{absentKeys[rng() % absentKeys.size()]};
        for (size_t key = 0; key < keys.size(); ++key) {
          keepKey[key] = rng() % 2 == 0;
          if (keepKey[key]) {
            values.push_back(keys[key]);
          }
        }
        keyFilter = makeKeyValuesFilter(values);
      } else if (keyFilterKind == 2) {
        if constexpr (!std::is_same_v<K, std::string>) {
          auto lower = keys[rng() % keys.size()];
          auto upper = keys[rng() % keys.size()];
          if (lower > upper) {
            std::swap(lower, upper);
          }
          for (size_t key = 0; key < keys.size(); ++key) {
            keepKey[key] = lower <= keys[key] && keys[key] <= upper;
          }
          keyFilter =
              std::make_unique<common::BigintRange>(lower, upper, false);
        }
      }
      const auto mapNullFilter = rng() % 3;
      const bool filterIds = rng() % 2 == 0;
      std::vector<bool> keepId(rows.size(), true);
      std::vector<int64_t> passingIds;
      if (filterIds) {
        for (size_t row = 0; row < rows.size(); ++row) {
          keepId[row] = rng() % 2 == 0;
          if (keepId[row]) {
            passingIds.push_back(static_cast<int64_t>(row));
          }
        }
      }
      const bool preserveFlatMapsInMemory = rng() % 2 == 0;
      const bool lazyColumnIo = rng() % 2 == 0;
      const auto batchSize = static_cast<int>(1 + rng() % 64);
      SCOPED_TRACE(
          fmt::format(
              "asStruct {}, keyFilter {}, mapNullFilter {}, filterIds {}, "
              "preserveFlatMapsInMemory {}, lazyColumnIo {}, batchSize {}",
              asStruct,
              keyFilter == nullptr ? "none" : keyFilter->toString(),
              mapNullFilter,
              filterIds,
              preserveFlatMapsInMemory,
              lazyColumnIo,
              batchSize));

      auto prunedRows = rows;
      for (auto& map : prunedRows) {
        if (map.has_value()) {
          std::erase_if(
              *map, [&](const auto& entry) { return !keepKey[entry.first]; });
        }
      }
      const auto expected = makeRowVector({
          asStruct ? makeStructVector(rows, fields, arrayValues)
                   : makeFuzzMapVector(prunedRows, keys, arrayValues),
          written->childAt(1),
      });
      const auto passes = [&](vector_size_t row) {
        const bool isNull = !rows[row].has_value();
        return keepId[row] && (mapNullFilter != 1 || isNull) &&
            (mapNullFilter != 2 || !isNull);
      };

      // Leaves the map keys unfiltered when 'keyFilter' is null.
      auto scanSpec = asStruct
          ? makeStructScanSpec(expected->type())
          : makeKeyFilterScanSpec(rowType, std::move(keyFilter));
      if (mapNullFilter == 1) {
        scanSpec->childByName("c0")->setFilter(
            std::make_unique<common::IsNull>());
      } else if (mapNullFilter == 2) {
        scanSpec->childByName("c0")->setFilter(
            std::make_unique<common::IsNotNull>());
      }
      if (filterIds) {
        scanSpec->childByName("c1")->setFilter(
            common::createBigintValues(passingIds, false));
      }
      auto readers = makeReaders(
          written, file, scanSpec, preserveFlatMapsInMemory, lazyColumnIo);
      validateFiltered(*expected, batchSize, passes, *readers.rowReader);
    }
  }

  // Reads every batch and checks that the returned rows are the rows of
  // 'input' for which 'keep' is true, in order.
  void validateFiltered(
      const RowVector& input,
      int batchSize,
      const std::function<bool(vector_size_t)>& keep,
      dwio::common::RowReader& rowReader) {
    auto result = BaseVector::create(asRowType(input.type()), 0, pool());
    vector_size_t inputRow = 0;
    while (rowReader.next(batchSize, result) > 0) {
      result->validate();
      for (vector_size_t i = 0; i < result->size(); ++i) {
        while (inputRow < input.size() && !keep(inputRow)) {
          ++inputRow;
        }
        ASSERT_LT(inputRow, input.size());
        ASSERT_TRUE(
            equalRow(*result->asUnchecked<RowVector>(), i, input, inputRow));
        ++inputRow;
      }
    }
    for (; inputRow < input.size(); ++inputRow) {
      ASSERT_FALSE(keep(inputRow)) << "Missing row " << inputRow;
    }
  }

  const std::shared_ptr<io::IoStatistics> dataIoStats_{
      std::make_shared<io::IoStatistics>()};
  const std::shared_ptr<io::IoStatistics> metadataIoStats_{
      std::make_shared<io::IoStatistics>()};
};

// Stripes whose maps are all empty have no streams for the column, stripes
// whose maps are all null have only the nulls stream, and explicit groups
// can be absent from a stripe and present in a later one. Default keys that
// do not fit inline in a StringView are first seen in different stripes.
TEST_P(HybridFlatMapColumnReaderTest, emptyAndNullStripes) {
  using StringMapRow =
      std::optional<std::vector<std::pair<StringView, std::optional<int64_t>>>>;
  const StringMapRow emptyMap{std::in_place};
  const std::vector<std::vector<StringMapRow>> stripeRows{
      {emptyMap, emptyMap, emptyMap},
      {std::nullopt, std::nullopt},
      {
          StringMapRow{{{"1", 10}, {"default_key_seven", 70}}},
          std::nullopt,
          emptyMap,
          StringMapRow{{{"2", 20}, {"default_key_nine", 90}}},
      },
      {
          StringMapRow{{{"default_key_seven", 71}}},
          StringMapRow{{{"default_key_eleven", 111}}},
          std::nullopt,
      },
      {
          StringMapRow{{{"1", 14}, {"5", 54}}},
          emptyMap,
          StringMapRow{{{"default_key_thirteen", 134}, {"3", 34}}},
      },
  };
  std::vector<VectorPtr> stripes;
  std::vector<StringMapRow> allRows;
  std::vector<StringMapRow> prunedRows;
  for (const auto& rows : stripeRows) {
    stripes.push_back(
        makeRowVector({makeNullableMapVector<StringView, int64_t>(rows)}));
    for (const auto& row : rows) {
      allRows.push_back(row);
      prunedRows.push_back(
          row.has_value() ? StringMapRow{std::in_place} : std::nullopt);
    }
  }
  auto file = writeMultiStripeHybridFlatMapFile(stripes);

  {
    SCOPED_TRACE("all keys");
    auto expected =
        makeRowVector({makeNullableMapVector<StringView, int64_t>(allRows)});
    auto scanSpec = std::make_shared<common::ScanSpec>("root");
    scanSpec->addAllChildFields(*expected->type());

    // The keys must stay valid after the readers and the file schema are gone.
    std::vector<VectorPtr> batches;
    {
      auto readers = makeReaders(expected, file, scanSpec);
      auto batch = BaseVector::create(expected->type(), 0, pool());
      while (readers.rowReader->next(2, batch) > 0) {
        batch->loadedVector();
        batches.push_back(std::move(batch));
        batch = BaseVector::create(expected->type(), 0, pool());
      }
    }
    vector_size_t offset = 0;
    for (const auto& batch : batches) {
      velox::test::assertEqualVectors(
          expected->slice(offset, batch->size()), batch);
      offset += batch->size();
    }
    EXPECT_EQ(offset, expected->size());
  }
  {
    SCOPED_TRACE("no key passes the filter");
    auto expected =
        makeRowVector({makeNullableMapVector<StringView, int64_t>(prunedRows)});
    auto scanSpec = makeKeyFilterScanSpec(
        expected->type(),
        std::make_unique<common::BytesValues>(
            std::vector<std::string>{"no_such_key"}, false));
    auto readers = makeReaders(expected, file, scanSpec);
    validate(*expected, /*batchSize=*/2, *readers.rowReader);
  }
}

// Null values under present keys. A group whose values are all null in a
// stripe has no value streams there. ROW values can be null, and a non-null
// ROW value whose fields are all null reads back as written.
TEST_P(HybridFlatMapColumnReaderTest, nullValues) {
  {
    SCOPED_TRACE("scalar values");
    // In the grouping with explicit groups, group {2, 3} holds only null values
    // in the first stripe. In both groupings, Default holds only null values in
    // the second stripe.
    const MapRow emptyMap{std::in_place};
    const std::vector<std::vector<MapRow>> stripeRows{
        {
            MapRow{{{1, std::nullopt}, {7, 70}}},
            MapRow{{{2, std::nullopt}, {3, std::nullopt}}},
            std::nullopt,
            MapRow{{{5, 50}, {2, std::nullopt}}},
            emptyMap,
        },
        {
            MapRow{{{7, std::nullopt}}},
            MapRow{{{9, std::nullopt}}},
        },
    };
    std::vector<VectorPtr> stripes;
    std::vector<MapRow> allRows;
    for (const auto& rows : stripeRows) {
      stripes.push_back(
          makeRowVector({makeNullableMapVector<int64_t, int64_t>(rows)}));
      allRows.insert(allRows.end(), rows.begin(), rows.end());
    }
    auto file = writeMultiStripeHybridFlatMapFile(stripes);
    auto expected =
        makeRowVector({makeNullableMapVector<int64_t, int64_t>(allRows)});
    auto scanSpec = std::make_shared<common::ScanSpec>("root");
    scanSpec->addAllChildFields(*expected->type());
    auto readers = makeReaders(expected, file, scanSpec);
    validate(*expected, /*batchSize=*/3, *readers.rowReader);
  }
  {
    SCOPED_TRACE("ROW values");
    // Rows: {1: null, 7: {70}}, {1: {10}, 2: {20}, 3: {null}}, null,
    // {7: null}. Every present group keeps a non-null leaf value.
    auto values = makeRowVector(
        {"val"},
        {makeNullableFlatVector<int64_t>(
            {std::nullopt, 70, 10, 20, std::nullopt, std::nullopt})},
        [](auto row) { return row == 0 || row == 5; });
    auto map = std::make_shared<MapVector>(
        pool(),
        MAP(INTEGER(), ROW("val", BIGINT())),
        makeNulls(4, [](auto row) { return row == 2; }),
        4,
        makeIndices({0, 2, 5, 5}),
        makeIndices({2, 3, 0, 1}),
        makeFlatVector<int32_t>({1, 7, 1, 2, 3, 7}),
        values);
    auto input = makeRowVector({map});
    auto file = writeHybridFlatMapFile(input);
    auto scanSpec = std::make_shared<common::ScanSpec>("root");
    scanSpec->addAllChildFields(*input->type());
    auto readers = makeReaders(input, file, scanSpec);
    validate(*input, /*batchSize=*/10, *readers.rowReader);
  }
  {
    SCOPED_TRACE("ROW values with only null fields");
    // Rows: {1: {val: null, nested: {d: null}}}, {}.
    auto input = makeRowVector({makeMapVector(
        {0, 1},
        makeFlatVector<int32_t>({1}),
        makeRowVector(
            {"val", "nested"},
            {makeNullableFlatVector<int64_t>({std::nullopt}),
             makeRowVector(
                 {"d"}, {makeNullableFlatVector<int64_t>({std::nullopt})})}))});
    auto file = writeHybridFlatMapFile(input);
    auto scanSpec = std::make_shared<common::ScanSpec>("root");
    scanSpec->addAllChildFields(*input->type());
    auto readers = makeReaders(input, file, scanSpec);
    validate(*input, /*batchSize=*/10, *readers.rowReader);
  }
  {
    SCOPED_TRACE("ROW values with a pruned ROW field");
    // Rows: {1: {val: 10, nested: {d: 1}}, 2: {val: 20, nested: {d: 2}}}. With
    // explicit groups, keys 1 and 2 are in different groups. The scan spec
    // prunes `nested`, so it reads back as null.
    const auto makeInput = [&](const std::function<bool(vector_size_t)>&
                                   nestedIsNull) {
      return makeRowVector({makeMapVector(
          {0},
          makeFlatVector<int32_t>({1, 2}),
          makeRowVector(
              {"val", "nested"},
              {makeFlatVector<int64_t>({10, 20}),
               makeRowVector(
                   {"d"}, {makeFlatVector<int64_t>({1, 2})}, nestedIsNull)}))});
    };
    auto input = makeInput([](auto /*row*/) { return false; });
    auto expected = makeInput([](auto /*row*/) { return true; });
    auto file = writeHybridFlatMapFile(input);
    auto scanSpec = std::make_shared<common::ScanSpec>("root");
    scanSpec->addAllChildFields(*input->type());
    const auto& valueType = input->type()->childAt(0)->childAt(1);
    scanSpec->childByName("c0")
        ->childByName(common::ScanSpec::kMapValuesFieldName)
        ->childByName("nested")
        ->setConstantValue(
            BaseVector::createNullConstant(valueType->childAt(1), 1, pool()));
    auto readers = makeReaders(input, file, scanSpec);
    validate(*expected, /*batchSize=*/10, *readers.rowReader);
  }
}

// Map IS NULL and IS NOT NULL filters. When another filter drops a whole
// batch after the map column was read, the next batch must still find the
// right values. When only another column has a filter, the map column skips
// the rows that filter drops.
TEST_P(HybridFlatMapColumnReaderTest, mapNullFilters) {
  constexpr vector_size_t kSize = 40;
  const auto isNullAt = [](vector_size_t row) { return row % 4 == 3; };
  auto input = makeRowVector({
      makeNullableMapVector<int64_t, int64_t>(makeMapRows(
          kSize,
          {-1, 1, 2, 3, 5, 7, 9},
          isNullAt,
          [](vector_size_t row) { return row % 5 == 0; })),
      makeFlatIdentityVector<int64_t>(kSize),
  });
  auto file = writeHybridFlatMapFile(input);

  for (const bool isNull : {true, false}) {
    SCOPED_TRACE(isNull ? "IS NULL" : "IS NOT NULL");
    auto scanSpec = std::make_shared<common::ScanSpec>("root");
    scanSpec->addAllChildFields(*input->type());
    if (isNull) {
      scanSpec->childByName("c0")->setFilter(
          std::make_unique<common::IsNull>());
    } else {
      scanSpec->childByName("c0")->setFilter(
          std::make_unique<common::IsNotNull>());
    }
    auto readers = makeReaders(input, file, scanSpec);
    const auto keep = [&](vector_size_t row) {
      return isNullAt(row) == isNull;
    };
    validateFiltered(*input, /*batchSize=*/7, keep, *readers.rowReader);
  }
  {
    SCOPED_TRACE("other filter drops a batch");
    // The map filter sorts before the c1 filter, so c0 reads rows 10-19,
    // including the null maps 11, 15 and 19, and never returns them.
    auto scanSpec = std::make_shared<common::ScanSpec>("root");
    scanSpec->addAllChildFields(*input->type());
    scanSpec->childByName("c0")->setFilter(
        std::make_unique<common::IsNotNull>());
    scanSpec->childByName("c1")->setFilter(
        std::make_unique<common::NegatedBigintRange>(10, 19, false));
    scanSpec->disableStatsBasedFilterReorder();
    auto readers = makeReaders(input, file, scanSpec);
    const auto keep = [&](vector_size_t row) {
      return !isNullAt(row) && (row < 10 || row > 19);
    };
    validateFiltered(*input, /*batchSize=*/10, keep, *readers.rowReader);
  }
  {
    SCOPED_TRACE("filter on another column only");
    // c0 is read after the c1 filter, up to the last row it passes in each
    // batch of 7. Each later read first skips the rest of the previous batch,
    // such as rows 18 to 20, where map 19 is null and map 20 is empty.
    const auto passes = [](vector_size_t row) {
      return row % 4 == 1 || row % 7 == 3;
    };
    std::vector<int64_t> passingIds;
    for (vector_size_t row = 0; row < kSize; ++row) {
      if (passes(row)) {
        passingIds.push_back(row);
      }
    }
    auto scanSpec = std::make_shared<common::ScanSpec>("root");
    scanSpec->addAllChildFields(*input->type());
    scanSpec->childByName("c1")->setFilter(
        common::createBigintValues(passingIds, false));
    auto readers = makeReaders(input, file, scanSpec);
    validateFiltered(*input, /*batchSize=*/7, passes, *readers.rowReader);
  }
  {
    SCOPED_TRACE("other map filters");
    auto scanSpec = std::make_shared<common::ScanSpec>("root");
    scanSpec->addAllChildFields(*input->type());
    scanSpec->childByName("c0")->setFilter(
        std::make_unique<common::BigintRange>(1, 2, false));
    NIMBLE_ASSERT_USER_THROW(
        ([&] {
          auto readers = makeReaders(input, file, scanSpec);
          auto result = BaseVector::create(input->type(), 0, pool());
          readers.rowReader->next(10, result);
        })(),
        "Hybrid FlatMap supports only IS NULL and IS NOT NULL map filters");
  }
}

// Two Hybrid FlatMap columns after a scalar column, loaded lazily at the rows
// the scalar column's filter passes.
TEST_P(HybridFlatMapColumnReaderTest, multipleMapColumns) {
  auto input = makeRowVector({
      makeFlatVector<int64_t>({10, 20, 30, 40, 50}),
      makeMapVector<int32_t, int64_t>({
          {{1, 100}, {2, 200}},
          {{1, 300}},
          {{2, 400}, {3, 500}},
          {{1, 600}, {2, 700}, {3, 800}},
          {},
      }),
      makeMapVector<int32_t, int32_t>({
          {{10, 1}},
          {{20, 2}, {30, 3}},
          {{10, 4}},
          {{20, 5}},
          {{10, 6}, {30, 7}},
      }),
  });
  auto file = test::createNimbleFile(
      *rootPool(),
      input,
      hybridFlatMapWriterOptions(*asRowType(input->type()), {"c1", "c2"}));
  auto scanSpec = std::make_shared<common::ScanSpec>("root");
  scanSpec->addAllChildFields(*input->type());
  scanSpec->childByName("c0")->setFilter(
      std::make_unique<common::BigintRange>(30, 100, false));
  auto readers = makeReaders(
      input,
      file,
      scanSpec,
      /*preserveFlatMapsInMemory=*/false,
      /*lazyColumnIo=*/true);
  VectorPtr result = BaseVector::create(asRowType(input->type()), 0, pool());
  readers.rowReader->next(100, result);
  ASSERT_EQ(result->size(), 3);
  auto expected = makeRowVector({
      makeFlatVector<int64_t>({30, 40, 50}),
      makeMapVector<int32_t, int64_t>({
          {{2, 400}, {3, 500}},
          {{1, 600}, {2, 700}, {3, 800}},
          {},
      }),
      makeMapVector<int32_t, int32_t>({
          {{10, 4}},
          {{20, 5}},
          {{10, 6}, {30, 7}},
      }),
  });
  velox::test::assertEqualVectors(expected, result);
}

// Value and nulls streams split into many chunks, while the key-presence and
// in-map streams stay in one chunk each.
TEST_P(HybridFlatMapColumnReaderTest, chunkedValueStreams) {
  constexpr vector_size_t kSize = 600;
  const auto isNullAt = [](vector_size_t row) { return row % 11 == 0; };
  const auto isEmptyAt = [](vector_size_t row) { return row % 7 == 0; };
  const std::vector<int64_t> keys{1, 2, 3, 5, 7, 9, 11};
  auto input = makeRowVector({makeNullableMapVector<int64_t, int64_t>(
      makeMapRows(kSize, keys, isNullAt, isEmptyAt))});
  auto writerOptions =
      hybridFlatMapWriterOptions(*asRowType(input->type()), {"c0"});
  writerOptions.minStreamChunkRawSize = 1;
  writerOptions.maxStreamChunkRawSize = 256;
  auto file = test::createNimbleFile(*rootPool(), input, writerOptions);

  {
    SCOPED_TRACE("all keys");
    auto scanSpec = std::make_shared<common::ScanSpec>("root");
    scanSpec->addAllChildFields(*input->type());
    auto readers = makeReaders(input, file, scanSpec);
    validate(*input, /*batchSize=*/64, *readers.rowReader);
  }
  {
    SCOPED_TRACE("one key");
    // Key 9 shares its group with keys 7 and 11, so its values start in a
    // later chunk of the value stream.
    auto expected = makeRowVector({makeNullableMapVector<int64_t, int64_t>(
        makeMapRows(kSize, {9}, isNullAt, isEmptyAt))});
    auto scanSpec = makeKeyFilterScanSpec(
        input->type(), std::make_unique<common::BigintRange>(9, 9, false));
    auto readers = makeReaders(expected, file, scanSpec);
    validate(*expected, /*batchSize=*/64, *readers.rowReader);
  }
}

// The dictionaryArrayColumns, slidingWindowArrayColumns and
// deduplicatedMapColumns options of a Hybrid FlatMap column apply to the arrays
// and maps in its values, which read back with and without a keys filter.
TEST_P(HybridFlatMapColumnReaderTest, valuesUseColumnEncodings) {
  const std::vector<vector_size_t> offsets{0, 2, 4};
  const auto keys = makeFlatVector<int32_t>({1, 2, 1, 2, 1, 3});
  const auto arrayInput = makeRowVector({makeMapVector(
      offsets,
      keys,
      makeArrayVector<int64_t>({{1, 2}, {3}, {1, 2}, {3}, {1, 2}, {4, 5}}))});
  const auto mapInput = makeRowVector({makeMapVector(
      offsets,
      keys,
      makeMapVector(
          {0, 1, 2, 3, 4, 5},
          makeFlatVector<int64_t>({10, 20, 10, 20, 10, 30}),
          makeFlatVector<int64_t>({100, 200, 100, 200, 100, 300})))});

  // Key 1 is in every row.
  const std::vector<vector_size_t> keyOneOffsets{0, 1, 2};
  const auto keyOneKeys = makeFlatVector<int32_t>({1, 1, 1});
  const auto keyOneArrays = makeRowVector({makeMapVector(
      keyOneOffsets,
      keyOneKeys,
      makeArrayVector<int64_t>({{1, 2}, {1, 2}, {1, 2}}))});
  const auto keyOneMaps = makeRowVector({makeMapVector(
      keyOneOffsets,
      keyOneKeys,
      makeMapVector(
          {0, 1, 2},
          makeFlatVector<int64_t>({10, 10, 10}),
          makeFlatVector<int64_t>({100, 100, 100})))});
  const auto verify = [&](const RowVectorPtr& input,
                          const RowVectorPtr& keyOneExpected,
                          WriterOptions writerOptions) {
    const auto file =
        test::createNimbleFile(*rootPool(), input, std::move(writerOptions));
    {
      SCOPED_TRACE("all keys");
      auto scanSpec = std::make_shared<common::ScanSpec>("root");
      scanSpec->addAllChildFields(*input->type());
      auto readers = makeReaders(input, file, scanSpec);
      validate(*input, /*batchSize=*/10, *readers.rowReader);
    }
    {
      SCOPED_TRACE("key 1");
      auto scanSpec = makeKeyFilterScanSpec(
          input->type(), std::make_unique<common::BigintRange>(1, 1, false));
      auto readers = makeReaders(keyOneExpected, file, scanSpec);
      validate(*keyOneExpected, /*batchSize=*/10, *readers.rowReader);
    }
  };

  {
    SCOPED_TRACE("dictionary arrays");
    auto writerOptions =
        hybridFlatMapWriterOptions(*asRowType(arrayInput->type()), {"c0"});
    writerOptions.dictionaryArrayColumns.insert("c0");
    verify(arrayInput, keyOneArrays, std::move(writerOptions));
  }

  {
    SCOPED_TRACE("sliding window arrays");
    auto writerOptions =
        hybridFlatMapWriterOptions(*asRowType(arrayInput->type()), {"c0"});
    writerOptions.slidingWindowArrayColumns.insert("c0");
    verify(arrayInput, keyOneArrays, std::move(writerOptions));
  }

  {
    SCOPED_TRACE("deduplicated maps");
    auto writerOptions =
        hybridFlatMapWriterOptions(*asRowType(mapInput->type()), {"c0"});
    writerOptions.deduplicatedMapColumns.insert("c0");
    verify(mapInput, keyOneMaps, std::move(writerOptions));
  }
}

// A map read with a wider integer key type than the file's widens the keys,
// also when a Default group lists them.
TEST_P(HybridFlatMapColumnReaderTest, widenedIntegerKeys) {
  auto input = makeRowVector({makeMapVector<int32_t, int64_t>({
      {{1, 10}, {7, 70}},
      {{2, 20}, {9, 90}},
  })});
  auto file = writeHybridFlatMapFile(input);
  auto expected = makeRowVector({makeMapVector<int64_t, int64_t>({
      {{1, 10}, {7, 70}},
      {{2, 20}, {9, 90}},
  })});
  auto scanSpec = std::make_shared<common::ScanSpec>("root");
  scanSpec->addAllChildFields(*expected->type());
  auto readers = makeReaders(expected, file, scanSpec);
  validate(*expected, /*batchSize=*/10, *readers.rowReader);
}

// A map read with a narrower integer key type than the file's converts each
// key, also when a Default group lists them, and fails on a key that the
// narrower type cannot hold. A struct read parses only the groups that hold
// its fields' keys, so it fails only when one of those groups holds such a
// key.
TEST_P(HybridFlatMapColumnReaderTest, narrowedIntegerKeys) {
  {
    SCOPED_TRACE("keys that fit");
    auto input = makeRowVector({makeMapVector<int64_t, int64_t>({
        {{1, 10}, {7, 70}},
        {{2, 20}, {9, 90}},
    })});
    auto file = writeHybridFlatMapFile(input);
    auto expected = makeRowVector({makeMapVector<int32_t, int64_t>({
        {{1, 10}, {7, 70}},
        {{2, 20}, {9, 90}},
    })});
    auto scanSpec = std::make_shared<common::ScanSpec>("root");
    scanSpec->addAllChildFields(*expected->type());
    auto readers = makeReaders(expected, file, scanSpec);
    validate(*expected, /*batchSize=*/10, *readers.rowReader);
  }
  {
    SCOPED_TRACE("key that does not fit");
    constexpr int64_t kTooLargeKey{
        int64_t{std::numeric_limits<int32_t>::max()} + 1};
    auto input = makeRowVector({makeMapVector<int64_t, int64_t>({
        {{1, 10}, {kTooLargeKey, 20}},
    })});
    auto file = writeHybridFlatMapFile(input);
    auto requested = makeRowVector({makeMapVector<int32_t, int64_t>({
        {{1, 10}},
    })});
    auto scanSpec = std::make_shared<common::ScanSpec>("root");
    scanSpec->addAllChildFields(*requested->type());

    // The reader parses schema keys when it is built, and converts the keys
    // a Default group lists when it reads the map values.
    NIMBLE_ASSERT_USER_THROW(
        ([&] {
          auto readers = makeReaders(requested, file, scanSpec);
          auto result = BaseVector::create(requested->type(), 0, pool());
          readers.rowReader->next(10, result);
          result->as<RowVector>()->childAt(0)->loadedVector();
        })(),
        GetParam().keyPresenceMode == HybridFlatMap::KeyPresenceMode::kKeyList
            ? "Hybrid FlatMap key must fit the requested key type"
            : "cannot be parsed as");
  }
  {
    SCOPED_TRACE("struct fields beside a key that does not fit");
    // With explicit groups, fields "1" and "2" read consecutive keys of two
    // explicit groups, and Default holds the key that does not fit. Without
    // them, Default holds every key, so the read fails as a map read does.
    constexpr int64_t kTooLargeKey{
        int64_t{std::numeric_limits<int32_t>::max()} + 1};
    auto input = makeRowVector({makeMapVector<int64_t, int64_t>({
        {{1, 10}, {2, 20}, {kTooLargeKey, 30}},
    })});
    auto file = writeHybridFlatMapFile(input);
    auto requested = makeRowVector({makeMapVector<int32_t, int64_t>({
        {{1, 10}, {2, 20}},
    })});
    auto expected = makeRowVector({makeRowVector(
        {"1", "2"},
        {makeFlatVector<int64_t>({10}), makeFlatVector<int64_t>({20})})});
    auto scanSpec = makeStructScanSpec(expected->type());
    if (GetParam().defaultOnlyGrouping) {
      NIMBLE_ASSERT_USER_THROW(
          ([&] {
            auto readers = makeReaders(requested, file, scanSpec);
            auto result = BaseVector::create(expected->type(), 0, pool());
            readers.rowReader->next(10, result);
            result->as<RowVector>()->childAt(0)->loadedVector();
          })(),
          GetParam().keyPresenceMode == HybridFlatMap::KeyPresenceMode::kKeyList
              ? "Hybrid FlatMap key must fit the requested key type"
              : "cannot be parsed as");
    } else {
      auto readers = makeReaders(requested, file, scanSpec);
      validate(*expected, /*batchSize=*/10, *readers.rowReader);
    }
  }
}

// Every key in no explicit group goes to Default, so a keys filter that lists
// its keys, or a range, that passes only keys of explicit groups skips the
// Default group, also when it lists its keys per stripe. A filter that passes
// a Default key reads it, and a range holding a key in no group reads a
// Default group that lists its keys per stripe. A struct read builds only the
// groups of the keys its fields read, which leaves out the keys of fields that
// the caller fills with constants.
DEBUG_ONLY_TEST_P(
    HybridFlatMapColumnReaderTest,
    defaultGroupReadOnlyForKeysInNoExplicitGroup) {
  std::vector<uint32_t> builtGroupIds;
  SCOPED_TESTVALUE_SET(
      "facebook::nimble::makeHybridFlatMapGroups",
      std::function<void(const HybridFlatMapType::Group*)>(
          [&](const HybridFlatMapType::Group* group) {
            builtGroupIds.push_back(group->groupId);
          }));

  // Keys 1, 5, 2 and 3 are in explicit groups, and keys 7 and 9 in Default.
  auto input = makeRowVector({makeMapVector<int64_t, int64_t>({
      {{1, 10}, {2, 20}, {7, 70}},
      {{3, 30}, {5, 50}, {9, 90}},
  })});
  auto file = writeHybridFlatMapFile(input);
  const auto readsDefault = [&](const std::vector<int64_t>& keys,
                                const VectorPtr& expectedMaps) {
    builtGroupIds.clear();
    auto expected = makeRowVector({expectedMaps});
    auto scanSpec = makeKeyFilterScanSpec(
        input->type(), common::createBigintValues(keys, false));
    auto readers = makeReaders(expected, file, scanSpec);
    validate(*expected, /*batchSize=*/10, *readers.rowReader);
    return std::find(
               builtGroupIds.begin(),
               builtGroupIds.end(),
               HybridFlatMap::kDefaultGroupId) != builtGroupIds.end();
  };
  {
    SCOPED_TRACE("explicit keys, BigintValues filter");
    // Without explicit groups, every key is in Default.
    EXPECT_EQ(
        readsDefault(
            {1, 5}, makeMapVector<int64_t, int64_t>({{{1, 10}}, {{5, 50}}})),
        GetParam().defaultOnlyGrouping);
  }
  {
    SCOPED_TRACE("explicit keys, BigintRange filter");
    EXPECT_EQ(
        readsDefault(
            {2, 3}, makeMapVector<int64_t, int64_t>({{{2, 20}}, {{3, 30}}})),
        GetParam().defaultOnlyGrouping);
  }
  {
    SCOPED_TRACE("explicit keys and a key in no group, BigintRange filter");
    // Key 4 is in no group, so a Default group that lists its keys may hold
    // it.
    EXPECT_EQ(
        readsDefault(
            {2, 3, 4}, makeMapVector<int64_t, int64_t>({{{2, 20}}, {{3, 30}}})),
        GetParam().defaultOnlyGrouping ||
            GetParam().keyPresenceMode ==
                HybridFlatMap::KeyPresenceMode::kKeyList);
  }
  {
    SCOPED_TRACE("explicit and Default keys");
    EXPECT_TRUE(readsDefault(
        {1, 9}, makeMapVector<int64_t, int64_t>({{{1, 10}}, {{9, 90}}})));
  }

  // Reads the maps as 'expectedStruct', whose fields in 'constantFields' the
  // caller fills with null constants, and returns the IDs of the built groups.
  const auto readAsStruct =
      [&](const VectorPtr& expectedStruct,
          const std::vector<std::string>& constantFields) {
        builtGroupIds.clear();
        auto expected = makeRowVector({expectedStruct});
        auto scanSpec = makeStructScanSpec(expected->type());
        for (const auto& field : constantFields) {
          scanSpec->childByName("c0")->childByName(field)->setConstantValue(
              BaseVector::createNullConstant(BIGINT(), 1, pool()));
        }
        auto readers = makeReaders(input, file, scanSpec);
        validate(*expected, /*batchSize=*/10, *readers.rowReader);
        return builtGroupIds;
      };

  // Explicit group 1 holds keys 1 and 5.
  const std::vector<uint32_t> groupOfKey1{
      GetParam().defaultOnlyGrouping ? HybridFlatMap::kDefaultGroupId : 1};
  {
    SCOPED_TRACE("explicit keys, struct fields");
    EXPECT_EQ(
        readAsStruct(
            makeRowVector(
                {"5", "1"},
                {makeNullableFlatVector<int64_t>({std::nullopt, 50}),
                 makeNullableFlatVector<int64_t>({10, std::nullopt})}),
            {}),
        groupOfKey1);
  }
  {
    SCOPED_TRACE("constant struct field");
    // Key 2 alone would select explicit group 2, which holds keys 2 and 3.
    EXPECT_EQ(
        readAsStruct(
            makeRowVector(
                {"1", "2"},
                {makeNullableFlatVector<int64_t>({10, std::nullopt}),
                 makeNullableFlatVector<int64_t>(
                     {std::nullopt, std::nullopt})}),
            {"2"}),
        groupOfKey1);
  }
  {
    SCOPED_TRACE("every struct field constant");
    EXPECT_EQ(
        readAsStruct(
            makeRowVector(
                {"1", "7"},
                {makeNullableFlatVector<int64_t>({std::nullopt, std::nullopt}),
                 makeNullableFlatVector<int64_t>(
                     {std::nullopt, std::nullopt})}),
            {"1", "7"}),
        std::vector<uint32_t>{});
  }
}

// A one-key range at the int64_t maximum is looked up in the key index, longer
// ranges at the int64_t limits test each key, and an inverted range passes no
// key.
TEST_P(HybridFlatMapColumnReaderTest, keyRangesAtInt64Limits) {
  constexpr auto kLargestKey = std::numeric_limits<int64_t>::max();
  constexpr auto kSmallestKey = std::numeric_limits<int64_t>::min();
  auto input = makeRowVector({makeMapVector<int64_t, int64_t>({
      {{1, 10}, {kLargestKey, 20}},
      {{kLargestKey, 30}},
  })});
  auto file = writeHybridFlatMapFile(input);
  const auto validateKeyRange =
      [&](int64_t lower, int64_t upper, const VectorPtr& expectedMaps) {
        auto expected = makeRowVector({expectedMaps});
        auto scanSpec = makeKeyFilterScanSpec(
            input->type(),
            std::make_unique<common::BigintRange>(lower, upper, false));
        auto readers = makeReaders(expected, file, scanSpec);
        validate(*expected, /*batchSize=*/10, *readers.rowReader);
      };
  {
    SCOPED_TRACE("range ending at the largest key");
    validateKeyRange(
        kLargestKey,
        kLargestKey,
        makeMapVector<int64_t, int64_t>({
            {{kLargestKey, 20}},
            {{kLargestKey, 30}},
        }));
  }
  {
    SCOPED_TRACE("inverted range");
    validateKeyRange(
        kLargestKey, kSmallestKey, makeMapVector<int64_t, int64_t>({{}, {}}));
  }
  {
    SCOPED_TRACE("whole int64_t range");
    validateKeyRange(kSmallestKey, kLargestKey, input->childAt(0));
  }
}

// Fuzzes Hybrid FlatMap files and reads for INTEGER, BIGINT and VARCHAR keys,
// which read the maps as maps or as structs. Keys in explicit groups, in
// Default and in no group are written; -1 is a grouped key no row holds. The
// test logs its seed.
TEST_P(HybridFlatMapColumnReaderTest, readFuzz) {
  const auto seed = folly::Random::rand32();
  LOG(INFO) << "readFuzz seed: " << seed;
  SCOPED_TRACE(fmt::format("seed {}", seed));
  std::mt19937 rng{seed};
  constexpr int kIterations{9};
  for (int iteration = 0; iteration < kIterations; ++iteration) {
    SCOPED_TRACE(fmt::format("iteration {}", iteration));
    switch (iteration % 3) {
      case 0:
        fuzzReads<int32_t>({1, 2, 3, 5, 7, 9, 11, 13, 17}, {-1, 99}, rng);
        break;
      case 1:
        fuzzReads<int64_t>({1, 2, 3, 5, 7, 9, 1'000'000'007}, {-1, 99}, rng);
        break;
      default:
        fuzzReads<std::string>(
            {"1",
             "2",
             "3",
             "5",
             "7",
             "default_key_long_nine",
             "default_key_long_eleven"},
            {"-1", "absent_key_long"},
            rng);
        break;
    }
  }
}

// Reads the maps as structs. A field holds the values of the key that its name
// names, and is null where the map is null or lacks the key. The fields come
// in unsorted order: keys of two explicit groups and of Default, a key no row
// holds, a key the file lacks, and names that name no key, such as a
// non-canonical integer and one out of the key range. The two stripes hold
// different keys, and the last batch holds only a null map. The test also
// checks which fields are flat copies and which are null constants.
TEST_P(HybridFlatMapColumnReaderTest, asStruct) {
  const MapRow emptyMap{std::in_place};
  const std::vector<std::vector<MapRow>> stripeRows{
      {
          MapRow{{{1, 10}, {3, 30}, {7, 70}}},
          std::nullopt,
          MapRow{{{1, 11}, {9, std::nullopt}}},
          emptyMap,
      },
      {
          MapRow{{{5, 50}, {2, 20}, {9, 90}}},
          MapRow{{{3, 31}, {7, 71}}},
          std::nullopt,
      },
  };
  std::vector<VectorPtr> stripes;
  std::vector<MapRow> maps;
  for (const auto& rows : stripeRows) {
    stripes.push_back(
        makeRowVector({makeNullableMapVector<int64_t, int64_t>(rows)}));
    maps.insert(maps.end(), rows.begin(), rows.end());
  }
  const auto file = writeMultiStripeHybridFlatMapFile(stripes);
  const auto input =
      makeRowVector({makeNullableMapVector<int64_t, int64_t>(maps)});
  const auto numRows = static_cast<vector_size_t>(maps.size());
  const std::vector<StructField> fields{
      {"9", 9},
      {"1", 1},
      {"abc", std::nullopt},
      {"3", 3},
      {"-1", -1},
      {"07", std::nullopt},
      {"5", 5},
      {"4", 4},
      {"9223372036854775808", std::nullopt},
      {"7", 7},
  };

  // Reads the maps as 'expectedStruct', whose fields in 'constants' the caller
  // fills with those constants, in batches of 2 rows.
  const auto readAsStruct =
      [&](const VectorPtr& expectedStruct,
          const std::vector<std::pair<std::string, VectorPtr>>& constants) {
        auto expected = makeRowVector({expectedStruct});
        auto scanSpec = makeStructScanSpec(expected->type());
        for (const auto& [name, constant] : constants) {
          scanSpec->childByName("c0")->childByName(name)->setConstantValue(
              constant);
        }
        auto readers = makeReaders(input, file, scanSpec);
        validate(*expected, /*batchSize=*/2, *readers.rowReader);
      };
  {
    SCOPED_TRACE("all fields");
    const auto expected =
        makeRowVector({makeStructVector(maps, fields, /*arrayValues=*/false)});
    auto scanSpec = makeStructScanSpec(expected->type());
    auto readers = makeReaders(input, file, scanSpec);

    // The fields that are flat vectors in each batch of 2 rows. The others are
    // null constants: they name no key, the stripe lacks their key, or every
    // map of the batch is null, as in the last batch. A field whose key the
    // stripe holds is flat even when no map of the batch holds the key: "3" and
    // "7" are all-null flat vectors in rows 2 and 3.
    const std::vector<std::vector<std::string>> flatFields{
        {"9", "1", "3", "7"},
        {"9", "1", "3", "7"},
        {"9", "3", "5", "7"},
        {},
    };
    auto result = BaseVector::create(expected->type(), 0, pool());
    vector_size_t offset{0};
    for (size_t batch = 0; batch < flatFields.size(); ++batch) {
      ASSERT_GT(readers.rowReader->next(2, result), 0);
      const auto& rows = *result->asUnchecked<RowVector>();
      for (vector_size_t i = 0; i < rows.size(); ++i) {
        ASSERT_TRUE(equalRow(rows, i, *expected, offset + i));
      }
      offset += rows.size();
      const auto& structFields =
          *rows.childAt(0)->loadedVector()->asChecked<RowVector>();
      for (column_index_t field = 0; field < fields.size(); ++field) {
        const auto& name = fields[field].first;
        SCOPED_TRACE(fmt::format("batch={}, field={}", batch, name));
        const auto& vector = structFields.childAt(field);
        if (std::ranges::find(flatFields[batch], name) !=
            flatFields[batch].end()) {
          EXPECT_EQ(vector->encoding(), VectorEncoding::Simple::FLAT);
        } else {
          EXPECT_TRUE(vector->isConstantEncoding());
          EXPECT_TRUE(vector->isNullAt(0));
        }
      }
    }
    EXPECT_EQ(offset, numRows);
    EXPECT_EQ(readers.rowReader->next(2, result), 0);
  }
  {
    SCOPED_TRACE("constant field");
    // Field "1" keeps its constant and reads no key.
    auto expectedStruct = makeStructVector(maps, fields, /*arrayValues=*/false);
    expectedStruct->asUnchecked<RowVector>()->childAt(1) =
        makeConstant<int64_t>(42, numRows);
    readAsStruct(expectedStruct, {{"1", makeConstant<int64_t>(42, 1)}});
  }
  {
    SCOPED_TRACE("every field constant");
    std::vector<StructField> noKeyFields;
    std::vector<std::pair<std::string, VectorPtr>> constants;
    for (const auto& [name, key] : fields) {
      noKeyFields.emplace_back(name, std::nullopt);
      constants.emplace_back(
          name, BaseVector::createNullConstant(BIGINT(), 1, pool()));
    }
    readAsStruct(
        makeStructVector(maps, noKeyFields, /*arrayValues=*/false), constants);
  }
  {
    SCOPED_TRACE("ROW values");
    // Rows: {1: {10}, 7: {70}}, null, {1: null, 2: {null}}, {7: {71}}. With
    // explicit groups, keys 1, 2 and 7 are in different groups.
    auto rowInput = makeRowVector({makeMapVector(
        {0, 2, 2, 4},
        makeFlatVector<int64_t>({1, 7, 1, 2, 7}),
        makeRowVector(
            {"val"},
            {makeNullableFlatVector<int64_t>(
                {10, 70, std::nullopt, std::nullopt, 71})},
            [](auto row) { return row == 2; }),
        /*nulls=*/{1})});
    auto rowFile = writeHybridFlatMapFile(rowInput);
    const auto makeValues = [&](const std::vector<std::optional<int64_t>>& vals,
                                const std::vector<vector_size_t>& nullRows) {
      return makeRowVector(
          {"val"}, {makeNullableFlatVector<int64_t>(vals)}, [&](auto row) {
            return std::find(nullRows.begin(), nullRows.end(), row) !=
                nullRows.end();
          });
    };
    auto expected = makeRowVector({makeRowVector(
        {"7", "1", "2"},
        {
            makeValues({70, std::nullopt, std::nullopt, 71}, {1, 2}),
            makeValues(
                {10, std::nullopt, std::nullopt, std::nullopt}, {1, 2, 3}),
            makeValues(
                {std::nullopt, std::nullopt, std::nullopt, std::nullopt},
                {0, 1, 3}),
        },
        [](auto row) { return row == 1; })});
    auto scanSpec = makeStructScanSpec(expected->type());
    auto readers = makeReaders(rowInput, rowFile, scanSpec);
    validate(*expected, /*batchSize=*/10, *readers.rowReader);
  }
}

// Reads maps with VARCHAR keys and values as structs. With explicit groups,
// keys "1" and "5" share a group. Default holds a key too long to fit inline
// in a StringView. The values do not fit inline either, so the fields share
// the string buffers of the stripe values. The fields must stay valid after
// the next stripe and the readers release those values.
TEST_P(HybridFlatMapColumnReaderTest, asStructStringKeysAndValues) {
  using StringMapRow = std::optional<
      std::vector<std::pair<StringView, std::optional<StringView>>>>;
  const std::vector<std::vector<StringMapRow>> stripeRows{
      {
          StringMapRow{
              {{"1", "first_stripe_value_1"},
               {"default_key_seven", "first_stripe_value_7"}}},
          std::nullopt,
          StringMapRow{{{"5", "first_stripe_value_5"}}},
      },
      {
          StringMapRow{
              {{"default_key_seven", "second_stripe_value_7"},
               {"1", std::nullopt}}},
          StringMapRow{
              {{"5", "second_stripe_value_5"}, {"1", "second_stripe_value_1"}}},
      },
  };
  std::vector<VectorPtr> stripes;
  std::vector<StringMapRow> maps;
  for (const auto& rows : stripeRows) {
    stripes.push_back(
        makeRowVector({makeNullableMapVector<StringView, StringView>(rows)}));
    maps.insert(maps.end(), rows.begin(), rows.end());
  }
  const auto file = writeMultiStripeHybridFlatMapFile(stripes);
  const auto input =
      makeRowVector({makeNullableMapVector<StringView, StringView>(maps)});
  const auto expected = makeRowVector({makeRowVector(
      {"default_key_seven", "5", "1"},
      {
          makeNullableFlatVector<StringView>(
              {"first_stripe_value_7",
               std::nullopt,
               std::nullopt,
               "second_stripe_value_7",
               std::nullopt}),
          makeNullableFlatVector<StringView>(
              {std::nullopt,
               std::nullopt,
               "first_stripe_value_5",
               std::nullopt,
               "second_stripe_value_5"}),
          makeNullableFlatVector<StringView>(
              {"first_stripe_value_1",
               std::nullopt,
               std::nullopt,
               std::nullopt,
               "second_stripe_value_1"}),
      },
      [](auto row) { return row == 1; })});

  // Reads each batch into its own result vector, so the batches of the first
  // stripe stay alive while the second stripe is read.
  std::vector<VectorPtr> batches;
  {
    auto scanSpec = makeStructScanSpec(expected->type());
    auto readers = makeReaders(input, file, scanSpec);
    auto batch = BaseVector::create(expected->type(), 0, pool());
    while (readers.rowReader->next(2, batch) > 0) {
      // Loads the lazy struct, so validate() checks that the strings of each
      // field point into the string buffers of the field.
      batch->loadedVector();
      batch->validate();
      batches.push_back(std::move(batch));
      batch = BaseVector::create(expected->type(), 0, pool());
    }
  }
  vector_size_t offset{0};
  for (const auto& batch : batches) {
    for (vector_size_t i = 0; i < batch->size(); ++i) {
      ASSERT_TRUE(
          equalRow(*batch->asUnchecked<RowVector>(), i, *expected, offset + i));
    }
    offset += batch->size();
  }
  EXPECT_EQ(offset, expected->size());
}

// Reads the maps as structs at the rows that a filter on another column
// passes. The filter drops part of a batch, a whole batch, and the first batch
// of the second stripe, so the reader skips rows, also before its first load.
// One batch then loads only some rows of its lazy struct, which leaves the
// struct in a dictionary, and the next batch reads into that dictionary.
TEST_P(HybridFlatMapColumnReaderTest, asStructSkippedRows) {
  constexpr vector_size_t kRowsPerStripe{16};
  constexpr vector_size_t kNumRows{2 * kRowsPerStripe};
  const auto maps = makeMapRows(
      kNumRows,
      {-1, 1, 2, 3, 5, 7, 9},
      [](vector_size_t row) { return row % 5 == 3; },
      [](vector_size_t row) { return row % 7 == 6; });
  std::vector<VectorPtr> stripes;
  for (vector_size_t firstRow = 0; firstRow < kNumRows;
       firstRow += kRowsPerStripe) {
    stripes.push_back(makeRowVector({
        makeNullableMapVector<int64_t, int64_t>(std::vector<MapRow>(
            maps.begin() + firstRow, maps.begin() + firstRow + kRowsPerStripe)),
        makeFlatVector<int64_t>(
            kRowsPerStripe, [&](auto row) { return firstRow + row; }),
    }));
  }
  const auto file = writeMultiStripeHybridFlatMapFile(stripes);
  const auto input = makeRowVector({
      makeNullableMapVector<int64_t, int64_t>(maps),
      makeFlatIdentityVector<int64_t>(kNumRows),
  });

  // Field "-1" reads a negative key, which most rows hold.
  const auto expected = makeRowVector({
      makeStructVector(
          maps,
          std::vector<StructField>{
              {"9", 9}, {"2", 2}, {"-1", -1}, {"1", 1}, {"7", 7}},
          /*arrayValues=*/false),
      input->childAt(1),
  });

  // Batches of 4 rows. The filter passes rows 0 and 2 of batch 0, no row of
  // batch 1 and every row of batches 2 and 3. It passes no row of batch 4,
  // the first batch of the second stripe.
  constexpr int kBatchSize{4};
  const std::vector<int64_t> passingIds{
      0, 2, 8, 9, 10, 11, 12, 13, 14, 15, 21, 23, 24, 25, 26, 27, 28};
  auto scanSpec = makeStructScanSpec(expected->type());
  scanSpec->childByName("c1")->setFilter(
      common::createBigintValues(passingIds, false));
  auto readers = makeReaders(input, file, scanSpec);

  // Batch 2 loads only its first 2 rows, so the reader skips the rest of the
  // batch when batch 3 loads.
  constexpr int kPartialBatch{2};
  constexpr vector_size_t kNumLoadedRows{2};
  auto result = BaseVector::create(expected->type(), 0, pool());
  size_t numPassing{0};
  for (int batch = 0; readers.rowReader->next(kBatchSize, result) > 0;
       ++batch) {
    SCOPED_TRACE(fmt::format("batch {}", batch));
    const auto& rows = *result->asUnchecked<RowVector>();
    auto numCompared = rows.size();
    if (batch == kPartialBatch) {
      ASSERT_GT(rows.size(), kNumLoadedRows);
      const auto& structVector = rows.childAt(0);
      ASSERT_TRUE(structVector->isLazy());
      SelectivityVector loadedRows(rows.size(), false);
      loadedRows.setValidRange(0, kNumLoadedRows, true);
      loadedRows.updateBounds();
      LazyVector::ensureLoadedRows(structVector, loadedRows);
      ASSERT_EQ(
          structVector->loadedVector()->encoding(),
          VectorEncoding::Simple::DICTIONARY);
      numCompared = kNumLoadedRows;
    }
    for (vector_size_t i = 0; i < numCompared; ++i) {
      ASSERT_LT(numPassing + i, passingIds.size());
      ASSERT_TRUE(equalRow(rows, i, *expected, passingIds[numPassing + i]));
    }
    numPassing += rows.size();
  }
  EXPECT_EQ(numPassing, passingIds.size());
}

// Reads maps as structs in batches of 200 rows, whose read ranges span whole
// 64-bit words of in-map bits and partial words at their ends. Besides the
// values, checks which fields get no nulls buffer: those written by index
// whose key is in every map of a batch without null maps or values. Field "9"
// reuses its vector of batch 0 in batch 1, where it needs nulls again. Covers
// BIGINT, VARCHAR, ARRAY(BIGINT) and BOOLEAN values, and a filter on another
// column.
TEST_P(HybridFlatMapColumnReaderTest, asStructRuns) {
  constexpr vector_size_t kNumRows{800};
  constexpr int kBatchSize{200};
  const std::vector<int64_t> keys{1, 3, 5, 9};
  const std::vector<std::string> names{"1", "3", "5", "9"};
  // The fields without nulls in each batch of the read without a filter, when
  // the reader writes their values by index and no value is null.
  const std::vector<std::vector<std::string>> fieldsWithoutNulls{
      {"1", "5", "9"}, {"1", "5"}, {}, {}};
  for (const bool nullValues : {false, true}) {
    std::vector<FuzzMapRow> maps;
    maps.reserve(kNumRows);
    for (vector_size_t row = 0; row < kNumRows; ++row) {
      if (row >= 600 || (row >= 400 && row % 9 == 0)) {
        maps.emplace_back(std::nullopt);
        continue;
      }
      auto& entries = maps.emplace_back(std::in_place).value();
      entries.emplace_back(0, row * 10 + 1);
      if (row % 7 != 0) {
        entries.emplace_back(1, row * 10 + 3);
      }
      entries.emplace_back(
          2,
          nullValues && row % 50 == 7 ? std::nullopt
                                      : std::optional<int64_t>(row * 10 + 5));
      if (row < 350) {
        entries.emplace_back(3, row * 10 + 9);
      }
    }
    for (const auto valueKind :
         {TypeKind::BIGINT,
          TypeKind::VARCHAR,
          TypeKind::ARRAY,
          TypeKind::BOOLEAN}) {
      SCOPED_TRACE(
          fmt::format(
              "nullValues {}, values {}",
              nullValues,
              TypeKindName::toName(valueKind)));

      // Returns 'values' as values of 'valueKind': arrays as makeArrayValues()
      // makes them, strings that name the value, or whether the value is a
      // multiple of 3.
      const auto makeValues =
          [&](const std::vector<std::optional<int64_t>>& values) -> VectorPtr {
        if (valueKind == TypeKind::ARRAY) {
          return makeArrayValues(values);
        }
        if (valueKind == TypeKind::VARCHAR) {
          std::vector<std::optional<std::string>> strings(values.size());
          for (size_t i = 0; i < values.size(); ++i) {
            if (values[i].has_value()) {
              strings[i] = fmt::format("value_not_inlined_{}", *values[i]);
            }
          }
          return makeNullableFlatVector<std::string>(strings);
        }
        if (valueKind == TypeKind::BOOLEAN) {
          std::vector<std::optional<bool>> booleans(values.size());
          for (size_t i = 0; i < values.size(); ++i) {
            if (values[i].has_value()) {
              booleans[i] = *values[i] % 3 == 0;
            }
          }
          return makeNullableFlatVector<bool>(booleans);
        }
        return makeNullableFlatVector<int64_t>(values);
      };
      std::vector<vector_size_t> offsets;
      std::vector<vector_size_t> nullRows;
      std::vector<int64_t> mapKeys;
      std::vector<std::optional<int64_t>> mapValues;
      std::vector<std::vector<std::optional<int64_t>>> fieldValues(
          keys.size(), std::vector<std::optional<int64_t>>(kNumRows));
      for (vector_size_t row = 0; row < kNumRows; ++row) {
        offsets.push_back(static_cast<vector_size_t>(mapKeys.size()));
        if (!maps[row].has_value()) {
          nullRows.push_back(row);
          continue;
        }
        for (const auto& [key, value] : *maps[row]) {
          mapKeys.push_back(keys[key]);
          mapValues.push_back(value);
          fieldValues[key][row] = value;
        }
      }
      const auto input = makeRowVector({
          makeMapVector(
              offsets,
              makeFlatVector<int64_t>(mapKeys),
              makeValues(mapValues),
              nullRows),
          makeFlatIdentityVector<int64_t>(kNumRows),
      });
      std::vector<VectorPtr> fields;
      fields.reserve(fieldValues.size());
      for (const auto& values : fieldValues) {
        fields.push_back(makeValues(values));
      }
      const auto expected = makeRowVector({
          makeRowVector(
              names,
              fields,
              [&](vector_size_t row) { return !maps[row].has_value(); }),
          input->childAt(1),
      });
      const auto file = writeHybridFlatMapFile(input);
      {
        SCOPED_TRACE("whole batches");
        auto readers =
            makeReaders(input, file, makeStructScanSpec(expected->type()));
        auto result = BaseVector::create(expected->type(), 0, pool());
        const bool writesByIndex = valueKind != TypeKind::BOOLEAN;
        const BaseVector* fieldNine{nullptr};
        vector_size_t offset{0};
        for (size_t batch = 0; batch < fieldsWithoutNulls.size(); ++batch) {
          SCOPED_TRACE(fmt::format("batch {}", batch));
          ASSERT_GT(readers.rowReader->next(kBatchSize, result), 0);
          const auto& rows = *result->asUnchecked<RowVector>();
          ASSERT_EQ(rows.size(), kBatchSize);
          const auto& structFields =
              *rows.childAt(0)->loadedVector()->asChecked<RowVector>();
          result->validate();
          for (vector_size_t i = 0; i < rows.size(); ++i) {
            ASSERT_TRUE(equalRow(rows, i, *expected, offset + i));
          }
          offset += rows.size();
          for (column_index_t field = 0; field < names.size(); ++field) {
            SCOPED_TRACE(fmt::format("field {}", names[field]));
            const auto& vector = structFields.childAt(field);

            // Every map of the last batch is null.
            if (batch + 1 == fieldsWithoutNulls.size()) {
              EXPECT_TRUE(vector->isConstantEncoding());
              continue;
            }
            const bool withoutNulls = writesByIndex && !nullValues &&
                std::ranges::find(fieldsWithoutNulls[batch], names[field]) !=
                    fieldsWithoutNulls[batch].end();
            EXPECT_EQ(vector->rawNulls() == nullptr, withoutNulls);
          }
          if (batch == 0) {
            fieldNine = structFields.childAt(3).get();
          } else if (batch == 1) {
            EXPECT_EQ(structFields.childAt(3).get(), fieldNine);
          }
        }
        EXPECT_EQ(offset, kNumRows);
        EXPECT_EQ(readers.rowReader->next(kBatchSize, result), 0);
      }
      {
        SCOPED_TRACE("filtered rows");
        const auto passes = [](vector_size_t row) { return row % 3 != 1; };
        std::vector<int64_t> passingIds;
        for (vector_size_t row = 0; row < kNumRows; ++row) {
          if (passes(row)) {
            passingIds.push_back(row);
          }
        }
        auto scanSpec = makeStructScanSpec(expected->type());
        scanSpec->childByName("c1")->setFilter(
            common::createBigintValues(passingIds, false));
        auto readers = makeReaders(input, file, scanSpec);
        validateFiltered(*expected, kBatchSize, passes, *readers.rowReader);
      }
    }
  }
}

// Filters on the fields of a map read as a struct are not supported yet.
TEST_P(HybridFlatMapColumnReaderTest, asStructFieldFilterRejected) {
  auto input = makeRowVector({makeMapVector<int32_t, int64_t>({
      {{1, 10}, {2, 20}},
      {{2, 30}},
  })});
  auto file = writeHybridFlatMapFile(input);
  auto outType = ROW("c0", ROW({"1", "2"}, BIGINT()));
  auto scanSpec = makeStructScanSpec(outType);
  scanSpec->childByName("c0")->childByName("1")->setFilter(
      std::make_unique<common::BigintRange>(10, 20, false));
  NIMBLE_ASSERT_USER_THROW(
      ([&] {
        auto readers = makeReaders(input, file, scanSpec);
        VectorPtr batch = BaseVector::create(outType, 0, pool());
        readers.rowReader->next(10, batch);
      })(),
      "Hybrid FlatMap does not support filters on struct fields");
}

// A delta update that changes no row, so a read with it returns the column as
// the file holds it.
class NoOpDeltaColumnUpdater : public dwio::common::DeltaColumnUpdater {
 public:
  void update(const RowSet& /*baseRows*/, VectorPtr& /*result*/) final {}
};

// Extraction pushdown on a map read as a struct is rejected, as on a map. With
// a delta update the reader returns the whole struct, and the extraction
// applies after the update.
TEST_P(
    HybridFlatMapColumnReaderTest,
    asStructExtractionRejectedUnlessDeltaUpdate) {
  auto input = makeRowVector({makeMapVector<int32_t, int64_t>({
      {{1, 10}, {2, 20}},
      {{2, 30}},
  })});
  auto file = writeHybridFlatMapFile(input);
  auto expected = makeRowVector({makeRowVector(
      {"1", "2"},
      {makeNullableFlatVector<int64_t>({10, std::nullopt}),
       makeFlatVector<int64_t>({20, 30})})});
  {
    SCOPED_TRACE("no delta update");
    auto scanSpec = makeStructScanSpec(expected->type());
    scanSpec->childByName("c0")->setExtractionType(
        common::ScanSpec::ExtractionType::kField);
    NIMBLE_ASSERT_USER_THROW(
        ([&] {
          auto readers = makeReaders(input, file, scanSpec);
          auto result = BaseVector::create(expected->type(), 0, pool());
          readers.rowReader->next(10, result);
        })(),
        "Hybrid FlatMap does not support extraction pushdown.");
  }
  {
    SCOPED_TRACE("delta update");
    NoOpDeltaColumnUpdater deltaUpdate;
    auto scanSpec = makeStructScanSpec(expected->type());
    auto* structSpec = scanSpec->childByName("c0");
    structSpec->setExtractionType(common::ScanSpec::ExtractionType::kField);
    structSpec->setDeltaUpdate(&deltaUpdate);
    auto readers = makeReaders(input, file, scanSpec);
    validate(*expected, /*batchSize=*/10, *readers.rowReader);
  }
}

TEST_P(HybridFlatMapColumnReaderTest, valueFilterRejected) {
  auto input = makeRowVector({makeMapVector<int32_t, int64_t>({
      {{1, 10}, {2, 20}},
      {{2, 30}},
  })});
  auto file = writeHybridFlatMapFile(input);
  auto scanSpec = std::make_shared<common::ScanSpec>("root");
  scanSpec->addAllChildFields(*input->type());
  scanSpec->childByName("c0")
      ->childByName(common::ScanSpec::kMapValuesFieldName)
      ->setFilter(std::make_unique<common::BigintRange>(10, 20, false));
  NIMBLE_ASSERT_USER_THROW(
      ([&] {
        auto readers = makeReaders(input, file, scanSpec);
        auto result = BaseVector::create(input->type(), 0, pool());
        readers.rowReader->next(10, result);
      })(),
      "Hybrid FlatMap does not support filters on map values.");
}

// Extraction pushdown is rejected. With a delta update the reader returns the
// whole map, and the extraction applies after the update.
TEST_P(HybridFlatMapColumnReaderTest, extractionRejectedUnlessDeltaUpdate) {
  auto input = makeRowVector({makeMapVector<int32_t, int64_t>({
      {{1, 10}, {2, 20}},
      {{2, 30}, {7, 70}},
  })});
  auto file = writeHybridFlatMapFile(input);
  for (const auto extractionType :
       {common::ScanSpec::ExtractionType::kKeys,
        common::ScanSpec::ExtractionType::kSize}) {
    SCOPED_TRACE(static_cast<int>(extractionType));
    auto scanSpec = std::make_shared<common::ScanSpec>("root");
    scanSpec->addAllChildFields(*input->type());
    scanSpec->childByName("c0")->setExtractionType(extractionType);
    NIMBLE_ASSERT_USER_THROW(
        ([&] {
          auto readers = makeReaders(input, file, scanSpec);
          auto result = BaseVector::create(input->type(), 0, pool());
          readers.rowReader->next(10, result);
          result->as<RowVector>()->childAt(0)->loadedVector();
        })(),
        "Hybrid FlatMap does not support extraction pushdown.");
  }
  {
    SCOPED_TRACE("delta update");
    NoOpDeltaColumnUpdater deltaUpdate;
    auto scanSpec = std::make_shared<common::ScanSpec>("root");
    scanSpec->addAllChildFields(*input->type());
    auto* c0 = scanSpec->childByName("c0");
    c0->setExtractionType(common::ScanSpec::ExtractionType::kKeys);
    c0->setDeltaUpdate(&deltaUpdate);
    auto readers = makeReaders(input, file, scanSpec);
    validate(*input, /*batchSize=*/10, *readers.rowReader);
  }
  const auto expectChildExtractionThrows = [&](std::string_view childName,
                                               std::string_view message) {
    auto scanSpec = std::make_shared<common::ScanSpec>("root");
    scanSpec->addAllChildFields(*input->type());
    scanSpec->childByName("c0")
        ->childByName(std::string(childName))
        ->setExtractionType(common::ScanSpec::ExtractionType::kSize);
    NIMBLE_ASSERT_USER_THROW(
        ([&] {
          auto readers = makeReaders(input, file, scanSpec);
          auto result = BaseVector::create(input->type(), 0, pool());
          readers.rowReader->next(10, result);
          result->as<RowVector>()->childAt(0)->loadedVector();
        })(),
        message);
  };
  {
    SCOPED_TRACE("map keys");
    expectChildExtractionThrows(
        common::ScanSpec::kMapKeysFieldName,
        "Hybrid FlatMap does not support extraction pushdown on map keys.");
  }
  {
    SCOPED_TRACE("map values");
    expectChildExtractionThrows(
        common::ScanSpec::kMapValuesFieldName,
        "Hybrid FlatMap does not support extraction pushdown on map values.");
  }
}

INSTANTIATE_TEST_SUITE_P(
    HybridFlatMapColumnReaderTests,
    HybridFlatMapColumnReaderTest,
    ::testing::Values(
        HybridFlatMapColumnReaderTestParam{
            false,
            false,
            HybridFlatMap::KeyPresenceMode::kBitmap},
        HybridFlatMapColumnReaderTestParam{
            true,
            true,
            HybridFlatMap::KeyPresenceMode::kBitmap},
        HybridFlatMapColumnReaderTestParam{
            false,
            false,
            HybridFlatMap::KeyPresenceMode::kKeyList},
        HybridFlatMapColumnReaderTestParam{
            false,
            true,
            HybridFlatMap::KeyPresenceMode::kKeyList}),
    [](const ::testing::TestParamInfo<HybridFlatMapColumnReaderTestParam>&
           info) { return testName(info.param); });

} // namespace
} // namespace facebook::nimble
