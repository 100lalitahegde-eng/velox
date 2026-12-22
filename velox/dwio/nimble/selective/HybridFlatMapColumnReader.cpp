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

#include "velox/dwio/nimble/selective/HybridFlatMapColumnReader.h"

#include <algorithm>
#include <bit>
#include <limits>
#include <numeric>
#include <optional>
#include <string>

#include <folly/Conv.h>
#include <folly/container/F14Map.h>

#include "velox/common/testutil/TestValue.h"
#include "velox/dwio/common/Options.h"
#include "velox/dwio/common/SelectiveColumnReaderInternal.h"
#include "velox/dwio/common/SelectiveStructColumnReader.h"
#include "velox/dwio/nimble/common/HybridFlatMap.h"
#include "velox/dwio/nimble/common/SchemaReader.h"
#include "velox/dwio/nimble/common/Vector.h"
#include "velox/dwio/nimble/selective/ChunkedDecoder.h"
#include "velox/dwio/nimble/selective/ColumnReader.h"

namespace facebook::nimble {

using namespace facebook::velox;

namespace {

// Decodes 'numKeys' keys that the file stores as 'FileKeyType' into 'keys'.
// A map read with another integer key type than the file's converts each
// key, and fails on a key that type cannot hold.
template <typename FileKeyType, typename T>
void decodeHybridFlatMapIntegerKeys(
    uint64_t numKeys,
    ChunkedDecoder& decoder,
    std::vector<T>& keys) {
  keys.resize(numKeys);
  if constexpr (std::is_same_v<FileKeyType, T>) {
    decoder.decodeNullable(
        /*nulls=*/nullptr, keys.data(), numKeys, /*incomingNulls=*/nullptr);
  } else {
    std::vector<FileKeyType> fileKeys(numKeys);
    decoder.decodeNullable(
        /*nulls=*/nullptr,
        fileKeys.data(),
        numKeys,
        /*incomingNulls=*/nullptr);
    for (uint64_t i = 0; i < numKeys; ++i) {
      const auto key = folly::tryTo<T>(fileKeys[i]);
      NIMBLE_USER_CHECK(
          key.hasValue(),
          "Hybrid FlatMap key must fit the requested key type: {}, {}",
          fileKeys[i],
          TypeTraits<T>::dataType);
      keys[i] = key.value();
    }
  }
}

// Decodes the 'numKeys' integer keys of a key-presence list into 'keys'.
// The file may store keys narrower or wider than the requested key type.
// Lists the data types that cannot hold integer keys, so a new data type is
// flagged here, and fails after the switch for values outside DataType.
template <typename T>
void decodeHybridFlatMapKeyList(
    uint64_t numKeys,
    std::string_view streamName,
    ChunkedDecoder& decoder,
    std::vector<T>& keys) {
  const auto dataType = decoder.currentEncoding()->dataType();
  switch (dataType) {
    case DataType::Int8:
      decodeHybridFlatMapIntegerKeys<int8_t>(numKeys, decoder, keys);
      return;
    case DataType::Int16:
      decodeHybridFlatMapIntegerKeys<int16_t>(numKeys, decoder, keys);
      return;
    case DataType::Int32:
      decodeHybridFlatMapIntegerKeys<int32_t>(numKeys, decoder, keys);
      return;
    case DataType::Int64:
      decodeHybridFlatMapIntegerKeys<int64_t>(numKeys, decoder, keys);
      return;
    case DataType::Undefined:
    case DataType::Uint8:
    case DataType::Uint16:
    case DataType::Uint32:
    case DataType::Uint64:
    case DataType::Float:
    case DataType::Double:
    case DataType::Bool:
    case DataType::String:
      break;
  }
  NIMBLE_FILE_FAIL(
      "Hybrid FlatMap metadata stream must hold integer keys: {}, {}",
      streamName,
      dataType);
}

// Decodes a Hybrid FlatMap metadata stream into 'values' and returns its
// number of values, or 0 when the stream is absent. Key-presence bitmaps and
// in-map streams decode into packed bits, and the keys a Default group lists
// in a stripe decode into typed keys. String keys view the decoder's chunk,
// which stays loaded while the decoder lives. The writer never splits these
// streams into chunks, so a second chunk means a corrupt file.
template <typename Values>
uint32_t readHybridFlatMapMetadata(
    std::string_view streamName,
    ChunkedDecoder* decoder,
    Values& values) {
  // Keeps the capacity, which nimble::Vector::clear() frees, for callers
  // that reuse 'values'.
  values.resize(0);
  if (decoder == nullptr) {
    return 0;
  }
  decoder->ensureLoaded();
  const auto* encoding = decoder->currentEncoding();
  NIMBLE_CHECK_FILE(
      !encoding->isNullable(),
      "Hybrid FlatMap metadata stream must not contain nulls: {}",
      streamName);

  // velox::bits takes int32_t bit positions.
  NIMBLE_CHECK_FILE_LE(
      decoder->remainingValues(),
      std::numeric_limits<int32_t>::max(),
      "Hybrid FlatMap metadata stream value count exceeds the supported maximum: {}",
      streamName);
  const auto numValues = static_cast<uint32_t>(decoder->remainingValues());

  // The container type picks the stream: packed bits for a key-presence bitmap
  // or in-map stream, StringView or integer keys for a key list.
  if constexpr (std::is_same_v<Values, nimble::Vector<uint64_t>>) {
    NIMBLE_CHECK_FILE_EQ(
        encoding->dataType(),
        DataType::Bool,
        "Hybrid FlatMap metadata stream must be boolean: {}",
        streamName);
    values.resize(bits::nwords(numValues), 0);
    decoder->nextBools(values.data(), numValues, /*incomingNulls=*/nullptr);
  } else if constexpr (std::is_same_v<Values, std::vector<StringView>>) {
    NIMBLE_CHECK_FILE_EQ(
        encoding->dataType(),
        DataType::String,
        "Hybrid FlatMap metadata stream must hold string keys: {}",
        streamName);
    std::vector<std::string_view> views(numValues);
    decoder->decodeNullable(
        /*nulls=*/nullptr, views.data(), numValues, /*incomingNulls=*/nullptr);
    values.reserve(numValues);
    for (const auto& view : views) {
      values.emplace_back(view.data(), view.size());
    }
  } else {
    decodeHybridFlatMapKeyList(numValues, streamName, *decoder, values);
  }
  decoder->ensureLoaded();
  NIMBLE_CHECK_FILE_EQ(
      decoder->remainingValues(),
      0,
      "Hybrid FlatMap metadata stream must have one encoded chunk per decode run: {}",
      streamName);
  return numValues;
}

// Returns whether 'key' passes the map keys filter.
template <typename T>
bool passesKeyFilter(const common::ScanSpec& keysSpec, T key) {
  const auto* keyFilter = keysSpec.filter();
  return keyFilter == nullptr || common::applyFilter(*keyFilter, key);
}

// Returns 'integerKeys' as schema keys. Schema keys are canonical, so an
// integer key is the decimal form of its value.
std::vector<std::string> toSchemaKeys(const std::vector<int64_t>& integerKeys) {
  std::vector<std::string> keys;
  keys.reserve(integerKeys.size());
  for (const auto key : integerKeys) {
    keys.push_back(std::to_string(key));
  }
  return keys;
}

// Returns the schema keys that 'keyFilter' passes when the filter lists them,
// or std::nullopt otherwise, in which case the groups are found by testing
// each schema key. Subscript pushdown builds such filters: BytesValues for
// string keys, and for integer keys BigintValues, or a BigintRange when the
// keys are consecutive. Only a one-key range, a single subscript, is listed.
std::optional<std::vector<std::string>> selectedKeyList(
    const common::Filter* keyFilter) {
  if (keyFilter == nullptr) {
    return std::nullopt;
  }
  switch (keyFilter->kind()) {
    case common::FilterKind::kBytesValues: {
      const auto& keys = keyFilter->as<common::BytesValues>()->values();
      return std::vector<std::string>{keys.begin(), keys.end()};
    }
    case common::FilterKind::kBigintValuesUsingHashTable:
      return toSchemaKeys(
          keyFilter->as<common::BigintValuesUsingHashTable>()->values());
    case common::FilterKind::kBigintValuesUsingBitmask:
      return toSchemaKeys(
          keyFilter->as<common::BigintValuesUsingBitmask>()->values());
    case common::FilterKind::kBigintRange: {
      const auto* range = keyFilter->as<common::BigintRange>();
      if (!range->isSingleValue()) {
        return std::nullopt;
      }
      return toSchemaKeys({range->lower()});
    }
    default:
      return std::nullopt;
  }
}

// Returns whether 'keyFilter' is a range filled by the 'numSelectedSchemaKeys'
// schema keys that pass it, so that it passes no other key. Schema keys are
// distinct, so they fill the range when they are as many as its keys.
bool rangeFilledBySchemaKeys(
    const common::Filter* keyFilter,
    uint64_t numSelectedSchemaKeys) {
  if (keyFilter == nullptr ||
      keyFilter->kind() != common::FilterKind::kBigintRange ||
      numSelectedSchemaKeys == 0) {
    return false;
  }
  const auto* range = keyFilter->as<common::BigintRange>();

  // A key passed, so lower() <= upper() and the difference is exact in
  // uint64_t. The range holds one more key than the difference.
  return numSelectedSchemaKeys - 1 ==
      static_cast<uint64_t>(range->upper()) -
      static_cast<uint64_t>(range->lower());
}

// A Hybrid FlatMap group that holds a key that passes the keys filter: its
// typed catalog keys, the decoders of its metadata streams and the reader of
// its shared value stream. The column reader decodes its layout and values in
// each stripe.
template <typename T>
struct HybridFlatMapGroup {
  explicit HybridFlatMapGroup(memory::MemoryPool* pool)
      : inMapBits{pool}, valueRows{pool} {}

  // Whether the group lists its keys in each stripe instead of in the schema.
  // Loading the stripe then fills keys and selected.
  bool useKeyPresentList{false};
  // Typed catalog keys in key-presence order. StringView keys view the file
  // schema, which the column reader's NimbleData keeps alive. A group that
  // lists its keys replaces them with views of the loaded chunk of
  // keyPresence.
  std::vector<T> keys;
  // Whether each catalog key passes the keys filter.
  std::vector<bool> selected;
  // Null when the stream is absent from the stripe.
  std::unique_ptr<ChunkedDecoder> keyPresence;
  std::unique_ptr<ChunkedDecoder> inMap;
  // Whether the value subtree has a stream in the stripe.
  bool hasValueStreams{false};
  // Reads the group's shared value stream. A value without a stream reads as
  // null, and a ROW without a nulls stream as a non-null row.
  std::unique_ptr<dwio::common::SelectiveColumnReader> valueReader;

  // The members below are set when the stripe is loaded.
  // Key-major in-map bits, which the group's key nodes point into.
  nimble::Vector<uint64_t> inMapBits;
  // Value stream positions of the selected keys' values, ascending. Kept
  // alive because the value reader refers to its last read rows.
  raw_vector<vector_size_t> valueRows;
};

// A selected key of a selected group that is present in the stripe. Its rows
// are a slice of the group's in-map bits, and its values a range of the
// stripe's values, so each batch converts it directly to map entries.
template <typename T>
struct HybridFlatMapKeyNode {
  // Returned as the map key. copyKeyStrings() moves a non-inline StringView
  // key into the column reader's key buffer.
  T key;
  // Key-major in-map bits of the key's group.
  const uint64_t* inMapBits;
  // First bit of the key in inMapBits.
  int32_t inMapStart;
  // Index into the stripe values of the key's first value in a non-null map
  // the column reader has not yet counted. Equals the end of the key's values
  // when no later map holds the key.
  vector_size_t nextValue;
};

// Reads the Hybrid FlatMap schema and builds the selected groups: the groups
// that hold a key that passes the keys filter. Only their selected keys are
// later converted to rows. It enqueues their streams, and streams enqueued
// after the stripe is loaded would never be read, so the column reader calls
// it from its constructor.
//
// Example: a schema has the explicit groups {1, 5} and {2, 3}, and a Default
// group that lists its keys in each stripe. A keys filter that lists keys 1
// and 9, such as the BigintValues filter of a subscript pushdown, makes
// groupsHoldingKeys() look up only these two keys. It finds group {1, 5} for
// key 1. No explicit group lists key 9, so it finds Default for it. Group
// {2, 3} is skipped without parsing its keys. The result is:
//   group {1, 5}: keys [1, 5], selected [true, false]
//   Default: keys [], selected []
// Each gets a decoder for each of its key-presence and in-map streams that
// the stripe has, and a value reader. A group with no stream in the stripe is
// left out.
template <typename T>
std::vector<HybridFlatMapGroup<T>> makeHybridFlatMapGroups(
    const TypePtr& requestedType,
    const std::shared_ptr<const dwio::common::TypeWithId>& fileType,
    const common::ScanSpec& keysSpec,
    NimbleParams& params,
    NimbleData& nimbleData,
    common::ScanSpec& valuesSpec,
    memory::MemoryPool& pool) {
  const auto& hybridFlatMapType = params.nimbleType()->asHybridFlatMap();
  const auto& hybridFlatMap = hybridFlatMapType.hybridFlatMap();
  auto& streams = params.streams();

  // A keys filter that lists its keys finds the groups to read in the key
  // index, so the keys of the other groups are never parsed.
  const auto selectedKeys = selectedKeyList(keysSpec.filter());
  const auto holdsSelectedKeys = selectedKeys.has_value()
      ? hybridFlatMap.groupsHoldingKeys(*selectedKeys)
      : std::vector<bool>{};

  // Schema keys that pass the filter. Default has the largest group ID, so
  // the loop reaches it after counting them all.
  uint64_t numSelectedSchemaKeys{0};
  std::vector<HybridFlatMapGroup<T>> groups;
  for (size_t i = 0; i < hybridFlatMapType.groupCount(); ++i) {
    if (selectedKeys.has_value() && !holdsSelectedKeys[i]) {
      continue;
    }
    const auto& schema = hybridFlatMapType.groupAt(i);
    HybridFlatMapGroup<T> group{&pool};
    group.useKeyPresentList =
        hybridFlatMapType.useKeyPresentList(schema.groupId);

    // A Default group that lists its keys has no schema keys, so the loop
    // below adds nothing for it and this initial value decides whether it is
    // read. It holds every key in no explicit group. With a key list, it got
    // here only because one of the listed keys is in no explicit group.
    // Without one, the filter may pass such a key, unless it is a range that
    // the schema keys passing it fill. Otherwise it is read whenever it has
    // streams.
    bool anySelected{
        group.useKeyPresentList &&
        !rangeFilledBySchemaKeys(keysSpec.filter(), numSelectedSchemaKeys)};

    // Keeps the keys and their filter results in key-presence order, the order
    // of the group's key-presence bits, which loadGroup() indexes them by.
    // Empty for a Default group that lists its keys. Its keys come from each
    // stripe's key list, which loadGroup() decodes and filters.
    group.keys.reserve(schema.groupKeys.size());
    group.selected.reserve(schema.groupKeys.size());
    for (const auto& catalogKey : schema.groupKeys) {
      group.keys.push_back(HybridFlatMap::parseKey<T>(catalogKey));
      const bool selected = passesKeyFilter(keysSpec, group.keys.back());
      group.selected.push_back(selected);
      anySelected |= selected;
      numSelectedSchemaKeys += selected;
    }

    // A group with schema keys, an explicit group or a bitmap Default, is read
    // when one of its keys passes the filter. Keys are unique across groups, so
    // no other group holds the selected keys.
    if (!anySelected) {
      continue;
    }
    group.keyPresence =
        nimbleData.makeMetadataDecoder(schema.keyPresenceDescriptor);
    group.inMap = nimbleData.makeMetadataDecoder(schema.inMapDescriptor);
    group.hasValueStreams =
        visitPresenceStreamOffsets(*schema.valueType, [&](offset_size offset) {
          return streams.hasStream(static_cast<int>(offset));
        });

    // The writer omits every stream of a group without data in the stripe.
    if (group.keyPresence == nullptr && group.inMap == nullptr &&
        !group.hasValueStreams) {
      continue;
    }
    auto childParams = params.makeChildParams(schema.valueType);
    group.valueReader = buildColumnReader(
        requestedType->childAt(1),
        fileType->childAt(1),
        childParams,
        valuesSpec,
        /*isRoot=*/false);

    common::testutil::TestValue::adjust(
        "facebook::nimble::makeHybridFlatMapGroups",
        const_cast<HybridFlatMapType::Group*>(&schema));
    groups.push_back(std::move(group));
  }
  return groups;
}

template <typename T>
class HybridFlatMapReadHelper;

// Reads a Hybrid FlatMap column as a MAP, whose entries are the selected keys
// of the selected groups.
template <typename T>
class HybridFlatMapColumnReader final
    : public dwio::common::SelectiveColumnReader {
 public:
  HybridFlatMapColumnReader(
      const TypePtr& requestedType,
      const std::shared_ptr<const dwio::common::TypeWithId>& fileType,
      NimbleParams& params,
      common::ScanSpec& scanSpec)
      : SelectiveColumnReader(requestedType, fileType, params, scanSpec),
        readHelper_{makeReadHelper(params)} {}

 private:
  // Checks that the scan spec reads whole maps without a filter on their
  // values, and returns the read helper over the selected groups.
  HybridFlatMapReadHelper<T> makeReadHelper(NimbleParams& params) {
    auto* keysSpec = scanSpec_->getOrCreateChild(
        common::Subfield(common::ScanSpec::kMapKeysFieldName));
    auto* valuesSpec = scanSpec_->getOrCreateChild(
        common::Subfield(common::ScanSpec::kMapValuesFieldName));

    // All keys of a group share one value reader, so a value filter cannot be
    // applied per key.
    NIMBLE_USER_CHECK(
        !valuesSpec->hasFilter(),
        "Hybrid FlatMap does not support filters on map values.");

    // Extraction pushdown is not implemented for the key-major layout. With a
    // delta update the column reader returns the whole map and the extraction
    // is applied after the update.
    if (scanSpec_->extractionType() !=
        common::ScanSpec::ExtractionType::kNone) {
      NIMBLE_USER_CHECK_NOT_NULL(
          scanSpec_->deltaUpdate(),
          "Hybrid FlatMap does not support extraction pushdown.");
    }
    NIMBLE_USER_CHECK(
        keysSpec->extractionType() == common::ScanSpec::ExtractionType::kNone,
        "Hybrid FlatMap does not support extraction pushdown on map keys.");
    NIMBLE_USER_CHECK(
        valuesSpec->extractionType() == common::ScanSpec::ExtractionType::kNone,
        "Hybrid FlatMap does not support extraction pushdown on map values.");
    keysSpec->setProjectOut(true);
    valuesSpec->setProjectOut(true);

    // A filter-only column needs only the nulls stream.
    std::vector<HybridFlatMapGroup<T>> groups;
    if (scanSpec_->keepValues()) {
      // Part 1: reads the schema and builds the selected groups.
      groups = makeHybridFlatMapGroups<T>(
          requestedType_,
          fileType_,
          *keysSpec,
          params,
          formatData().template as<NimbleData>(),
          *valuesSpec,
          *pool_);
    }
    return HybridFlatMapReadHelper<T>{
        requestedType_, pool_, *keysSpec, std::move(groups)};
  }

 public:
  uint64_t skip(uint64_t numValues) final {
    return readHelper_.skip(formatData(), numValues);
  }

  // Reads the map nulls of 'rows' and moves the cursor over the non-null maps
  // of the read range. It decodes nothing from the groups.
  void read(int64_t offset, const RowSet& rows, const uint64_t* incomingNulls)
      final {
    // Skips to 'offset' and reads the map nulls of rows [0, rows.back()] into
    // nullsInReadRange_.
    prepareRead<char>(offset, rows, incomingNulls);
    readHelper_.read(*this, offset, rows);
  }

  void getValues(const RowSet& rows, VectorPtr* result) final {
    const auto numRows = static_cast<vector_size_t>(rows.size());
    if (*result != nullptr &&
        (*result)->encoding() == VectorEncoding::Simple::MAP) {
      BaseVector::prepareForReuse(*result, numRows);
    } else {
      *result = BaseVector::create(requestedType_, numRows, pool_);
    }
    auto* map = (*result)->asUnchecked<MapVector>();
    auto* rawOffsets = map->mutableOffsets(numRows)->asMutable<vector_size_t>();
    auto* rawSizes = map->mutableSizes(numRows)->asMutable<vector_size_t>();

    // Part 2: reads the values of the selected keys of the selected groups
    // for the whole stripe, once per stripe. Maps that are all null need no
    // stripe load.
    const bool anyNonNull =
        readHelper_.anyNonNullMap(rows, rawNullsInReadRange());
    if (anyNonNull) {
      readHelper_.loadKeyNodes();
    }

    // Part 3: converts the selected keys to the rows of this batch, first the
    // map sizes and offsets, then the map keys and values.
    const auto numEntries = readHelper_.calculateOffsets(
        rows, rawNullsInReadRange(), anyNonNull, rawOffsets, rawSizes);
    BaseVector::prepareForReuse(map->mapKeys(), numEntries);
    if (numEntries > 0) {
      readHelper_.fillEntries(numRows, numEntries, rawOffsets, *map);
    } else {
      BaseVector::prepareForReuse(map->mapValues(), 0);
    }
    setComplexNulls(rows, *result);
  }

  void seekToRowGroup(int64_t /*index*/) final {
    NIMBLE_UNREACHABLE("Nimble files have no row groups.");
  }

 private:
  // The base seekTo() skips through skipNulls() when the scan spec reads only
  // nulls, which would not move the non-null cursor.
  bool readsNullsOnly() const final {
    return false;
  }

  // The selected groups, key nodes and cursor of the column in the stripe.
  HybridFlatMapReadHelper<T> readHelper_;
};

// The state of one Hybrid FlatMap column in one stripe: the selected groups,
// the key nodes, the stripe values and a cursor over the non-null maps.
// HybridFlatMapColumnReader and HybridFlatMapAsStructColumnReader each own
// one, since they derive from different Velox readers. The readers convert
// the selected keys of the selected groups directly to rows, in three parts:
// 1. makeHybridFlatMapGroups() reads the schema and builds the selected
//    groups, the groups that hold a selected key.
// 2. loadKeyNodes() reads only the selected keys of the selected groups: the
//    in-map bits and values of each selected key in the stripe. Each group
//    stores the values of all its keys in one value stream, key after key, so
//    batches of consecutive rows read scattered value positions. The first
//    getValues() of a stripe that returns a non-null map therefore decodes the
//    group metadata and reads the values of the selected keys for the whole
//    stripe. read() and skip() only move a cursor over the non-null maps.
// 3. calculateOffsets() and fillEntries() convert the selected keys directly
//    to the rows of each batch: the map sizes and offsets, then the map keys
//    and values. The struct reader instead copies the entries of each selected
//    key into the field of the key.
template <typename T>
class HybridFlatMapReadHelper {
 public:
  HybridFlatMapReadHelper(
      const TypePtr& requestedType,
      memory::MemoryPool* pool,
      const common::ScanSpec& keysSpec,
      std::vector<HybridFlatMapGroup<T>> groups)
      : requestedType_{requestedType},
        pool_{pool},
        keysSpec_{&keysSpec},
        groups_{std::move(groups)} {}

  // Finishes the read() of 'reader' after its prepareRead(), which only the
  // reader can call: applies the map filter, records the read range, moves the
  // cursor over its non-null maps, and sets the read offset of 'reader' past
  // it. It decodes nothing from the groups. getValues() later converts the
  // maps it returns, using the range: firstNonNullInReadRange_, the position of
  // the range's first non-null map among the stripe's non-null maps, and
  // numNonNullsInReadRange_, the number of non-null maps in the range.
  //
  // Example: a stripe holds the non-null maps {1:a, 2:b, 7:c}, {5:d, 3:e} and
  // {1:f, 9:g}, and the first read covers rows 0 to 2. read() sets
  // firstNonNullInReadRange_ to 0 and numNonNullsInReadRange_ to 3, and moves
  // the cursor to 3. A filter on another column then drops row 1, so
  // getValues() gets rows 0 and 2, and forEachEntry() walks the in-map bits of
  // non-null maps 0 to 2 to build their maps.
  void read(
      dwio::common::SelectiveColumnReader& reader,
      int64_t offset,
      const RowSet& rows) {
    if (const auto* filter = reader.scanSpec()->filter()) {
      // A map filter can only test whether the map is null, so it is applied
      // here from the nulls stream alone.
      const auto kind = filter->kind();
      if (kind != common::FilterKind::kIsNull &&
          kind != common::FilterKind::kIsNotNull) {
        NIMBLE_USER_FAIL(
            "Hybrid FlatMap supports only IS NULL and IS NOT NULL map filters: {}",
            filter->toString());
      }
      reader.filterNulls<int32_t>(
          rows, kind == common::FilterKind::kIsNull, /*extractValues=*/false);
    }

    // The range starts at the cursor. Only non-null maps have in-map bits, so
    // the range is counted in non-null maps.
    const vector_size_t numRows = rows.back() + 1;
    const auto* nulls = reader.rawNullsInReadRange();
    firstNonNullInReadRange_ = nextNonNullRow_;
    numNonNullsInReadRange_ = nulls != nullptr
        ? static_cast<uint32_t>(bits::countNonNulls(nulls, 0, numRows))
        : numRows;
    advanceNonNullCursor(numNonNullsInReadRange_, "read");
    reader.setReadOffset(offset + numRows);
  }

  // Skips the map nulls of the next 'numValues' rows in 'formatData' and moves
  // the cursor over their non-null maps. Returns the number of non-null maps.
  uint64_t skip(dwio::common::FormatData& formatData, uint64_t numValues) {
    const auto numNonNulls =
        formatData.skipNulls(numValues, /*nullsOnly=*/false);
    advanceNonNullCursor(static_cast<uint32_t>(numNonNulls), "skip");
    return numNonNulls;
  }

  // Moves the cursor over 'numNonNulls' non-null maps.
  void advanceNonNullCursor(uint32_t numNonNulls, std::string_view operation) {
    nextNonNullRow_ += numNonNulls;
    NIMBLE_CHECK_FILE_LE(
        nextNonNullRow_,
        nonNullRowBound_,
        "Hybrid FlatMap cursor exceeds group row count: {}",
        operation);
  }

  // Decodes the layout of every selected group and reads the values of its
  // selected keys for the whole stripe, as one key node per selected present
  // key.
  //
  // Example: a read selects keys 1 and 9 in the stripe of the read() example.
  // loadGroup() adds key node 1 and returns [a, f] for group {1, 5}, then adds
  // key node 9 and returns [g] for Default. Key 9's values follow [a, f], so
  // its nextValue moves from 0 to 2. Its inMapStart stays an offset into
  // Default's in-map bits:
  //   key 1: inMapStart 0, nextValue 0
  //   key 9: inMapStart 3, nextValue 2
  void loadKeyNodes() {
    if (loaded_) {
      return;
    }
    loaded_ = true;
    nimble::Vector<uint64_t> keyPresenceBits{pool_};

    // TODO: Read every group's values into one flat vector instead of one
    // vector per group that concatenateGroupValues() copies.
    std::vector<VectorPtr> groupValues;
    uint64_t numValues{0};
    for (auto& group : groups_) {
      const auto firstKeyNode = keyNodes_.size();
      auto values = loadGroup(group, keyPresenceBits);
      if (values == nullptr) {
        continue;
      }
      NIMBLE_CHECK_FILE_LE(
          numValues + values->size(),
          static_cast<uint64_t>(std::numeric_limits<vector_size_t>::max()),
          "Hybrid FlatMap stripe values exceed the vector size limit.");

      // The stripe values place the groups one after another, so the group's
      // key nodes index its values from the values of the groups before it.
      for (auto i = firstKeyNode; i < keyNodes_.size(); ++i) {
        keyNodes_[i].nextValue += static_cast<vector_size_t>(numValues);
      }
      numValues += values->size();
      groupValues.push_back(std::move(values));
    }
    stripeValues_ = concatenateGroupValues(numValues, groupValues);
    if constexpr (std::is_same_v<T, StringView>) {
      copyKeyStrings();
    }
  }

  // Decodes the metadata and layout of 'group' in the stripe, adds a key node
  // for each selected present key, and returns the values of those keys, or
  // null when the group has none. The key nodes index the returned values.
  // 'keyPresenceBits' is scratch space that the groups share.
  //
  // Example: a read selects keys 1 and 9 in the stripe of the read() example.
  //   group {1, 5}: in-map 1 0 1 | 0 1 0, value stream [a, f, d]
  //     -> key node 1 (inMapStart 0, nextValue 0), returns [a, f]
  //   Default listing 7, 9: in-map 1 0 0 | 0 0 1, value stream [c, g]
  //     -> key node 9 (inMapStart 3, nextValue 0), returns [g]
  // Only the values of the selected keys are read.
  VectorPtr loadGroup(
      HybridFlatMapGroup<T>& group,
      nimble::Vector<uint64_t>& keyPresenceBits) {
    const auto metadata = readGroupMetadata(group, keyPresenceBits);

    // Counts each present key's values, including those of unselected keys,
    // because they still take positions in the value stream.
    HybridFlatMapGroupLayout layout;
    decodeHybridFlatMapGroupLayout(
        metadata,
        [&](uint32_t key) {
          return bits::isBitSet(keyPresenceBits.data(), key);
        },
        [&](uint32_t /*key*/,
            uint32_t /*presentKey*/,
            uint32_t inMapBegin,
            uint32_t inMapEnd,
            uint32_t /*firstValue*/) {
          // velox::bits takes int32_t bit positions, and
          // readHybridFlatMapMetadata() keeps the in-map stream within them.
          return static_cast<uint32_t>(bits::countBits(
              group.inMapBits.data(),
              static_cast<int32_t>(inMapBegin),
              static_cast<int32_t>(inMapEnd)));
        },
        // Error messages format the typed key.
        [&](uint32_t key) { return group.keys[key]; },
        layout);
    if (layout.empty()) {
      return nullptr;
    }
    NIMBLE_CHECK_FILE_LE(
        nextNonNullRow_,
        layout.numNonNullRows,
        "Hybrid FlatMap read exceeds group row count.");

    // Later reads and skips check the cursor against the smallest group row
    // count, which covers every group.
    nonNullRowBound_ = std::min(nonNullRowBound_, layout.numNonNullRows);
    addKeyNodes(layout, group);

    // Readers index the last row of a read, so they cannot read no rows.
    if (group.valueRows.empty()) {
      return nullptr;
    }
    return readGroupValues(group);
  }

  // Decodes the key-presence and in-map streams of 'group' in the stripe and
  // returns their sizes. A group that lists its keys takes the stripe's keys
  // and tests each against the keys filter. A key-presence bitmap is decoded
  // into 'keyPresenceBits'.
  HybridFlatMapGroupMetadata readGroupMetadata(
      HybridFlatMapGroup<T>& group,
      nimble::Vector<uint64_t>& keyPresenceBits) {
    // Stay std::nullopt and 0 without a key-presence bitmap: the group lists
    // its keys, or the stripe omits the bitmap.
    std::optional<uint32_t> numAllKeyPresenceBits;
    uint32_t numSetKeyPresenceBits{0};
    if (group.useKeyPresentList) {
      readHybridFlatMapMetadata(
          "key-presence-list", group.keyPresence.get(), group.keys);
      group.selected.clear();
      group.selected.reserve(group.keys.size());
      for (const auto& key : group.keys) {
        group.selected.push_back(passesKeyFilter(*keysSpec_, key));
      }
    } else {
      const auto numKeyPresenceBits = readHybridFlatMapMetadata(
          "key-presence", group.keyPresence.get(), keyPresenceBits);
      if (numKeyPresenceBits > 0) {
        numAllKeyPresenceBits = numKeyPresenceBits;
        numSetKeyPresenceBits = static_cast<uint32_t>(bits::countBits(
            keyPresenceBits.data(),
            0,
            static_cast<int32_t>(numKeyPresenceBits)));
      }
    }
    const auto numInMap =
        readHybridFlatMapMetadata("in-map", group.inMap.get(), group.inMapBits);
    return HybridFlatMapGroupMetadata{
        .numKeys = static_cast<uint32_t>(group.keys.size()),
        .numAllKeyPresenceBits = numAllKeyPresenceBits,
        .numSetKeyPresenceBits = numSetKeyPresenceBits,
        .numInMap = numInMap,
        .listsKeys = group.useKeyPresentList,
        .hasValueStreams = group.hasValueStreams,
    };
  }

  // Adds a key node for each selected present key of 'group', and sets
  // group.valueRows to the value stream positions of their values. A key's
  // values follow those of the selected keys before it in valueRows, which is
  // where its key node starts. Keys own disjoint ascending ranges of the value
  // stream, so the positions are ascending.
  //
  // Example: group {1, 5} of the loadGroup() example has the layout
  // numNonNullRows 3, presentKeys {0, 1} and valueStarts {0, 2, 3}. Key 1 gets
  // the key node (inMapStart 0, nextValue 0) and the value rows [0, 1]. Key 5
  // is not selected, so it gets neither.
  void addKeyNodes(
      const HybridFlatMapGroupLayout& layout,
      HybridFlatMapGroup<T>& group) {
    // Adds the key nodes first, so valueRows is sized once.
    vector_size_t numSelectedValues{0};
    for (uint32_t presentKey = 0; presentKey < layout.presentKeys.size();
         ++presentKey) {
      const auto key = layout.presentKeys[presentKey];
      if (!group.selected[key]) {
        continue;
      }

      // Present key p owns in-map bits [p * numNonNullRows,
      // (p + 1) * numNonNullRows), which readHybridFlatMapMetadata() keeps
      // within int32_t.
      keyNodes_.push_back(
          HybridFlatMapKeyNode<T>{
              .key = group.keys[key],
              .inMapBits = group.inMapBits.data(),
              .inMapStart =
                  static_cast<int32_t>(presentKey * layout.numNonNullRows),
              .nextValue = numSelectedValues,
          });
      numSelectedValues += static_cast<vector_size_t>(
          layout.valueStarts[presentKey + 1] - layout.valueStarts[presentKey]);
    }
    group.valueRows.resize(numSelectedValues);
    if (numSelectedValues == 0) {
      return;
    }
    auto* nextRow = group.valueRows.data();
    for (uint32_t presentKey = 0; presentKey < layout.presentKeys.size();
         ++presentKey) {
      if (!group.selected[layout.presentKeys[presentKey]]) {
        continue;
      }
      const auto firstPosition = layout.valueStarts[presentKey];
      const auto endPosition = layout.valueStarts[presentKey + 1];
      std::iota(
          nextRow,
          nextRow + (endPosition - firstPosition),
          static_cast<vector_size_t>(firstPosition));
      nextRow += endPosition - firstPosition;
    }
  }

  // Reads the values at group.valueRows of 'group's value stream.
  VectorPtr readGroupValues(HybridFlatMapGroup<T>& group) {
    // Struct readers fill a ROW result in place.
    VectorPtr values;
    if (const auto& type = requestedType_->childAt(1); type->isRow()) {
      values = BaseVector::create(type, 0, pool_);
    }
    group.valueReader->readWithTiming(
        /*offset=*/0, group.valueRows, /*incomingNulls=*/nullptr);
    group.valueReader->getValues(group.valueRows, &values);
    return values;
  }

  // Places the 'numValues' values of 'groupValues' in one vector, one group
  // after another, so that the map values of each batch are a dictionary over
  // it. The values of a single group are used without a copy.
  //
  // Example: [a, f] from group {1, 5} and [g] from Default in the loadGroup()
  // example give the stripe values [a, f, g]. loadKeyNodes() has moved the
  // nextValue of key 9 from 0 to 2 to match. A single group's values, such as
  // [g] alone, are used as they are.
  VectorPtr concatenateGroupValues(
      uint64_t numValues,
      std::vector<VectorPtr>& groupValues) {
    if (groupValues.size() <= 1) {
      return groupValues.empty() ? nullptr : std::move(groupValues.front());
    }
    auto values = BaseVector::create(
        requestedType_->childAt(1),
        static_cast<vector_size_t>(numValues),
        pool_);
    vector_size_t offset{0};
    for (auto& group : groupValues) {
      values->copy(group.get(), offset, 0, group->size());
      offset += group->size();
      group.reset();
    }
    return values;
  }

  // Copies the selected keys that do not fit inline into one buffer. Result
  // keys outlive the per-stripe reader and the file schema they view.
  void copyKeyStrings() {
    size_t numBytes{0};
    for (const auto& keyNode : keyNodes_) {
      if (!keyNode.key.isInline()) {
        numBytes += keyNode.key.size();
      }
    }
    if (numBytes == 0) {
      return;
    }
    keyStrings_ = AlignedBuffer::allocate<char>(numBytes, pool_);
    auto* data = keyStrings_->asMutable<char>();
    for (auto& keyNode : keyNodes_) {
      if (keyNode.key.isInline()) {
        continue;
      }
      const auto size = keyNode.key.size();
      memcpy(data, keyNode.key.data(), size);
      keyNode.key = StringView(data, static_cast<int32_t>(size));
      data += size;
    }
  }

  // Returns whether 'rows' holds a non-null map, given the map nulls 'nulls'
  // of the last read range. Stops at the first one.
  bool anyNonNullMap(const RowSet& rows, const uint64_t* nulls) const {
    if (nulls == nullptr) {
      return !rows.empty();
    }
    return std::any_of(rows.begin(), rows.end(), [&](vector_size_t row) {
      return !bits::isBitNull(nulls, row);
    });
  }

  // Sets the sizes and offsets of the maps at 'rows', the maps getValues()
  // returns, from the in-map bits of each key node, and returns the number of
  // map entries. 'nulls' are the map nulls of the last read range. Without a
  // non-null map, every map is empty.
  //
  // Example: rows [0, 2] of the read() example and the key nodes of the
  // loadGroup() example.
  //   key 1: maps 0 and 2 -> output rows 0 and 1
  //   key 9: map 2        -> output row 1
  //   sizes [1, 2], offsets [0, 1], 3 entries
  // Map 1 is not returned, so it has no output row.
  vector_size_t calculateOffsets(
      const RowSet& rows,
      const uint64_t* nulls,
      bool anyNonNull,
      vector_size_t* rawOffsets,
      vector_size_t* rawSizes) {
    const auto numRows = static_cast<vector_size_t>(rows.size());
    std::fill(rawSizes, rawSizes + numRows, 0);
    if (anyNonNull) {
      mapNonNullRows(rows, nulls);
      syncRanks();
      for (const auto& keyNode : keyNodes_) {
        forEachEntry(
            keyNode,
            [&](vector_size_t outputRow, vector_size_t /*stripeValueIndex*/) {
              ++rawSizes[outputRow];
            });
      }
    }
    vector_size_t numEntries{0};
    for (vector_size_t i = 0; i < numRows; ++i) {
      rawOffsets[i] = numEntries;
      numEntries += rawSizes[i];
    }
    return numEntries;
  }

  // Maps each non-null map of the last read range, whose map nulls are
  // 'nulls', to its position in 'rows'.
  void mapNonNullRows(const RowSet& rows, const uint64_t* nulls) {
    // Without nulls, 'rows' lists every row of the range when it is as long
    // as the range, since its rows ascend within it.
    outputRowsAreIdentity_ = nulls == nullptr &&
        rows.size() == static_cast<size_t>(numNonNullsInReadRange_);
    outputRowOfNonNull_.assign(numNonNullsInReadRange_, kNoOutputRow);
    vector_size_t nonNull{0};
    vector_size_t countedRows{0};
    for (vector_size_t i = 0; i < static_cast<vector_size_t>(rows.size());
         ++i) {
      const auto row = rows[i];
      if (nulls == nullptr) {
        outputRowOfNonNull_[row] = i;
        continue;
      }
      nonNull += static_cast<vector_size_t>(
          bits::countNonNulls(nulls, countedRows, row));
      countedRows = row;
      if (!bits::isBitNull(nulls, row)) {
        outputRowOfNonNull_[nonNull] = i;
      }
    }
  }

  // Counts the values of each key node up to the first non-null map of the
  // last read range. Reads that returned no values are counted here. Every
  // key node is synced at once, so one rankRow_ serves them all.
  void syncRanks() {
    for (auto& keyNode : keyNodes_) {
      keyNode.nextValue += bits::countBits(
          keyNode.inMapBits,
          keyNode.inMapStart + static_cast<int32_t>(rankRow_),
          keyNode.inMapStart + static_cast<int32_t>(firstNonNullInReadRange_));
    }
    rankRow_ = firstNonNullInReadRange_;
  }

  // Calls 'emit(outputRow, stripeValueIndex)' for each entry of 'keyNode' in
  // the last read range that getValues() returns. 'outputRow' is the position
  // of the entry's map in the getValues() rows, and 'stripeValueIndex' indexes
  // stripeValues_. This is where the key-major layout turns into rows: each
  // set in-map bit of the key is one entry of one map. calculateOffsets()
  // counts the entries and fillEntries() fills them. The batch must run
  // mapNonNullRows() and syncRanks() first.
  //
  // Example: a stripe holds the non-null maps {1:a, 2:b, 7:c}, {5:d, 3:e} and
  // {1:f, 9:g}. Keys 1 and 5 are in one group, keys 2 and 3 in another, and
  // keys 7 and 9 in a Default group that lists its keys. A read selects keys 1
  // and 9 and returns maps 0 and 2, so stripeValues_ is [a, f, g] and the key
  // nodes are:
  //   key 1: in-map bits 1 0 1, nextValue 0
  //   key 9: in-map bits 0 0 1, nextValue 2
  // Key 1 emits (outputRow 0, stripeValueIndex 0) for map 0 and (outputRow 1,
  // stripeValueIndex 1) for map 2. Key 9 emits (outputRow 1, stripeValueIndex
  // 2) for map 2. The maps are {1:a} and {1:f, 9:g}.
  template <typename Emit>
  void forEachEntry(const HybridFlatMapKeyNode<T>& keyNode, Emit emit) const {
    const auto begin =
        keyNode.inMapStart + static_cast<int32_t>(firstNonNullInReadRange_);
    auto stripeValueIndex = keyNode.nextValue;
    bits::forEachSetBit(
        keyNode.inMapBits,
        begin,
        begin + static_cast<int32_t>(numNonNullsInReadRange_),
        [&](int32_t inMapRow) {
          if (const auto outputRow = outputRowOfNonNull_[inMapRow - begin];
              outputRow != kNoOutputRow) {
            emit(outputRow, stripeValueIndex);
          }

          // A map that getValues() does not return still holds the key's
          // value, so the next value index advances anyway.
          ++stripeValueIndex;
        });
  }

  // Returns whether 'keyNode' is in every row that getValues() returns, when
  // those are all the rows of the last read range and none is null. Otherwise
  // returns false.
  bool coversEveryRow(const HybridFlatMapKeyNode<T>& keyNode) const {
    if (!outputRowsAreIdentity_) {
      return false;
    }
    const auto begin =
        keyNode.inMapStart + static_cast<int32_t>(firstNonNullInReadRange_);
    return bits::isAllSet(
        keyNode.inMapBits,
        begin,
        begin + static_cast<int32_t>(numNonNullsInReadRange_));
  }

  // Calls 'emit(outputRow, stripeValueIndex)' for each entry of 'keyNode', like
  // forEachEntry(). When getValues() returns every map of the last read range
  // and none is null, each 64-bit word of in-map bits that is all set and
  // inside the range gives one 'emitBlock(outputRow, stripeValueIndex)' call
  // for its 64 entries instead.
  template <typename Emit, typename EmitBlock>
  void forEachEntryOrBlock(
      const HybridFlatMapKeyNode<T>& keyNode,
      Emit emit,
      EmitBlock emitBlock) const {
    if (!outputRowsAreIdentity_) {
      forEachEntry(keyNode, emit);
      return;
    }
    const auto begin =
        keyNode.inMapStart + static_cast<int32_t>(firstNonNullInReadRange_);
    const auto* inMapBits = keyNode.inMapBits;
    auto stripeValueIndex = keyNode.nextValue;

    // Calls emit() for each set bit of 'word', the in-map bits of word
    // 'wordIndex' that are in the range.
    const auto emitSetBits = [&](int32_t wordIndex, uint64_t word) {
      for (; word != 0; word &= word - 1) {
        emit(
            wordIndex * 64 + std::countr_zero(word) - begin,
            stripeValueIndex++);
      }
    };
    bits::forEachWord(
        begin,
        begin + static_cast<int32_t>(numNonNullsInReadRange_),
        [&](int32_t wordIndex, uint64_t mask) {
          emitSetBits(wordIndex, inMapBits[wordIndex] & mask);
        },
        [&](int32_t wordIndex) {
          if (inMapBits[wordIndex] != std::numeric_limits<uint64_t>::max()) {
            emitSetBits(wordIndex, inMapBits[wordIndex]);
            return;
          }
          emitBlock(wordIndex * 64 - begin, stripeValueIndex);
          stripeValueIndex += 64;
        });
  }

  // Fills the 'numEntries' map keys and values of 'map', key node after key
  // node. Entries of a map follow group order, then key-presence order, as in
  // the batch reader. The map values are a dictionary over stripeValues_.
  // 'rawOffsets' serve as the next entry of each map while filling, and are
  // restored at the end.
  //
  // Example: the offsets of the calculateOffsets() example start at [0, 1].
  // Key 1 writes entry 0 for output row 0 and entry 1 for output row 1. Key 9
  // then writes entry 2 for output row 1:
  //   keys [1, 1, 9], indices [0, 1, 2] into stripeValues_ [a, f, g]
  //   offsets [0, 1] -> [1, 3] after the key nodes -> [0, 1] restored
  void fillEntries(
      vector_size_t numRows,
      vector_size_t numEntries,
      vector_size_t* rawOffsets,
      MapVector& map) {
    auto* flatKeys = map.mapKeys()->asChecked<FlatVector<T>>();
    flatKeys->resetNulls();
    auto* rawKeys = flatKeys->mutableRawValues();
    if constexpr (std::is_same_v<T, StringView>) {
      if (keyStrings_ != nullptr) {
        flatKeys->setStringBuffers({keyStrings_});
      } else {
        flatKeys->clearStringBuffers();
      }
    }
    BufferPtr indices = allocateIndices(numEntries, pool_);
    auto* rawIndices = indices->asMutable<vector_size_t>();
    for (const auto& keyNode : keyNodes_) {
      forEachEntry(
          keyNode,
          [&](vector_size_t outputRow, vector_size_t stripeValueIndex) {
            const auto entry = rawOffsets[outputRow]++;
            rawKeys[entry] = keyNode.key;
            rawIndices[entry] = stripeValueIndex;
          });
    }

    // Each offset now points past its map's entries, which is where the next
    // map starts.
    std::copy_backward(
        rawOffsets, rawOffsets + numRows - 1, rawOffsets + numRows);
    rawOffsets[0] = 0;
    map.mapValues() = BaseVector::wrapInDictionary(
        /*nulls=*/nullptr, std::move(indices), numEntries, stripeValues_);
  }

  const std::vector<HybridFlatMapKeyNode<T>>& keyNodes() const {
    return keyNodes_;
  }

  const VectorPtr& stripeValues() const {
    return stripeValues_;
  }

 private:
  // The requested MAP type, whose value type the stripe values have.
  const TypePtr requestedType_;
  memory::MemoryPool* const pool_;
  // Holds the keys filter, which readGroupMetadata() applies to the keys that
  // a group lists in each stripe.
  const common::ScanSpec* const keysSpec_;
  // Groups that hold a key that passes the keys filter, in schema order.
  std::vector<HybridFlatMapGroup<T>> groups_;
  // Selected keys present in the stripe, in group order, then key-presence
  // order. Set by loadKeyNodes().
  std::vector<HybridFlatMapKeyNode<T>> keyNodes_;
  // Holds the selected keys that do not fit inline in a StringView.
  BufferPtr keyStrings_;
  bool loaded_{false};
  // Non-null maps of the stripe that reads and skips have passed.
  uint32_t nextNonNullRow_{0};
  // Fewest non-null maps of a group with entries in the stripe. Unbounded
  // until loadKeyNodes() decodes the groups.
  uint32_t nonNullRowBound_{std::numeric_limits<uint32_t>::max()};
  // Non-null map up to which every key node's nextValue is counted. read()
  // and skip() do not update the key nodes, so syncRanks() counts each key's
  // in-map bits from here up to the last read range.
  uint32_t rankRow_{0};
  // Non-null map index of the first non-null map of the last read range.
  uint32_t firstNonNullInReadRange_{0};
  uint32_t numNonNullsInReadRange_{0};
  // Marks a non-null map of the last read range that getValues() does not
  // return.
  static constexpr vector_size_t kNoOutputRow{-1};
  // Position in the getValues() rows of each non-null map of the last read
  // range, or kNoOutputRow when getValues() does not return the map. read()
  // also passes over the maps before and between its rows, and filters read
  // after this column can drop rows it read.
  std::vector<vector_size_t> outputRowOfNonNull_;
  // Whether getValues() returns every map of the last read range and none is
  // null, so outputRowOfNonNull_ maps each map to its position in the range.
  bool outputRowsAreIdentity_{false};
  // The values of the selected keys of every group in the stripe. Null when
  // no selected key is present.
  VectorPtr stripeValues_;
};

// Returns the channel of each field that reads a key, by the key. A field
// reads the key whose canonical name equals its name, unless the caller fills
// it with a constant. Fails on a filter on a field.
template <typename T>
folly::F14FastMap<T, column_index_t> makeKeyChannels(
    const common::ScanSpec& scanSpec) {
  folly::F14FastMap<T, column_index_t> keyChannels;
  for (const auto& fieldSpec : scanSpec.children()) {
    // TODO: Support filters on fields, as FlatMapAsStructColumnReader does.
    NIMBLE_USER_CHECK(
        !fieldSpec->hasFilter(),
        "Hybrid FlatMap does not support filters on struct fields: {}",
        fieldSpec->fieldName());
    if (fieldSpec->isConstant() || !fieldSpec->keepValues()) {
      continue;
    }
    const auto& name = fieldSpec->fieldName();
    if constexpr (std::is_same_v<T, StringView>) {
      keyChannels.emplace(StringView(name), fieldSpec->channel());
    } else {
      // An integer key's canonical name is its plain decimal, as
      // HybridFlatMap::canonicalKey() writes it: "7" for key 7, never "07" or
      // "+7". Other names, such as numbers out of the range of T, match no key
      // and give all-null fields, as in the batch reader.
      const auto key = folly::tryTo<T>(name);
      if (key.hasValue() && folly::to<std::string>(key.value()) == name) {
        keyChannels.emplace(key.value(), fieldSpec->channel());
      }
    }
  }
  return keyChannels;
}

// Returns a MAP spec of 'mapType' whose keys filter lists the keys of
// 'keyChannels'. It reads whole values, so the pruning of a field's nested
// fields is ignored. Without keys it sets no filter, since a read of no key
// builds no group.
template <typename T>
std::unique_ptr<common::ScanSpec> makeMapSpec(
    const velox::Type& mapType,
    const folly::F14FastMap<T, column_index_t>& keyChannels) {
  auto mapSpec = std::make_unique<common::ScanSpec>("<mapScanSpec>");
  mapSpec->addAllChildFields(mapType);
  if (keyChannels.empty()) {
    return mapSpec;
  }
  std::unique_ptr<common::Filter> keysFilter;
  if constexpr (std::is_same_v<T, StringView>) {
    std::vector<std::string> keys;
    keys.reserve(keyChannels.size());
    for (const auto& keyChannel : keyChannels) {
      keys.emplace_back(keyChannel.first);
    }
    keysFilter =
        std::make_unique<common::BytesValues>(keys, /*nullAllowed=*/false);
  } else {
    std::vector<int64_t> keys;
    keys.reserve(keyChannels.size());
    for (const auto& keyChannel : keyChannels) {
      keys.push_back(keyChannel.first);
    }

    // Group selection finds the groups of a filter that lists its keys in the
    // key index, and otherwise parses the schema keys of every group.
    // createBigintValues() returns a range for consecutive keys, and a range
    // lists its keys only when it holds one.
    if (keys.size() == 1) {
      keysFilter = common::createBigintValues(keys, /*nullAllowed=*/false);
    } else {
      const auto [minKey, maxKey] =
          std::minmax_element(keys.begin(), keys.end());
      keysFilter = std::make_unique<common::BigintValuesUsingHashTable>(
          *minKey, *maxKey, keys, /*nullAllowed=*/false);
    }
  }
  mapSpec->childByName(common::ScanSpec::kMapKeysFieldName)
      ->setFilter(std::move(keysFilter));
  return mapSpec;
}

// Reads a Hybrid FlatMap column as a ROW with one field per requested key. A
// field reads the key whose canonical name equals the field name, and is null
// where the map is null or lacks the key. A field with a constant scan spec,
// such as a field the query does not use, keeps its constant and reads no key.
// The reader derives from SelectiveStructColumnReaderBase because ColumnLoader
// casts every reader of a map read as a struct to it.
template <typename T>
class HybridFlatMapAsStructColumnReader final
    : public dwio::common::SelectiveStructColumnReaderBase {
 public:
  HybridFlatMapAsStructColumnReader(
      const TypePtr& requestedType,
      const std::shared_ptr<const dwio::common::TypeWithId>& fileType,
      NimbleParams& params,
      common::ScanSpec& scanSpec)
      : SelectiveStructColumnReaderBase(
            dwio::common::ColumnReaderOptions{},
            requestedType,
            fileType,
            params,
            scanSpec),
        keyChannels_{makeKeyChannels<T>(scanSpec)},
        mapSpec_{makeMapSpec(*requestedType, keyChannels_)},
        readHelper_{makeReadHelper(params)} {}

  uint64_t skip(uint64_t numValues) final {
    return readHelper_.skip(formatData(), numValues);
  }

  // Reads the map nulls of 'rows' and moves the cursor over the non-null maps
  // of the read range. It decodes nothing from the groups.
  void read(int64_t offset, const RowSet& rows, const uint64_t* incomingNulls)
      final {
    // Skips to 'offset' and reads the map nulls of rows [0, rows.back()] into
    // nullsInReadRange_.
    prepareRead<char>(offset, rows, incomingNulls);
    readHelper_.read(*this, offset, rows);
  }

  // Fills the fields of the ROW '*result', whose type gives the fields, since
  // the requested type is the file's MAP. A constant field gets its constant.
  // A field gets a null constant when the stripe lacks its key or every map at
  // 'rows' is null. Any other field gets the values of its key.
  void getValues(const RowSet& rows, VectorPtr* result) final {
    NIMBLE_CHECK_NOT_NULL(
        *result, "Hybrid FlatMap struct output must have a result vector.");
    NIMBLE_CHECK(
        (*result)->type()->isRow(),
        "Hybrid FlatMap struct output must have a ROW result vector: {}",
        (*result)->type()->toString());
    const auto numRows = static_cast<vector_size_t>(rows.size());

    // The result can arrive with null fields, from the last batch, or wrapped
    // in a dictionary after a partial lazy load. prepareForReuse() leaves a ROW
    // whose fields are null, or writable vectors of 'numRows' rows.
    BaseVector::prepareForReuse(*result, numRows);
    auto* resultRow = (*result)->asChecked<RowVector>();
    setComplexNulls(rows, *result);

    // Maps that are all null need no stripe load.
    const bool anyNonNull =
        readHelper_.anyNonNullMap(rows, rawNullsInReadRange());
    if (anyNonNull) {
      readHelper_.loadKeyNodes();
      readHelper_.mapNonNullRows(rows, rawNullsInReadRange());
      readHelper_.syncRanks();

      // The key nodes do not change after loadKeyNodes(), so the first batch
      // with a non-null map finds the key node of each field for the stripe.
      if (keyNodeByChannel_.empty()) {
        keyNodeByChannel_.resize(resultRow->childrenSize(), nullptr);
        for (const auto& keyNode : readHelper_.keyNodes()) {
          const auto keyChannel = keyChannels_.find(keyNode.key);
          NIMBLE_CHECK(
              keyChannel != keyChannels_.end(),
              "Hybrid FlatMap key node must have a field.");
          keyNodeByChannel_[keyChannel->second] = &keyNode;
        }
      }
    }
    for (const auto& fieldSpec : scanSpec_->children()) {
      if (!fieldSpec->keepValues()) {
        continue;
      }
      const auto channel = fieldSpec->channel();
      auto& field = resultRow->childAt(channel);
      const auto& type = resultRow->type()->childAt(channel);
      if (fieldSpec->isConstant()) {
        field =
            BaseVector::wrapInConstant(numRows, 0, fieldSpec->constantValue());
      } else if (!anyNonNull || keyNodeByChannel_[channel] == nullptr) {
        field = BaseVector::createNullConstant(type, numRows, pool_);
      } else if (!copyValuesFastPath(
                     *keyNodeByChannel_[channel], type, numRows, field)) {
        copyValues(*keyNodeByChannel_[channel], type, numRows, field);
      }
    }
  }

  void seekToRowGroup(int64_t /*index*/) final {
    NIMBLE_UNREACHABLE("Nimble files have no row groups.");
  }

  void advanceFieldReader(SelectiveColumnReader* /*reader*/, int64_t /*offset*/)
      final {
    // Has no field readers. The fields copy the stripe values.
  }

 private:
  // Checks that extraction pushdown comes with a delta update, and returns the
  // read helper over the groups that hold a requested key.
  HybridFlatMapReadHelper<T> makeReadHelper(NimbleParams& params) {
    // Extraction pushdown is not implemented for struct output. With a delta
    // update the whole ROW is expected, and the extraction is applied after
    // the update.
    if (scanSpec_->extractionType() !=
        common::ScanSpec::ExtractionType::kNone) {
      NIMBLE_USER_CHECK_NOT_NULL(
          scanSpec_->deltaUpdate(),
          "Hybrid FlatMap does not support extraction pushdown.");
    }
    const auto& keysSpec =
        *mapSpec_->childByName(common::ScanSpec::kMapKeysFieldName);
    std::vector<HybridFlatMapGroup<T>> groups;

    // A filter-only column needs only the nulls stream, and a read of no key
    // needs no group.
    if (scanSpec_->keepValues() && !keyChannels_.empty()) {
      groups = makeHybridFlatMapGroups<T>(
          requestedType_,
          fileType_,
          keysSpec,
          params,
          formatData().template as<NimbleData>(),
          *mapSpec_->childByName(common::ScanSpec::kMapValuesFieldName),
          *pool_);
    }
    return HybridFlatMapReadHelper<T>{
        requestedType_, pool_, keysSpec, std::move(groups)};
  }

  // Sets 'field', of 'type', to the values of 'keyNode' in the rows whose map
  // holds the key, and to null in the other rows, with copyRanges(). Serves
  // the types that copyValuesFastPath() does not handle. The field shares the
  // string buffers of the stripe values, so each field that holds strings,
  // nested strings included, keeps all the string bytes of the stripe alive,
  // and the row-size tracker counts them once per field.
  // TODO: Copy the strings of each field, nested strings included.
  void copyValues(
      const HybridFlatMapKeyNode<T>& keyNode,
      const TypePtr& type,
      vector_size_t numRows,
      VectorPtr& field) const {
    if (field == nullptr) {
      field = BaseVector::create(type, numRows, pool_);
    }
    bits::fillBits(field->mutableRawNulls(), 0, numRows, bits::kNull);
    std::vector<BaseVector::CopyRange> ranges;

    // Adds 'count' entries from 'outputRow' and 'stripeValueIndex', extending
    // the last range when they continue it.
    const auto addEntries = [&](vector_size_t outputRow,
                                vector_size_t stripeValueIndex,
                                vector_size_t count) {
      const BaseVector::CopyRange range{
          .sourceIndex = stripeValueIndex,
          .targetIndex = outputRow,
          .count = count};
      if (!ranges.empty() && ranges.back().mergeable(range)) {
        ranges.back().count += count;
        return;
      }
      ranges.push_back(range);
    };
    readHelper_.forEachEntryOrBlock(
        keyNode,
        [&](vector_size_t outputRow, vector_size_t stripeValueIndex) {
          addEntries(outputRow, stripeValueIndex, /*count=*/1);
        },
        [&](vector_size_t outputRow, vector_size_t stripeValueIndex) {
          addEntries(outputRow, stripeValueIndex, /*count=*/64);
        });

    // copyRanges() shares the string buffers of the stripe values even when it
    // copies nothing, so it is skipped for a key that no returned map holds.
    if (!ranges.empty()) {
      field->copyRanges(readHelper_.stripeValues().get(), ranges);
    }
  }

  // Writes the values of 'keyNode' into 'field', of 'type', by index: one value
  // at a time, or 64 at a time where a word of in-map bits is all set. Returns
  // false and writes nothing when it does not handle the stripe values, such
  // as MAP, ROW and BOOLEAN values.
  bool copyValuesFastPath(
      const HybridFlatMapKeyNode<T>& keyNode,
      const TypePtr& type,
      vector_size_t numRows,
      VectorPtr& field) const {
    const auto& stripeValues = readHelper_.stripeValues();
    if (stripeValues == nullptr || !type->equivalent(*stripeValues->type())) {
      return false;
    }
    if (stripeValues->encoding() == VectorEncoding::Simple::ARRAY) {
      writeArrays(keyNode, type, numRows, field);
      return true;
    }
    if (stripeValues->encoding() != VectorEncoding::Simple::FLAT) {
      return false;
    }
    return VELOX_DYNAMIC_SCALAR_TYPE_DISPATCH_ALL(
        writeTypedValues, type->kind(), keyNode, type, numRows, field);
  }

  // Returns the nulls of 'field', set null in its 'numRows' rows for the
  // writes of the values of 'keyNode' to clear. Returns null instead, and
  // drops the nulls of 'field', when every row gets a non-null value:
  // 'sourceNulls' is null and coversEveryRow() holds.
  uint64_t* prepareFieldNulls(
      const HybridFlatMapKeyNode<T>& keyNode,
      vector_size_t numRows,
      const uint64_t* sourceNulls,
      BaseVector& field) const {
    if (sourceNulls == nullptr && readHelper_.coversEveryRow(keyNode)) {
      field.resetNulls();
      return nullptr;
    }
    auto* rawNulls = field.mutableRawNulls();
    bits::fillBits(rawNulls, 0, numRows, bits::kNull);
    return rawNulls;
  }

  // Writes the values of 'keyNode', of kind 'kKind' in flat stripe values, into
  // the flat 'field' of 'type', and returns true. Strings share the string
  // buffers of the stripe values. Returns false and writes nothing for
  // BOOLEAN, whose values are bits, and for UNKNOWN and OPAQUE.
  template <TypeKind kKind>
  bool writeTypedValues(
      const HybridFlatMapKeyNode<T>& keyNode,
      const TypePtr& type,
      vector_size_t numRows,
      VectorPtr& field) const {
    if constexpr (
        kKind == TypeKind::BOOLEAN || kKind == TypeKind::UNKNOWN ||
        kKind == TypeKind::OPAQUE) {
      return false;
    } else {
      using Value = typename velox::TypeTraits<kKind>::NativeType;
      const auto* source =
          readHelper_.stripeValues()->template asUnchecked<FlatVector<Value>>();
      if (field == nullptr ||
          field->encoding() != VectorEncoding::Simple::FLAT) {
        field = BaseVector::create(type, numRows, pool_);
      }
      auto* target = field->template asUnchecked<FlatVector<Value>>();
      auto* rawTarget = target->mutableRawValues();
      const auto* rawSource = source->rawValues();
      const auto* sourceNulls = source->rawNulls();
      auto* rawNulls = prepareFieldNulls(keyNode, numRows, sourceNulls, *field);
      vector_size_t numEntries{0};
      readHelper_.forEachEntryOrBlock(
          keyNode,
          [&](vector_size_t outputRow, vector_size_t stripeValueIndex) {
            rawTarget[outputRow] = rawSource[stripeValueIndex];
            ++numEntries;
            if (rawNulls != nullptr) {
              bits::setNull(
                  rawNulls,
                  outputRow,
                  sourceNulls != nullptr &&
                      bits::isBitNull(sourceNulls, stripeValueIndex));
            }
          },
          [&](vector_size_t outputRow, vector_size_t stripeValueIndex) {
            std::copy_n(
                rawSource + stripeValueIndex, 64, rawTarget + outputRow);
            numEntries += 64;
            if (rawNulls == nullptr) {
              return;
            }
            if (sourceNulls == nullptr) {
              bits::fillBits(
                  rawNulls, outputRow, outputRow + 64, bits::kNotNull);
            } else {
              bits::copyBits(
                  sourceNulls, stripeValueIndex, rawNulls, outputRow, 64);
            }
          });
      if constexpr (std::is_same_v<Value, StringView>) {
        if (numEntries > 0) {
          target->acquireSharedStringBuffers(source);
        }
      }
      return true;
    }
  }

  // Writes the arrays of 'keyNode' into the ARRAY 'field' of 'type': the offset
  // and size of each array by index, then the elements with one copy range per
  // run of arrays whose elements follow each other in the stripe values.
  void writeArrays(
      const HybridFlatMapKeyNode<T>& keyNode,
      const TypePtr& type,
      vector_size_t numRows,
      VectorPtr& field) const {
    const auto& source =
        *readHelper_.stripeValues()->template asUnchecked<ArrayVector>();
    if (field == nullptr ||
        field->encoding() != VectorEncoding::Simple::ARRAY) {
      field = BaseVector::create(type, numRows, pool_);
    }
    auto* target = field->template asUnchecked<ArrayVector>();
    auto* rawOffsets =
        target->mutableOffsets(numRows)->template asMutable<vector_size_t>();
    auto* rawSizes =
        target->mutableSizes(numRows)->template asMutable<vector_size_t>();
    const auto* sourceOffsets = source.rawOffsets();
    const auto* sourceSizes = source.rawSizes();
    const auto* sourceNulls = source.rawNulls();
    auto* rawNulls = prepareFieldNulls(keyNode, numRows, sourceNulls, *field);
    std::vector<BaseVector::CopyRange> elementRanges;

    // The last range, which the next array can extend, is kept out of
    // elementRanges until it ends.
    BaseVector::CopyRange run{};
    vector_size_t numElements{0};
    const auto writeArray = [&](vector_size_t outputRow,
                                vector_size_t stripeValueIndex) {
      // A null array leaves its row null.
      if (sourceNulls != nullptr &&
          bits::isBitNull(sourceNulls, stripeValueIndex)) {
        return;
      }
      if (rawNulls != nullptr) {
        bits::clearNull(rawNulls, outputRow);
      }
      const auto size = sourceSizes[stripeValueIndex];
      rawOffsets[outputRow] = numElements;
      rawSizes[outputRow] = size;
      if (size == 0) {
        return;
      }

      // The elements of the field follow each other, so a range that ends
      // where the array's elements start in the stripe values takes them.
      const auto offset = sourceOffsets[stripeValueIndex];
      if (run.count > 0 && run.sourceIndex + run.count == offset) {
        run.count += size;
      } else {
        if (run.count > 0) {
          elementRanges.push_back(run);
        }
        run = {
            .sourceIndex = offset, .targetIndex = numElements, .count = size};
      }
      numElements += size;
    };
    readHelper_.forEachEntryOrBlock(
        keyNode,
        writeArray,
        [&](vector_size_t outputRow, vector_size_t stripeValueIndex) {
          for (vector_size_t i = 0; i < 64; ++i) {
            writeArray(outputRow + i, stripeValueIndex + i);
          }
        });
    if (run.count > 0) {
      elementRanges.push_back(run);
    }
    auto& elements = target->elements();
    BaseVector::ensureWritable(
        SelectivityVector::empty(), type->childAt(0), pool_, elements);
    elements->resize(numElements);
    if (!elementRanges.empty()) {
      elements->copyRanges(source.elements().get(), elementRanges);
    }
  }

  // The base seekTo() skips through skipNulls() when the scan spec reads only
  // nulls, which would not move the non-null cursor.
  bool readsNullsOnly() const final {
    return false;
  }

  // The channel of the field that reads each requested key.
  const folly::F14FastMap<T, column_index_t> keyChannels_;
  // A MAP spec whose keys filter passes only the requested keys. Group
  // selection and the value readers take it, which keeps the struct spec free
  // of keys and values children that could collide with fields of those
  // names. Declared before readHelper_, whose value readers refer to it.
  const std::unique_ptr<common::ScanSpec> mapSpec_;
  // The groups that hold a requested key, their key nodes and the cursor of
  // the column in the stripe.
  HybridFlatMapReadHelper<T> readHelper_;
  // The key node of each field, by channel, or null when the stripe lacks the
  // field's key. Points into the key nodes of readHelper_, which serve one
  // stripe, since each stripe gets a new reader.
  std::vector<const HybridFlatMapKeyNode<T>*> keyNodeByChannel_;
};

// Returns the reader for the output that 'scanSpec' asks for: a ROW when it
// reads the map as a struct, otherwise a MAP.
template <typename T>
std::unique_ptr<dwio::common::SelectiveColumnReader> createReader(
    const TypePtr& requestedType,
    const std::shared_ptr<const dwio::common::TypeWithId>& fileType,
    NimbleParams& params,
    common::ScanSpec& scanSpec) {
  if (scanSpec.isFlatMapAsStruct()) {
    return std::make_unique<HybridFlatMapAsStructColumnReader<T>>(
        requestedType, fileType, params, scanSpec);
  }
  return std::make_unique<HybridFlatMapColumnReader<T>>(
      requestedType, fileType, params, scanSpec);
}

} // namespace

std::unique_ptr<velox::dwio::common::SelectiveColumnReader>
createHybridFlatMapColumnReader(
    const TypePtr& requestedType,
    const std::shared_ptr<const velox::dwio::common::TypeWithId>& fileType,
    NimbleParams& params,
    velox::common::ScanSpec& scanSpec) {
  NIMBLE_CHECK(requestedType->isMap());
  auto kind = requestedType->childAt(0)->kind();
  switch (kind) {
    case TypeKind::TINYINT:
      return createReader<int8_t>(requestedType, fileType, params, scanSpec);
    case TypeKind::SMALLINT:
      return createReader<int16_t>(requestedType, fileType, params, scanSpec);
    case TypeKind::INTEGER:
      return createReader<int32_t>(requestedType, fileType, params, scanSpec);
    case TypeKind::BIGINT:
      return createReader<int64_t>(requestedType, fileType, params, scanSpec);
    case TypeKind::VARBINARY:
    case TypeKind::VARCHAR:
      return createReader<StringView>(
          requestedType, fileType, params, scanSpec);
    default:
      NIMBLE_UNSUPPORTED("Not supported key type: {}", kind);
  }
}

} // namespace facebook::nimble
