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
#include "velox/dwio/nimble/common/SchemaUtils.h"

#include <cstdint>
#include <functional>
#include <set>
#include <string>
#include <string_view>

#include "folly/container/F14Map.h"
#include "velox/common/Casts.h"
#include "velox/dwio/nimble/common/Exceptions.h"
#include "velox/dwio/nimble/common/HybridFlatMap.h"
#include "velox/dwio/nimble/common/SchemaBuilder.h"

namespace facebook::nimble {

using SubfieldKind = velox::common::SubfieldKind;
using Subfield = velox::common::Subfield;

//
// Common helpers shared by multiple public APIs.
//

namespace {

velox::TypePtr convertToVeloxScalarType(ScalarKind scalarKind) {
  switch (scalarKind) {
    case ScalarKind::Int8:
      return velox::ScalarType<velox::TypeKind::TINYINT>::create();
    case ScalarKind::Int16:
      return velox::ScalarType<velox::TypeKind::SMALLINT>::create();
    case ScalarKind::Int32:
      return velox::ScalarType<velox::TypeKind::INTEGER>::create();
    case ScalarKind::Int64:
      return velox::ScalarType<velox::TypeKind::BIGINT>::create();
    case ScalarKind::Float:
      return velox::ScalarType<velox::TypeKind::REAL>::create();
    case ScalarKind::Double:
      return velox::ScalarType<velox::TypeKind::DOUBLE>::create();
    case ScalarKind::Bool:
      return velox::ScalarType<velox::TypeKind::BOOLEAN>::create();
    case ScalarKind::String:
      return velox::ScalarType<velox::TypeKind::VARCHAR>::create();
    case ScalarKind::Binary:
      return velox::ScalarType<velox::TypeKind::VARBINARY>::create();
    case ScalarKind::UInt8:
    case ScalarKind::UInt16:
    case ScalarKind::UInt32:
    case ScalarKind::UInt64:
    case ScalarKind::Undefined:
      NIMBLE_UNSUPPORTED(
          "Scalar kind {} is not supported by Velox.", toString(scalarKind));
  }
  NIMBLE_UNREACHABLE("Unknown scalarKind: {}.", toString(scalarKind));
}

std::shared_ptr<TypeBuilder> convertToNimbleType(
    SchemaBuilder& builder,
    const velox::Type& type) {
  switch (type.kind()) {
    case velox::TypeKind::BOOLEAN:
      return builder.createScalarTypeBuilder(ScalarKind::Bool);
    case velox::TypeKind::TINYINT:
      return builder.createScalarTypeBuilder(ScalarKind::Int8);
    case velox::TypeKind::SMALLINT:
      return builder.createScalarTypeBuilder(ScalarKind::Int16);
    case velox::TypeKind::INTEGER:
      return builder.createScalarTypeBuilder(ScalarKind::Int32);
    case velox::TypeKind::BIGINT:
      return builder.createScalarTypeBuilder(ScalarKind::Int64);
    case velox::TypeKind::REAL:
      return builder.createScalarTypeBuilder(ScalarKind::Float);
    case velox::TypeKind::DOUBLE:
      return builder.createScalarTypeBuilder(ScalarKind::Double);
    case velox::TypeKind::VARCHAR:
      return builder.createScalarTypeBuilder(ScalarKind::String);
    case velox::TypeKind::VARBINARY:
      return builder.createScalarTypeBuilder(ScalarKind::Binary);
    case velox::TypeKind::TIMESTAMP:
      return builder.createTimestampMicroNanoTypeBuilder();
    case velox::TypeKind::ARRAY: {
      auto& arrayType = type.asArray();
      auto nimbleType = builder.createArrayTypeBuilder();
      nimbleType->setChildren(
          convertToNimbleType(builder, *arrayType.elementType()));
      return nimbleType;
    }
    case velox::TypeKind::MAP: {
      auto& mapType = type.asMap();
      auto nimbleType = builder.createMapTypeBuilder();
      auto key = convertToNimbleType(builder, *mapType.keyType());
      auto value = convertToNimbleType(builder, *mapType.valueType());
      nimbleType->setChildren(key, value);
      return nimbleType;
    }
    case velox::TypeKind::ROW: {
      auto& rowType = type.asRow();
      auto nimbleType = builder.createRowTypeBuilder(rowType.size());
      for (size_t i = 0; i < rowType.size(); ++i) {
        nimbleType->addChild(
            rowType.nameOf(i),
            convertToNimbleType(builder, *rowType.childAt(i)));
      }
      return nimbleType;
    }
    default:
      NIMBLE_UNSUPPORTED("Unsupported type kind {}.", type.kind());
  }
}

} // namespace

//
// Projection stream traversal.
//

namespace {

// Appends the stream of 'descriptor' to 'streamOffsets', and, when they are
// not null, whether it holds the decode barrier to 'barrierStreams' and
// whether it holds strings, the values of a String or Binary scalar, to
// 'stringStreams'.
void appendProjectionStream(
    const StreamDescriptor& descriptor,
    bool isBarrierStream,
    std::vector<uint32_t>& streamOffsets,
    std::vector<bool>* barrierStreams,
    std::vector<bool>* stringStreams) {
  streamOffsets.emplace_back(descriptor.offset());
  if (barrierStreams != nullptr) {
    barrierStreams->emplace_back(isBarrierStream);
  }
  if (stringStreams != nullptr) {
    stringStreams->emplace_back(
        descriptor.scalarKind() == ScalarKind::String ||
        descriptor.scalarKind() == ScalarKind::Binary);
  }
}

void appendProjectionStreams(
    const Type& type,
    bool allowFlatMap,
    std::vector<uint32_t>& streamOffsets,
    std::vector<bool>* barrierStreams,
    std::vector<bool>* stringStreams) {
  const auto append = [&](const StreamDescriptor& descriptor,
                          bool isBarrierStream = false) {
    appendProjectionStream(
        descriptor,
        isBarrierStream,
        streamOffsets,
        barrierStreams,
        stringStreams);
  };

  switch (type.kind()) {
    case Kind::Scalar:
      append(type.asScalar().scalarDescriptor());
      return;
    case Kind::TimestampMicroNano: {
      const auto& timestamp = type.asTimestampMicroNano();
      append(timestamp.microsDescriptor());
      append(timestamp.nanosDescriptor());
      return;
    }
    case Kind::Row: {
      const auto& row = type.asRow();
      append(row.nullsDescriptor(), true);
      for (size_t i{0}; i < row.childrenCount(); ++i) {
        appendProjectionStreams(
            *row.childAt(i),
            allowFlatMap,
            streamOffsets,
            barrierStreams,
            stringStreams);
      }
      return;
    }
    case Kind::Array: {
      const auto& array = type.asArray();
      append(array.lengthsDescriptor());
      appendProjectionStreams(
          *array.elements(),
          allowFlatMap,
          streamOffsets,
          barrierStreams,
          stringStreams);
      return;
    }
    case Kind::ArrayWithOffsets: {
      // The offsets index the distinct arrays of their own stripe, so a batch
      // holding them is decoded on its own.
      const auto& array = type.asArrayWithOffsets();
      append(
          array.offsetsDescriptor(),
          /*isBarrierStream=*/true);
      append(
          array.lengthsDescriptor(),
          /*isBarrierStream=*/true);
      appendProjectionStreams(
          *array.elements(),
          allowFlatMap,
          streamOffsets,
          barrierStreams,
          stringStreams);
      return;
    }
    case Kind::SlidingWindowArray: {
      // The offsets are positions in the elements stream of their own stripe,
      // so a batch holding them is decoded on its own.
      const auto& array = type.asSlidingWindowArray();
      append(
          array.offsetsDescriptor(),
          /*isBarrierStream=*/true);
      append(
          array.lengthsDescriptor(),
          /*isBarrierStream=*/true);
      appendProjectionStreams(
          *array.elements(),
          allowFlatMap,
          streamOffsets,
          barrierStreams,
          stringStreams);
      return;
    }
    case Kind::Map: {
      const auto& map = type.asMap();
      append(map.lengthsDescriptor());
      appendProjectionStreams(
          *map.keys(),
          allowFlatMap,
          streamOffsets,
          barrierStreams,
          stringStreams);
      appendProjectionStreams(
          *map.values(),
          allowFlatMap,
          streamOffsets,
          barrierStreams,
          stringStreams);
      return;
    }
    case Kind::SlidingWindowMap: {
      // The offsets index the distinct maps of their own stripe, so a batch
      // holding them is decoded on its own.
      const auto& map = type.asSlidingWindowMap();
      append(map.offsetsDescriptor(), /*isBarrierStream=*/true);
      append(map.lengthsDescriptor(), /*isBarrierStream=*/true);
      appendProjectionStreams(
          *map.keys(),
          allowFlatMap,
          streamOffsets,
          barrierStreams,
          stringStreams);
      appendProjectionStreams(
          *map.values(),
          allowFlatMap,
          streamOffsets,
          barrierStreams,
          stringStreams);
      return;
    }
    case Kind::FlatMap: {
      NIMBLE_CHECK(
          allowFlatMap,
          "FlatMap projection is supported only for top-level columns");
      const auto& flatMap = type.asFlatMap();
      append(flatMap.nullsDescriptor(), true);
      for (size_t i{0}; i < flatMap.childrenCount(); ++i) {
        appendProjectionStreams(
            *flatMap.childAt(i),
            allowFlatMap,
            streamOffsets,
            barrierStreams,
            stringStreams);
        append(flatMap.inMapDescriptorAt(i));
      }
      return;
    }
    case Kind::HybridFlatMap:
      NIMBLE_UNSUPPORTED(
          "Hybrid FlatMap projection requires group-aware projection");
  }
  NIMBLE_UNREACHABLE("Unknown type kind: {}", type.kind());
}

} // namespace

std::vector<uint32_t> projectionStreamOffsets(
    const Type& type,
    std::vector<bool>* stringStreams) {
  if (stringStreams != nullptr) {
    stringStreams->clear();
  }
  std::vector<uint32_t> streamOffsets;
  appendProjectionStreams(
      type,
      /*allowFlatMap=*/true,
      streamOffsets,
      /*barrierStreams=*/nullptr,
      stringStreams);
  return streamOffsets;
}

//
// Value-stream subfields.
//

namespace {

// Resolves Velox's [*] path element to the value-bearing child: an array
// element or a map value. Other types do not expose a value stream through
// this path element.
const velox::dwio::common::TypeWithId& allSubscriptValueType(
    const velox::dwio::common::TypeWithId& type,
    std::string_view fieldPath) {
  switch (type.type()->kind()) {
    case velox::TypeKind::ARRAY:
      return *type.childAt(0);
    case velox::TypeKind::MAP:
      return *type.childAt(1);
    case velox::TypeKind::BOOLEAN:
    case velox::TypeKind::TINYINT:
    case velox::TypeKind::SMALLINT:
    case velox::TypeKind::INTEGER:
    case velox::TypeKind::BIGINT:
    case velox::TypeKind::REAL:
    case velox::TypeKind::DOUBLE:
    case velox::TypeKind::VARCHAR:
    case velox::TypeKind::VARBINARY:
    case velox::TypeKind::TIMESTAMP:
    case velox::TypeKind::HUGEINT:
    case velox::TypeKind::ROW:
    case velox::TypeKind::UNKNOWN:
    case velox::TypeKind::FUNCTION:
    case velox::TypeKind::OPAQUE:
    case velox::TypeKind::INVALID:
      NIMBLE_USER_FAIL(
          "Value stream subfield path cannot apply [*] to {}: '{}'.",
          type.type()->toString(),
          fieldPath);
  }
  VELOX_UNREACHABLE();
}

// TypeBuilder equivalent of the Velox schema traversal above. Flat maps are
// already materialized as per-key children, so [*] cannot select one here.
const TypeBuilder& allSubscriptValueType(
    const TypeBuilder& type,
    std::string_view fieldPath) {
  switch (type.kind()) {
    case Kind::Array:
      return type.asArray().elements();
    case Kind::ArrayWithOffsets:
      return type.asArrayWithOffsets().elements();
    case Kind::SlidingWindowArray:
      return type.asSlidingWindowArray().elements();
    case Kind::Map:
      return type.asMap().values();
    case Kind::SlidingWindowMap:
      return type.asSlidingWindowMap().values();
    case Kind::Scalar:
    case Kind::TimestampMicroNano:
    case Kind::Row:
    case Kind::FlatMap:
    case Kind::HybridFlatMap:
      NIMBLE_USER_FAIL(
          "Value stream subfield path cannot apply [*] to {}: '{}'.",
          type.kind(),
          fieldPath);
  }
  NIMBLE_UNREACHABLE("Unknown schema kind: {}.", type.kind());
}

} // namespace

velox::common::Subfield parseValueStreamSubfield(std::string_view fieldPath) {
  return velox::common::Subfield{std::string{fieldPath}};
}

const velox::dwio::common::TypeWithId& resolveValueStreamSubfield(
    const velox::dwio::common::TypeWithId& root,
    const velox::common::Subfield& subfield) {
  const auto fieldPath = subfield.toString();
  std::reference_wrapper<const velox::dwio::common::TypeWithId> current{root};
  for (const auto& pathElementPtr : subfield.path()) {
    const auto& pathElement = *velox::checkedNotNull(pathElementPtr.get());
    const auto& currentNode = current.get();
    if (pathElement.is(velox::common::SubfieldKind::kAllSubscripts)) {
      current = std::cref(allSubscriptValueType(currentNode, fieldPath));
      continue;
    }

    const auto& fieldName =
        pathElement.asChecked<velox::common::Subfield::NestedField>()->name();
    current = std::cref(
        *velox::checkedNotNull(currentNode.childByName(fieldName).get()));
  }
  return current.get();
}

const TypeBuilder& resolveValueStreamSubfield(
    const TypeBuilder& root,
    const velox::common::Subfield& subfield) {
  const auto fieldPath = subfield.toString();
  std::reference_wrapper<const TypeBuilder> current{root};
  for (const auto& pathElementPtr : subfield.path()) {
    const auto& pathElement = *velox::checkedNotNull(pathElementPtr.get());
    const auto& currentNode = current.get();
    if (pathElement.is(velox::common::SubfieldKind::kAllSubscripts)) {
      current = std::cref(allSubscriptValueType(currentNode, fieldPath));
      continue;
    }

    const auto& fieldName =
        pathElement.asChecked<velox::common::Subfield::NestedField>()->name();
    current = std::cref(currentNode.asRow().findChild(fieldName));
  }
  return current.get();
}

//
// Simple type conversions.
//

velox::TypePtr convertToVeloxType(const Type& type) {
  switch (type.kind()) {
    case Kind::Scalar: {
      return convertToVeloxScalarType(
          type.asScalar().scalarDescriptor().scalarKind());
    }
    case Kind::TimestampMicroNano: {
      return velox::ScalarType<velox::TypeKind::TIMESTAMP>::create();
    }
    case Kind::Row: {
      const auto& rowType = type.asRow();
      std::vector<std::string> names;
      std::vector<velox::TypePtr> children;
      names.reserve(rowType.childrenCount());
      children.reserve(rowType.childrenCount());
      for (size_t i = 0; i < rowType.childrenCount(); ++i) {
        names.push_back(rowType.nameAt(i));
        children.push_back(convertToVeloxType(*rowType.childAt(i)));
      }
      return std::make_shared<const velox::RowType>(
          std::move(names), std::move(children));
    }
    case Kind::Array: {
      const auto& arrayType = type.asArray();
      return std::make_shared<const velox::ArrayType>(
          convertToVeloxType(*arrayType.elements()));
    }
    case Kind::ArrayWithOffsets: {
      const auto& arrayWithOffsetsType = type.asArrayWithOffsets();
      return std::make_shared<const velox::ArrayType>(
          convertToVeloxType(*arrayWithOffsetsType.elements()));
    }
    case Kind::SlidingWindowArray: {
      return std::make_shared<const velox::ArrayType>(
          convertToVeloxType(*type.asSlidingWindowArray().elements()));
    }
    case Kind::Map: {
      const auto& mapType = type.asMap();
      return std::make_shared<const velox::MapType>(
          convertToVeloxType(*mapType.keys()),
          convertToVeloxType(*mapType.values()));
    }
    case Kind::SlidingWindowMap: {
      const auto& mapType = type.asSlidingWindowMap();
      return std::make_shared<const velox::MapType>(
          convertToVeloxType(*mapType.keys()),
          convertToVeloxType(*mapType.values()));
    }
    case Kind::FlatMap: {
      const auto& flatMapType = type.asFlatMap();
      return std::make_shared<const velox::MapType>(
          convertToVeloxScalarType(flatMapType.keyScalarKind()),
          // When Flatmap is empty, we always insert dummy key/value
          // to it, so it is guaranteed that flatMapType.childAt(0)
          // is always valid.
          convertToVeloxType(*flatMapType.childAt(0)));
    }
    case Kind::HybridFlatMap: {
      const auto& hybridFlatMapType = type.asHybridFlatMap();
      return std::make_shared<const velox::MapType>(
          convertToVeloxScalarType(hybridFlatMapType.keyScalarKind()),
          convertToVeloxType(hybridFlatMapType.valueType()));
    }
    default:
      NIMBLE_UNREACHABLE("Unknown type kind {}.", toString(type.kind()));
  }
}

std::shared_ptr<const Type> convertToNimbleType(const velox::Type& type) {
  SchemaBuilder builder;
  convertToNimbleType(builder, type);
  return SchemaReader::getSchema(builder.schemaNodes());
}

ScalarKind hybridFlatMapKeyKind(const velox::Type& keyType) {
  switch (keyType.kind()) {
    case velox::TypeKind::TINYINT:
      return ScalarKind::Int8;
    case velox::TypeKind::SMALLINT:
      return ScalarKind::Int16;
    case velox::TypeKind::INTEGER:
      return ScalarKind::Int32;
    case velox::TypeKind::BIGINT:
      return ScalarKind::Int64;
    case velox::TypeKind::VARCHAR:
      return ScalarKind::String;
    case velox::TypeKind::BOOLEAN:
    case velox::TypeKind::VARBINARY:
    case velox::TypeKind::REAL:
    case velox::TypeKind::DOUBLE:
    case velox::TypeKind::TIMESTAMP:
    case velox::TypeKind::HUGEINT:
    case velox::TypeKind::ARRAY:
    case velox::TypeKind::MAP:
    case velox::TypeKind::ROW:
    case velox::TypeKind::UNKNOWN:
    case velox::TypeKind::FUNCTION:
    case velox::TypeKind::OPAQUE:
    case velox::TypeKind::INVALID:
      NIMBLE_UNSUPPORTED(
          "Unsupported hybrid FlatMap key type {}.", keyType.toString());
  }
  NIMBLE_UNREACHABLE("Unknown type kind: {}.", keyType.kind());
}

ScalarKind hybridFlatMapKeyKind(
    const velox::RowType& rowType,
    std::string_view columnName) {
  const auto columnIndex = rowType.getChildIdxIfExists(columnName);
  NIMBLE_USER_CHECK(
      columnIndex.has_value(),
      "Hybrid FlatMap column {} is not in the row type.",
      columnName);
  const auto& columnType = rowType.childAt(*columnIndex);
  NIMBLE_USER_CHECK(
      columnType->kind() == velox::TypeKind::MAP,
      "Hybrid FlatMap column {} must be a MAP, not {}.",
      columnName,
      columnType->toString());
  return hybridFlatMapKeyKind(*columnType->childAt(0));
}

//
// buildProjectedNimbleType and its helpers.
//

namespace {

ScalarKind toScalarKind(velox::TypeKind kind) {
  switch (kind) {
    case velox::TypeKind::BOOLEAN:
      return ScalarKind::Bool;
    case velox::TypeKind::TINYINT:
      return ScalarKind::Int8;
    case velox::TypeKind::SMALLINT:
      return ScalarKind::Int16;
    case velox::TypeKind::INTEGER:
      return ScalarKind::Int32;
    case velox::TypeKind::BIGINT:
      return ScalarKind::Int64;
    case velox::TypeKind::REAL:
      return ScalarKind::Float;
    case velox::TypeKind::DOUBLE:
      return ScalarKind::Double;
    case velox::TypeKind::VARCHAR:
      return ScalarKind::String;
    case velox::TypeKind::VARBINARY:
      return ScalarKind::Binary;
    default:
      NIMBLE_FAIL("Unsupported velox TypeKind for nimble ScalarKind: {}", kind);
  }
}

// Tracks which children to include at each Row/Map node during velox type
// projection. Same pattern as NimbleSelectedChildrenMap (nimble type) but keyed
// by velox type pointer. When a node appears in this map, only its selected
// children are included. When absent, all children are included.
//
// For ROW types, children are indexed by position (matching velox RowType).
// For MAP types, children are keyed by name (stored as strings in a separate
// map) — since Map children don't have positional indices, we use a name-based
// map and convert to FlatMap during nimble type construction.
//
// Collects the selected names of a node as the subfields resolve, and sorts
// them and drops duplicates once all are added (finish()), instead of keeping a
// sorted set: a projection can select thousands of keys of a FlatMap, and a set
// allocates a node per key.
class SelectedNames {
 public:
  void add(std::string name) {
    names_.push_back(std::move(name));
  }

  // Sorts the names alphabetically and drops duplicates. Call once every name
  // is added, before reading the names. Names that arrive sorted, such as the
  // keys of a FlatMap that the writer stored in key order, skip the sort.
  void finish() {
    if (!std::is_sorted(names_.begin(), names_.end())) {
      std::sort(names_.begin(), names_.end());
    }
    names_.erase(std::unique(names_.begin(), names_.end()), names_.end());
  }

  bool contains(std::string_view name) const {
    return std::binary_search(names_.begin(), names_.end(), name);
  }

  bool empty() const {
    return names_.empty();
  }

  size_t size() const {
    return names_.size();
  }

  std::vector<std::string>::const_iterator begin() const {
    return names_.begin();
  }

  std::vector<std::string>::const_iterator end() const {
    return names_.end();
  }

 private:
  std::vector<std::string> names_;
};

using VeloxSelectedChildrenMap =
    folly::F14FastMap<const velox::Type*, SelectedNames>;

// Resolves a single subfield path against a velox type tree, populating
// selectedChildren with which children to include at each Row/Map node.
// Similar to resolveSubfield for nimble types but walks velox types instead.
// Appends to 'wholeStructs' the struct the path selects whole: the ROW it ends
// at when it names that ROW by field names only. Map subscripts are excluded
// because all keys of a map share one velox value type.
void resolveVeloxSubfield(
    const velox::Type* type,
    const velox::common::Subfield& subfield,
    VeloxSelectedChildrenMap& selectedChildren,
    std::vector<const velox::RowType*>& wholeStructs) {
  const auto& path = subfield.path();
  NIMBLE_CHECK(!path.empty(), "Empty subfield path");

  const auto* current = type;
  bool throughSubscript{false};

  for (const auto& element : path) {
    const auto kind = element->kind();
    if (kind == SubfieldKind::kNestedField) {
      const auto& name = element->asChecked<Subfield::NestedField>()->name();

      NIMBLE_CHECK_EQ(
          current->kind(),
          velox::TypeKind::ROW,
          "Cannot access nested field '{}' on non-ROW type in subfield path '{}'",
          name,
          subfield.toString());
      const auto& row = current->asRow();
      auto childIdx = row.getChildIdxIfExists(name);
      NIMBLE_CHECK(
          childIdx.has_value(),
          "Field '{}' not found in RowType: {}",
          name,
          row.toString());

      selectedChildren[current].add(name);
      current = row.childAt(*childIdx).get();
    } else if (
        kind == SubfieldKind::kStringSubscript ||
        kind == SubfieldKind::kLongSubscript) {
      auto keyName = (kind == SubfieldKind::kStringSubscript)
          ? element->asChecked<Subfield::StringSubscript>()->index()
          : std::to_string(
                element->asChecked<Subfield::LongSubscript>()->index());

      NIMBLE_CHECK_EQ(
          current->kind(),
          velox::TypeKind::MAP,
          "Subscript '{}' only supported on MAP type in subfield path '{}'",
          keyName,
          subfield.toString());

      selectedChildren[current].add(std::move(keyName));
      // All map keys share the same value type, so descend into it.
      current = current->asMap().valueType().get();
      throughSubscript = true;
    } else {
      NIMBLE_FAIL(
          "Unsupported subfield kind {} in subfield path '{}'",
          kind,
          subfield.toString());
    }
  }
  if (!throughSubscript && current->kind() == velox::TypeKind::ROW) {
    wholeStructs.push_back(&current->asRow());
  }
}

// Drops the child selections recorded at and under 'row', so a struct that a
// subfield selects whole keeps every field. Under a struct only structs carry
// selections, because key subscripts apply to top-level map columns only.
void selectWhole(
    const velox::RowType& row,
    VeloxSelectedChildrenMap& selectedChildren) {
  selectedChildren.erase(&row);
  for (const auto& child : row.children()) {
    if (child->kind() == velox::TypeKind::ROW) {
      selectWhole(child->asRow(), selectedChildren);
    }
  }
}

// Resolves 'projectedSubfields' against 'type' into 'selectedChildren', with
// the names of each node sorted. A struct that some subfield selects whole
// keeps every field, whatever other subfields select inside it.
void resolveVeloxSubfields(
    const velox::RowType& type,
    const std::vector<velox::common::Subfield>& projectedSubfields,
    VeloxSelectedChildrenMap& selectedChildren) {
  std::vector<const velox::RowType*> wholeStructs;
  for (const auto& subfield : projectedSubfields) {
    resolveVeloxSubfield(&type, subfield, selectedChildren, wholeStructs);
  }
  for (const auto* wholeStruct : wholeStructs) {
    selectWhole(*wholeStruct, selectedChildren);
  }
  for (auto& [_, names] : selectedChildren) {
    names.finish();
  }
}

// Recursively converts a velox type to a projected nimble type. Handles both
// projected nodes (in selectedChildren) and full subtree conversion, with
// encoding-hint-aware type creation for top-level children.
//
// - If the node is in selectedChildren: ROW creates a projected Row with only
//   selected children; MAP creates a FlatMap with selected keys sorted
//   alphabetically.
// - If the node is NOT in selectedChildren: converts the full subtree.
//   Encoding hints (useDictionaryArray, useSlidingWindowArray,
//   useDeduplicatedMap, useFlatMap) create ArrayWithOffsets,
//   SlidingWindowArray, SlidingWindowMap, or FlatMap respectively. These flags
//   are only set for top-level children by the caller. A FlatMap passes
//   useDictionaryArray, useSlidingWindowArray and useDeduplicatedMap on to the
//   value of every key, because the writer applies dictionaryArrayColumns,
//   slidingWindowArrayColumns and deduplicatedMapColumns to the arrays and
//   maps inside a column. Other recursive calls pass false.
//
// When useFlatMap is true and the MAP column is projected without key
// subscripts, fails because key names/order cannot be recovered from the
// velox type alone.
std::shared_ptr<TypeBuilder> buildProjectedNimbleType(
    SchemaBuilder& builder,
    const velox::Type& type,
    const VeloxSelectedChildrenMap& selectedChildren,
    bool useDictionaryArray = false,
    bool useSlidingWindowArray = false,
    bool useDeduplicatedMap = false,
    bool useFlatMap = false) {
  const auto it = selectedChildren.find(&type);
  const bool hasSelectedChildren = (it != selectedChildren.end());

  switch (type.kind()) {
    case velox::TypeKind::BOOLEAN:
      return builder.createScalarTypeBuilder(ScalarKind::Bool);
    case velox::TypeKind::TINYINT:
      return builder.createScalarTypeBuilder(ScalarKind::Int8);
    case velox::TypeKind::SMALLINT:
      return builder.createScalarTypeBuilder(ScalarKind::Int16);
    case velox::TypeKind::INTEGER:
      return builder.createScalarTypeBuilder(ScalarKind::Int32);
    case velox::TypeKind::BIGINT:
      return builder.createScalarTypeBuilder(ScalarKind::Int64);
    case velox::TypeKind::REAL:
      return builder.createScalarTypeBuilder(ScalarKind::Float);
    case velox::TypeKind::DOUBLE:
      return builder.createScalarTypeBuilder(ScalarKind::Double);
    case velox::TypeKind::VARCHAR:
      return builder.createScalarTypeBuilder(ScalarKind::String);
    case velox::TypeKind::VARBINARY:
      return builder.createScalarTypeBuilder(ScalarKind::Binary);
    case velox::TypeKind::TIMESTAMP:
      return builder.createTimestampMicroNanoTypeBuilder();

    case velox::TypeKind::ARRAY: {
      const auto& arrayType = type.asArray();

      // TODO: Support complex elements once the ArrayWithOffsets and
      // SlidingWindowArray writers do. Both take only scalar elements.
      if (useDictionaryArray || useSlidingWindowArray) {
        NIMBLE_USER_CHECK(
            arrayType.elementType()->isPrimitiveType(),
            "ArrayWithOffsets and SlidingWindowArray elements must be scalars: "
            "{}",
            type.toString());
      }
      if (useDictionaryArray) {
        auto nimbleType = builder.createArrayWithOffsetsTypeBuilder();
        nimbleType->setChildren(buildProjectedNimbleType(
            builder, *arrayType.elementType(), selectedChildren));
        return nimbleType;
      }
      if (useSlidingWindowArray) {
        auto nimbleType = builder.createSlidingWindowArrayTypeBuilder();
        nimbleType->setChildren(buildProjectedNimbleType(
            builder, *arrayType.elementType(), selectedChildren));
        return nimbleType;
      }
      auto nimbleType = builder.createArrayTypeBuilder();
      nimbleType->setChildren(buildProjectedNimbleType(
          builder,
          *arrayType.elementType(),
          selectedChildren,
          /*useDictionaryArray=*/false,
          /*useSlidingWindowArray=*/false,
          /*useDeduplicatedMap=*/false,
          /*useFlatMap=*/false));
      return nimbleType;
    }

    case velox::TypeKind::MAP: {
      const auto& mapType = type.asMap();
      if (hasSelectedChildren) {
        NIMBLE_CHECK(
            useFlatMap,
            "FlatMap key-level projection requires the column to be in "
            "flatMapColumns and must be a top-level MAP column: {}",
            type.toString());
        auto keyScalarKind = toScalarKind(mapType.keyType()->kind());
        auto flatMap = builder.createFlatMapTypeBuilder(keyScalarKind);
        // The names are sorted alphabetically.
        for (const auto& key : it->second) {
          flatMap->addChild(
              key,
              buildProjectedNimbleType(
                  builder,
                  *mapType.valueType(),
                  selectedChildren,
                  useDictionaryArray,
                  useSlidingWindowArray,
                  useDeduplicatedMap,
                  /*useFlatMap=*/false));
        }
        return flatMap;
      }

      NIMBLE_CHECK(
          !useFlatMap,
          "Cannot project entire FlatMap column without key subscripts. "
          "FlatMap key names and order are not available from the velox type. "
          "Use key-level projection (e.g., map[\"key\"]) or the "
          "nimble-schema-based buildProjectedNimbleType overload instead.");

      if (useDeduplicatedMap) {
        auto nimbleType = builder.createSlidingWindowMapTypeBuilder();
        auto key = buildProjectedNimbleType(
            builder,
            *mapType.keyType(),
            selectedChildren,
            /*useDictionaryArray=*/false,
            /*useSlidingWindowArray=*/false,
            /*useDeduplicatedMap=*/false,
            /*useFlatMap=*/false);
        auto value = buildProjectedNimbleType(
            builder,
            *mapType.valueType(),
            selectedChildren,
            /*useDictionaryArray=*/false,
            /*useSlidingWindowArray=*/false,
            /*useDeduplicatedMap=*/false,
            /*useFlatMap=*/false);
        nimbleType->setChildren(key, value);
        return nimbleType;
      }

      auto nimbleType = builder.createMapTypeBuilder();
      auto key = buildProjectedNimbleType(
          builder,
          *mapType.keyType(),
          selectedChildren,
          /*useDictionaryArray=*/false,
          /*useSlidingWindowArray=*/false,
          /*useDeduplicatedMap=*/false,
          /*useFlatMap=*/false);
      auto value = buildProjectedNimbleType(
          builder,
          *mapType.valueType(),
          selectedChildren,
          /*useDictionaryArray=*/false,
          /*useSlidingWindowArray=*/false,
          /*useDeduplicatedMap=*/false,
          /*useFlatMap=*/false);
      nimbleType->setChildren(key, value);
      return nimbleType;
    }

    case velox::TypeKind::ROW: {
      const auto& rowType = type.asRow();
      if (hasSelectedChildren) {
        const auto& selectedChildNames = it->second;
        auto nimbleRow =
            builder.createRowTypeBuilder(selectedChildNames.size());
        // Iterate in velox type order for consistent child ordering.
        for (size_t i = 0; i < rowType.size(); ++i) {
          const auto& childName = rowType.nameOf(i);
          if (!selectedChildNames.contains(childName)) {
            continue;
          }
          nimbleRow->addChild(
              childName,
              buildProjectedNimbleType(
                  builder,
                  *rowType.childAt(i),
                  selectedChildren,
                  /*useDictionaryArray=*/false,
                  /*useSlidingWindowArray=*/false,
                  /*useDeduplicatedMap=*/false,
                  /*useFlatMap=*/false));
        }
        return nimbleRow;
      }

      auto nimbleType = builder.createRowTypeBuilder(rowType.size());
      for (size_t i = 0; i < rowType.size(); ++i) {
        nimbleType->addChild(
            rowType.nameOf(i),
            buildProjectedNimbleType(
                builder,
                *rowType.childAt(i),
                selectedChildren,
                /*useDictionaryArray=*/false,
                /*useSlidingWindowArray=*/false,
                /*useDeduplicatedMap=*/false,
                /*useFlatMap=*/false));
      }
      return nimbleType;
    }

    default:
      NIMBLE_UNSUPPORTED("Unsupported type kind {}.", type.kind());
  }
}

// Copies an HFM value subtree into the projected root's SchemaBuilder before
// later siblings are created, preserving physical kinds and attributes while
// allocating fresh stream descriptors.
std::shared_ptr<TypeBuilder> buildHybridFlatMapValueType(
    SchemaBuilder& builder,
    const Type& source) {
  const auto withAttributes =
      [&source](auto type) -> std::shared_ptr<TypeBuilder> {
    type->setAttributes(source.attributes());
    return type;
  };
  switch (source.kind()) {
    case Kind::Scalar:
      return withAttributes(builder.createScalarTypeBuilder(
          source.asScalar().scalarDescriptor().scalarKind()));
    case Kind::TimestampMicroNano:
      return withAttributes(builder.createTimestampMicroNanoTypeBuilder());
    case Kind::Row: {
      const auto& row = source.asRow();
      auto result = builder.createRowTypeBuilder(row.childrenCount());
      for (size_t i = 0; i < row.childrenCount(); ++i) {
        result->addChild(
            std::string(row.nameAt(i)),
            buildHybridFlatMapValueType(builder, *row.childAt(i)));
      }
      return withAttributes(std::move(result));
    }
    case Kind::Array: {
      auto result = builder.createArrayTypeBuilder();
      result->setChildren(
          buildHybridFlatMapValueType(builder, *source.asArray().elements()));
      return withAttributes(std::move(result));
    }
    case Kind::ArrayWithOffsets: {
      auto result = builder.createArrayWithOffsetsTypeBuilder();
      result->setChildren(buildHybridFlatMapValueType(
          builder, *source.asArrayWithOffsets().elements()));
      return withAttributes(std::move(result));
    }
    case Kind::SlidingWindowArray: {
      auto result = builder.createSlidingWindowArrayTypeBuilder();
      result->setChildren(buildHybridFlatMapValueType(
          builder, *source.asSlidingWindowArray().elements()));
      return withAttributes(std::move(result));
    }
    case Kind::Map: {
      const auto& map = source.asMap();
      auto result = builder.createMapTypeBuilder();
      auto keys = buildHybridFlatMapValueType(builder, *map.keys());
      auto values = buildHybridFlatMapValueType(builder, *map.values());
      result->setChildren(std::move(keys), std::move(values));
      return withAttributes(std::move(result));
    }
    case Kind::SlidingWindowMap: {
      const auto& map = source.asSlidingWindowMap();
      auto result = builder.createSlidingWindowMapTypeBuilder();
      auto keys = buildHybridFlatMapValueType(builder, *map.keys());
      auto values = buildHybridFlatMapValueType(builder, *map.values());
      result->setChildren(std::move(keys), std::move(values));
      return withAttributes(std::move(result));
    }
    case Kind::FlatMap:
    case Kind::HybridFlatMap:
      NIMBLE_UNSUPPORTED(
          "Nested FlatMap values are not supported by hybrid FlatMap.");
  }
  NIMBLE_UNREACHABLE("Unknown type kind: {}.", source.kind());
}

// Returns the keys of the keyless Default group of a projection that selects
// no group. They never change, so every projected schema builder can view them.
const std::vector<std::string>& emptyDefaultGroupKeys() {
  static const std::vector<std::string> kEmptyDefaultGroupKeys;
  return kEmptyDefaultGroupKeys;
}

// Builds selected HFM groups before later siblings so their descriptors are
// allocated in final projected-schema order. With no selected group, builds a
// keyless Default group: a Hybrid FlatMap needs at least one group, and the
// group carries the value type that the Velox Map type is derived from.
std::shared_ptr<HybridFlatMapTypeBuilder> buildProjectedHybridFlatMapType(
    SchemaBuilder& builder,
    const ProjectedHybridFlatMap& projectedHybridFlatMap) {
  NIMBLE_CHECK_NOT_NULL(projectedHybridFlatMap.source);
  auto result = builder.createHybridFlatMapTypeBuilder(
      projectedHybridFlatMap.source->keyScalarKind(),
      projectedHybridFlatMap.source->defaultGroupKeyPresenceMode(),
      /*projection=*/true);
  result->setAttributes(projectedHybridFlatMap.source->attributes());
  if (projectedHybridFlatMap.groupIndices.empty()) {
    result->addGroup(
        HybridFlatMap::kDefaultGroupId,
        emptyDefaultGroupKeys(),
        buildHybridFlatMapValueType(
            builder, projectedHybridFlatMap.source->valueType()));
    return result;
  }

  // The builder views each selected group's keys in the source, which outlives
  // it. A selected bitmap Default keeps every key the source recorded, in
  // first-seen order, since its key-presence bits index them.
  // A group keeps the stream its keys were recorded in, which the projected
  // schema copies.
  for (const auto groupIndex : projectedHybridFlatMap.groupIndices) {
    const auto& group = projectedHybridFlatMap.source->groupAt(groupIndex);
    result->addGroup(
        group.groupId,
        group.groupKeys,
        group.encodedKeys,
        buildHybridFlatMapValueType(builder, *group.valueType));
  }
  return result;
}

} // namespace

std::shared_ptr<const Type> buildProjectedNimbleType(
    const velox::RowType& type,
    const std::vector<velox::common::Subfield>& projectedSubfields,
    const ColumnEncodings& columnEncodings,
    const ProjectedHybridFlatMaps& projectedHybridFlatMaps,
    velox::memory::MemoryPool* pool) {
  NIMBLE_CHECK(
      !projectedSubfields.empty(), "projectedSubfields must not be empty");

  VeloxSelectedChildrenMap selectedChildren;
  resolveVeloxSubfields(type, projectedSubfields, selectedChildren);

  const auto& selectedTopLevelColumns = selectedChildren[&type];
  NIMBLE_CHECK(
      !selectedTopLevelColumns.empty(),
      "No top-level columns resolved from projectedSubfields");

  SchemaBuilder builder{pool};
  auto root = builder.createRowTypeBuilder(selectedTopLevelColumns.size());

  // Iterate in velox type order for consistent child ordering.
  for (size_t i = 0; i < type.size(); ++i) {
    const auto& name = type.nameOf(i);
    if (!selectedTopLevelColumns.contains(name)) {
      continue;
    }

    if (const auto it = projectedHybridFlatMaps.find(i);
        it != projectedHybridFlatMaps.end()) {
      root->addChild(
          name, buildProjectedHybridFlatMapType(builder, it->second));
      continue;
    }

    const bool useDictionaryArray =
        columnEncodings.dictionaryArrayColumns.contains(name);
    const bool useSlidingWindowArray =
        columnEncodings.slidingWindowArrayColumns.contains(name);
    NIMBLE_USER_CHECK(
        !useDictionaryArray || !useSlidingWindowArray,
        "Column must not be in both dictionaryArrayColumns and "
        "slidingWindowArrayColumns: {}",
        name);
    const bool useDeduplicatedMap =
        columnEncodings.deduplicatedMapColumns.contains(name);
    const bool useFlatMap = columnEncodings.flatMapColumns.contains(name);

    root->addChild(
        name,
        buildProjectedNimbleType(
            builder,
            *type.childAt(i),
            selectedChildren,
            useDictionaryArray,
            useSlidingWindowArray,
            useDeduplicatedMap,
            useFlatMap));
  }

  return SchemaReader::getSchema(builder.schemaNodes(), pool);
}

//
// deriveColumnEncodings, computeProjectedStreamMetadata.
//

namespace {

// Tracks the source children the projection touches. These are Row child
// positions, FlatMap key positions, or Hybrid FlatMap group positions.
// FlatMap subscripts whose key is not in the source go into
// `missingChildren` below instead. Hybrid FlatMap subscripts whose key is in
// no group select no group.
using SelectedChildrenMap = folly::F14FastMap<const Type*, std::set<size_t>>;

// Tracks the FlatMap subscript keys the projection requested that do NOT
// exist in the source. The offset walker iterates them alphabetically and
// emits UINT32_MAX placeholder slots so the projected blob lines up
// with the projected schema's synthetic children (created by the velox-source
// `buildProjectedNimbleType`).
using MissingChildrenMap =
    folly::F14FastMap<const Type*, std::set<std::string>>;

// Maps the name of each key of a FlatMap that a subfield subscripts to the
// key's position, built on the first subscript of the FlatMap.
// FlatMapType::findChild() scans the keys, and a projection can select
// thousands of keys of a FlatMap of thousands, such as every key of a FlatMap
// read as a map.
using FlatMapKeyIndices = folly::
    F14FastMap<const FlatMapType*, folly::F14FastMap<std::string_view, size_t>>;

// Returns the position of the key 'name' of 'flatMap', or nullopt when the
// FlatMap has no such key. Indexes the keys of 'flatMap' in 'keyIndices' on
// the first call for it.
std::optional<size_t> findFlatMapKey(
    const FlatMapType& flatMap,
    std::string_view name,
    FlatMapKeyIndices& keyIndices) {
  auto [it, inserted] = keyIndices.try_emplace(&flatMap);
  auto& indices = it->second;
  if (inserted) {
    indices.reserve(flatMap.childrenCount());
    for (size_t i = 0; i < flatMap.childrenCount(); ++i) {
      indices.emplace(flatMap.nameAt(i), i);
    }
  }
  const auto key = indices.find(name);
  if (key == indices.end()) {
    return std::nullopt;
  }
  return key->second;
}

inline void appendProjectedStream(
    std::vector<uint32_t>& projectedStreamOffsets,
    std::vector<bool>& barrierStreams,
    uint32_t sourceStreamOffset,
    bool isBarrierStream) {
  projectedStreamOffsets.emplace_back(sourceStreamOffset);
  barrierStreams.emplace_back(isBarrierStream);
}

void validateProjectedHybridFlatMapSchema(const Type& schema) {
  const auto& root = schema.asRow();
  for (size_t childIndex = 0; childIndex < root.childrenCount(); ++childIndex) {
    const auto& child = *root.childAt(childIndex);
    if (!child.isHybridFlatMap()) {
      continue;
    }
    const auto& hybridMap = child.asHybridFlatMap();
    folly::F14FastMap<std::string_view, size_t> groupIndices;
    detail::validateHybridFlatMapGroups(
        hybridMap.groupCount(),
        /*hasDefault=*/false,
        [&hybridMap](size_t group) { return hybridMap.groupAt(group).groupId; },
        [&hybridMap](size_t group) -> const auto& {
          return hybridMap.groupAt(group).groupKeys;
        },
        groupIndices);
  }
}

// Resolves a single subfield path against a source nimble schema, populating
// selectedChildren for present Row children + present FlatMap keys (by
// source index) and missingChildren for FlatMap keys absent from the source
// (by name). A Hybrid FlatMap key selects the index of the group containing
// it; a key in no group leaves the column's group set unchanged, possibly
// empty. Appends to 'wholeStructs' the struct the path selects whole, under
// the same rule as resolveVeloxSubfield(). Finds FlatMap keys through
// 'flatMapKeyIndices'.
void resolveSubfield(
    const Type* type,
    const velox::common::Subfield& subfield,
    SelectedChildrenMap& selectedChildren,
    MissingChildrenMap& missingChildren,
    std::vector<const RowType*>& wholeStructs,
    FlatMapKeyIndices& flatMapKeyIndices) {
  const auto& path = subfield.path();
  NIMBLE_CHECK(!path.empty(), "Empty subfield path");

  const auto* current = type;
  bool throughSubscript{false};

  for (size_t pathIndex = 0; pathIndex < path.size(); ++pathIndex) {
    const auto& element = path[pathIndex];
    const auto kind = element->kind();
    if (kind == SubfieldKind::kNestedField) {
      const auto* nested = element->asChecked<Subfield::NestedField>();
      const auto& name = nested->name();

      NIMBLE_CHECK(
          current->isRow(),
          "Cannot access nested field '{}' on non-Row type in subfield path '{}'",
          name,
          subfield.toString());
      const auto& row = current->asRow();
      const auto childIdx = row.findChild(name);
      NIMBLE_CHECK(
          childIdx.has_value(), "Field '{}' not found in RowType", name);

      selectedChildren[current].insert(*childIdx);
      current = row.childAt(*childIdx).get();
    } else if (
        kind == SubfieldKind::kStringSubscript ||
        kind == SubfieldKind::kLongSubscript) {
      // Convert subscript to string key name. FlatMap keys are always strings
      // internally, so LongSubscript is converted via std::to_string.
      const auto keyName = (kind == SubfieldKind::kStringSubscript)
          ? element->asChecked<Subfield::StringSubscript>()->index()
          : std::to_string(
                element->asChecked<Subfield::LongSubscript>()->index());

      if (current->isHybridFlatMap()) {
        NIMBLE_CHECK(
            !keyName.empty(),
            "Hybrid FlatMap key projection cannot use an empty key.");
        NIMBLE_CHECK_EQ(
            pathIndex + 1,
            path.size(),
            "Nested projection inside hybrid FlatMap key '{}' is not supported.",
            keyName);

        // With a bitmap, Default's keys list every key the payload stores in
        // Default, so a key in no group is absent and selects nothing. The
        // group set is created even when it stays empty, so a column with no
        // selected group projects as a keyless Default group.
        auto& selectedGroups = selectedChildren[current];
        const auto groupIndex =
            current->asHybridFlatMap().findProjectionGroup(keyName);
        if (groupIndex.has_value()) {
          selectedGroups.insert(*groupIndex);
        }
        return;
      }

      NIMBLE_CHECK(
          current->isFlatMap(),
          "Subscript '{}' only supported on FlatMap in subfield path '{}'",
          keyName,
          subfield.toString());
      const auto& flatMap = current->asFlatMap();
      const auto childIdx = findFlatMapKey(flatMap, keyName, flatMapKeyIndices);
      if (!childIdx.has_value()) {
        // Key not in source — recorded by name for placeholder emission. Any
        // remaining subfield path elements are discarded; the whole synthetic
        // value subtree decodes to null.
        missingChildren[current].insert(keyName);
        return;
      }
      selectedChildren[current].insert(*childIdx);
      current = flatMap.childAt(*childIdx).get();
      throughSubscript = true;
    } else {
      NIMBLE_FAIL(
          "Unsupported subfield kind {} in subfield path '{}'",
          kind,
          subfield.toString());
    }
  }

  // Reaching a Hybrid FlatMap after consuming the full subfield path means
  // the caller selected the map column without specifying feature keys.
  // Preserve whole-map projection semantics by selecting every physical
  // group. An unselected column never reaches resolveSubfield().
  if (current->isHybridFlatMap()) {
    const auto& hybridMap = current->asHybridFlatMap();
    auto& selectedGroups = selectedChildren[current];
    for (size_t i = 0; i < hybridMap.groupCount(); ++i) {
      selectedGroups.insert(i);
    }
  }
  if (!throughSubscript && current->isRow()) {
    wholeStructs.push_back(&current->asRow());
  }
}

// Drops the child selections recorded at and under 'row', so a struct that a
// subfield selects whole keeps every field. Under a struct only structs carry
// selections, because key subscripts apply to top-level FlatMap columns only.
void selectWhole(const RowType& row, SelectedChildrenMap& selectedChildren) {
  selectedChildren.erase(&row);
  for (size_t i = 0; i < row.childrenCount(); ++i) {
    const auto& child = row.childAt(i);
    if (child->isRow()) {
      selectWhole(child->asRow(), selectedChildren);
    }
  }
}

// Resolves 'projectedSubfields' against 'type' into 'selectedChildren' and
// 'missingChildren'. A struct that some subfield selects whole keeps every
// field, whatever other subfields select inside it.
void resolveSubfields(
    const Type* type,
    const std::vector<velox::common::Subfield>& projectedSubfields,
    SelectedChildrenMap& selectedChildren,
    MissingChildrenMap& missingChildren) {
  std::vector<const RowType*> wholeStructs;
  FlatMapKeyIndices flatMapKeyIndices;
  for (const auto& subfield : projectedSubfields) {
    resolveSubfield(
        type,
        subfield,
        selectedChildren,
        missingChildren,
        wholeStructs,
        flatMapKeyIndices);
  }
  for (const auto* wholeStruct : wholeStructs) {
    selectWhole(*wholeStruct, selectedChildren);
  }
}

// Walks a value-type (typically `flatMap.childAt(0)` from a source FlatMap
// whose requested key is missing) and emits placeholder metadata for every
// stream descriptor the subtree contains.
// The number of UINT32_MAX entries matches the slot count the velox-source
// `buildProjectedNimbleType` would allocate for the corresponding synthetic
// FlatMap value subtree, or for the value type of a keyless Hybrid FlatMap
// Default group.
void emitPlaceholderStreamOffsets(
    const Type* valueType,
    std::vector<uint32_t>& projectedStreamOffsets,
    std::vector<bool>& barrierStreams) {
  switch (valueType->kind()) {
    case Kind::Scalar:
      appendProjectedStream(
          projectedStreamOffsets,
          barrierStreams,
          UINT32_MAX,
          /*isBarrierStream=*/false);
      return;
    case Kind::TimestampMicroNano:
      appendProjectedStream(
          projectedStreamOffsets,
          barrierStreams,
          UINT32_MAX,
          /*isBarrierStream=*/false);
      appendProjectedStream(
          projectedStreamOffsets,
          barrierStreams,
          UINT32_MAX,
          /*isBarrierStream=*/false);
      return;
    case Kind::Row: {
      const auto& row = valueType->asRow();
      appendProjectedStream(
          projectedStreamOffsets,
          barrierStreams,
          UINT32_MAX,
          /*isBarrierStream=*/true);
      for (size_t i = 0; i < row.childrenCount(); ++i) {
        emitPlaceholderStreamOffsets(
            row.childAt(i).get(), projectedStreamOffsets, barrierStreams);
      }
      return;
    }
    case Kind::Array: {
      const auto& array = valueType->asArray();
      appendProjectedStream(
          projectedStreamOffsets,
          barrierStreams,
          UINT32_MAX,
          /*isBarrierStream=*/false);
      emitPlaceholderStreamOffsets(
          array.elements().get(), projectedStreamOffsets, barrierStreams);
      return;
    }
    case Kind::ArrayWithOffsets:
    case Kind::SlidingWindowArray: {
      const auto& elements = valueType->kind() == Kind::ArrayWithOffsets
          ? valueType->asArrayWithOffsets().elements()
          : valueType->asSlidingWindowArray().elements();
      appendProjectedStream(
          projectedStreamOffsets,
          barrierStreams,
          UINT32_MAX,
          /*isBarrierStream=*/true);
      appendProjectedStream(
          projectedStreamOffsets,
          barrierStreams,
          UINT32_MAX,
          /*isBarrierStream=*/true);
      emitPlaceholderStreamOffsets(
          elements.get(), projectedStreamOffsets, barrierStreams);
      return;
    }
    case Kind::Map: {
      const auto& map = valueType->asMap();
      appendProjectedStream(
          projectedStreamOffsets,
          barrierStreams,
          UINT32_MAX,
          /*isBarrierStream=*/false);
      emitPlaceholderStreamOffsets(
          map.keys().get(), projectedStreamOffsets, barrierStreams);
      emitPlaceholderStreamOffsets(
          map.values().get(), projectedStreamOffsets, barrierStreams);
      return;
    }
    case Kind::SlidingWindowMap: {
      const auto& map = valueType->asSlidingWindowMap();
      appendProjectedStream(
          projectedStreamOffsets,
          barrierStreams,
          UINT32_MAX,
          /*isBarrierStream=*/true);
      appendProjectedStream(
          projectedStreamOffsets,
          barrierStreams,
          UINT32_MAX,
          /*isBarrierStream=*/true);
      emitPlaceholderStreamOffsets(
          map.keys().get(), projectedStreamOffsets, barrierStreams);
      emitPlaceholderStreamOffsets(
          map.values().get(), projectedStreamOffsets, barrierStreams);
      return;
    }
    case Kind::FlatMap:
    case Kind::HybridFlatMap:
      // Value subtrees of a FlatMap are not themselves FlatMaps per the
      // encoding invariant.
      NIMBLE_FAIL(
          "Nested FlatMap inside synthetic value subtree is not supported");
  }
  NIMBLE_UNREACHABLE("Unknown type kind: {}", valueType->kind());
}

void projectStreamOffsets(
    const Type* type,
    const SelectedChildrenMap& selectedChildren,
    std::vector<uint32_t>& projectedStreamOffsets,
    std::vector<bool>& barrierStreams);

// A key that a projection selects in a FlatMap.
struct ProjectedFlatMapKey {
  // Views the name of the key in the source FlatMap or in the missing
  // children, which outlive the key.
  std::string_view name;

  // Index of the key in the source FlatMap, or nullopt for a key that the
  // source lacks, whose streams map to no source stream.
  std::optional<size_t> index;
};

// Returns the keys of 'flatMap' that the projection selects: present keys
// (from `selectedChildren[flatMap]`, by source index) and missing keys (from
// `missingChildren[flatMap]`, by name), in one alphabetically sorted list —
// the order of the velox-source builder, which iterates the requested keys
// sorted.
std::vector<ProjectedFlatMapKey> projectedFlatMapKeys(
    const FlatMapType& flatMap,
    const SelectedChildrenMap& selectedChildren,
    const MissingChildrenMap& missingChildren) {
  const auto* flatMapPtr = static_cast<const Type*>(&flatMap);
  const auto selectedIt = selectedChildren.find(flatMapPtr);
  const auto missingIt = missingChildren.find(flatMapPtr);
  // FlatMap must have at least one requested key (real or missing).
  // Projecting an entire FlatMap without subscripts is rejected — the
  // velox-source builder cannot emit a FlatMap from a velox MAP<K,V>
  // without the explicit key list.
  NIMBLE_CHECK(
      selectedIt != selectedChildren.end() ||
          missingIt != missingChildren.end(),
      "Cannot project entire FlatMap column without key subscripts. "
      "Use key-level projection (e.g., map[\"key\"]).");

  std::vector<ProjectedFlatMapKey> keys;
  if (selectedIt != selectedChildren.end()) {
    keys.reserve(selectedIt->second.size());
    for (size_t idx : selectedIt->second) {
      keys.push_back({flatMap.nameAt(idx), idx});
    }
  }
  if (missingIt != missingChildren.end()) {
    keys.reserve(keys.size() + missingIt->second.size());
    for (const auto& keyName : missingIt->second) {
      keys.push_back({keyName, std::nullopt});
    }
  }

  // The selected keys come in source order, which needs no sort when the
  // writer stored the keys in name order.
  const auto byName = [](const ProjectedFlatMapKey& lhs,
                         const ProjectedFlatMapKey& rhs) {
    return lhs.name < rhs.name;
  };
  if (!std::is_sorted(keys.begin(), keys.end(), byName)) {
    std::sort(keys.begin(), keys.end(), byName);
  }
  return keys;
}

// Emits the FlatMap branch of `projectStreamOffsets`: the stream offsets of
// each key that projectedFlatMapKeys() returns, the source's value-subtree
// offsets + inMap offset for present keys, or UINT32_MAX placeholders for
// missing keys.
void projectFlatmapStreamOffsets(
    const FlatMapType& flatMap,
    const SelectedChildrenMap& selectedChildren,
    const MissingChildrenMap& missingChildren,
    std::vector<uint32_t>& projectedStreamOffsets,
    std::vector<bool>& barrierStreams) {
  const auto keys =
      projectedFlatMapKeys(flatMap, selectedChildren, missingChildren);
  appendProjectedStream(
      projectedStreamOffsets,
      barrierStreams,
      flatMap.nullsDescriptor().offset(),
      /*isBarrierStream=*/true);
  const auto* valueType = flatMap.childAt(0).get();
  for (const auto& key : keys) {
    if (key.index.has_value()) {
      projectStreamOffsets(
          flatMap.childAt(*key.index).get(),
          selectedChildren,
          projectedStreamOffsets,
          barrierStreams);
      appendProjectedStream(
          projectedStreamOffsets,
          barrierStreams,
          flatMap.inMapDescriptorAt(*key.index).offset(),
          /*isBarrierStream=*/false);
    } else {
      emitPlaceholderStreamOffsets(
          valueType, projectedStreamOffsets, barrierStreams);
      appendProjectedStream(
          projectedStreamOffsets,
          barrierStreams,
          UINT32_MAX,
          /*isBarrierStream=*/false);
    }
  }
}

// Appends a source subtree in projection order, restricting Row nodes listed
// in `selectedChildren` to their selected children. Top-level FlatMap columns
// are handled by the root walker, so a FlatMap encountered here is nested.
void projectStreamOffsets(
    const Type* type,
    const SelectedChildrenMap& selectedChildren,
    std::vector<uint32_t>& projectedStreamOffsets,
    std::vector<bool>& barrierStreams) {
  const auto selectedIt = selectedChildren.find(type);
  if (selectedIt == selectedChildren.end()) {
    appendProjectionStreams(
        *type,
        /*allowFlatMap=*/false,
        projectedStreamOffsets,
        &barrierStreams,
        /*stringStreams=*/nullptr);
    return;
  }

  NIMBLE_CHECK(
      type->isRow(),
      "FlatMap projection is supported only for top-level columns");
  const auto& row = type->asRow();
  appendProjectedStream(
      projectedStreamOffsets,
      barrierStreams,
      row.nullsDescriptor().offset(),
      /*isBarrierStream=*/true);
  // std::set<size_t> iterates in source child order.
  for (size_t childIndex : selectedIt->second) {
    projectStreamOffsets(
        row.childAt(childIndex).get(),
        selectedChildren,
        projectedStreamOffsets,
        barrierStreams);
  }
}

// Projects only the resolved physical groups and compacts their descriptors
// into the response-local stream namespace. With no resolved group, fills the
// keyless Default group's slots with placeholders that map to no source
// stream.
void projectHybridFlatMapStreamOffsets(
    const ProjectedHybridFlatMap& projectedHybridFlatMap,
    std::vector<uint32_t>& projectedStreamOffsets,
    std::vector<bool>& barrierStreams) {
  NIMBLE_CHECK_NOT_NULL(projectedHybridFlatMap.source);
  const auto& hybridMap = *projectedHybridFlatMap.source;
  const SelectedChildrenMap noSelectedChildren;

  appendProjectedStream(
      projectedStreamOffsets,
      barrierStreams,
      hybridMap.nullsDescriptor().offset(),
      /*isBarrierStream=*/true);
  if (projectedHybridFlatMap.groupIndices.empty()) {
    // Follows the builder's allocation order (value subtree, key presence,
    // in-map) so later columns keep their slots.
    emitPlaceholderStreamOffsets(
        &hybridMap.valueType(), projectedStreamOffsets, barrierStreams);
    appendProjectedStream(
        projectedStreamOffsets,
        barrierStreams,
        UINT32_MAX, // Key-presence placeholder.
        /*isBarrierStream=*/true);
    appendProjectedStream(
        projectedStreamOffsets,
        barrierStreams,
        UINT32_MAX, // In-map placeholder.
        /*isBarrierStream=*/false);
    return;
  }
  for (const auto groupIndex : projectedHybridFlatMap.groupIndices) {
    const auto& sourceGroup = hybridMap.groupAt(groupIndex);
    projectStreamOffsets(
        sourceGroup.valueType.get(),
        noSelectedChildren,
        projectedStreamOffsets,
        barrierStreams);
    appendProjectedStream(
        projectedStreamOffsets,
        barrierStreams,
        sourceGroup.keyPresenceDescriptor.offset(),
        /*isBarrierStream=*/true);
    appendProjectedStream(
        projectedStreamOffsets,
        barrierStreams,
        sourceGroup.inMapDescriptor.offset(),
        /*isBarrierStream=*/false);
  }
}

// Returns true if 'column' holds an ArrayWithOffsets, SlidingWindowArray or
// SlidingWindowMap below the column itself or, in a FlatMap column, below its
// values. The writer encodes every array or map of a listed column, but the
// velox-source builder encodes only the column itself or a FlatMap value, so
// it would rebuild the others as a plain Array or Map.
bool holdsNestedEncodedType(const std::shared_ptr<const Type>& column) {
  // Every FlatMap key has the value kinds of the first key.
  const auto& root =
      column->isFlatMap() ? column->asFlatMap().childAt(0) : column;
  bool found{false};
  SchemaReader::traverseSchema(
      root,
      [&](uint32_t level,
          const Type& node,
          const SchemaReader::NodeInfo& /*info*/) {
        found |= level > 0 &&
            (node.isArrayWithOffsets() || node.isSlidingWindowArray() ||
             node.isSlidingWindowMap());
      });
  return found;
}

// Fails for a projected column that holds a nested ArrayWithOffsets,
// SlidingWindowArray or SlidingWindowMap. A Hybrid FlatMap copies its value
// types from the file, so it keeps every encoding.
void checkNoNestedEncodedType(
    std::string_view name,
    const std::shared_ptr<const Type>& column) {
  if (!column->isHybridFlatMap() && holdsNestedEncodedType(column)) {
    NIMBLE_NOT_IMPLEMENTED(
        "Projection of a nested ArrayWithOffsets, SlidingWindowArray or "
        "SlidingWindowMap is not supported: {}",
        name);
  }
}

// Classifies each projected top-level column of the source nimble Row by
// `Kind` to build the encoding hints the velox-source
// `buildProjectedNimbleType` overload requires: FlatMap → flatMapColumns,
// ArrayWithOffsets → dictionaryArrayColumns, SlidingWindowArray →
// slidingWindowArrayColumns, SlidingWindowMap → deduplicatedMapColumns. Other
// kinds produce no entry (plain encoding). A FlatMap whose values are
// ArrayWithOffsets, SlidingWindowArray or SlidingWindowMap also lands in
// dictionaryArrayColumns, slidingWindowArrayColumns or deduplicatedMapColumns,
// so that its projected keys keep the value kind of the source streams.
// Columns outside the projection need no entry, since the velox-source builder
// skips them. A projected column that holds any of these kinds anywhere else
// fails, even when its projected subfields leave it out.
// Internal helper of `buildProjectedNimbleType` (nimble-source overload).
ColumnEncodings getColumnEncodings(
    const RowType& nimbleType,
    const std::set<size_t>& columnIndices) {
  ColumnEncodings encodings;
  for (const auto columnIndex : columnIndices) {
    const auto& name = nimbleType.nameAt(columnIndex);
    const auto& column = nimbleType.childAt(columnIndex);
    checkNoNestedEncodedType(name, column);
    switch (column->kind()) {
      case Kind::FlatMap: {
        encodings.flatMapColumns.insert(std::string(name));
        // The writer gives every FlatMap at least one key, a dummy one when all
        // maps are empty, and the values of all keys the same kind, which the
        // projections of missing keys follow as well.
        const auto valueKind = column->asFlatMap().childAt(0)->kind();
        if (valueKind == Kind::ArrayWithOffsets) {
          encodings.dictionaryArrayColumns.insert(std::string(name));
        } else if (valueKind == Kind::SlidingWindowArray) {
          encodings.slidingWindowArrayColumns.insert(std::string(name));
        } else if (valueKind == Kind::SlidingWindowMap) {
          encodings.deduplicatedMapColumns.insert(std::string(name));
        }
        break;
      }
      case Kind::ArrayWithOffsets:
        encodings.dictionaryArrayColumns.insert(std::string(name));
        break;
      case Kind::SlidingWindowArray:
        encodings.slidingWindowArrayColumns.insert(std::string(name));
        break;
      case Kind::SlidingWindowMap:
        encodings.deduplicatedMapColumns.insert(std::string(name));
        break;
      default:
        // Plain encoding; no entry needed.
        break;
    }
  }
  return encodings;
}

// Builds the projected schema of a projection without Hybrid FlatMap columns
// from the source schema, and appends the source offset and barrier bit of
// each projected stream to the projection. Walks the source in the order of
// projectStreamOffsets() and numbers the descriptors of the projected streams
// 0, 1, 2... in that order, as the velox-source builder does. Each projected
// node keeps the kind of its source node.
class ProjectedTypeBuilder {
 public:
  ProjectedTypeBuilder(
      const SelectedChildrenMap& selectedChildren,
      const MissingChildrenMap& missingChildren,
      NimbleTypeProjection& projection)
      : selectedChildren_{selectedChildren},
        missingChildren_{missingChildren},
        projection_{projection} {}

  // Returns the projection of 'row', the root of the source, cut to the
  // columns at 'columnIndices'.
  std::shared_ptr<const Type> projectRoot(
      const RowType& row,
      const std::set<size_t>& columnIndices) {
    const auto nulls = projectStream(
        row.nullsDescriptor(), /*isBarrierStream=*/true, /*missing=*/false);
    std::vector<std::string> names;
    std::vector<std::shared_ptr<const Type>> children;
    names.reserve(columnIndices.size());
    children.reserve(columnIndices.size());
    for (const auto columnIndex : columnIndices) {
      const auto& column = *row.childAt(columnIndex);
      names.emplace_back(row.nameAt(columnIndex));
      children.push_back(
          column.isFlatMap() ? projectFlatMap(column.asFlatMap())
                             : project(column, /*missing=*/false));
    }
    return std::make_shared<const RowType>(
        nulls, std::move(names), std::move(children));
  }

 private:
  // Returns the projected descriptor of 'source', a stream of the source, and
  // maps the projected stream to it. With 'missing', the projected stream maps
  // to no source stream, for the value of a key that the source lacks.
  StreamDescriptor projectStream(
      const StreamDescriptor& source,
      bool isBarrierStream,
      bool missing) {
    appendProjectedStream(
        projection_.streamOffsets,
        projection_.barrierStreams,
        missing ? UINT32_MAX : source.offset(),
        isBarrierStream);
    return StreamDescriptor{nextOffset_++, source.scalarKind()};
  }

  // Returns the projection of 'type': every stream of it, except that a Row
  // that the projection selects children of keeps those only. With 'missing',
  // returns the shape of 'type' with streams that map to no source stream.
  std::shared_ptr<const Type> project(const Type& type, bool missing) {
    const auto stream = [&](const StreamDescriptor& source,
                            bool isBarrierStream) {
      return projectStream(source, isBarrierStream, missing);
    };
    switch (type.kind()) {
      case Kind::Scalar:
        return std::make_shared<const ScalarType>(stream(
            type.asScalar().scalarDescriptor(), /*isBarrierStream=*/false));
      case Kind::TimestampMicroNano: {
        const auto& timestamp = type.asTimestampMicroNano();
        const auto micros =
            stream(timestamp.microsDescriptor(), /*isBarrierStream=*/false);
        const auto nanos =
            stream(timestamp.nanosDescriptor(), /*isBarrierStream=*/false);
        return std::make_shared<const TimestampMicroNanoType>(micros, nanos);
      }
      case Kind::Row: {
        const auto& row = type.asRow();
        const auto nulls =
            stream(row.nullsDescriptor(), /*isBarrierStream=*/true);
        const auto selected =
            missing ? selectedChildren_.end() : selectedChildren_.find(&type);
        std::vector<std::string> names;
        std::vector<std::shared_ptr<const Type>> children;
        const auto addChild = [&](size_t childIndex) {
          names.emplace_back(row.nameAt(childIndex));
          children.push_back(project(*row.childAt(childIndex), missing));
        };
        if (selected != selectedChildren_.end()) {
          // std::set<size_t> iterates in source child order.
          for (const auto childIndex : selected->second) {
            addChild(childIndex);
          }
        } else {
          for (size_t childIndex = 0; childIndex < row.childrenCount();
               ++childIndex) {
            addChild(childIndex);
          }
        }
        return std::make_shared<const RowType>(
            nulls, std::move(names), std::move(children));
      }
      case Kind::Array: {
        const auto& array = type.asArray();
        const auto lengths =
            stream(array.lengthsDescriptor(), /*isBarrierStream=*/false);
        return std::make_shared<const ArrayType>(
            lengths, project(*array.elements(), missing));
      }
      case Kind::ArrayWithOffsets: {
        const auto& array = type.asArrayWithOffsets();
        const auto offsets =
            stream(array.offsetsDescriptor(), /*isBarrierStream=*/true);
        const auto lengths =
            stream(array.lengthsDescriptor(), /*isBarrierStream=*/true);
        return std::make_shared<const ArrayWithOffsetsType>(
            offsets, lengths, project(*array.elements(), missing));
      }
      case Kind::SlidingWindowArray: {
        const auto& array = type.asSlidingWindowArray();
        const auto offsets =
            stream(array.offsetsDescriptor(), /*isBarrierStream=*/true);
        const auto lengths =
            stream(array.lengthsDescriptor(), /*isBarrierStream=*/true);
        return std::make_shared<const SlidingWindowArrayType>(
            offsets, lengths, project(*array.elements(), missing));
      }
      case Kind::Map: {
        const auto& map = type.asMap();
        const auto lengths =
            stream(map.lengthsDescriptor(), /*isBarrierStream=*/false);
        auto keys = project(*map.keys(), missing);
        auto values = project(*map.values(), missing);
        return std::make_shared<const MapType>(
            lengths, std::move(keys), std::move(values));
      }
      case Kind::SlidingWindowMap: {
        const auto& map = type.asSlidingWindowMap();
        const auto offsets =
            stream(map.offsetsDescriptor(), /*isBarrierStream=*/true);
        const auto lengths =
            stream(map.lengthsDescriptor(), /*isBarrierStream=*/true);
        auto keys = project(*map.keys(), missing);
        auto values = project(*map.values(), missing);
        return std::make_shared<const SlidingWindowMapType>(
            offsets, lengths, std::move(keys), std::move(values));
      }
      case Kind::FlatMap:
      case Kind::HybridFlatMap:
        // Value subtrees of a FlatMap are not themselves FlatMaps per the
        // encoding invariant.
        NIMBLE_CHECK(
            !missing,
            "Nested FlatMap inside synthetic value subtree is not supported");
        if (type.isHybridFlatMap()) {
          NIMBLE_UNSUPPORTED(
              "Hybrid FlatMap projection requires group-aware projection");
        }
        NIMBLE_FAIL(
            "FlatMap projection is supported only for top-level columns");
    }
    NIMBLE_UNREACHABLE("Unknown type kind: {}", type.kind());
  }

  // Returns the projection of 'flatMap', a top-level column, cut to the keys
  // that projectedFlatMapKeys() returns. A key that the source lacks takes the
  // shape of the first value of 'flatMap', which the writer gives every
  // FlatMap, with streams that map to no source stream.
  std::shared_ptr<const Type> projectFlatMap(const FlatMapType& flatMap) {
    const auto keys =
        projectedFlatMapKeys(flatMap, selectedChildren_, missingChildren_);
    const auto nulls = projectStream(
        flatMap.nullsDescriptor(), /*isBarrierStream=*/true, /*missing=*/false);
    std::vector<std::string> names;
    std::vector<std::unique_ptr<StreamDescriptor>> inMapDescriptors;
    std::vector<std::shared_ptr<const Type>> children;
    names.reserve(keys.size());
    inMapDescriptors.reserve(keys.size());
    children.reserve(keys.size());
    for (const auto& key : keys) {
      names.emplace_back(key.name);
      const bool missing = !key.index.has_value();
      const auto index = key.index.value_or(0);

      // Projects the value of the key before its in-map stream, as the
      // velox-source builder adds the key once its value is built.
      children.push_back(project(*flatMap.childAt(index), missing));
      inMapDescriptors.push_back(
          std::make_unique<StreamDescriptor>(projectStream(
              flatMap.inMapDescriptorAt(index),
              /*isBarrierStream=*/false,
              missing)));
    }
    return std::make_shared<const FlatMapType>(
        nulls,
        flatMap.keyScalarKind(),
        std::move(names),
        std::move(inMapDescriptors),
        std::move(children));
  }

  const SelectedChildrenMap& selectedChildren_;
  const MissingChildrenMap& missingChildren_;
  NimbleTypeProjection& projection_;

  // Offset of the descriptor of the next projected stream.
  offset_size nextOffset_{0};
};

} // namespace

NimbleTypeProjection buildProjectedNimbleType(
    const Type* type,
    const std::vector<velox::common::Subfield>& projectedSubfields,
    velox::memory::MemoryPool* pool) {
  NIMBLE_CHECK(
      !projectedSubfields.empty(), "projectedSubfields must not be empty");
  NIMBLE_CHECK_NOT_NULL(type, "type must not be null");
  NIMBLE_CHECK(type->isRow(), "Root type must be a Row, got: {}", type->kind());

  NimbleTypeProjection projection;

  // Resolve subfields against the source schema once. Real selections (Row
  // children, present FlatMap keys and Hybrid FlatMap groups) land in
  // `selectedChildren` keyed by source index; FlatMap keys absent from the
  // source go into `missingChildren` keyed by name. The offset walker merges
  // the two per FlatMap node before emitting.
  SelectedChildrenMap selectedChildren;
  MissingChildrenMap missingChildren;
  resolveSubfields(type, projectedSubfields, selectedChildren, missingChildren);

  // An all-missing-keys projection is allowed: the projected FlatMap contains
  // a placeholder child per requested key, and the byte-copy pipeline emits
  // 0-byte slots that the deserializer's gap-fill turns into null columns.
  // Callers that need to surface "typo on every key" as an error must do
  // their own presence check against the source schema before projecting.

  const auto& rootRow = type->asRow();
  const auto& selectedColumnIndices = selectedChildren[type];
  NIMBLE_CHECK(
      !selectedColumnIndices.empty(),
      "No top-level columns resolved from projectedSubfields");

  ProjectedHybridFlatMaps projectedHybridFlatMaps;
  for (const auto columnIndex : selectedColumnIndices) {
    const auto* child = rootRow.childAt(columnIndex).get();
    if (!child->isHybridFlatMap()) {
      continue;
    }
    const auto& hybridFlatMap = child->asHybridFlatMap();
    const auto selectedGroups = selectedChildren.find(child);
    NIMBLE_CHECK(
        selectedGroups != selectedChildren.end(),
        "Hybrid FlatMap column was not resolved from projected subfields.");
    projectedHybridFlatMaps.emplace(
        columnIndex,
        ProjectedHybridFlatMap{
            .source = &hybridFlatMap,
            .groupIndices = std::vector<size_t>(
                selectedGroups->second.begin(), selectedGroups->second.end()),
        });
  }

  if (projectedHybridFlatMaps.empty()) {
    // Rejects the nested encodings that getColumnEncodings() rejects for the
    // velox-source builder, so that both builders take the same projections.
    for (const auto columnIndex : selectedColumnIndices) {
      checkNoNestedEncodedType(
          rootRow.nameAt(columnIndex), rootRow.childAt(columnIndex));
    }
    ProjectedTypeBuilder builder{selectedChildren, missingChildren, projection};
    projection.nimbleType = builder.projectRoot(rootRow, selectedColumnIndices);
    // schemaNodes() materializes the projected schema, so keep this debug-only.
    NIMBLE_DCHECK_EQ(
        projection.streamOffsets.size(),
        schemaNodes(*projection.nimbleType, pool).size(),
        "Projected visible stream count does not match projected schema.");
    NIMBLE_DCHECK_EQ(
        projection.streamOffsets.size(), projection.barrierStreams.size());
    return projection;
  }

  // Build the final projected schema before emitting source-stream mappings.
  // Projected Hybrid FlatMaps preserve the group metadata that the Velox Map
  // view cannot represent and reserve the exact descriptor count for later
  // siblings.
  auto veloxSource = convertToVeloxType(*type);
  const auto encodings = getColumnEncodings(rootRow, selectedColumnIndices);
  projection.nimbleType = buildProjectedNimbleType(
      veloxSource->asRow(),
      projectedSubfields,
      encodings,
      projectedHybridFlatMaps,
      pool);

  // Walk the source nimble in the same DFS pre-order + FlatMap-alphabetical
  // traversal the velox-source builder uses, emitting one source stream offset
  // and barrier stream bit per projected stream position
  // (UINT32_MAX for missing keys).
  appendProjectedStream(
      projection.streamOffsets,
      projection.barrierStreams,
      rootRow.nullsDescriptor().offset(),
      /*isBarrierStream=*/true);
  for (size_t columnIdx : selectedColumnIndices) {
    const auto* child = rootRow.childAt(columnIdx).get();
    if (child->kind() == Kind::HybridFlatMap) {
      const auto& projectedHybridFlatMap =
          projectedHybridFlatMaps.at(columnIdx);
      projectHybridFlatMapStreamOffsets(
          projectedHybridFlatMap,
          projection.streamOffsets,
          projection.barrierStreams);
    } else if (child->kind() == Kind::FlatMap) {
      projectFlatmapStreamOffsets(
          child->asFlatMap(),
          selectedChildren,
          missingChildren,
          projection.streamOffsets,
          projection.barrierStreams);
    } else {
      projectStreamOffsets(
          child,
          selectedChildren,
          projection.streamOffsets,
          projection.barrierStreams);
    }
  }
  validateProjectedHybridFlatMapSchema(*projection.nimbleType);
  // schemaNodes() materializes the projected schema, so keep this debug-only.
  NIMBLE_DCHECK_EQ(
      projection.streamOffsets.size(),
      schemaNodes(*projection.nimbleType, pool).size(),
      "Projected visible stream count does not match projected schema.");
  NIMBLE_DCHECK_EQ(
      projection.streamOffsets.size(), projection.barrierStreams.size());

  return projection;
}

} // namespace facebook::nimble
