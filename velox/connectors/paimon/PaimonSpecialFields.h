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
#pragma once

#include <cstdint>
#include <string_view>
#include <vector>

#include <folly/dynamic.h>

#include "velox/dwio/common/FieldId.h"
#include "velox/type/Type.h"

namespace facebook::velox::connector::paimon {

/// Field IDs of a column of a Paimon schema and of the fields nested in it.
/// Paimon gives each field of a row, nested rows included, an ID that stays
/// with the field when it is renamed or moved.
struct PaimonFieldId {
  /// ID of the field, or -1 for the element of an array and the key and value
  /// of a map, whose IDs Paimon derives from the ID of the closest field.
  int32_t id{-1};

  /// Field IDs of the fields of a ROW, of the element of an ARRAY, or of the
  /// key and value of a MAP, in order. Empty for other types.
  std::vector<PaimonFieldId> children;

  bool operator==(const PaimonFieldId& other) const = default;

  /// Returns the field IDs as {"id": <id>, "children": [...]}, without
  /// "children" when there are none.
  folly::dynamic serialize() const;

  /// Returns the field IDs that serialize() returned as 'obj'. Throws a user
  /// error for an ID below -1 or above the largest int.
  static PaimonFieldId create(const folly::dynamic& obj);
};

/// Field IDs of the nodes of data file schemas, as Paimon Java's writers stamp
/// them. Every node of a file schema but the root has an ID: the fields of
/// rows their own, and the element of an array and the key and value of a map
/// one that Paimon Java's SpecialFields derives from the ID of the closest
/// field and from how many collections deep in that field the child is.
/// Derived IDs that overflow wrap around as Java's int does.
class PaimonSpecialFields {
 public:
  /// Key of the schema attribute that holds the field ID of a node in ORC and
  /// Nimble files.
  static constexpr std::string_view kFieldIdAttribute{"paimon.id"};

  /// Returns the field ID of each node of 'rowType' in pre-order, as
  /// dwio::common::TypeWithId numbers the nodes. Entry 0, the row itself, has
  /// no ID and is -1. Paimon Java's ORC writer stamps the IDs of the other
  /// nodes as their kFieldIdAttribute attributes, and DWRF and Nimble writers
  /// take them so. 'fieldIds' are the field IDs of the columns of 'rowType'.
  static std::vector<int32_t> preorderFieldIds(
      const RowType& rowType,
      const std::vector<PaimonFieldId>& fieldIds);

  /// Returns the Parquet field IDs of the columns of 'rowType', as Paimon
  /// Java's Parquet writer gives them. 'fieldIds' are the field IDs of the
  /// columns of 'rowType'.
  static std::vector<dwio::common::FieldId> parquetFieldIds(
      const RowType& rowType,
      const std::vector<PaimonFieldId>& fieldIds);
};

} // namespace facebook::velox::connector::paimon
