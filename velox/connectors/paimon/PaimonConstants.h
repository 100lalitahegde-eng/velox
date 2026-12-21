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

namespace facebook::velox::connector::paimon {

/// Highest precision of a DECIMAL that a BinaryRow holds in the 8-byte slot of
/// its field, as Paimon Java's Decimal.isCompact() decides. A DECIMAL of
/// higher precision takes 16 bytes of the variable-length part.
inline constexpr int32_t kMaxCompactDecimalPrecision{18};

/// Highest precision of a TIMESTAMP that a BinaryRow holds in the 8-byte slot
/// of its field, as its epoch milliseconds, as Paimon Java's
/// Timestamp.isCompact() decides. A TIMESTAMP of higher precision takes 8 bytes
/// of the variable-length part for its epoch milliseconds, and its slot holds
/// the nanoseconds of the millisecond.
inline constexpr int32_t kMaxCompactTimestampPrecision{3};

/// Highest precision of a Paimon TIMESTAMP: nanoseconds.
inline constexpr int32_t kMaxTimestampPrecision{9};

} // namespace facebook::velox::connector::paimon
