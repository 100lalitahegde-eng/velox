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
#pragma once

#include "velox/dwio/nimble/common/Types.h"

#include <memory>
#include <string>
#include <string_view>

namespace facebook::nimble {

/// Accumulating checksum over a byte sequence.
///
/// Instances are stateful and not thread-safe: each thread must use its own.
class Checksum {
 public:
  virtual ~Checksum() = default;

  /// Discards accumulated state, returning the instance to its initial
  /// condition.
  virtual void reset() = 0;

  virtual void update(std::string_view data) = 0;

  /// Returns the checksum of everything accumulated since the last reset. When
  /// `reset` is true, state is discarded afterwards so the next `update` starts
  /// a new sequence.
  virtual uint64_t getChecksum64(bool reset = false) = 0;

  /// Narrows getChecksum64() to 32 bits. Implementations own the narrowing
  /// because it is only sound for a hash whose output bits are evenly
  /// distributed; a natively 32-bit algorithm narrows differently than a
  /// 64-bit one.
  ///
  /// The narrowing is persisted on disk, so an implementation must never
  /// change it once files exist.
  virtual uint32_t getChecksum32(bool reset = false) = 0;

  /// Returns the checksum of `data` alone, independent of anything previously
  /// accumulated. Discards accumulated state.
  virtual uint64_t computeChecksum64(std::string_view data) = 0;

  /// Narrows computeChecksum64() to 32 bits, under the same constraints as
  /// getChecksum32().
  virtual uint32_t computeChecksum32(std::string_view data) = 0;

  virtual ChecksumType getType() const = 0;

  /// Returns the number of bytes accumulated since the last reset.
  virtual uint64_t numHashedBytes() const = 0;

  /// Serializes the accumulated state, so that restoreState() on another
  /// instance of the same type continues the same checksum. The bytes follow
  /// a fixed format of this class, independent of the hash library's
  /// in-memory layout, so they can be stored in files. They carry no version,
  /// so a different format must be stored where readers of this one do not
  /// look. They depend only on the bytes accumulated since the last reset.
  virtual std::string saveState() const = 0;

  /// Replaces the accumulated state with one that saveState() produced.
  /// Reports CORRUPTED_FILE when 'state' has an unexpected size, or sizes and
  /// counts that disagree with each other, and leaves the instance unchanged.
  virtual void restoreState(std::string_view state) = 0;
};

class ChecksumFactory {
 public:
  static std::unique_ptr<Checksum> create(ChecksumType type);
};

} // namespace facebook::nimble
