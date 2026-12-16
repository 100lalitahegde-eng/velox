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
#include "velox/dwio/nimble/common/Checksum.h"
#include "velox/dwio/nimble/common/Exceptions.h"
#include "velox/dwio/nimble/encodings/common/EncodingPrimitives.h"

#include <algorithm>
#include <array>
#include <cstring>

#define XXH_INLINE_ALL
#include <xxhash.h>

namespace facebook::nimble {

namespace {

// Lays out the state Xxh3_64Checksum::saveState() writes, with integers in the
// byte order of the encoding primitives, like the other integers in the file:
//
//   uint64_t accumulators[8]
//   uint8_t  buffer[256]
//   uint32_t bufferedSize
//   uint64_t numStripesSoFar
//   uint64_t totalLength
//
// These are the fields of XXH3's streaming algorithm that hashing changes.
// The rest of XXH3_state_t follows from the default seed and secret that
// XXH3_64bits_reset() sets.
//
// The buffer keeps only the bytes that later hashing reads, and zeros
// elsewhere, where XXH3 leaves earlier input or uninitialized memory. Hashing
// reads the first 'bufferedSize' bytes. With fewer than one stripe buffered
// after XXH3 consumed stripes, the digest also reads the end of the last
// stripe consumed, which XXH3 keeps at the end of the buffer.
constexpr size_t kXxh3NumAccumulators{8};
constexpr size_t kXxh3BufferSize{256};
constexpr size_t kXxh3StateSize{
    kXxh3NumAccumulators * sizeof(uint64_t) + kXxh3BufferSize +
    sizeof(uint32_t) + 2 * sizeof(uint64_t)};

// Counts the bytes XXH3 consumes at a time into the accumulators.
constexpr uint64_t kXxh3StripeSize{64};

static_assert(
    sizeof(XXH3_state_t::acc) == kXxh3NumAccumulators * sizeof(uint64_t),
    "A change in XXH3's accumulators changes the saved checksum state");
static_assert(
    sizeof(XXH3_state_t::buffer) == kXxh3BufferSize,
    "A change in XXH3's buffer changes the saved checksum state");

// Follow how xxHash 0.8 streams input: it consumes whole stripes, scrambles
// the accumulators as soon as a block fills, and keeps the last stripe
// consumed at the end of its buffer. Another version may differ, so review
// the layout and the checks in restoreState() before moving to it.
static_assert(
    XXH_VERSION_MAJOR == 0 && XXH_VERSION_MINOR == 8,
    "Another xxHash version needs a review of the saved checksum state");

class Xxh3_64Checksum : public Checksum {
 public:
  Xxh3_64Checksum() : state_{XXH3_createState()} {
    NIMBLE_DCHECK_NOT_NULL(state_, "Failed to initialize Xxh3_64Checksum.");
    reset();
  }

  ~Xxh3_64Checksum() override {
    XXH3_freeState(state_);
  }

  void reset() override {
    const auto result = XXH3_64bits_reset(state_);
    NIMBLE_CHECK(result != XXH_ERROR, "XXH3_64bits_reset error.");
  }

  void update(std::string_view data) override {
    const auto result = XXH3_64bits_update(state_, data.data(), data.size());
    NIMBLE_CHECK(result != XXH_ERROR, "XXH3_64bits_update error.");
  }

  uint64_t getChecksum64(bool reset) override {
    auto ret = static_cast<uint64_t>(XXH3_64bits_digest(state_));
    if (UNLIKELY(reset)) {
      this->reset();
    }
    return ret;
  }

  uint32_t getChecksum32(bool reset) override {
    return narrow(getChecksum64(reset));
  }

  uint64_t computeChecksum64(std::string_view data) override {
    // The one-shot entry point skips the streaming state machine entirely and
    // reaches XXH3's specialized small-input paths. Reset so accumulated state
    // cannot leak into a later getChecksum64().
    reset();
    return static_cast<uint64_t>(XXH3_64bits(data.data(), data.size()));
  }

  uint32_t computeChecksum32(std::string_view data) override {
    return narrow(computeChecksum64(data));
  }

  ChecksumType getType() const override {
    return ChecksumType::XXH3_64;
  }

  uint64_t numHashedBytes() const override {
    return state_->totalLen;
  }

  std::string saveState() const override {
    // Saves only the fields that hashing changes, so the seed and secret must
    // be the defaults that restoreState() resets to.
    NIMBLE_CHECK_EQ(
        state_->seed, uint64_t{0}, "Xxh3_64Checksum must use the default seed");
    NIMBLE_CHECK(
        state_->extSecret == XXH3_kSecret,
        "Xxh3_64Checksum must use the default secret");
    std::string state(kXxh3StateSize, '\0');
    char* pos = state.data();
    for (const uint64_t accumulator : state_->acc) {
      encoding::writeUint64(accumulator, pos);
    }

    // Copy only the buffered bytes that later hashing reads, and leave the
    // rest of the zeroed buffer as is; see the layout.
    std::memcpy(pos, state_->buffer, state_->bufferedSize);
    if (state_->totalLen > kXxh3BufferSize &&
        state_->bufferedSize < kXxh3StripeSize) {
      const size_t numLastStripeBytes = kXxh3StripeSize - state_->bufferedSize;
      const size_t lastStripeOffset = kXxh3BufferSize - numLastStripeBytes;
      std::memcpy(
          pos + lastStripeOffset,
          state_->buffer + lastStripeOffset,
          numLastStripeBytes);
    }
    pos += kXxh3BufferSize;
    encoding::writeUint32(state_->bufferedSize, pos);
    encoding::writeUint64(state_->nbStripesSoFar, pos);
    encoding::writeUint64(state_->totalLen, pos);
    NIMBLE_CHECK_EQ(
        static_cast<size_t>(pos - state.data()),
        kXxh3StateSize,
        "Saved checksum state must match its layout");
    return state;
  }

  void restoreState(std::string_view state) override {
    NIMBLE_CHECK_FILE_EQ(
        state.size(), kXxh3StateSize, "Checksum state has an unexpected size");
    const char* pos = state.data();
    std::array<uint64_t, kXxh3NumAccumulators> accumulators{};
    for (auto& accumulator : accumulators) {
      accumulator = encoding::readUint64(pos);
    }
    const std::string_view buffer{pos, kXxh3BufferSize};
    pos += kXxh3BufferSize;
    const auto bufferedSize = encoding::readUint32(pos);
    const auto numStripesSoFar = encoding::readUint64(pos);
    const auto totalLength = encoding::readUint64(pos);

    // Rejects sizes and counts that hashing cannot produce.
    // XXH3_64bits_update() would write past its buffer for a larger buffered
    // size, and read past the secret for a stripe count at or above the
    // stripes per block.
    NIMBLE_CHECK_FILE_LE(
        bufferedSize,
        kXxh3BufferSize,
        "Checksum state buffers more bytes than XXH3 holds");

    // Keep an input that fits in the buffer whole, since XXH3 consumes stripes
    // only once the buffer overflows. A longer input holds back its last bytes,
    // which the digest needs for the final stripe.
    if (totalLength <= kXxh3BufferSize) {
      NIMBLE_CHECK_FILE_EQ(
          bufferedSize,
          totalLength,
          "Checksum state must buffer every byte of an input that fits in its buffer");
    } else {
      NIMBLE_CHECK_FILE_GT(
          bufferedSize, 0, "Checksum state must buffer the last bytes hashed");
    }
    const uint64_t consumedSize = totalLength - bufferedSize;
    NIMBLE_CHECK_FILE_EQ(
        consumedSize % kXxh3StripeSize,
        0,
        "Checksum state must consume whole stripes");
    NIMBLE_CHECK_FILE_EQ(
        numStripesSoFar,
        (consumedSize / kXxh3StripeSize) % state_->nbStripesPerBlock,
        "Checksum state stripe count must match its hashed length");

    reset();
    std::copy(accumulators.begin(), accumulators.end(), state_->acc);
    std::memcpy(state_->buffer, buffer.data(), kXxh3BufferSize);
    state_->bufferedSize = bufferedSize;
    state_->nbStripesSoFar = numStripesSoFar;
    state_->totalLen = totalLength;
  }

 private:
  // Folds the high half into the low half, so the result depends on all 64
  // bits even for a digest whose low half is the weaker one.
  //
  // This value is persisted in stripe-group metadata. Changing it invalidates
  // the checksums in every file already written.
  static uint32_t narrow(uint64_t checksum) {
    return static_cast<uint32_t>(checksum ^ (checksum >> 32));
  }

  XXH3_state_t* const state_;
};
} // namespace

std::unique_ptr<Checksum> ChecksumFactory::create(ChecksumType type) {
  switch (type) {
    case ChecksumType::XXH3_64:
      return std::make_unique<Xxh3_64Checksum>();
    default:
      NIMBLE_UNSUPPORTED("Unsupported checksum type: {}", toString(type));
  }
}

} // namespace facebook::nimble
