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
#include <gtest/gtest.h>

#include <array>
#include <random>
#include <string>
#include <string_view>

#include <fmt/format.h>
#include <folly/Random.h>

#include "velox/dwio/nimble/common/Exceptions.h"
#include "velox/dwio/nimble/common/tests/GTestUtils.h"
#include "velox/dwio/nimble/encodings/common/EncodingPrimitives.h"

using namespace facebook::nimble;

namespace {

// Locate the fields of the XXH3_64 saved state. A saved state can be stored
// in files, so these offsets must not move.
constexpr size_t kStateAccumulatorsOffset{0};
constexpr size_t kStateBufferOffset{64};
constexpr size_t kStateBufferedSizeOffset{320};
constexpr size_t kStateNumStripesOffset{324};
constexpr size_t kStateTotalLengthOffset{332};
constexpr size_t kStateSize{340};

std::string randomBytes(size_t size, std::mt19937& rng) {
  std::uniform_int_distribution<int> distribution{0, 255};
  std::string bytes(size, '\0');
  for (auto& byte : bytes) {
    byte = static_cast<char>(distribution(rng));
  }
  return bytes;
}

template <typename T>
T readStateField(std::string_view state, size_t offset) {
  return encoding::peek<T>(state.data() + offset);
}

template <typename T>
std::string withStateField(std::string state, size_t offset, T value) {
  char* pos = state.data() + offset;
  encoding::write(value, pos);
  return state;
}

// Hashes the first 'split' bytes of 'data', restores the saved state into a
// fresh instance, and checks that it continues to the one-shot checksum.
void expectRestoredStateContinues(std::string_view data, size_t split) {
  auto prefix = ChecksumFactory::create(ChecksumType::XXH3_64);
  prefix->update(data.substr(0, split));
  auto restored = ChecksumFactory::create(ChecksumType::XXH3_64);
  restored->restoreState(prefix->saveState());
  auto oneShot = ChecksumFactory::create(ChecksumType::XXH3_64);
  EXPECT_EQ(restored->numHashedBytes(), split);
  EXPECT_EQ(
      restored->getChecksum64(),
      oneShot->computeChecksum64(data.substr(0, split)));

  restored->update(data.substr(split));
  EXPECT_EQ(restored->numHashedBytes(), data.size());
  EXPECT_EQ(restored->getChecksum64(), oneShot->computeChecksum64(data));
}

} // namespace

TEST(ChecksumTests, createXxh3_64) {
  auto checksum = ChecksumFactory::create(ChecksumType::XXH3_64);
  ASSERT_NE(checksum, nullptr);
  EXPECT_EQ(checksum->getType(), ChecksumType::XXH3_64);
}

TEST(ChecksumTests, emptyDataChecksum) {
  auto checksum = ChecksumFactory::create(ChecksumType::XXH3_64);
  auto result = checksum->getChecksum64();
  EXPECT_NE(result, 0);
}

TEST(ChecksumTests, singleUpdateChecksum) {
  auto checksum = ChecksumFactory::create(ChecksumType::XXH3_64);
  checksum->update("hello world");
  auto result = checksum->getChecksum64();
  EXPECT_NE(result, 0);
}

TEST(ChecksumTests, multipleUpdatesChecksum) {
  auto checksum = ChecksumFactory::create(ChecksumType::XXH3_64);
  checksum->update("hello");
  checksum->update(" ");
  checksum->update("world");
  auto result = checksum->getChecksum64();
  EXPECT_NE(result, 0);
}

TEST(ChecksumTests, sameDataProducesSameChecksum) {
  auto checksum1 = ChecksumFactory::create(ChecksumType::XXH3_64);
  auto checksum2 = ChecksumFactory::create(ChecksumType::XXH3_64);

  checksum1->update("test data");
  checksum2->update("test data");

  EXPECT_EQ(checksum1->getChecksum64(), checksum2->getChecksum64());
}

TEST(ChecksumTests, differentDataProducesDifferentChecksum) {
  auto checksum1 = ChecksumFactory::create(ChecksumType::XXH3_64);
  auto checksum2 = ChecksumFactory::create(ChecksumType::XXH3_64);

  checksum1->update("data1");
  checksum2->update("data2");

  EXPECT_NE(checksum1->getChecksum64(), checksum2->getChecksum64());
}

TEST(ChecksumTests, getChecksumWithoutReset) {
  auto checksum = ChecksumFactory::create(ChecksumType::XXH3_64);
  checksum->update("test");

  auto result1 = checksum->getChecksum64(false);
  auto result2 = checksum->getChecksum64(false);

  EXPECT_EQ(result1, result2);
}

TEST(ChecksumTests, getChecksumWithReset) {
  auto checksum = ChecksumFactory::create(ChecksumType::XXH3_64);
  checksum->update("test");

  auto resultBeforeReset = checksum->getChecksum64(true);
  auto resultAfterReset = checksum->getChecksum64();

  EXPECT_NE(resultBeforeReset, resultAfterReset);
}

TEST(ChecksumTests, resetAllowsReuse) {
  auto checksum = ChecksumFactory::create(ChecksumType::XXH3_64);

  checksum->update("first data");
  auto firstChecksum = checksum->getChecksum64(true);

  checksum->update("first data");
  auto secondChecksum = checksum->getChecksum64();

  EXPECT_EQ(firstChecksum, secondChecksum);
}

TEST(ChecksumTests, incrementalUpdateMatchesSingleUpdate) {
  auto incrementalChecksum = ChecksumFactory::create(ChecksumType::XXH3_64);
  auto singleChecksum = ChecksumFactory::create(ChecksumType::XXH3_64);

  incrementalChecksum->update("abc");
  incrementalChecksum->update("def");
  incrementalChecksum->update("ghi");

  singleChecksum->update("abcdefghi");

  EXPECT_EQ(
      incrementalChecksum->getChecksum64(), singleChecksum->getChecksum64());
}

// Splits around the sizes at which XXH3 changes how it holds input: a stripe
// of 64 bytes, its 256-byte buffer and a block of 1,024 bytes.
TEST(ChecksumTests, restoredStateContinuesChecksum) {
  std::mt19937 rng{1};
  const auto data = randomBytes(4'096, rng);
  for (const size_t split :
       {0, 1, 63, 64, 65, 255, 256, 257, 1'023, 1'024, 1'025}) {
    SCOPED_TRACE(fmt::format("split {}", split));
    expectRestoredStateContinues(data, split);
  }
}

TEST(ChecksumTests, restoredStateContinuesLargeChecksum) {
  const auto seed = folly::Random::rand32();
  SCOPED_TRACE(fmt::format("seed {}", seed));
  std::mt19937 rng{seed};
  for (int input = 0; input < 3; ++input) {
    const auto data = randomBytes(
        std::uniform_int_distribution<size_t>{1 << 20, 4 << 20}(rng), rng);
    const auto split =
        std::uniform_int_distribution<size_t>{0, data.size()}(rng);
    SCOPED_TRACE(fmt::format("size {} split {}", data.size(), split));
    expectRestoredStateContinues(data, split);
  }
}

// Builds the state after 1,000 bytes of 'x' field by field. Saved states can
// be stored in files, so the layout must not change, and a later xxHash must
// continue from a state that xxHash 0.8.2 saved.
TEST(ChecksumTests, savedStateLayout) {
  const std::string data(1'000, 'x');

  // Hold the accumulators that xxHash 0.8.2 computes from the first 15
  // stripes, 960 bytes.
  constexpr std::array<uint64_t, 8> kAccumulators{
      0x68e67a1e44b4a53c,
      0xe81f418d737c90f6,
      0xa3a7dbac014381da,
      0xe872f5433c752abc,
      0x07236b6d7da40dd1,
      0xd5b8ee501d2f3824,
      0x0c984aec8a8cfc49,
      0x51daa917db22ece3,
  };
  std::string expected(kStateSize, '\0');
  for (size_t i = 0; i < kAccumulators.size(); ++i) {
    expected = withStateField(
        std::move(expected),
        kStateAccumulatorsOffset + i * sizeof(uint64_t),
        kAccumulators[i]);
  }

  // Keep the 40 bytes buffered after the last stripe at the front of the
  // buffer. Keep the last 24 bytes of that stripe at the end of the buffer,
  // where the digest reads them to fill a whole stripe. Leave the rest zero.
  expected.replace(kStateBufferOffset, 40, 40, 'x');
  expected.replace(kStateBufferOffset + 256 - 24, 24, 24, 'x');
  expected = withStateField(
      std::move(expected), kStateBufferedSizeOffset, uint32_t{40});
  expected =
      withStateField(std::move(expected), kStateNumStripesOffset, uint64_t{15});
  expected = withStateField(
      std::move(expected), kStateTotalLengthOffset, uint64_t{1'000});

  auto checksum = ChecksumFactory::create(ChecksumType::XXH3_64);
  checksum->update(data);
  EXPECT_EQ(checksum->saveState(), expected);

  auto restored = ChecksumFactory::create(ChecksumType::XXH3_64);
  restored->restoreState(expected);
  restored->update("suffix");
  auto oneShot = ChecksumFactory::create(ChecksumType::XXH3_64);
  EXPECT_EQ(
      restored->getChecksum64(), oneShot->computeChecksum64(data + "suffix"));
}

// Save only bytes of the input hashed since the last reset. XXH3 leaves the
// rest of its buffer holding earlier input or uninitialized memory.
TEST(ChecksumTests, savedStateDependsOnlyOnInput) {
  // Hash 1 byte, which stays in the buffer, and 257 bytes, of which XXH3
  // consumes all but the last into its accumulators.
  for (const size_t size : {1, 257}) {
    SCOPED_TRACE(fmt::format("size {}", size));
    const std::string input(size, 'b');
    auto reused = ChecksumFactory::create(ChecksumType::XXH3_64);
    reused->update(std::string(256, 'a'));
    reused->reset();
    reused->update(input);
    auto fresh = ChecksumFactory::create(ChecksumType::XXH3_64);
    fresh->update(input);
    EXPECT_EQ(reused->saveState(), fresh->saveState());
  }
}

TEST(ChecksumTests, restoreStateRejectsCorruptState) {
  auto source = ChecksumFactory::create(ChecksumType::XXH3_64);
  source->update(std::string(1'000, 'x'));
  const auto state = source->saveState();
  const auto bufferedSize =
      readStateField<uint32_t>(state, kStateBufferedSizeOffset);
  const auto numStripes =
      readStateField<uint64_t>(state, kStateNumStripesOffset);
  ASSERT_GT(bufferedSize, 1);

  auto checksum = ChecksumFactory::create(ChecksumType::XXH3_64);
  checksum->update("kept");
  const auto expected = checksum->getChecksum64();
  NIMBLE_ASSERT_FILE_THROW(
      checksum->restoreState(""), "Checksum state has an unexpected size");
  NIMBLE_ASSERT_FILE_THROW(
      checksum->restoreState(
          std::string_view{state}.substr(0, state.size() - 1)),
      "Checksum state has an unexpected size");
  NIMBLE_ASSERT_FILE_THROW(
      checksum->restoreState(
          withStateField(state, kStateBufferedSizeOffset, uint32_t{257})),
      "Checksum state buffers more bytes than XXH3 holds");
  NIMBLE_ASSERT_FILE_THROW(
      checksum->restoreState(withStateField(
          state, kStateTotalLengthOffset, uint64_t{bufferedSize} - 1)),
      "Checksum state must buffer every byte of an input that fits in its buffer");
  NIMBLE_ASSERT_FILE_THROW(
      checksum->restoreState(
          withStateField(state, kStateBufferedSizeOffset, uint32_t{0})),
      "Checksum state must buffer the last bytes hashed");
  NIMBLE_ASSERT_FILE_THROW(
      checksum->restoreState(
          withStateField(state, kStateBufferedSizeOffset, bufferedSize - 1)),
      "Checksum state must consume whole stripes");
  NIMBLE_ASSERT_FILE_THROW(
      checksum->restoreState(
          withStateField(state, kStateNumStripesOffset, numStripes ^ 1)),
      "Checksum state stripe count must match its hashed length");

  // Leave the instance unchanged after rejecting a state.
  EXPECT_EQ(checksum->getChecksum64(), expected);
}

TEST(ChecksumTests, explicitResetMatchesResetOnRead) {
  auto viaReset = ChecksumFactory::create(ChecksumType::XXH3_64);
  auto viaGetChecksum = ChecksumFactory::create(ChecksumType::XXH3_64);

  viaReset->update("discarded");
  viaReset->reset();
  viaReset->update("kept");

  viaGetChecksum->update("discarded");
  viaGetChecksum->getChecksum64(/*reset=*/true);
  viaGetChecksum->update("kept");

  EXPECT_EQ(viaReset->getChecksum64(), viaGetChecksum->getChecksum64());
}

TEST(ChecksumTests, getChecksum32MatchesNarrowedGetChecksum) {
  auto checksum = ChecksumFactory::create(ChecksumType::XXH3_64);
  checksum->update("some stream bytes");

  const auto wide = checksum->getChecksum64(/*reset=*/false);
  const auto narrow = checksum->getChecksum32(/*reset=*/false);

  EXPECT_EQ(narrow, static_cast<uint32_t>(wide ^ (wide >> 32)));
}

TEST(ChecksumTests, getChecksum32HonorsReset) {
  auto checksum = ChecksumFactory::create(ChecksumType::XXH3_64);

  checksum->update("payload");
  const auto first = checksum->getChecksum32(/*reset=*/true);
  checksum->update("payload");
  const auto second = checksum->getChecksum32(/*reset=*/true);

  EXPECT_EQ(first, second);
}

// The writer accumulates a stream across its chunk buffers while the reader
// hashes the reassembled stream in one call. The two must agree or every read
// of a healthy file reports corruption.
TEST(ChecksumTests, computeChecksum32MatchesIncrementalUpdates) {
  auto oneShot = ChecksumFactory::create(ChecksumType::XXH3_64);
  auto incremental = ChecksumFactory::create(ChecksumType::XXH3_64);

  incremental->update("chunk0");
  incremental->update("chunk1");
  incremental->update("chunk2");

  EXPECT_EQ(
      oneShot->computeChecksum32("chunk0chunk1chunk2"),
      incremental->getChecksum32(/*reset=*/true));
}

TEST(ChecksumTests, computeChecksumIgnoresAccumulatedState) {
  auto polluted = ChecksumFactory::create(ChecksumType::XXH3_64);
  auto clean = ChecksumFactory::create(ChecksumType::XXH3_64);

  polluted->update("leftover from a previous stream");

  EXPECT_EQ(
      polluted->computeChecksum32("payload"),
      clean->computeChecksum32("payload"));
  EXPECT_EQ(
      polluted->computeChecksum64("payload"),
      clean->computeChecksum64("payload"));
}

TEST(ChecksumTests, computeChecksumResetsForSubsequentUpdates) {
  auto checksum = ChecksumFactory::create(ChecksumType::XXH3_64);
  auto reference = ChecksumFactory::create(ChecksumType::XXH3_64);

  checksum->computeChecksum32("one shot");
  checksum->update("streamed");

  EXPECT_EQ(
      checksum->getChecksum64(), reference->computeChecksum64("streamed"));
}

TEST(ChecksumTests, computeChecksum32MatchesNarrowedComputeChecksum) {
  auto checksum = ChecksumFactory::create(ChecksumType::XXH3_64);

  const auto wide = checksum->computeChecksum64("stream bytes");
  const auto narrow = checksum->computeChecksum32("stream bytes");

  EXPECT_EQ(narrow, static_cast<uint32_t>(wide ^ (wide >> 32)));
}

// Per-stream checksums are persisted in stream trailers, so the value this
// produces is on-disk format. Changing the algorithm or the 64->32 narrowing
// invalidates the checksums in every file already written; this pins both so
// such a change cannot land unnoticed.
TEST(ChecksumTests, xxh3NarrowingIsStableOnDisk) {
  auto checksum = ChecksumFactory::create(ChecksumType::XXH3_64);

  const uint64_t wide = checksum->computeChecksum64("nimble stream checksum");
  EXPECT_EQ(wide, 0x5ac64c904475cee8ULL);
  EXPECT_EQ(checksum->computeChecksum32("nimble stream checksum"), 0x1eb38278U);
}

// Guards the projector, which resolves the file's recorded type through the
// factory: a type this binary cannot build must be rejected, not silently
// treated as XXH3_64.
TEST(ChecksumTests, createRejectsUnknownType) {
  EXPECT_ANY_THROW(ChecksumFactory::create(static_cast<ChecksumType>(200)));
}

TEST(ChecksumTests, binaryDataChecksum) {
  auto checksum = ChecksumFactory::create(ChecksumType::XXH3_64);
  std::string binaryData = {'\x00', '\x01', '\x02', '\xff', '\xfe'};
  checksum->update(binaryData);
  auto result = checksum->getChecksum64();
  EXPECT_NE(result, 0);
}

TEST(ChecksumTests, largeDataChecksum) {
  auto checksum = ChecksumFactory::create(ChecksumType::XXH3_64);
  std::string largeData(1024 * 1024, 'x');
  checksum->update(largeData);
  auto result = checksum->getChecksum64();
  EXPECT_NE(result, 0);
}
