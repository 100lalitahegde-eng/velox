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

// Writer::resume() reads the suspended file through TabletReader, which the
// rest of the writer does not need, so it lives in a library of its own.

#include "velox/dwio/nimble/writer/Writer.h"

#include <algorithm>
#include <cstring>
#include <memory>
#include <string>
#include <string_view>
#include <utility>

#include <fmt/format.h>
#include <folly/ExceptionString.h>
#include <folly/Random.h>
#include <folly/ScopeGuard.h>
#include <glog/logging.h>

#include "velox/common/base/VeloxException.h"
#include "velox/common/file/File.h"
#include "velox/common/file/FileSystems.h"
#include "velox/common/io/IoStatistics.h"
#include "velox/dwio/nimble/common/Checksum.h"
#include "velox/dwio/nimble/common/Exceptions.h"
#include "velox/dwio/nimble/common/SchemaSerialization.h"
#include "velox/dwio/nimble/common/Types.h"
#include "velox/dwio/nimble/tablet/Checkpoint.h"
#include "velox/dwio/nimble/tablet/Constants.h"
#include "velox/dwio/nimble/tablet/TabletReader.h"

namespace facebook::nimble {

namespace {

// Checks the magic number and the major version that end 'postscript', the
// last kPostscriptSize bytes of the suspended file. TabletReader reports both
// as internal errors, but resume tells bytes that are not a Nimble tail, which
// no reader can resume, from a newer format, which a newer reader may resume.
void checkPostscriptVersion(std::string_view postscript) {
  uint16_t magicNumber{0};
  std::memcpy(
      &magicNumber,
      postscript.data() + kPostscriptSize - sizeof(magicNumber),
      sizeof(magicNumber));
  NIMBLE_CHECK_FILE_EQ(
      magicNumber,
      kMagicNumber,
      "Suspended file must end with the Nimble magic number");

  // The postscript ends with the major version, the minor version and the
  // magic number, two bytes each.
  uint16_t majorVersion{0};
  std::memcpy(
      &majorVersion,
      postscript.data() + kPostscriptSize - 6,
      sizeof(majorVersion));
  if (majorVersion > kVersionMajor) {
    NIMBLE_UNSUPPORTED(
        "Suspended file has an unsupported major version: {}. Supported: up to {}.",
        majorVersion,
        kVersionMajor);
  }
}

// Opens the suspended file that ends at 'suspendedSize' with TabletReader.
// Runs before the checksum check, which needs the checksum state that the
// checkpoint holds, so the reader verifies the metadata it walks. Checks the
// size and the postscript version first. At a major version that
// checkPostscriptVersion() accepted, the reader raises internal errors only for
// bytes that no writer wrote, such as a corrupt Zstd frame, so this reports
// them as CORRUPTED_FILE. A required feature or checkpoint version that this
// reader lacks raises NOT_SUPPORTED, which passes through.
std::shared_ptr<TabletReader> openSuspendedFile(
    const std::shared_ptr<velox::ReadFile>& file,
    uint64_t suspendedSize,
    velox::memory::MemoryPool& pool) {
  NIMBLE_USER_CHECK_GE(
      file->size(),
      suspendedSize,
      "Suspended file must not be shorter than the size saved at suspend");

  // TODO: Drop the bytes past 'suspendedSize', such as ones a crash left, with
  // WriteFile::truncate() once every check passes.
  if (file->size() > suspendedSize) {
    NIMBLE_NOT_IMPLEMENTED(
        "Resuming a file with bytes past the suspended size is not supported yet.");
  }
  NIMBLE_CHECK_FILE_GE(
      suspendedSize,
      kPostscriptSize,
      "File is too small to be a suspended Nimble file");
  checkPostscriptVersion(
      file->pread(suspendedSize - kPostscriptSize, kPostscriptSize));

  TabletReader::Options options;

  // Read the postscript and then the footer, which locates the other tail
  // sections, so that no read reaches the stripe data.
  options.maxFooterIoBytes = 0;
  options.preloadOptionalSections = {
      std::string{kCheckpointSection}, std::string{kSchemaSection}};
  options.loadChunkStats = false;
  options.verifyMetadata = true;
  options.ioOptions.emplace(&pool).setMetadataIoStats(
      std::make_shared<velox::io::IoStatistics>());
  try {
    return TabletReader::create(file, &pool, options);
  } catch (const NimbleInternalError& error) {
    NIMBLE_FILE_FAIL("Suspended file is corrupt: {}", error.errorMessage());
  }
}

// Returns where the tail that suspend() wrote starts: the lowest offset among
// the footer, the stripes section and the optional sections. suspend() writes
// them after the stripe data and every stripe group.
uint64_t suspendTailOffset(const TabletReader& tablet) {
  uint64_t tailOffset{
      tablet.fileSize() - kPostscriptSize - tablet.footerSize()};
  if (const auto stripes = tablet.stripesMetadata(); stripes.has_value()) {
    tailOffset = std::min(tailOffset, stripes->offset());
  }
  for (const auto& [name, section] : tablet.optionalSections()) {
    tailOffset = std::min(tailOffset, section.offset());
  }
  return tailOffset;
}

// Continues the checksum of the suspended file that 'tablet' reads. Restores
// the state that suspend() saved in 'checkpoint', which covers the bytes
// before the suspend tail, hashes the tail and compares the result with the
// postscript checksum, so that resume rereads no stripe. Then hashes the
// postscript bytes that its own checksum leaves out, so that the returned
// checksum covers exactly the suspended file and the resumed writer continues
// it. Reads the tail from 'file', which holds at least the suspended file.
std::unique_ptr<Checksum> continueChecksum(
    const TabletReader& tablet,
    const Checkpoint& checkpoint,
    velox::ReadFile& file,
    velox::memory::MemoryPool& pool) {
  // Check the checksum type once the checkpoint version is known. A new
  // checksum type needs a new checksum state layout, and so a new checkpoint
  // version, so a supported version never names a type this reader lacks.
  NIMBLE_CHECK_FILE_EQ(
      tablet.checksumType(),
      ChecksumType::XXH3_64,
      "Suspended file has an unknown checksum type");

  // Fail instead of rereading the whole file: every finished suspend() saves
  // the checksum state.
  NIMBLE_CHECK_FILE(
      !checkpoint.checksumState().empty(),
      "Checkpoint is missing the checksum state that suspend() saves");
  auto checksum = ChecksumFactory::create(tablet.checksumType());
  checksum->restoreState(checkpoint.checksumState());
  const uint64_t tailOffset = suspendTailOffset(tablet);
  NIMBLE_CHECK_FILE_EQ(
      checksum->numHashedBytes(),
      tailOffset,
      "Checkpoint checksum state must cover exactly the bytes before the suspend tail");

  // Subtract without underflow: the tail starts no later than the footer.
  const uint64_t suspendedSize = tablet.fileSize();
  const uint64_t checksummedEnd =
      suspendedSize - kPostscriptSize + kPostscriptChecksumedSize;
  TabletReader::updateChecksum(
      pool,
      &file,
      tailOffset,
      checksummedEnd - tailOffset,
      *checksum,
      /*chunkSize=*/8 << 20);
  NIMBLE_CHECK_FILE_EQ(
      checksum->getChecksum64(),
      tablet.checksum(),
      "Suspended file fails its checksum");

  // The old postscript's unhashed bytes become interior bytes of the resumed
  // file, which the final checksum must cover.
  checksum->update(
      file.pread(checksummedEnd, kPostscriptSize - kPostscriptChecksumedSize));

  // Keep the checksum covering exactly the file. The next suspend saves it,
  // and resuming from that suspend requires its hashed length to equal where
  // that suspend's tail starts.
  NIMBLE_CHECK_EQ(
      checksum->numHashedBytes(),
      suspendedSize,
      "Resumed checksum must cover every byte of the suspended file");
  return checksum;
}

// Returns the schema of the suspended file that 'tablet' reads. Rejects the
// checkpoint state and the columns that resume cannot restore yet.
std::shared_ptr<const Type> resumableSchema(
    const TabletReader& tablet,
    const Checkpoint& checkpoint) {
  if (!checkpoint.indexSpills().empty()) {
    NIMBLE_NOT_IMPLEMENTED(
        "Resuming checkpoint index spills is not supported yet.");
  }
  if (!checkpoint.dictionarySpills().empty()) {
    NIMBLE_NOT_IMPLEMENTED(
        "Resuming checkpoint dictionary spills is not supported yet.");
  }
  const auto schemaSection =
      tablet.loadOptionalSection(std::string{kSchemaSection});
  NIMBLE_CHECK_FILE(
      schemaSection.has_value(),
      "Suspended file is missing its schema section.");
  auto fileSchema = SchemaDeserializer::deserialize(schemaSection->content());
  const auto& rowSchema = fileSchema->asRow();
  for (size_t column = 0; column < rowSchema.childrenCount(); ++column) {
    if (rowSchema.childAt(column)->kind() == Kind::FlatMap) {
      NIMBLE_NOT_IMPLEMENTED(
          "Resuming a file with flat-map columns is not supported yet.");
    }
  }
  return fileSchema;
}

// Returns the tablet state that the resumed writer continues: the stripes,
// their stripe groups and the checksum.
TabletWriter::ResumeState resumeState(
    const TabletReader& tablet,
    const Checksum& checksum) {
  TabletWriter::ResumeState state;
  for (uint32_t stripe = 0; stripe < tablet.stripeCount(); ++stripe) {
    state.stripeRowCounts.push_back(tablet.stripeRowCount(stripe));
    state.stripeOffsets.push_back(tablet.stripeOffset(stripe));
    state.stripeSizes.push_back(tablet.stripeSize(stripe));
    state.stripeGroupIndices.push_back(tablet.stripeGroupIndex(stripe));
  }
  state.stripeGroups = tablet.stripeGroupsMetadata();
  state.checksumState = checksum.saveState();
  return state;
}

} // namespace

std::unique_ptr<Writer> Writer::resume(
    const velox::TypePtr& type,
    velox::filesystems::FileSystem& fileSystem,
    std::string_view path,
    uint64_t suspendedSize,
    velox::memory::MemoryPool& pool,
    WriterOptions options) {
  checkSuspendSupported(options);

  // Open a fresh read file without a size hint, so that it sees every byte of
  // the file. A missing file fails here, before anything creates it.
  const std::shared_ptr<velox::ReadFile> readFile =
      fileSystem.openFileForRead(path);
  auto resumePool = MemoryPoolHolder::create(pool, [](auto& parent) {
    return parent.addLeafChild(
        fmt::format("nimble_resume_{}", folly::Random::rand64()));
  });
  const auto tablet = openSuspendedFile(readFile, suspendedSize, *resumePool);
  const auto checkpoint = tablet->checkpoint();
  NIMBLE_USER_CHECK(
      checkpoint.has_value(),
      "Cannot resume a Nimble file without a checkpoint section");
  const auto checksum =
      continueChecksum(*tablet, *checkpoint, *readFile, *resumePool);
  const auto fileSchema = resumableSchema(*tablet, *checkpoint);

  // Open the file for write only now that every check of its bytes has
  // passed: some file systems, such as HDFS, replace an existing file that is
  // opened for write.
  velox::filesystems::FileOptions appendOptions;
  appendOptions.shouldThrowOnFileAlreadyExists = false;
  auto appendFile = fileSystem.openFileForWrite(path, appendOptions);

  // resume() owns 'appendFile' until it succeeds, so every failure closes it
  // here without finalizing it.
  SCOPE_FAIL {
    // Log instead of throwing: this runs while the original error unwinds,
    // and a second exception escaping the guard would terminate the process.
    try {
      appendFile->closeAppendable();
    } catch (const std::exception& error) {
      LOG(WARNING) << "Failed to close the resume append file: "
                   << folly::exceptionStr(error);
    }
  };

  // A file system that replaced the file or opened a new one, or another
  // writer that appended since the read, leaves the write file at another
  // size.
  NIMBLE_USER_CHECK_EQ(
      appendFile->size(),
      readFile->size(),
      "File system must reopen the file at the end that resume read");

  // Building the writer does no I/O, so a Velox user error here comes from
  // 'type' or 'options' and repeats on every retry.
  std::unique_ptr<Writer> writer;
  try {
    writer.reset(new Writer(type, *appendFile, pool, std::move(options)));
  } catch (const velox::VeloxUserError& error) {
    NIMBLE_USER_FAIL(
        "Cannot resume with these 'type' and 'options': {}", error.message());
  }
  writer->restore(
      *fileSchema,
      *checkpoint,
      tablet->properties(),
      resumeState(*tablet, *checksum),
      suspendedSize);
  writer->file_ = std::move(appendFile);
  return writer;
}

} // namespace facebook::nimble
