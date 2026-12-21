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

#include <folly/container/F14Map.h>

#include "velox/common/file/FileSystems.h"
#include "velox/connectors/Connector.h"
#include "velox/connectors/hive/PartitionIdGenerator.h"
#include "velox/connectors/paimon/PaimonFileStats.h"
#include "velox/connectors/paimon/PaimonInsertTableHandle.h"
#include "velox/connectors/paimon/PaimonPartitionPath.h"
#include "velox/dwio/common/Writer.h"
#include "velox/dwio/common/WriterFactory.h"
#include "velox/exec/SortBuffer.h"

namespace facebook::velox::connector::paimon {

/// Keys of the JSON commit message that a Paimon data sink reports for each
/// file it writes. The coordinator turns each into a DataFileMeta.
struct PaimonCommitMessage {
  static constexpr const char* kKind = "kind";
  static constexpr const char* kDataFile = "DATA_FILE";
  static constexpr const char* kChangelogFile = "CHANGELOG_FILE";
  static constexpr const char* kPartitionPath = "partitionPath";
  static constexpr const char* kPartitionValues = "partitionValues";
  static constexpr const char* kBucket = "bucket";
  static constexpr const char* kFileName = "fileName";
  static constexpr const char* kFileSize = "fileSize";
  static constexpr const char* kStats = "stats";
  static constexpr const char* kFileFormat = "fileFormat";
};

/// One data or changelog file that a Paimon data sink writes.
class PaimonFileWriter {
 public:
  PaimonFileWriter(
      std::string kind,
      std::string directory,
      std::string fileName,
      std::unique_ptr<dwio::common::Writer> writer,
      std::unique_ptr<io::IoStatistics> ioStats,
      std::unique_ptr<PaimonFileStats> stats,
      std::shared_ptr<memory::MemoryPool> writerPool,
      std::shared_ptr<memory::MemoryPool> sinkPool);

  void write(const RowVectorPtr& rows);

  /// Bytes written so far.
  uint64_t writtenBytes() const {
    return ioStats_->rawBytesWritten();
  }

  /// Closes the file and returns its commit message.
  folly::dynamic close(
      const std::string& partitionPath,
      const folly::dynamic& partitionValues,
      int32_t bucket,
      dwio::common::FileFormat format);

  void abort();

  const std::string& path() const {
    return path_;
  }

 private:
  const std::string kind_;
  const std::string fileName_;
  const std::string path_;
  // Pools outlive the writer that allocates from them.
  const std::shared_ptr<memory::MemoryPool> writerPool_;
  const std::shared_ptr<memory::MemoryPool> sinkPool_;
  const std::unique_ptr<io::IoStatistics> ioStats_;
  std::unique_ptr<dwio::common::Writer> writer_;
  const std::unique_ptr<PaimonFileStats> stats_;
};

/// Writes rows into the data files of a Paimon table, in Paimon's layout: one
/// writer per partition and bucket, under '<table>/<partition>/bucket-<n>/',
/// with files named '<prefix><uuid>-<n>.<format>'.
///
/// Files of append tables hold the table columns. Files of primary-key tables
/// hold the key columns (unless thin), the sequence number and the row kind,
/// then the table columns, sorted by key and sequence number as level-0 files
/// must be. Each row gets the next sequence number above the handle's base.
/// Paimon expects the keys of a file to be unique, so when a writer gets a key
/// more than once, each later version goes into a further file; Paimon merges
/// level-0 files by sequence number, as the table's merge engine says.
///
/// The sink writes no snapshot. close() returns a commit message per file and
/// the coordinator commits them; abort() deletes the files.
class PaimonDataSink : public DataSink {
 public:
  PaimonDataSink(
      RowTypePtr inputType,
      PaimonInsertTableHandlePtr insertTableHandle,
      const ConnectorQueryCtx* connectorQueryCtx,
      std::shared_ptr<const config::ConfigBase> connectorConfig);

  ~PaimonDataSink() override;

  void appendData(RowVectorPtr input) override;

  bool finish() override;

  std::vector<std::string> close() override;

  void abort() override;

  Stats stats() const override;

  /// The type of the rows in the data files.
  const RowTypePtr& fileType() const {
    return fileType_;
  }

  /// Pads the values of a CHAR(length) column with spaces as Paimon stores
  /// them.
  static VectorPtr
  padChar(const VectorPtr& vector, int32_t length, memory::MemoryPool* pool);

 private:
  // Files of one partition and bucket.
  struct BucketWriter {
    std::string directory;
    std::string partitionPath;
    folly::dynamic partitionValues;
    int32_t bucket;
    // Append tables: the file being written.
    std::unique_ptr<PaimonFileWriter> file;
    // Primary-key tables: rows to sort by key and sequence number.
    std::shared_ptr<memory::MemoryPool> sortPool;
    std::unique_ptr<tsan_atomic<bool>> nonReclaimableSection;
    std::unique_ptr<exec::SortBuffer> sortBuffer;
    std::unique_ptr<exec::SpillStats> spillStats;
    // Data files and their changelog files, closed, as commit messages.
    std::vector<folly::dynamic> messages;
    int64_t numRows{0};
  };

  // Builds the input of the file writers from the sink input: pads CHAR
  // columns and, for primary-key files, adds the key columns, the sequence
  // numbers and the row kinds.
  RowVectorPtr toFileLayout(const RowVectorPtr& input);

  // Returns the writer of partition 'partitionId' and 'bucket', creating it
  // from the partition values at 'row' of 'input'.
  BucketWriter& ensureWriter(
      uint64_t partitionId,
      int32_t bucket,
      const RowVector& input,
      vector_size_t row);

  std::unique_ptr<PaimonFileWriter> createFileWriter(
      const BucketWriter& writer,
      bool changelog);

  // Writes 'rows' of an append table to 'writer', starting a new file when
  // the current one reaches the target size.
  void writeAppend(BucketWriter& writer, const RowVectorPtr& rows);

  // Writes the sorted rows of a primary-key writer into files, the n-th
  // version of each key into the n-th file.
  void writeSorted(BucketWriter& writer);

  void closeFile(BucketWriter& writer, std::unique_ptr<PaimonFileWriter> file);

  void deleteCreatedFiles();

  const RowTypePtr inputType_;
  const PaimonInsertTableHandlePtr insertTableHandle_;
  const ConnectorQueryCtx* const connectorQueryCtx_;
  const std::shared_ptr<const config::ConfigBase> connectorConfig_;
  const RowTypePtr fileType_;
  const PaimonFileLayout layout_;
  // Channels of the partition keys and bucket keys in the sink input.
  const std::vector<column_index_t> partitionChannels_;
  const std::vector<column_index_t> bucketChannels_;
  // Channels of the sort keys of primary-key files in the file layout.
  std::vector<column_index_t> sortChannels_;
  std::unique_ptr<hive::PartitionIdGenerator> partitionIdGenerator_;
  std::unique_ptr<PaimonPartitionPath> partitionPath_;
  std::unique_ptr<PaimonBucketFunction> bucketFunction_;
  std::shared_ptr<dwio::common::WriterFactory> writerFactory_;
  std::shared_ptr<filesystems::FileSystem> fileSystem_;
  // Random part of the names of the files this sink writes.
  const std::string fileNameUuid_;
  int64_t nextSequenceNumber_;
  uint32_t numFiles_{0};
  folly::F14FastMap<std::pair<uint64_t, int32_t>, std::unique_ptr<BucketWriter>>
      writers_;
  // Paths of every file created, for abort().
  std::vector<std::string> createdFiles_;
  raw_vector<uint64_t> partitionIds_;
  std::vector<DecodedVector> decodedBucketKeys_;
  enum class State { kRunning, kFinishing, kClosed, kAborted };
  State state_{State::kRunning};
  Stats stats_;
};

} // namespace facebook::velox::connector::paimon
