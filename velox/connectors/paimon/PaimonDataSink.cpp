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

#include "velox/connectors/paimon/PaimonDataSink.h"

#include <boost/uuid/uuid_generators.hpp>
#include <boost/uuid/uuid_io.hpp>
#include <folly/json.h>

#include "velox/common/base/Exceptions.h"
#include "velox/connectors/paimon/PaimonRowKind.h"
#include "velox/dwio/common/FileSink.h"
#include "velox/dwio/common/WriterFactory.h"
#include "velox/exec/OperatorUtils.h"
#include "velox/vector/FlatVector.h"

#ifdef VELOX_ENABLE_PARQUET
#include "velox/dwio/parquet/writer/Writer.h"
#endif

namespace facebook::velox::connector::paimon {
namespace {

constexpr vector_size_t kSortedOutputBatchRows = 4096;

const CompareFlags kKeyOrder{
    true,
    true,
    false,
    CompareFlags::NullHandlingMode::kNullAsValue};

std::string fileExtension(dwio::common::FileFormat format) {
  switch (format) {
    case dwio::common::FileFormat::PARQUET:
      return "parquet";
    case dwio::common::FileFormat::ORC:
      return "orc";
    default:
      VELOX_UNSUPPORTED("Unsupported Paimon file format: {}", format);
  }
}

RowTypePtr makeFileType(const PaimonInsertTableHandle& handle) {
  std::vector<std::string> names;
  std::vector<TypePtr> types;
  if (handle.isPrimaryKeyTable()) {
    if (!handle.thinMode()) {
      for (const auto& key : handle.trimmedPrimaryKeys()) {
        names.push_back(fmt::format("{}{}", kKeyColumnPrefix, key));
        types.push_back(handle.columns()[handle.columnIndex(key)].type);
      }
    }
    names.emplace_back(kSequenceNumberColumn);
    types.push_back(BIGINT());
    names.emplace_back(kValueKindColumn);
    types.push_back(TINYINT());
  }
  for (const auto& column : handle.columns()) {
    names.push_back(column.name);
    types.push_back(column.type);
  }
  return ROW(std::move(names), std::move(types));
}

PaimonFileLayout makeFileLayout(const PaimonInsertTableHandle& handle) {
  PaimonFileLayout layout;
  column_index_t channel = 0;
  const auto trimmedKeys = handle.trimmedPrimaryKeys();
  if (handle.isPrimaryKeyTable()) {
    if (!handle.thinMode()) {
      for (size_t i = 0; i < trimmedKeys.size(); ++i) {
        layout.keyChannels.push_back(channel++);
      }
    }
    layout.sequenceNumberChannel = channel++;
    layout.rowKindChannel = channel++;
  }
  const auto firstValueChannel = channel;
  for (size_t i = 0; i < handle.columns().size(); ++i) {
    layout.valueChannels.push_back(channel++);
  }
  if (handle.isPrimaryKeyTable() && handle.thinMode()) {
    for (const auto& key : trimmedKeys) {
      layout.keyChannels.push_back(firstValueChannel + handle.columnIndex(key));
    }
  }
  return layout;
}

std::vector<column_index_t> columnChannels(
    const PaimonInsertTableHandle& handle,
    const std::vector<std::string>& names) {
  std::vector<column_index_t> channels;
  for (const auto& name : names) {
    channels.push_back(handle.columnIndex(name));
  }
  return channels;
}

std::vector<PaimonRowField> rowFields(
    const PaimonInsertTableHandle& handle,
    const std::vector<std::string>& names) {
  std::vector<PaimonRowField> fields;
  for (const auto& name : names) {
    fields.push_back(handle.columns()[handle.columnIndex(name)].rowField());
  }
  return fields;
}

#ifdef VELOX_ENABLE_PARQUET
// Field IDs of the file columns as Paimon assigns them: the table's field IDs,
// the key columns' IDs offset by SpecialFields.KEY_FIELD_ID_START, and the
// system columns' reserved IDs.
std::vector<dwio::common::ParquetFieldId> fileFieldIds(
    const PaimonInsertTableHandle& handle) {
  std::vector<dwio::common::ParquetFieldId> ids;
  if (handle.isPrimaryKeyTable()) {
    if (!handle.thinMode()) {
      for (const auto& key : handle.trimmedPrimaryKeys()) {
        ids.push_back(
            {PaimonSpecialFields::kKeyFieldIdStart +
                 handle.columns()[handle.columnIndex(key)].fieldId,
             {}});
      }
    }
    ids.push_back({PaimonSpecialFields::kSequenceNumberFieldId, {}});
    ids.push_back({PaimonSpecialFields::kValueKindFieldId, {}});
  }
  for (const auto& column : handle.columns()) {
    ids.push_back(column.parquetFieldId());
  }
  return ids;
}

// Highest declared precision of the table's TIMESTAMP columns, nested or not.
int32_t maxTimestampPrecision(const std::vector<PaimonWriteColumn>& columns) {
  int32_t precision = 0;
  for (const auto& column : columns) {
    if (column.type->kind() == TypeKind::TIMESTAMP) {
      precision = std::max(precision, column.timestampPrecision);
    }
    precision = std::max(precision, maxTimestampPrecision(column.children));
  }
  return precision;
}
#endif

} // namespace

PaimonFileWriter::PaimonFileWriter(
    std::string kind,
    std::string directory,
    std::string fileName,
    std::unique_ptr<dwio::common::Writer> writer,
    std::unique_ptr<io::IoStatistics> ioStats,
    std::unique_ptr<PaimonFileStats> stats,
    std::shared_ptr<memory::MemoryPool> writerPool,
    std::shared_ptr<memory::MemoryPool> sinkPool)
    : kind_(std::move(kind)),
      fileName_(std::move(fileName)),
      path_(fmt::format("{}/{}", directory, fileName_)),
      writerPool_(std::move(writerPool)),
      sinkPool_(std::move(sinkPool)),
      ioStats_(std::move(ioStats)),
      writer_(std::move(writer)),
      stats_(std::move(stats)) {}

void PaimonFileWriter::write(const RowVectorPtr& rows) {
  writer_->write(rows);
  stats_->addAll(*rows);
}

folly::dynamic PaimonFileWriter::close(
    const std::string& partitionPath,
    const folly::dynamic& partitionValues,
    int32_t bucket,
    dwio::common::FileFormat format) {
  writer_->close();
  writer_.reset();
  return folly::dynamic::object(PaimonCommitMessage::kKind, kind_)(
      PaimonCommitMessage::kPartitionPath, partitionPath)(
      PaimonCommitMessage::kPartitionValues, partitionValues)(
      PaimonCommitMessage::kBucket, bucket)(
      PaimonCommitMessage::kFileName, fileName_)(
      PaimonCommitMessage::kFileSize,
      static_cast<int64_t>(ioStats_->rawBytesWritten()))(
      PaimonCommitMessage::kStats, stats_->toJson())(
      PaimonCommitMessage::kFileFormat, fileExtension(format));
}

void PaimonFileWriter::abort() {
  if (writer_ != nullptr) {
    writer_->abort();
    writer_.reset();
  }
}

PaimonDataSink::PaimonDataSink(
    RowTypePtr inputType,
    PaimonInsertTableHandlePtr insertTableHandle,
    const ConnectorQueryCtx* connectorQueryCtx,
    std::shared_ptr<const config::ConfigBase> connectorConfig)
    : inputType_(std::move(inputType)),
      insertTableHandle_(std::move(insertTableHandle)),
      connectorQueryCtx_(connectorQueryCtx),
      connectorConfig_(std::move(connectorConfig)),
      fileType_(makeFileType(*insertTableHandle_)),
      layout_(makeFileLayout(*insertTableHandle_)),
      partitionChannels_(columnChannels(
          *insertTableHandle_,
          insertTableHandle_->partitionKeys())),
      bucketChannels_(columnChannels(
          *insertTableHandle_,
          insertTableHandle_->bucketKeys())),
      fileNameUuid_(
          boost::uuids::to_string(boost::uuids::random_generator()())),
      nextSequenceNumber_(insertTableHandle_->sequenceNumberBase()) {
  const auto& handle = *insertTableHandle_;
  VELOX_USER_CHECK(
      handle.writeKind() == PaimonWriteKind::kData,
      "A Paimon data sink writes data files only");
  const auto numColumns = handle.columns().size();
  VELOX_USER_CHECK_EQ(
      inputType_->size(),
      numColumns + (handle.hasRowKindColumn() ? 1 : 0),
      "Input of a Paimon write does not match its columns: {} vs {}",
      inputType_->toString(),
      handle.rowType()->toString());
  for (size_t i = 0; i < numColumns; ++i) {
    VELOX_USER_CHECK(
        inputType_->childAt(i)->equivalent(*handle.columns()[i].type),
        "Type of column {} of a Paimon write does not match: {} vs {}",
        handle.columns()[i].name,
        inputType_->childAt(i)->toString(),
        handle.columns()[i].type->toString());
  }
  if (handle.hasRowKindColumn()) {
    VELOX_USER_CHECK_EQ(
        inputType_->childAt(numColumns)->kind(),
        TypeKind::TINYINT,
        "The row kind column of a Paimon write must be TINYINT");
  }

  if (!partitionChannels_.empty()) {
    partitionIdGenerator_ = std::make_unique<hive::PartitionIdGenerator>(
        inputType_,
        partitionChannels_,
        handle.maxPartitionsPerWriter(),
        connectorQueryCtx_->memoryPool());
    partitionPath_ = std::make_unique<PaimonPartitionPath>(
        handle.partitionKeys(),
        rowFields(handle, handle.partitionKeys()),
        handle.partitionDefaultName(),
        handle.legacyPartitionName());
  }
  if (handle.isBucketed()) {
    bucketFunction_ = std::make_unique<PaimonBucketFunction>(
        handle.bucketFunctionType(),
        handle.bucketCount(),
        rowFields(handle, handle.bucketKeys()));
    decodedBucketKeys_.resize(bucketChannels_.size());
  }
  if (handle.isPrimaryKeyTable()) {
    sortChannels_ = layout_.keyChannels;
    sortChannels_.push_back(layout_.sequenceNumberChannel.value());
  }
  writerFactory_ = dwio::common::getWriterFactory(handle.fileFormat());
  fileSystem_ =
      filesystems::getFileSystem(handle.tableLocation(), connectorConfig_);
}

PaimonDataSink::~PaimonDataSink() = default;

VectorPtr PaimonDataSink::padChar(
    const VectorPtr& vector,
    int32_t length,
    memory::MemoryPool* pool) {
  const auto size = vector->size();
  DecodedVector decoded(*vector);
  auto result =
      BaseVector::create<FlatVector<StringView>>(vector->type(), size, pool);
  for (vector_size_t row = 0; row < size; ++row) {
    if (decoded.isNullAt(row)) {
      result->setNull(row, true);
      continue;
    }
    const auto value = decoded.valueAt<StringView>(row);
    int32_t codePoints = 0;
    for (size_t i = 0; i < value.size(); ++i) {
      codePoints += (static_cast<uint8_t>(value.data()[i]) & 0xC0) != 0x80;
    }
    if (codePoints >= length) {
      result->set(row, value);
      continue;
    }
    std::string padded(value.data(), value.size());
    padded.append(length - codePoints, ' ');
    result->set(row, StringView(padded));
  }
  return result;
}

RowVectorPtr PaimonDataSink::toFileLayout(const RowVectorPtr& input) {
  const auto& handle = *insertTableHandle_;
  const auto size = input->size();
  auto* pool = connectorQueryCtx_->memoryPool();
  std::vector<VectorPtr> values;
  for (size_t i = 0; i < handle.columns().size(); ++i) {
    const auto& column = handle.columns()[i];
    values.push_back(
        column.charLength > 0
            ? padChar(input->childAt(i), column.charLength, pool)
            : input->childAt(i));
  }
  std::vector<VectorPtr> children;
  if (handle.isPrimaryKeyTable()) {
    for (const auto& key : handle.primaryKeys()) {
      const auto& column = input->childAt(handle.columnIndex(key));
      if (!column->mayHaveNulls()) {
        continue;
      }
      for (vector_size_t row = 0; row < size; ++row) {
        VELOX_USER_CHECK(
            !column->isNullAt(row),
            "Primary key column of a Paimon table must not be null: {}",
            key);
      }
    }
    if (!handle.thinMode()) {
      for (const auto& key : handle.trimmedPrimaryKeys()) {
        children.push_back(values[handle.columnIndex(key)]);
      }
    }
    auto sequenceNumbers =
        BaseVector::create<FlatVector<int64_t>>(BIGINT(), size, pool);
    for (vector_size_t row = 0; row < size; ++row) {
      sequenceNumbers->set(row, nextSequenceNumber_++);
    }
    children.push_back(std::move(sequenceNumbers));
    if (handle.hasRowKindColumn()) {
      const auto& kinds = input->childAt(handle.columns().size());
      DecodedVector decoded(*kinds);
      for (vector_size_t row = 0; row < size; ++row) {
        VELOX_USER_CHECK(
            !decoded.isNullAt(row), "Row kind of a Paimon write is null");
        paimonRowKindFromValue(decoded.valueAt<int8_t>(row));
      }
      children.push_back(kinds);
    } else {
      children.push_back(
          BaseVector::createConstant(
              TINYINT(),
              static_cast<int8_t>(PaimonRowKind::kInsert),
              size,
              pool));
    }
  }
  for (auto& value : values) {
    children.push_back(std::move(value));
  }
  return std::make_shared<RowVector>(
      pool, fileType_, nullptr, size, std::move(children));
}

void PaimonDataSink::appendData(RowVectorPtr input) {
  VELOX_CHECK(state_ == State::kRunning, "Paimon data sink is not running");
  input->loadedVector();
  const auto size = input->size();
  if (size == 0) {
    return;
  }
  const auto fileInput = toFileLayout(input);

  if (partitionIdGenerator_ != nullptr) {
    partitionIdGenerator_->run(input, partitionIds_);
  }
  std::vector<int32_t> buckets(size, 0);
  if (bucketFunction_ != nullptr) {
    std::vector<const DecodedVector*> keys;
    for (size_t i = 0; i < bucketChannels_.size(); ++i) {
      decodedBucketKeys_[i].decode(*input->childAt(bucketChannels_[i]));
      keys.push_back(&decodedBucketKeys_[i]);
    }
    for (vector_size_t row = 0; row < size; ++row) {
      buckets[row] = bucketFunction_->bucket(keys, row);
    }
  }

  // Rows of each partition and bucket, in input order.
  folly::F14FastMap<std::pair<uint64_t, int32_t>, std::vector<vector_size_t>>
      groups;
  std::vector<std::pair<uint64_t, int32_t>> order;
  for (vector_size_t row = 0; row < size; ++row) {
    const std::pair<uint64_t, int32_t> key{
        partitionIdGenerator_ != nullptr ? partitionIds_[row] : 0,
        buckets[row]};
    auto [it, inserted] = groups.try_emplace(key);
    if (inserted) {
      order.push_back(key);
    }
    it->second.push_back(row);
  }

  for (const auto& key : order) {
    const auto& rows = groups.at(key);
    auto& writer = ensureWriter(key.first, key.second, *input, rows[0]);
    RowVectorPtr writerInput = fileInput;
    if (rows.size() != size) {
      auto indices = allocateIndices(rows.size(), fileInput->pool());
      std::copy(rows.begin(), rows.end(), indices->asMutable<vector_size_t>());
      writerInput = exec::wrap(rows.size(), std::move(indices), fileInput);
    }
    writer.numRows += rows.size();
    if (writer.sortBuffer != nullptr) {
      writer.sortBuffer->addInput(writerInput);
    } else {
      writeAppend(writer, writerInput);
    }
  }
}

PaimonDataSink::BucketWriter& PaimonDataSink::ensureWriter(
    uint64_t partitionId,
    int32_t bucket,
    const RowVector& input,
    vector_size_t row) {
  const std::pair<uint64_t, int32_t> key{partitionId, bucket};
  auto it = writers_.find(key);
  if (it != writers_.end()) {
    return *it->second;
  }
  auto writer = std::make_unique<BucketWriter>();
  writer->bucket = bucket;
  writer->partitionValues = folly::dynamic::array;
  if (partitionPath_ != nullptr) {
    std::vector<DecodedVector> decoded(partitionChannels_.size());
    std::vector<const DecodedVector*> values;
    for (size_t i = 0; i < partitionChannels_.size(); ++i) {
      const auto& column = input.childAt(partitionChannels_[i]);
      decoded[i].decode(*column);
      values.push_back(&decoded[i]);
      writer->partitionValues.push_back(
          PaimonFileStats::valueToJson(*column, row));
    }
    writer->partitionPath = partitionPath_->path(values, row);
  }
  writer->directory = fmt::format(
      "{}/{}bucket-{}",
      insertTableHandle_->tableLocation(),
      writer->partitionPath,
      bucket);
  if (insertTableHandle_->isPrimaryKeyTable()) {
    auto* connectorPool = connectorQueryCtx_->connectorMemoryPool();
    writer->sortPool = connectorPool->addLeafChild(
        fmt::format(
            "{}.paimon.sort.{}.{}",
            connectorPool->name(),
            partitionId,
            bucket));
    writer->nonReclaimableSection = std::make_unique<tsan_atomic<bool>>(false);
    writer->spillStats = std::make_unique<exec::SpillStats>();
    writer->sortBuffer = std::make_unique<exec::SortBuffer>(
        fileType_,
        sortChannels_,
        std::vector<CompareFlags>(sortChannels_.size(), kKeyOrder),
        writer->sortPool.get(),
        writer->nonReclaimableSection.get(),
        connectorQueryCtx_->prefixSortConfig(),
        connectorQueryCtx_->spillConfig(),
        writer->spillStats.get());
  }
  auto& result = *writer;
  writers_.emplace(key, std::move(writer));
  return result;
}

std::unique_ptr<PaimonFileWriter> PaimonDataSink::createFileWriter(
    const BucketWriter& writer,
    bool changelog) {
  const auto& handle = *insertTableHandle_;
  const auto fileName = fmt::format(
      "{}{}-{}.{}",
      changelog ? handle.changelogFilePrefix() : handle.dataFilePrefix(),
      fileNameUuid_,
      numFiles_++,
      fileExtension(handle.fileFormat()));
  auto* connectorPool = connectorQueryCtx_->connectorMemoryPool();
  auto writerPool = connectorPool->addAggregateChild(
      fmt::format("{}.paimon.{}", connectorPool->name(), fileName));
  auto sinkPool =
      writerPool->addLeafChild(fmt::format("{}.sink", writerPool->name()));
  auto ioStats = std::make_unique<io::IoStatistics>();
  const auto path = fmt::format("{}/{}", writer.directory, fileName);
  createdFiles_.push_back(path);

  auto sink = dwio::common::FileSink::create(
      path,
      {
          .bufferWrite = false,
          .connectorProperties = connectorConfig_,
          .pool = sinkPool.get(),
          .metricLogger = dwio::common::MetricsLog::voidLog(),
          .stats = ioStats.get(),
      });

  std::shared_ptr<dwio::common::WriterOptions> options =
      writerFactory_->createWriterOptions();
  options->schema = fileType_;
  options->memoryPool = writerPool.get();
  options->compressionKind = handle.compressionKind();
  // Makes the writer flush once it holds a file's worth, so that the written
  // bytes show when to start the next file.
  options->maxTargetFileSizeBytes = handle.targetFileSize();
  options->sessionTimezoneName = "";
  options->adjustTimestampToTimezone = false;
  const auto* session = connectorQueryCtx_->sessionProperties();
  options->formatSpecificOptions =
      writerFactory_->createFormatOptions(*connectorConfig_, *session);
#ifdef VELOX_ENABLE_PARQUET
  if (auto parquetOptions =
          std::dynamic_pointer_cast<parquet::ParquetWriterOptions>(
              options->formatSpecificOptions)) {
    parquetOptions->parquetFieldIds = fileFieldIds(handle);
    // Paimon stores TIMESTAMP(0..3) as INT64 millis, (4..6) as INT64 micros
    // and (7..9) as INT96. The writer has one unit for all columns.
    const auto precision = maxTimestampPrecision(handle.columns());
    if (precision > 6) {
      parquetOptions->writeInt96AsTimestamp = true;
      parquetOptions->parquetWriteTimestampUnit =
          TimestampPrecision::kNanoseconds;
    } else {
      parquetOptions->parquetWriteTimestampUnit = precision > 3
          ? TimestampPrecision::kMicroseconds
          : TimestampPrecision::kMilliseconds;
    }
    parquetOptions->parquetWriteTimestampTimeZone = std::nullopt;
  }
#endif
  options->processConfigs(*connectorConfig_, *session);

  auto fileWriter = writerFactory_->createWriter(std::move(sink), options);
  return std::make_unique<PaimonFileWriter>(
      changelog ? PaimonCommitMessage::kChangelogFile
                : PaimonCommitMessage::kDataFile,
      writer.directory,
      fileName,
      std::move(fileWriter),
      std::move(ioStats),
      std::make_unique<PaimonFileStats>(
          handle.rowType(), layout_, connectorQueryCtx_->memoryPool()),
      std::move(writerPool),
      std::move(sinkPool));
}

void PaimonDataSink::writeAppend(
    BucketWriter& writer,
    const RowVectorPtr& rows) {
  if (writer.file == nullptr) {
    writer.file = createFileWriter(writer, false);
  }
  writer.file->write(rows);
  if (writer.file->writtenBytes() >=
      static_cast<uint64_t>(insertTableHandle_->targetFileSize())) {
    closeFile(writer, std::move(writer.file));
  }
}

void PaimonDataSink::closeFile(
    BucketWriter& writer,
    std::unique_ptr<PaimonFileWriter> file) {
  auto message = file->close(
      writer.partitionPath,
      writer.partitionValues,
      writer.bucket,
      insertTableHandle_->fileFormat());
  ++stats_.numWrittenFiles;
  stats_.numWrittenBytes += message[PaimonCommitMessage::kFileSize].asInt();
  writer.messages.push_back(std::move(message));
}

void PaimonDataSink::writeSorted(BucketWriter& writer) {
  const bool changelog = insertTableHandle_->changelogProducerInput();
  writer.sortBuffer->noMoreInput();
  // Data and changelog files of the n-th version of each key.
  std::vector<std::unique_ptr<PaimonFileWriter>> files;
  std::vector<std::unique_ptr<PaimonFileWriter>> changelogFiles;
  // The key of the last row and the version of that key.
  RowVectorPtr lastKey;
  int32_t lastVersion = -1;
  const auto targetFileSize =
      static_cast<uint64_t>(insertTableHandle_->targetFileSize());

  while (auto output = writer.sortBuffer->getOutput(kSortedOutputBatchRows)) {
    const auto size = output->size();
    std::vector<std::vector<vector_size_t>> versionRows;
    for (vector_size_t row = 0; row < size; ++row) {
      bool sameKey = false;
      if (row > 0) {
        sameKey = true;
        for (const auto channel : layout_.keyChannels) {
          const auto& column = output->childAt(channel);
          if (column->compare(column.get(), row, row - 1, kKeyOrder).value() !=
              0) {
            sameKey = false;
            break;
          }
        }
      } else if (lastKey != nullptr) {
        sameKey = true;
        for (size_t i = 0; i < layout_.keyChannels.size(); ++i) {
          const auto& column = output->childAt(layout_.keyChannels[i]);
          if (column->compare(lastKey->childAt(i).get(), 0, 0, kKeyOrder)
                  .value() != 0) {
            sameKey = false;
            break;
          }
        }
      }
      lastVersion = sameKey ? lastVersion + 1 : 0;
      if (versionRows.size() <= static_cast<size_t>(lastVersion)) {
        versionRows.resize(lastVersion + 1);
      }
      versionRows[lastVersion].push_back(row);
    }

    std::vector<VectorPtr> keyCopies;
    std::vector<TypePtr> keyTypes;
    for (const auto channel : layout_.keyChannels) {
      const auto& type = output->childAt(channel)->type();
      auto copy = BaseVector::create(type, 1, connectorQueryCtx_->memoryPool());
      copy->copy(output->childAt(channel).get(), 0, size - 1, 1);
      keyCopies.push_back(std::move(copy));
      keyTypes.push_back(type);
    }
    lastKey = std::make_shared<RowVector>(
        connectorQueryCtx_->memoryPool(),
        ROW(std::move(keyTypes)),
        nullptr,
        1,
        std::move(keyCopies));

    for (size_t version = 0; version < versionRows.size(); ++version) {
      const auto& rows = versionRows[version];
      if (rows.empty()) {
        continue;
      }
      RowVectorPtr rowsVector = output;
      if (rows.size() != size) {
        auto indices = allocateIndices(rows.size(), output->pool());
        std::copy(
            rows.begin(), rows.end(), indices->asMutable<vector_size_t>());
        rowsVector = exec::wrap(rows.size(), std::move(indices), output);
      }
      if (files.size() <= version) {
        files.resize(version + 1);
        changelogFiles.resize(version + 1);
      }
      if (files[version] == nullptr) {
        files[version] = createFileWriter(writer, false);
        if (changelog) {
          changelogFiles[version] = createFileWriter(writer, true);
        }
      }
      files[version]->write(rowsVector);
      if (changelog) {
        changelogFiles[version]->write(rowsVector);
      }
      if (files[version]->writtenBytes() >= targetFileSize) {
        closeFile(writer, std::move(files[version]));
        if (changelog) {
          closeFile(writer, std::move(changelogFiles[version]));
        }
      }
    }
  }
  for (size_t version = 0; version < files.size(); ++version) {
    if (files[version] != nullptr) {
      closeFile(writer, std::move(files[version]));
    }
    if (changelogFiles[version] != nullptr) {
      closeFile(writer, std::move(changelogFiles[version]));
    }
  }
  writer.sortBuffer.reset();
  if (writer.spillStats != nullptr && !writer.spillStats->empty()) {
    stats_.spillStats += *writer.spillStats;
  }
}

bool PaimonDataSink::finish() {
  VELOX_CHECK(
      state_ == State::kRunning || state_ == State::kFinishing,
      "Paimon data sink cannot finish");
  state_ = State::kFinishing;
  for (auto& [_, writer] : writers_) {
    if (writer->sortBuffer != nullptr) {
      writeSorted(*writer);
    }
  }
  return true;
}

std::vector<std::string> PaimonDataSink::close() {
  if (state_ == State::kRunning) {
    finish();
  }
  VELOX_CHECK(state_ == State::kFinishing, "Paimon data sink cannot close");
  std::vector<std::string> messages;
  for (auto& [_, writer] : writers_) {
    if (writer->file != nullptr) {
      closeFile(*writer, std::move(writer->file));
    }
    for (const auto& message : writer->messages) {
      messages.push_back(folly::toJson(message));
    }
  }
  state_ = State::kClosed;
  return messages;
}

void PaimonDataSink::abort() {
  if (state_ == State::kAborted || state_ == State::kClosed) {
    return;
  }
  state_ = State::kAborted;
  for (auto& [_, writer] : writers_) {
    if (writer->file != nullptr) {
      writer->file->abort();
      writer->file.reset();
    }
    writer->sortBuffer.reset();
  }
  deleteCreatedFiles();
}

void PaimonDataSink::deleteCreatedFiles() {
  for (const auto& path : createdFiles_) {
    try {
      if (fileSystem_->exists(path)) {
        fileSystem_->remove(path);
      }
    } catch (const std::exception& e) {
      LOG(WARNING) << "Failed to delete Paimon file " << path << " of an"
                   << " aborted write: " << e.what();
    }
  }
  createdFiles_.clear();
}

DataSink::Stats PaimonDataSink::stats() const {
  return stats_;
}

} // namespace facebook::velox::connector::paimon
