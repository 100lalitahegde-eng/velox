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

#include <folly/json.h>
#include <gtest/gtest.h>

#include "velox/common/base/tests/GTestUtils.h"
#include "velox/common/file/FileSystems.h"
#include "velox/connectors/paimon/PaimonConnector.h"
#include "velox/connectors/paimon/PaimonRowKind.h"
#include "velox/dwio/parquet/RegisterParquetReader.h"
#include "velox/dwio/parquet/RegisterParquetWriter.h"
#include "velox/exec/tests/utils/AssertQueryBuilder.h"
#include "velox/exec/tests/utils/HiveConnectorTestBase.h"
#include "velox/exec/tests/utils/PlanBuilder.h"
#include "velox/exec/tests/utils/TempDirectoryPath.h"

namespace facebook::velox::connector::paimon {
namespace {

using exec::test::AssertQueryBuilder;
using exec::test::PlanBuilder;
using exec::test::TempDirectoryPath;

class PaimonDataSinkTest : public exec::test::HiveConnectorTestBase {
 protected:
  void SetUp() override {
    HiveConnectorTestBase::SetUp();
    parquet::registerParquetReaderFactory();
    parquet::registerParquetWriterFactory();
    root_ = memory::memoryManager()->addRootPool(
        "PaimonDataSinkTest", 1L << 30, exec::MemoryReclaimer::create());
    operatorPool_ = root_->addLeafChild("operator");
    connectorPool_ =
        root_->addAggregateChild("connector", exec::MemoryReclaimer::create());
    connectorQueryCtx_ = ConnectorQueryCtx::Builder()
                             .operatorPool(operatorPool_.get())
                             .connectorPool(connectorPool_.get())
                             .sessionProperties(session_.get())
                             .queryId("query.PaimonDataSinkTest")
                             .taskId("task.PaimonDataSinkTest")
                             .planNodeId("node.PaimonDataSinkTest")
                             .build();
    tableDirectory_ = TempDirectoryPath::create();
  }

  void TearDown() override {
    connectorQueryCtx_.reset();
    connectorPool_.reset();
    operatorPool_.reset();
    root_.reset();
    parquet::unregisterParquetWriterFactory();
    parquet::unregisterParquetReaderFactory();
    HiveConnectorTestBase::TearDown();
  }

  static PaimonWriteColumn
  column(const std::string& name, int32_t fieldId, TypePtr type) {
    return {name, fieldId, std::move(type), 6, 0, {}};
  }

  PaimonInsertTableHandle::Options appendOptions() const {
    PaimonInsertTableHandle::Options options;
    options.columns = {
        column("id", 0, BIGINT()),
        column("name", 1, VARCHAR()),
        column("region", 2, VARCHAR())};
    options.tableLocation = tableDirectory_->getPath();
    return options;
  }

  PaimonInsertTableHandle::Options primaryKeyOptions() const {
    auto options = appendOptions();
    options.primaryKeys = {"id"};
    options.bucketKeys = {"id"};
    options.bucketCount = 2;
    options.sequenceNumberBase = 100;
    return options;
  }

  std::unique_ptr<PaimonDataSink> createSink(
      PaimonInsertTableHandle::Options options,
      RowTypePtr inputType = nullptr) {
    auto handle = std::make_shared<PaimonInsertTableHandle>(std::move(options));
    if (inputType == nullptr) {
      inputType = handle->rowType();
    }
    return std::make_unique<PaimonDataSink>(
        inputType, handle, connectorQueryCtx_.get(), config_);
  }

  static std::vector<folly::dynamic> parse(
      const std::vector<std::string>& messages) {
    std::vector<folly::dynamic> parsed;
    for (const auto& message : messages) {
      parsed.push_back(folly::parseJson(message));
    }
    return parsed;
  }

  std::string filePath(const folly::dynamic& message) const {
    return fmt::format(
        "{}/{}bucket-{}/{}",
        tableDirectory_->getPath(),
        message[PaimonCommitMessage::kPartitionPath].asString(),
        message[PaimonCommitMessage::kBucket].asInt(),
        message[PaimonCommitMessage::kFileName].asString());
  }

  RowVectorPtr readFile(const std::string& path, const RowTypePtr& type) {
    const auto plan = PlanBuilder().tableScan(type).planNode();
    std::vector<std::shared_ptr<ConnectorSplit>> splits;
    for (auto& split :
         makeHiveConnectorSplits(path, 1, dwio::common::FileFormat::PARQUET)) {
      splits.push_back(split);
    }
    return AssertQueryBuilder(plan).splits(splits).copyResults(pool());
  }

  std::shared_ptr<memory::MemoryPool> root_;
  std::shared_ptr<memory::MemoryPool> operatorPool_;
  std::shared_ptr<memory::MemoryPool> connectorPool_;
  std::shared_ptr<config::ConfigBase> session_ =
      std::make_shared<config::ConfigBase>(
          std::unordered_map<std::string, std::string>(),
          true);
  std::shared_ptr<const config::ConfigBase> config_ =
      std::make_shared<config::ConfigBase>(
          std::unordered_map<std::string, std::string>());
  std::unique_ptr<ConnectorQueryCtx> connectorQueryCtx_;
  std::shared_ptr<TempDirectoryPath> tableDirectory_;
};

TEST_F(PaimonDataSinkTest, appendUnbucketed) {
  auto sink = createSink(appendOptions());
  const auto data = makeRowVector(
      {"id", "name", "region"},
      {makeFlatVector<int64_t>({3, 1, 2}),
       makeNullableFlatVector<std::string>({"c", std::nullopt, "b"}),
       makeFlatVector<std::string>({"us", "eu", "us"})});
  sink->appendData(data);
  ASSERT_TRUE(sink->finish());
  const auto messages = parse(sink->close());
  ASSERT_EQ(messages.size(), 1);
  const auto& message = messages[0];
  EXPECT_EQ(
      message[PaimonCommitMessage::kKind], PaimonCommitMessage::kDataFile);
  EXPECT_EQ(message[PaimonCommitMessage::kBucket], 0);
  EXPECT_EQ(message[PaimonCommitMessage::kPartitionPath], "");
  EXPECT_EQ(message[PaimonCommitMessage::kPartitionValues].size(), 0);
  EXPECT_EQ(message[PaimonCommitMessage::kFileFormat], "parquet");
  const auto fileName = message[PaimonCommitMessage::kFileName].asString();
  EXPECT_TRUE(fileName.starts_with("data-")) << fileName;
  EXPECT_TRUE(fileName.ends_with("-0.parquet")) << fileName;
  const auto path = filePath(message);
  auto fileSystem = filesystems::getFileSystem(path, nullptr);
  EXPECT_EQ(
      message[PaimonCommitMessage::kFileSize].asInt(),
      fileSystem->openFileForRead(path)->size());

  const auto& stats = message[PaimonCommitMessage::kStats];
  EXPECT_EQ(stats["rowCount"], 3);
  EXPECT_EQ(stats["deleteRowCount"], 0);
  EXPECT_EQ(stats.count("minSequenceNumber"), 0);
  EXPECT_EQ(stats.count("minKey"), 0);
  EXPECT_EQ(stats["columns"][0]["min"], 1);
  EXPECT_EQ(stats["columns"][0]["max"], 3);
  EXPECT_EQ(stats["columns"][0]["nullCount"], 0);
  EXPECT_EQ(stats["columns"][1]["min"], "b");
  EXPECT_EQ(stats["columns"][1]["max"], "c");
  EXPECT_EQ(stats["columns"][1]["nullCount"], 1);

  exec::test::assertEqualResults(
      {data}, {readFile(path, asRowType(data->type()))});
  EXPECT_EQ(sink->stats().numWrittenFiles, 1);
}

TEST_F(PaimonDataSinkTest, partitionedAndBucketed) {
  auto options = appendOptions();
  options.partitionKeys = {"region"};
  options.bucketKeys = {"id"};
  options.bucketCount = 16;
  auto sink = createSink(std::move(options));
  const auto data = makeRowVector(
      {"id", "name", "region"},
      {makeFlatVector<int64_t>({42, -7, 42, 42}),
       makeFlatVector<std::string>({"a", "b", "c", "d"}),
       makeNullableFlatVector<std::string>(
           {"us/east", "us/east", std::nullopt, "us/east"})});
  sink->appendData(data);
  const auto messages = parse(sink->close());
  ASSERT_EQ(messages.size(), 3);
  std::map<std::pair<std::string, int64_t>, int64_t> files;
  for (const auto& message : messages) {
    files[{
        message[PaimonCommitMessage::kPartitionPath].asString(),
        message[PaimonCommitMessage::kBucket].asInt()}] =
        message[PaimonCommitMessage::kStats]["rowCount"].asInt();
  }
  const PaimonBucketFunction function(
      PaimonBucketFunctionType::kDefault, 16, {{BIGINT()}});
  const auto bucketOf = [&](int64_t id) {
    const auto values = makeFlatVector<int64_t>({id});
    DecodedVector decoded(*values);
    return function.bucket({&decoded}, 0);
  };
  EXPECT_EQ(
      files,
      (std::map<std::pair<std::string, int64_t>, int64_t>{
          {{"region=us%2Feast/", bucketOf(42)}, 2},
          {{"region=us%2Feast/", bucketOf(-7)}, 1},
          {{"region=__DEFAULT_PARTITION__/", bucketOf(42)}, 1}}));
  for (const auto& message : messages) {
    const auto& values = message[PaimonCommitMessage::kPartitionValues];
    ASSERT_EQ(values.size(), 1);
    if (message[PaimonCommitMessage::kPartitionPath] ==
        "region=__DEFAULT_PARTITION__/") {
      EXPECT_TRUE(values[0].isNull());
    } else {
      EXPECT_EQ(values[0], "us/east");
    }
    EXPECT_TRUE(
        filesystems::getFileSystem(filePath(message), nullptr)
            ->exists(filePath(message)));
  }
}

TEST_F(PaimonDataSinkTest, rotatesAppendFiles) {
  auto options = appendOptions();
  options.targetFileSize = 1;
  auto sink = createSink(std::move(options));
  for (int i = 0; i < 3; ++i) {
    sink->appendData(makeRowVector(
        {"id", "name", "region"},
        {makeFlatVector<int64_t>({i}),
         makeFlatVector<std::string>({"x"}),
         makeFlatVector<std::string>({"y"})}));
  }
  const auto messages = parse(sink->close());
  ASSERT_EQ(messages.size(), 3);
  std::set<std::string> names;
  for (const auto& message : messages) {
    EXPECT_EQ(message[PaimonCommitMessage::kStats]["rowCount"], 1);
    names.insert(message[PaimonCommitMessage::kFileName].asString());
  }
  EXPECT_EQ(names.size(), 3);
}

TEST_F(PaimonDataSinkTest, primaryKeyLayout) {
  auto sink = createSink(primaryKeyOptions());
  EXPECT_EQ(
      sink->fileType()->toString(),
      "ROW<_KEY_id:BIGINT,_SEQUENCE_NUMBER:BIGINT,_VALUE_KIND:TINYINT,id:BIGINT,name:VARCHAR,region:VARCHAR>");
  const auto data = makeRowVector(
      {"id", "name", "region"},
      {makeFlatVector<int64_t>({5, 3, 4}),
       makeFlatVector<std::string>({"e", "c", "d"}),
       makeFlatVector<std::string>({"x", "x", "x"})});
  sink->appendData(data);
  ASSERT_TRUE(sink->finish());
  const auto messages = parse(sink->close());
  int64_t rows = 0;
  std::set<int64_t> sequenceNumbers;
  for (const auto& message : messages) {
    const auto file = readFile(filePath(message), sink->fileType());
    rows += file->size();
    const auto* keys = file->childAt(0)->asFlatVector<int64_t>();
    const auto* sequence = file->childAt(1)->asFlatVector<int64_t>();
    const auto* kinds = file->childAt(2)->asFlatVector<int8_t>();
    const auto* ids = file->childAt(3)->asFlatVector<int64_t>();
    for (vector_size_t i = 0; i < file->size(); ++i) {
      if (i > 0) {
        EXPECT_LT(keys->valueAt(i - 1), keys->valueAt(i));
      }
      EXPECT_EQ(keys->valueAt(i), ids->valueAt(i));
      EXPECT_EQ(kinds->valueAt(i), 0);
      sequenceNumbers.insert(sequence->valueAt(i));
    }
    const auto& stats = message[PaimonCommitMessage::kStats];
    EXPECT_EQ(stats["minKey"][0], keys->valueAt(0));
    EXPECT_EQ(stats["maxKey"][0], keys->valueAt(file->size() - 1));
    EXPECT_GE(stats["minSequenceNumber"].asInt(), 100);
    EXPECT_LE(stats["maxSequenceNumber"].asInt(), 102);
  }
  EXPECT_EQ(rows, 3);
  EXPECT_EQ(sequenceNumbers, (std::set<int64_t>{100, 101, 102}));
}

TEST_F(PaimonDataSinkTest, thinMode) {
  auto options = primaryKeyOptions();
  options.thinMode = true;
  auto sink = createSink(std::move(options));
  EXPECT_EQ(
      sink->fileType()->toString(),
      "ROW<_SEQUENCE_NUMBER:BIGINT,_VALUE_KIND:TINYINT,id:BIGINT,name:VARCHAR,region:VARCHAR>");
  sink->appendData(makeRowVector(
      {"id", "name", "region"},
      {makeFlatVector<int64_t>({2, 1}),
       makeFlatVector<std::string>({"b", "a"}),
       makeFlatVector<std::string>({"x", "x"})}));
  for (const auto& message : parse(sink->close())) {
    const auto file = readFile(filePath(message), sink->fileType());
    const auto* ids = file->childAt(2)->asFlatVector<int64_t>();
    for (vector_size_t i = 1; i < file->size(); ++i) {
      EXPECT_LT(ids->valueAt(i - 1), ids->valueAt(i));
    }
    EXPECT_EQ(
        message[PaimonCommitMessage::kStats]["minKey"][0], ids->valueAt(0));
  }
}

TEST_F(PaimonDataSinkTest, repeatedKeysGoToLaterFiles) {
  auto options = primaryKeyOptions();
  options.bucketCount = 1;
  options.hasRowKindColumn = true;
  auto inputType =
      ROW({"id", "name", "region", "$row_kind"},
          {BIGINT(), VARCHAR(), VARCHAR(), TINYINT()});
  auto sink = createSink(std::move(options), inputType);
  sink->appendData(makeRowVector(
      {"id", "name", "region", "$row_kind"},
      {makeFlatVector<int64_t>({7, 7, 8, 7}),
       makeFlatVector<std::string>({"v0", "v1", "w0", "v2"}),
       makeFlatVector<std::string>({"x", "x", "x", "x"}),
       makeFlatVector<int8_t>({0, 1, 0, 2})}));
  sink->appendData(makeRowVector(
      {"id", "name", "region", "$row_kind"},
      {makeFlatVector<int64_t>({8}),
       makeFlatVector<std::string>({"w1"}),
       makeFlatVector<std::string>({"x"}),
       makeFlatVector<int8_t>({3})}));
  const auto messages = parse(sink->close());
  // Key 7 has three versions and key 8 two, so three files.
  ASSERT_EQ(messages.size(), 3);
  std::vector<std::vector<std::string>> fileNames;
  int64_t deletes = 0;
  for (const auto& message : messages) {
    const auto file = readFile(filePath(message), sink->fileType());
    std::vector<std::string> names;
    const auto* values = file->childAt(4)->asFlatVector<StringView>();
    for (vector_size_t i = 0; i < file->size(); ++i) {
      names.push_back(values->valueAt(i).str());
    }
    fileNames.push_back(names);
    deletes += message[PaimonCommitMessage::kStats]["deleteRowCount"].asInt();
  }
  EXPECT_EQ(
      fileNames,
      (std::vector<std::vector<std::string>>{
          {"v0", "w0"}, {"v1", "w1"}, {"v2"}}));
  // -U of key 7 and -D of key 8.
  EXPECT_EQ(deletes, 2);
}

TEST_F(PaimonDataSinkTest, changelogFiles) {
  auto options = primaryKeyOptions();
  options.changelogProducerInput = true;
  auto sink = createSink(std::move(options));
  sink->appendData(makeRowVector(
      {"id", "name", "region"},
      {makeFlatVector<int64_t>({1, 2, 3}),
       makeFlatVector<std::string>({"a", "b", "c"}),
       makeFlatVector<std::string>({"x", "x", "x"})}));
  const auto messages = parse(sink->close());
  std::map<std::string, int64_t> rowsByKind;
  for (const auto& message : messages) {
    const auto kind = message[PaimonCommitMessage::kKind].asString();
    const auto name = message[PaimonCommitMessage::kFileName].asString();
    EXPECT_TRUE(name.starts_with(
        kind == PaimonCommitMessage::kDataFile ? "data-" : "changelog-"))
        << name;
    rowsByKind[kind] +=
        message[PaimonCommitMessage::kStats]["rowCount"].asInt();
  }
  EXPECT_EQ(
      rowsByKind,
      (std::map<std::string, int64_t>{
          {PaimonCommitMessage::kDataFile, 3},
          {PaimonCommitMessage::kChangelogFile, 3}}));
}

TEST_F(PaimonDataSinkTest, padsChar) {
  auto options = appendOptions();
  options.columns[1].charLength = 4;
  auto sink = createSink(std::move(options));
  const auto data = makeRowVector(
      {"id", "name", "region"},
      {makeFlatVector<int64_t>({1, 2}),
       makeNullableFlatVector<std::string>({"ab", std::nullopt}),
       makeFlatVector<std::string>({"x", "y"})});
  sink->appendData(data);
  const auto messages = parse(sink->close());
  ASSERT_EQ(messages.size(), 1);
  const auto file = readFile(filePath(messages[0]), asRowType(data->type()));
  test::assertEqualVectors(
      makeNullableFlatVector<std::string>({"ab  ", std::nullopt}),
      file->childAt(1));
}

TEST_F(PaimonDataSinkTest, abortDeletesFiles) {
  auto sink = createSink(appendOptions());
  sink->appendData(makeRowVector(
      {"id", "name", "region"},
      {makeFlatVector<int64_t>({1}),
       makeFlatVector<std::string>({"a"}),
       makeFlatVector<std::string>({"x"})}));
  const auto bucketDirectory =
      fmt::format("{}/bucket-0", tableDirectory_->getPath());
  auto fileSystem = filesystems::getFileSystem(bucketDirectory, nullptr);
  EXPECT_EQ(fileSystem->list(bucketDirectory).size(), 1);
  sink->abort();
  EXPECT_TRUE(fileSystem->list(bucketDirectory).empty());
}

TEST_F(PaimonDataSinkTest, rejectsNullKeys) {
  auto sink = createSink(primaryKeyOptions());
  VELOX_ASSERT_USER_THROW(
      sink->appendData(makeRowVector(
          {"id", "name", "region"},
          {makeNullableFlatVector<int64_t>({std::nullopt}),
           makeFlatVector<std::string>({"a"}),
           makeFlatVector<std::string>({"x"})})),
      "Primary key column of a Paimon table must not be null: id");
}

TEST_F(PaimonDataSinkTest, rejectsBadRowKinds) {
  auto options = primaryKeyOptions();
  options.hasRowKindColumn = true;
  auto sink = createSink(
      std::move(options),
      ROW({"id", "name", "region", "$row_kind"},
          {BIGINT(), VARCHAR(), VARCHAR(), TINYINT()}));
  VELOX_ASSERT_THROW(
      sink->appendData(makeRowVector(
          {"id", "name", "region", "$row_kind"},
          {makeFlatVector<int64_t>({1}),
           makeFlatVector<std::string>({"a"}),
           makeFlatVector<std::string>({"x"}),
           makeFlatVector<int8_t>({9})})),
      "");
}

TEST_F(PaimonDataSinkTest, rejectsMismatchedInput) {
  VELOX_ASSERT_USER_THROW(
      createSink(appendOptions(), ROW({"id"}, {BIGINT()})),
      "Input of a Paimon write does not match its columns");
  VELOX_ASSERT_USER_THROW(
      createSink(
          appendOptions(),
          ROW({"id", "name", "region"}, {INTEGER(), VARCHAR(), VARCHAR()})),
      "Type of column id of a Paimon write does not match");
}

TEST_F(PaimonDataSinkTest, connectorCreatesSink) {
  PaimonConnector connector("paimon", config_, nullptr);
  auto handle = std::make_shared<PaimonInsertTableHandle>(appendOptions());
  auto sink = connector.createDataSink(
      handle->rowType(),
      handle,
      connectorQueryCtx_.get(),
      CommitStrategy::kNoCommit);
  EXPECT_NE(dynamic_cast<PaimonDataSink*>(sink.get()), nullptr);
  sink->abort();
  VELOX_ASSERT_USER_THROW(
      connector.createDataSink(
          handle->rowType(),
          handle,
          connectorQueryCtx_.get(),
          CommitStrategy::kTaskCommit),
      "Paimon writes are committed by the coordinator");
}

} // namespace
} // namespace facebook::velox::connector::paimon
