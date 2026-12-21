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
#include "velox/exec/PartitionedOutput.h"
#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include <optional>
#include "velox/common/base/tests/GTestUtils.h"
#include "velox/exec/PlanNodeStats.h"
#include "velox/exec/Task.h"
#include "velox/exec/tests/utils/OperatorTestBase.h"
#include "velox/exec/tests/utils/PlanBuilder.h"
#include "velox/exec/tests/utils/TaskMonitor.h"

namespace facebook::velox::exec::test {

class PartitionedOutputTest : public OperatorTestBase,
                              public testing::WithParamInterface<std::string> {
 public:
  static std::vector<std::string> getTestParams() {
    const std::vector<std::string> kinds({"Presto", "CompactRow", "UnsafeRow"});
    return kinds;
  }

 protected:
  std::shared_ptr<core::QueryCtx> createQueryContext(
      std::unordered_map<std::string, std::string> config) {
    return core::QueryCtx::create(
        executor_.get(), core::QueryConfig(std::move(config)));
  }

  std::vector<std::unique_ptr<folly::IOBuf>>
  getData(const std::string& taskId, int destination, int64_t sequence) {
    auto [promise, semiFuture] = folly::makePromiseContract<
        std::vector<std::unique_ptr<folly::IOBuf>>>();
    VELOX_CHECK(bufferManager_->getData(
        taskId,
        destination,
        PartitionedOutput::kMinDestinationSize,
        sequence,
        [result = std::make_shared<
             folly::Promise<std::vector<std::unique_ptr<folly::IOBuf>>>>(
             std::move(promise))](
            std::vector<std::unique_ptr<folly::IOBuf>> pages,
            int64_t /*inSequence*/,
            std::vector<int64_t> /*remainingBytes*/) {
          result->setValue(std::move(pages));
        }));
    auto future = std::move(semiFuture).via(executor_.get());
    future.wait(std::chrono::seconds{10});
    VELOX_CHECK(future.isReady());
    return std::move(future).value();
  }

  std::vector<std::unique_ptr<folly::IOBuf>> getAllData(
      const std::string& taskId,
      int destination) {
    std::vector<std::unique_ptr<folly::IOBuf>> result;
    int attempts = 0;
    bool done = false;
    while (!done) {
      attempts++;
      VELOX_CHECK_LT(attempts, 100);
      std::vector<std::unique_ptr<folly::IOBuf>> pages =
          getData(taskId, destination, result.size());
      for (auto& page : pages) {
        if (page) {
          result.push_back(std::move(page));
        } else {
          bufferManager_->deleteResults(taskId, destination);
          done = true;
          break;
        }
      }
    }
    return result;
  }

 private:
  const std::shared_ptr<DefaultOutputBufferManager> bufferManager_{
      DefaultOutputBufferManager::getInstanceRef()};
};

TEST_P(PartitionedOutputTest, flush) {
  // This test verifies
  //  - Flush thresholds are respected (flush doesn't happen neither too early
  //  nor too late)
  //  - Flush is done independently for each output partition (flush for one
  //  partition doesn't trigger flush for another one)
  auto input = makeRowVector(
      {"p1", "v1"},
      {makeFlatVector<int32_t>({0, 1}),
       makeFlatVector<std::string>({
           // twice as large to make sure it is always flushed (even if
           // PartitionedOutput#setTargetSizePct rolls 120%)
           std::string(PartitionedOutput::kMinDestinationSize * 2, '0'),
           // 10 times smaller, so the data from 13 pages is always flushed as
           // 2
           // pages
           // 130% > 120% (when PartitionedOutput#setTargetSizePct rolls 120%)
           // 130% < 140% (when PartitionedOutput#setTargetSizePct rolls 70%
           // two
           // times in a row)
           std::string(PartitionedOutput::kMinDestinationSize / 10, '1'),
       })});

  core::PlanNodeId partitionNodeId;
  auto plan = PlanBuilder()
                  // produce 13 pages
                  .setShuffleOptions({.serdeKind = GetParam()})
                  .values({input}, false, 13)
                  .partitionedOutput({"p1"}, 2, std::vector<std::string>{"v1"})
                  .capturePlanNodeId(partitionNodeId)
                  .planNode();

  auto taskId = "local://test-partitioned-output-flush-0";
  auto task = Task::create(
      taskId,
      core::PlanFragment{plan},
      0,
      createQueryContext(
          {{core::QueryConfig::kMaxPartitionedOutputBufferSize,
            std::to_string(PartitionedOutput::kMinDestinationSize * 2)}}),
      Task::ExecutionMode::kParallel);
  task->start(1);

  const auto partition0 = getAllData(taskId, 0);
  const auto partition1 = getAllData(taskId, 1);

  const auto taskWaitUs = std::chrono::duration_cast<std::chrono::microseconds>(
                              std::chrono::seconds{10})
                              .count();
  auto future = task->taskCompletionFuture()
                    .within(std::chrono::microseconds(taskWaitUs))
                    .via(executor_.get());
  future.wait();

  ASSERT_TRUE(waitForTaskDriversToFinish(task.get(), taskWaitUs));

  // Since each row for partition 0 is over the flush threshold as
  // many pages as there are input pages are expected
  ASSERT_EQ(partition0.size(), 13);
  // Data for the second partition is much smaller and expected to be buffered
  // up to a defined threshold
  ASSERT_EQ(partition1.size(), 2);

  const auto serdeKindRuntimsStats =
      PlanNodeStats::extract(task->taskStats(), partitionNodeId)
          .customStat(Operator::kShuffleSerdeKind);
  ASSERT_EQ(serdeKindRuntimsStats.count, 1);
  ASSERT_EQ(
      serdeKindRuntimsStats.min,
      static_cast<int64_t>(VectorSerde::kindByName(GetParam())));
  ASSERT_EQ(
      serdeKindRuntimsStats.max,
      static_cast<int64_t>(VectorSerde::kindByName(GetParam())));
}

TEST_P(PartitionedOutputTest, flushWhileBlocked) {
  // With a 128 KiB target, neither partial page reaches its normal flush
  // threshold, even at 70%. A 256 KiB row for the other destination fills
  // the 192 KiB queue and forces the driver to consider an early flush.
  for (const auto partialBytes : {59 << 10, 60 << 10}) {
    SCOPED_TRACE(partialBytes);
    const auto first = makeRowVector(
        {makeFlatVector<int32_t>({0, 1}),
         makeFlatVector<std::string>(
             {std::string(partialBytes, 'a'), std::string(256 << 10, 'b')})});
    const auto last = makeRowVector(
        {makeFlatVector<int32_t>({0}), makeFlatVector<std::string>({"last"})});
    const auto plan =
        PlanBuilder()
            .setShuffleOptions({.serdeKind = GetParam()})
            .values({first, last})
            .partitionedOutput({"c0"}, 2, std::vector<std::string>{"c1"})
            .planNode();
    const auto taskId = fmt::format("local://flush-{}", partialBytes);
    auto task = Task::create(
        taskId,
        core::PlanFragment{plan},
        0,
        createQueryContext({
            {core::QueryConfig::kMaxPartitionedOutputBufferSize,
             std::to_string(256 << 10)},
            {core::QueryConfig::kMaxOutputBufferSize,
             std::to_string(192 << 10)},
            {core::QueryConfig::kPartitionedOutputMinDestinationPageBytes,
             "16384"},
        }),
        Task::ExecutionMode::kParallel);
    task->start(1);
    EXPECT_EQ(getAllData(taskId, 1).size(), 1);
    // Despite the 16 KiB minimum, only the 60 KiB page flushes early. The
    // 59 KiB page stays open and includes the last row.
    EXPECT_EQ(getAllData(taskId, 0).size(), partialBytes < (60 << 10) ? 1 : 2);
    constexpr auto kTimeout = std::chrono::seconds{10};
    EXPECT_TRUE(
        TaskMonitor::waitForCompletion(
            *task,
            std::chrono::duration_cast<std::chrono::microseconds>(kTimeout)
                .count()));
  }
}

TEST_P(PartitionedOutputTest, smallPages) {
  // The busiest destination gets at least 4,096 keys (32 KiB before
  // serialization). Even the smallest default target is 42 KiB, so the
  // largest page must hold at least 32 KiB with any of the three serializers.
  constexpr int32_t kNumDestinations = 128;
  constexpr int32_t kBatchSize = 32'768;
  constexpr int32_t kNumBatches = 16;
  const auto input = makeRowVector(
      {makeFlatVector<int64_t>(kBatchSize, [](auto row) { return row; })});
  const auto plan = PlanBuilder()
                        .setShuffleOptions({.serdeKind = GetParam()})
                        .values({input}, false, kNumBatches)
                        .partitionedOutput({"c0"}, kNumDestinations)
                        .planNode();
  const auto run = [&](const std::string& taskId,
                       std::optional<int32_t> minPageBytes,
                       int32_t bytesPerDestination) {
    SCOPED_TRACE(taskId);
    std::unordered_map<std::string, std::string> config{
        {core::QueryConfig::kMaxPartitionedOutputBufferSize,
         std::to_string(kNumDestinations * bytesPerDestination)}};
    if (minPageBytes.has_value()) {
      config[core::QueryConfig::kPartitionedOutputMinDestinationPageBytes] =
          std::to_string(*minPageBytes);
    }
    auto task = Task::create(
        taskId,
        core::PlanFragment{plan},
        0,
        createQueryContext(std::move(config)),
        Task::ExecutionMode::kParallel);
    task->start(1);

    std::vector<int32_t> counts(kBatchSize);
    size_t largestPageBytes{0};
    for (int32_t destination = 0; destination < kNumDestinations;
         ++destination) {
      const auto pages = getAllData(taskId, destination);
      for (const auto& page : pages) {
        largestPageBytes =
            std::max(largestPageBytes, page->computeChainDataLength());
        const auto rows = IOBufToRowVector(
            *page,
            plan->outputType(),
            *pool(),
            getNamedVectorSerde(GetParam()));
        const auto* keys = rows->childAt(0)->as<SimpleVector<int64_t>>();
        for (vector_size_t row = 0; row < rows->size(); ++row) {
          ++counts.at(keys->valueAt(row));
        }
      }
    }
    constexpr auto kTimeout = std::chrono::seconds{10};
    EXPECT_TRUE(
        TaskMonitor::waitForCompletion(
            *task,
            std::chrono::duration_cast<std::chrono::microseconds>(kTimeout)
                .count()));
    EXPECT_THAT(counts, testing::Each(kNumBatches));
    return largestPageBytes;
  };

  constexpr auto kAverageKeyBytes =
      kNumBatches * kBatchSize * sizeof(int64_t) / kNumDestinations;
  EXPECT_GE(
      run("local://wide-default", std::nullopt, 4 << 10), kAverageKeyBytes);
  // With only 4 KiB per destination the minimum sets the target. Allow for
  // target jitter (70 to 119%), the last row and page headers.
  for (const auto minBytes : {8 << 10, 16 << 10}) {
    const auto largest =
        run(fmt::format("local://wide-{}", minBytes), minBytes, 4 << 10);
    EXPECT_GE(largest, minBytes * 70 / 100);
    EXPECT_LE(largest, minBytes * 119 / 100 + 1'024);
  }

  // A larger budget still allows larger pages.
  EXPECT_GE(run("local://wide-large", 16 << 10, 64 << 10), kAverageKeyBytes);
}

TEST_P(PartitionedOutputTest, deferredBroadcastWithNoReaders) {
  // Force a flush before the end of input. Even one page would block this
  // producer if the buffer waited for a reader to acknowledge it.
  constexpr int32_t kRows = 32'768;
  const auto input = makeRowVector(
      {makeFlatVector<int64_t>(kRows, [](auto row) { return row; })});
  auto fragment = PlanBuilder()
                      .setShuffleOptions({.serdeKind = GetParam()})
                      .values({input})
                      .partitionedOutputBroadcast()
                      .planFragment();
  fragment.outputTransportOptions =
      DefaultOutputBufferManager::transportOptions(
          *fragment.planNode->as<core::PartitionedOutputNode>(),
          /*numReaders=*/2);
  const auto outputId = fragment.planNode->id();
  const auto manager = DefaultOutputBufferManager::getInstanceRef();
  const auto taskId = "local://test-deferred-broadcast-" + GetParam();
  auto task = Task::create(
      taskId,
      std::move(fragment),
      0,
      createQueryContext({{core::QueryConfig::kMaxOutputBufferSize, "1"}}),
      Task::ExecutionMode::kParallel);
  manager->deferTask(taskId);
  manager->deleteResults(taskId, 0);
  manager->deleteResults(taskId, 1);
  task->start(1);
  if (!TaskMonitor::waitForCompletion(*task, 5'000'000)) {
    const auto detail = manager->toString(taskId);
    task->requestAbort().wait();
    FAIL() << detail;
  }
  EXPECT_EQ(
      PlanNodeStats::extract(task->taskStats(), outputId).outputRows, kRows);
}

TEST_P(PartitionedOutputTest, keyChannelNotAtBeginningWithNulls) {
  // This test verifies that PartitionedOutput can handle the case where a key
  // channel is not at the beginning of the input type when nulls are present
  // in the key channel.  This triggers collectNullRows() to run which has
  // special handling logic for the key channels.

  auto input = makeRowVector(
      // The key column p1 is the second column.
      {"v1", "p1"},
      {makeFlatVector<std::string>({"0", "1", "2", "3"}),
       // Add nulls to the key column.
       makeNullableFlatVector<int32_t>(std::vector<std::optional<int32_t>>{
           0, std::nullopt, 1, std::nullopt})});

  auto plan =
      PlanBuilder()
          .setShuffleOptions({.serdeKind = GetParam()})
          .values({input}, false, 13)
          // Set replicateNullsAndAny to true so we trigger the null path.
          .partitionedOutput({"p1"}, 2, true, std::vector<std::string>{"v1"})
          .planNode();

  auto taskId = "local://test-partitioned-output-0";
  auto task = Task::create(
      taskId,
      core::PlanFragment{plan},
      0,
      createQueryContext({}),
      Task::ExecutionMode::kParallel);
  task->start(1);

  const auto partition0 = getAllData(taskId, 0);
  const auto partition1 = getAllData(taskId, 1);

  ASSERT_TRUE(
      TaskMonitor::waitForCompletion(
          *task,
          std::chrono::duration_cast<std::chrono::microseconds>(
              std::chrono::seconds(10))
              .count()));
}

// A flush releases the serializer's arena. Appending the next batch must
// rebuild the stream tree rather than reuse pointers into the freed arena.
TEST_P(PartitionedOutputTest, multipleFlushCycles) {
  // Create input data where each row is large enough to trigger a flush
  // (exceeds kMinDestinationSize), but we have many batches to ensure
  // multiple flush-then-advance cycles occur for the same destination.
  const auto largeString =
      std::string(PartitionedOutput::kMinDestinationSize * 2, 'x');

  auto input = makeRowVector(
      {"p1", "v1"},
      {// All rows go to partition 0 to ensure multiple flushes on same dest.
       makeFlatVector<int32_t>({0, 0, 0, 0}),
       makeFlatVector<std::string>(
           {largeString, largeString, largeString, largeString})});

  core::PlanNodeId partitionNodeId;
  // Use 20 batches to ensure many flush cycles (each row triggers a flush).
  auto plan = PlanBuilder()
                  .setShuffleOptions({.serdeKind = GetParam()})
                  .values({input}, false, 20)
                  .partitionedOutput({"p1"}, 2, std::vector<std::string>{"v1"})
                  .capturePlanNodeId(partitionNodeId)
                  .planNode();

  auto taskId = "local://test-partitioned-output-multiple-flush-cycles-0";
  auto task = Task::create(
      taskId,
      core::PlanFragment{plan},
      0,
      createQueryContext(
          {{core::QueryConfig::kMaxPartitionedOutputBufferSize,
            std::to_string(PartitionedOutput::kMinDestinationSize * 2)}}),
      Task::ExecutionMode::kParallel);
  task->start(1);

  const auto partition0 = getAllData(taskId, 0);
  const auto partition1 = getAllData(taskId, 1);

  const auto taskWaitUs = std::chrono::duration_cast<std::chrono::microseconds>(
                              std::chrono::seconds{10})
                              .count();
  auto future = task->taskCompletionFuture()
                    .within(std::chrono::microseconds(taskWaitUs))
                    .via(executor_.get());
  future.wait();

  ASSERT_TRUE(waitForTaskDriversToFinish(task.get(), taskWaitUs));

  // With 20 batches * 4 rows per batch = 80 rows going to partition 0.
  // Each row exceeds the flush threshold, so we expect many pages (~80).
  // The exact count may vary due to targetSizePct randomization, but we
  // should have at least 40 pages (assuming some batching).
  ASSERT_GE(partition0.size(), 40);

  // Partition 1 should have no data (or just the final flush marker).
  ASSERT_LE(partition1.size(), 1);

  const auto serdeKindRuntimsStats =
      PlanNodeStats::extract(task->taskStats(), partitionNodeId)
          .customStat(Operator::kShuffleSerdeKind);
  ASSERT_EQ(serdeKindRuntimsStats.count, 1);
  ASSERT_EQ(
      serdeKindRuntimsStats.min,
      static_cast<int64_t>(VectorSerde::kindByName(GetParam())));
  ASSERT_EQ(
      serdeKindRuntimsStats.max,
      static_cast<int64_t>(VectorSerde::kindByName(GetParam())));
}

VELOX_INSTANTIATE_TEST_SUITE_P(
    PartitionedOutputTest,
    PartitionedOutputTest,
    testing::ValuesIn(PartitionedOutputTest::getTestParams()));
} // namespace facebook::velox::exec::test
