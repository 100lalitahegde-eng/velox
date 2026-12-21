# Copyright (c) Facebook, Inc. and its affiliates.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

velox_add_library(
  velox_paimon_split
  PaimonConnectorSplit.cpp
  PaimonDataFileMeta.cpp
  PaimonDeletionFile.cpp
  PaimonRowKind.cpp
  HEADERS
  PaimonConnectorSplit.h
  PaimonDataFileMeta.h
  PaimonDeletionFile.h
  PaimonRowKind.h
)

velox_link_libraries(velox_paimon_split velox_connector velox_dwio_common fmt::fmt)

velox_add_library(velox_paimon_column_handle PaimonColumnHandle.cpp HEADERS PaimonColumnHandle.h)

velox_link_libraries(velox_paimon_column_handle velox_file_connector velox_type)

velox_add_library(
  velox_paimon_table_handle
  PaimonMergeEngine.cpp
  PaimonTableHandle.cpp
  HEADERS
  PaimonMergeEngine.h
  PaimonTableHandle.h
)

velox_link_libraries(
  velox_paimon_table_handle
  velox_paimon_split
  velox_file_connector
  velox_core
  velox_type
)

velox_add_library(
  velox_paimon_binary_row
  PaimonBinaryRow.cpp
  PaimonBucketFunction.cpp
  HEADERS
  PaimonBinaryRow.h
  PaimonBucketFunction.h
)

velox_link_libraries(velox_paimon_binary_row velox_core velox_vector velox_type fmt::fmt)

velox_add_library(
  velox_paimon_merge_function
  PaimonFieldAggregator.cpp
  PaimonHashMap.cpp
  PaimonHllSketch.cpp
  PaimonMergeFunction.cpp
  PaimonPartialUpdateMergeFunction.cpp
  PaimonRoaringBitmap.cpp
  PaimonThetaSketch.cpp
  aggregate/AggregatorErrors.cpp
  aggregate/BitmapAggregators.cpp
  aggregate/CollectionAggregators.cpp
  aggregate/PaimonValues.cpp
  aggregate/PickAggregators.cpp
  aggregate/SketchAggregators.cpp
  aggregate/ValueAggregators.cpp
  HEADERS
  PaimonFieldAggregator.h
  PaimonHashMap.h
  PaimonHllSketch.h
  PaimonMergeFunction.h
  PaimonPartialUpdateMergeFunction.h
  PaimonRoaringBitmap.h
  PaimonThetaSketch.h
  aggregate/AggregatorErrors.h
  aggregate/BitmapAggregators.h
  aggregate/CollectionAggregators.h
  aggregate/PaimonValues.h
  aggregate/PickAggregators.h
  aggregate/SketchAggregators.h
  aggregate/ValueAggregators.h
)

velox_link_libraries(
  velox_paimon_merge_function
  velox_paimon_binary_row
  velox_paimon_split
  velox_paimon_table_handle
  velox_hive_hash
  velox_memory
  velox_vector
  Boost::headers
)

velox_add_library(
  velox_paimon_writer
  PaimonDataSink.cpp
  PaimonFileStats.cpp
  PaimonInsertTableHandle.cpp
  PaimonPartitionPath.cpp
  HEADERS
  PaimonDataSink.h
  PaimonFileStats.h
  PaimonInsertTableHandle.h
  PaimonPartitionPath.h
)

velox_link_libraries(
  velox_paimon_writer
  velox_paimon_binary_row
  velox_paimon_split
  velox_hive_connector
  velox_exec
  velox_encode
  Boost::headers
)

if(VELOX_ENABLE_PARQUET)
  velox_link_libraries(velox_paimon_writer velox_dwio_arrow_parquet_writer)
  velox_compile_definitions(velox_paimon_writer PUBLIC VELOX_ENABLE_PARQUET)
endif()

velox_add_library(
  velox_paimon_connector
  PaimonConnector.cpp
  PaimonDataSource.cpp
  PaimonDeletionVectorReader.cpp
  PaimonFieldMergeSplitReader.cpp
  PaimonMergeSplitReader.cpp
  PaimonMergeStream.cpp
  PaimonSplitReader.cpp
  HEADERS
  PaimonConfig.h
  PaimonConnector.h
  PaimonDataSource.h
  PaimonDeletionVectorReader.h
  PaimonFieldMergeSplitReader.h
  PaimonMergeSplitReader.h
  PaimonMergeStream.h
  PaimonSplitReader.h
)

velox_link_libraries(
  velox_paimon_connector
  velox_paimon_writer
  velox_paimon_binary_row
  velox_paimon_merge_function
  velox_paimon_split
  velox_paimon_table_handle
  velox_paimon_column_handle
  velox_file_connector
  velox_dwio_common
)

if(${VELOX_BUILD_TESTING})
  add_subdirectory(tests)
endif()

if(${VELOX_ENABLE_BENCHMARKS})
  add_subdirectory(benchmarks)
endif()
