// Copyright (C) 2019-2020 Zilliz. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied. See the License for the specific language governing permissions and limitations under the License

#include <gtest/gtest.h>
#include <stdint.h>
#include <chrono>
#include <charconv>
#include <cstdlib>
#include <ctime>
#include <filesystem>
#include <memory>
#include <string>
#include <string_view>
#include <stdexcept>

#include "cachinglayer/Manager.h"
#include "common/common_type_c.h"
#include "exec/expression/function/init_c.h"
#include "folly/init/Init.h"
#include "milvus-storage/filesystem/fs.h"
#include "segcore/arrow_fs_c.h"
#include "pb/cgo_msg.pb.h"
#include "pb/clustering.pb.h"
#include "pb/common.pb.h"
#include "pb/index_cgo_msg.pb.h"
#include "pb/plan.pb.h"
#include "pb/schema.pb.h"
#include "pb/segcore.pb.h"
#include "storage/LocalChunkManagerSingleton.h"
#include "storage/MmapManager.h"
#include "storage/RemoteChunkManagerSingleton.h"
#include "storage/Util.h"
#include "index/Meta.h"
#include "test_utils/Constants.h"

std::string TestLocalPath;
std::string TestRemotePath;
std::string TestMmapPath;

int
main(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    folly::Init follyInit(&argc, &argv, false);

    // Force eager initialization of all protobuf descriptors.
    // Protobuf 5.x uses lazy descriptor initialization via absl::call_once.
    // Under ASAN, this lazy init can intermittently fail with
    // "Check failed: file != nullptr" in AssignDescriptorsImpl.
    // Initializing descriptors here (single-threaded, before any tests)
    // eliminates the flaky failure.
    ::milvus::proto::common::SegmentStats::descriptor();
    ::milvus::proto::schema::CollectionSchema::descriptor();
    ::milvus::proto::plan::PlanNode::descriptor();
    ::milvus::proto::segcore::RetrieveResults::descriptor();
    ::milvus::proto::indexcgo::TypeParams::descriptor();
    ::milvus::proto::cgo::SerializedIndexFileInfo::descriptor();
    ::milvus::proto::clustering::StorageConfig::descriptor();

    // Determine the base directory for test output.
    // Priority: MILVUS_TEST_ROOT_DIR env var > compile-time MILVUS_CPPUT_OUTPUT_DIR
    std::string base_dir;
    if (auto* env = std::getenv("MILVUS_TEST_ROOT_DIR")) {
        base_dir = env;
    } else {
        base_dir = MILVUS_CPPUT_OUTPUT_DIR;
    }

    // Compute shard-aware test paths to avoid conflicts in parallel test runs
    int shard_index = 0;
    int total_shards = 1;
    if (auto* env = std::getenv("GTEST_SHARD_INDEX")) {
        shard_index = std::atoi(env);
    }
    if (auto* env = std::getenv("GTEST_TOTAL_SHARDS")) {
        total_shards = std::atoi(env);
    }
    std::srand(std::time(nullptr));
    int random = std::rand();
    // Ensure random % total_shards == shard_index so different shards use different paths
    random = random - (random % total_shards) + shard_index;
    TestLocalPath =
        base_dir + "/test_" + std::to_string(random) + "/local_data/";
    TestRemotePath =
        base_dir + "/test_" + std::to_string(random) + "/remote_data/";
    TestMmapPath = base_dir + "/test_" + std::to_string(random) + "/mmap_data/";

    // Ensure test directories exist before any Init calls
    std::filesystem::create_directories(TestLocalPath);
    std::filesystem::create_directories(TestRemotePath);
    std::filesystem::create_directories(TestMmapPath);

    // Initialize expression function factory (registers aggregate functions like count, sum, min, max)
    InitExecExpressionFunctionFactory();

    milvus::storage::LocalChunkManagerSingleton::GetInstance().Init(
        TestLocalPath);
    auto local_config = std::make_shared<milvus_storage::api::Properties>();
    (*local_config)[PROPERTY_FS_STORAGE_TYPE] = std::string("local");
    (*local_config)[PROPERTY_FS_ROOT_PATH] = std::string(TestRemotePath);
    milvus::storage::RemoteChunkManagerSingleton::GetInstance().Init(
        local_config);
    milvus::storage::MmapManager::GetInstance().Init(
        {"willneed",
         TestMmapPath,
         uint64_t{2} * 1024 * 1024 * 1024,
         uint64_t{4} * 1024 * 1024,
         false});

    CStorageConfig arrow_fs_config = {};
    arrow_fs_config.root_path = TestLocalPath.c_str();
    arrow_fs_config.storage_type = "local";
    auto c_status = InitArrowFileSystem(arrow_fs_config);
    if (c_status.error_code != 0) {
        throw std::runtime_error("Failed to init arrow filesystem");
    }

    static const int64_t mb = 1024 * 1024;
    // Cache limits are immutable after initialization; resource tests set them here.
    int64_t cache_capacity = 1024 * mb;
    if (const auto* value = std::getenv("MILVUS_TEST_CACHE_CAPACITY_BYTES")) {
        const std::string_view text(value);
        const auto [end, error] = std::from_chars(
            text.data(), text.data() + text.size(), cache_capacity);
        if (error != std::errc{} || end != text.data() + text.size() ||
            cache_capacity <= 0)
            throw std::invalid_argument(
                "MILVUS_TEST_CACHE_CAPACITY_BYTES must be a positive int64");
    }

    milvus::cachinglayer::Manager::ConfigureTieredStorage(
        {CacheWarmupPolicy::CacheWarmupPolicy_Disable,
         CacheWarmupPolicy::CacheWarmupPolicy_Disable,
         CacheWarmupPolicy::CacheWarmupPolicy_Disable,
         CacheWarmupPolicy::CacheWarmupPolicy_Disable},
        {cache_capacity,
         cache_capacity,
         cache_capacity,
         cache_capacity,
         cache_capacity,
         cache_capacity},
        true,
        true,
        {10, true, 30},
        std::chrono::milliseconds(0),
        std::chrono::milliseconds(-1));

    return RUN_ALL_TESTS();
}
