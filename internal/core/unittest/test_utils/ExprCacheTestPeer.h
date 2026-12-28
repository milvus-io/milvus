// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#pragma once

#include <functional>
#include <mutex>
#include <shared_mutex>
#include <stdexcept>
#include <gtest/gtest.h>

#include "exec/expression/DiskSlotFile.h"
#include "exec/expression/ExprCache.h"

namespace milvus::exec {
class ExprCacheTestPeer {
 public:
    using DiskPutStage = ExprResCacheManager::DiskPutStage;
    using ReadHandle = ExprResCacheManager::ReadHandle;

    // Model ownership held inside an immediate read while lifecycle operations
    // run. This does not probe a disk slot or update segment Clock usage.
    static ReadHandle
    AcquireReadHandle(ExprResCacheManager& manager,
                      const ExprResCacheManager::Key& key,
                      int64_t rows) {
        return manager.AcquireReadHandle(key, rows);
    }

    static ExprResCacheManager::LookupResult
    Read(ExprResCacheManager& manager,
         const ReadHandle& handle,
         ExprResCacheManager::Value& value) {
        return manager.ReadWithStatus(handle, value);
    }

    static bool
    Put(ExprResCacheManager& manager,
        const ExprResCacheManager::Key& key,
        const ExprResCacheManager::Value& value,
        const ExprResCacheManager::DiskPutHook& hook) {
        return RunExprCacheBestEffort(
            [&]() { manager.PutInternal(key, value, nullptr, hook); });
    }

    static bool
    IsDiskSegmentRegistered(ExprResCacheManager& manager, int64_t segment_id) {
        std::lock_guard lock(manager.disk_clock_mutex_);
        for (const auto& [key, _] : manager.disk_clock_index_) {
            if (key.segment_id == segment_id) {
                return true;
            }
        }
        return false;
    }

    // Called from an I/O hook, after manager locks have been released.
    static DiskSlotFile&
    DiskFileDuringPut(ExprResCacheManager& manager, int64_t segment_id) {
        std::shared_lock lock(manager.disk_files_mutex_);
        for (const auto& [key, file] : manager.disk_files_) {
            if (key.segment_id == segment_id) {
                return *file;
            }
        }
        throw std::runtime_error("test disk file missing");
    }

    static void
    AssertDiskState(ExprResCacheManager& manager, size_t expected_files) {
        std::shared_lock state_lock(manager.state_mutex_);
        std::shared_lock files_lock(manager.disk_files_mutex_);
        std::lock_guard clock_lock(manager.disk_clock_mutex_);
        EXPECT_EQ(manager.disk_files_.size(), expected_files);
        EXPECT_EQ(manager.disk_clock_segments_.size(), expected_files);
        EXPECT_EQ(manager.disk_clock_index_.size(), expected_files);
        EXPECT_EQ(manager.disk_segment_usage_.size(), expected_files);
        for (const auto& [segment_id, index] : manager.disk_clock_index_) {
            ASSERT_LT(index, manager.disk_clock_segments_.size());
            EXPECT_EQ(manager.disk_clock_segments_[index], segment_id);
            EXPECT_EQ(manager.disk_segment_usage_.count(segment_id), 1u);
            EXPECT_EQ(manager.disk_files_.count(segment_id), 1u);
        }
        size_t published_bytes = 0;
        for (const auto& [_, file] : manager.disk_files_) {
            published_bytes += file->GetUsedBytes();
        }
        EXPECT_GE(manager.GetDiskCurrentBytesLocked(), published_bytes);
    }

    static size_t
    DiskBytes(const ExprResCacheManager& manager) {
        return manager.disk_budget_->GetUsedBytes();
    }

    static uint8_t
    DiskSegmentUsage(ExprResCacheManager& manager,
                     const ExprResCacheManager::Key& key) {
        std::lock_guard lock(manager.disk_clock_mutex_);
        return manager.disk_segment_usage_.at(key.SegmentKey());
    }

    static size_t
    DiskClockHand(ExprResCacheManager& manager) {
        std::lock_guard lock(manager.disk_clock_mutex_);
        return manager.disk_clock_hand_;
    }

    static ExprResCacheManager::LookupResult
    Get(ExprResCacheManager& manager,
        const ExprResCacheManager::Key& key,
        ExprResCacheManager::Value& value,
        const std::function<void()>& before_decode) {
        return manager.GetWithStatus(key, value, before_decode);
    }
};
}  // namespace milvus::exec
