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

#include <atomic>
#include <cstddef>
#include <mutex>

#include "log/Log.h"
#include "storage/DaxArena.h"
#include "storage/MmapChunkManager.h"
#include "storage/Types.h"

namespace milvus::storage {
/**
 * @brief MmapManager(singleton)
 * MmapManager holds all mmap components;
 * all mmap components use mmapchunkmanager to allocate mmap space;
 * no thread safe, only one thread init in segcore.
 */
class MmapManager {
    friend class DaxArenaTestPeer;

 private:
    MmapManager() = default;

 public:
    MmapManager(const MmapManager&) = delete;
    MmapManager&
    operator=(const MmapManager&) = delete;

    static MmapManager&
    GetInstance() {
        static MmapManager instance;
        return instance;
    }
    ~MmapManager() {
        // delete mmap chunk manager at last
        if (mcm_ != nullptr) {
            mcm_ = nullptr;
        }
    }
    void
    Init(const MmapConfig& config) {
        if (init_flag_ == false) {
            std::lock_guard<std::mutex> lock(
                init_mutex_);  // in case many threads call init
            mmap_config_ = config;
            if (mcm_ == nullptr) {
                mcm_ = std::make_shared<MmapChunkManager>(
                    mmap_config_.mmap_path,
                    mmap_config_.disk_limit,
                    mmap_config_.fix_file_size);
            }
            LOG_INFO("Init MmapConfig with MmapConfig: {}",
                     mmap_config_.ToString());
            init_flag_ = true;
        } else {
            LOG_WARN("mmap manager has been inited.");
        }
    }

    MmapChunkManagerPtr
    GetMmapChunkManager() {
        AssertInfo(init_flag_ == true, "Mmap manager has not been init.");
        return mcm_;
    }

    // Invoked only by QueryNode startup (including standalone), after shared
    // segcore initialization and before accepting loads. Never changed at runtime.
    void
    InitDax(const std::string& device_path) {
        std::lock_guard<std::mutex> lock(init_mutex_);
        AssertInfo(dax_arena_ == nullptr, "DAX arena already initialized");
        dax_arena_ = DaxArena::Open(device_path);
    }

    std::shared_ptr<DaxArena>
    GetDaxArena() const {
        std::lock_guard<std::mutex> lock(init_mutex_);
        return dax_arena_;
    }

    MmapConfig&
    GetMmapConfig() {
        AssertInfo(init_flag_ == true, "Mmap manager has not been init.");
        return mmap_config_;
    }

 private:
    mutable std::mutex init_mutex_;
    MmapConfig mmap_config_;
    MmapChunkManagerPtr mcm_ = nullptr;
    std::shared_ptr<DaxArena> dax_arena_;
    std::atomic<bool> init_flag_ = false;
};

}  // namespace milvus::storage
