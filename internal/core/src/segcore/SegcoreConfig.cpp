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

#include "SegcoreConfig.h"

#include <algorithm>
#include <array>
#include <mutex>

#include "cachinglayer/Manager.h"
#include "segcore/Utils.h"
#include "segcore/storagev2translator/GroupCTMeta.h"
#include "storage/LoadConfig.h"
#include "storage/MmapManager.h"
#include "storage/loon_ffi/property_singleton.h"

namespace milvus::segcore {

std::shared_ptr<const milvus_storage::api::Properties>
SegcoreConfig::GetColumnLoaderProperties() const {
    using namespace milvus_storage::api;
    const auto base =
        storage::LoonFFIPropertiesSingleton::GetInstance().GetProperties(
            {.talon_stage = storage::kTalonStageLoadOpen});
    auto& mmap_manager = storage::MmapManager::GetInstance();
    const auto& mmap = mmap_manager.GetMmapConfig();
    auto& manager = cachinglayer::Manager::GetInstance();
    const std::array<std::pair<const char*, PropertyVariant>, 11> options{{
        {PROPERTY_LOADER_ASYNC_READ_ENABLED, storage::LoadAsyncReadEnabled()},
        {PROPERTY_LOADER_LAZY_COLUMN_GROUP_ENABLED,
         get_lazy_column_group_enabled()},
        {PROPERTY_LOADER_WARMUP_SCALAR_FIELD,
         WarmupPolicyToString(manager.getScalarFieldCacheWarmupPolicy())},
        {PROPERTY_LOADER_WARMUP_VECTOR_FIELD,
         WarmupPolicyToString(manager.getVectorFieldCacheWarmupPolicy())},
        {PROPERTY_LOADER_WARMUP_VECTOR_INDEX,
         WarmupPolicyToString(manager.getVectorIndexCacheWarmupPolicy())},
        {PROPERTY_LOADER_MMAP_SCALAR_FIELD, mmap.GetScalarFieldEnableMmap()},
        {PROPERTY_LOADER_MMAP_VECTOR_FIELD, mmap.GetVectorFieldEnableMmap()},
        {PROPERTY_LOADER_MMAP_POPULATE, mmap.GetMmapPopulate()},
        {PROPERTY_LOADER_MMAP_WRITEBACK, mmap_manager.IsWritebackEnabled()},
        {PROPERTY_LOADER_CELL_TARGET_SIZE,
         static_cast<uint64_t>(storagev2translator::GetCellTargetSizeBytes())},
        {PROPERTY_LOADER_READ_WINDOW_SIZE,
         static_cast<uint64_t>(storage::LoadFieldDataReadWindowSizeBytes())},
    }};

    // Share one immutable configuration per generation across segments.
    // Existing plans and readers keep their original settings after refresh.
    static std::mutex mutex;
    static std::shared_ptr<const Properties> source;
    static std::shared_ptr<const Properties> snapshot;
    std::lock_guard lock(mutex);
    if (base != source || !snapshot ||
        !std::all_of(options.begin(), options.end(), [](const auto& option) {
            return snapshot->at(option.first) == option.second;
        })) {
        auto next = std::make_shared<Properties>(*base);
        for (const auto& [key, value] : options) {
            next->insert_or_assign(key, value);
        }
        snapshot = std::move(next);
        source = base;
    }
    return snapshot;
}

}  // namespace milvus::segcore
