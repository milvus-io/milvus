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

#include "segcore/storagev1translator/TextMatchIndexTranslator.h"

#include <algorithm>
#include <charconv>
#include <cstdint>
#include <functional>
#include <limits>
#include <optional>
#include <string_view>
#include <type_traits>
#include <utility>

#include "common/ScopedTimer.h"
#include "common/Utils.h"
#include "fmt/core.h"
#include "glog/logging.h"
#include "index/TextMatchIndex.h"
#include "log/Log.h"
#include "segcore/CacheMetricAttribution.h"
#include "segcore/Utils.h"
#include "index/Utils.h"
#include "storage/LoadSequence.h"
#include "storage/ThreadPools.h"

namespace milvus::segcore::storagev1translator {

namespace {

// Bound the element document count using the capacity validated in the schema.
int64_t
EstimateElementDocumentCount(const proto::schema::FieldSchema& schema,
                             int64_t num_rows) {
    int64_t capacity = 1;
    for (const auto& param : schema.type_params()) {
        if (param.key() != "max_capacity") {
            continue;
        }
        std::string_view value = param.value();
        if (value.starts_with('+')) {
            value.remove_prefix(1);
        }
        int64_t parsed = 0;
        const auto* end = value.data() + value.size();
        const auto [ptr, ec] = std::from_chars(value.data(), end, parsed);
        if (ec == std::errc{} && ptr == end) {
            capacity = std::max(capacity, parsed);
        }
    }
    const auto max = std::numeric_limits<int64_t>::max();
    return num_rows > max / capacity
               ? max
               : std::max<int64_t>(num_rows, 0) * capacity;
}

int64_t
EstimateValidityBitmapBytes(int64_t num_rows) {
    constexpr int64_t kWordBytes = sizeof(uint64_t);
    constexpr int64_t kBitsPerWord = kWordBytes * 8;
    if (num_rows <= 0) {
        return 0;
    }
    return ((num_rows - 1) / kBitsPerWord + 1) * kWordBytes;
}

}  // namespace

TextMatchIndexTranslator::TextMatchIndexTranslator(
    TextMatchIndexLoadInfo load_info,
    milvus::storage::FileManagerContext file_manager_context,
    milvus::Config config)
    : load_info_(std::move(load_info)),
      file_manager_context_(std::move(file_manager_context)),
      estimated_document_count_(load_info_.num_rows),
      config_(std::move(config)),
      key_(fmt::format(
          "seg_{}_textindex_{}", load_info_.segment_id, load_info_.field_id)),
      meta_(load_info_.enable_mmap ? milvus::cachinglayer::StorageType::DISK
                                   : milvus::cachinglayer::StorageType::MEMORY,
            milvus::cachinglayer::CellIdMappingMode::ALWAYS_ZERO,
            milvus::segcore::getCellDataType(/* is_vector */ false,
                                             /* is_index */ true),
            milvus::segcore::getCacheWarmupPolicy(load_info_.warmup_policy,
                                                  /* is_vector */ false,
                                                  /* is_index */ true),
            /* support_eviction */ true,
            std::nullopt,
            milvus::segcore::MetricAttributionFromShard(load_info_.shard)) {
    const auto& schema = file_manager_context_.fieldDataMeta.field_schema;
    if (schema.data_type() == proto::schema::Array &&
        schema.element_type() == proto::schema::VarChar &&
        IsStructSubField(schema.name())) {
        estimated_document_count_ =
            EstimateElementDocumentCount(schema, load_info_.num_rows);
    }
}

size_t
TextMatchIndexTranslator::num_cells() const {
    return 1;
}

milvus::cachinglayer::cid_t
TextMatchIndexTranslator::cell_id_of(milvus::cachinglayer::uid_t) const {
    return 0;
}

milvus::cachinglayer::LoadingResourceUsage
TextMatchIndexTranslator::estimated_loading_usage(
    const std::vector<milvus::cachinglayer::cid_t>& cids) const {
    if (cids.empty()) {
        return {};
    }
    // ignore the cid checking, because there is only one cell
    auto bitmap_bytes = EstimateValidityBitmapBytes(estimated_document_count_);
    if (load_info_.enable_mmap) {
        return {{bitmap_bytes, load_info_.index_size},
                {load_info_.index_size, 0}};
    } else {
        // The reason the maximum disk usage is not zero is that the text match index
        // is first written to the disk, then loaded into memory. Only after that are
        // the disk files deleted.
        return {{load_info_.index_size + bitmap_bytes, 0},
                {0, load_info_.index_size}};
    }
}

int64_t
TextMatchIndexTranslator::cells_storage_bytes(
    const std::vector<milvus::cachinglayer::cid_t>&) const {
    // ignore the cids checking, because there is only one cell
    constexpr int64_t MIN_STORAGE_BYTES = 1 * 1024 * 1024;
    return std::max(load_info_.index_size, MIN_STORAGE_BYTES);
}

const std::string&
TextMatchIndexTranslator::key() const {
    return key_;
}

std::vector<std::pair<milvus::cachinglayer::cid_t,
                      std::unique_ptr<milvus::index::TextMatchIndex>>>
TextMatchIndexTranslator::get_cells(
    milvus::OpContext* ctx,
    const std::vector<milvus::cachinglayer::cid_t>& cids) {
    storage::ScopedLoadSequence load_sequence(
        ctx,
        nullptr,
        milvus::index::GetValueFromConfig<milvus::proto::common::LoadPriority>(
            config_, milvus::LOAD_PRIORITY));
    auto config = config_;
    if (ctx != nullptr && ctx->runtime_load_priority.has_value()) {
        config[milvus::LOAD_PRIORITY] = milvus::ResolveLoadPriority(ctx);
    }

    // Check for cancellation before loading text match index
    CheckCancellation(
        ctx, load_info_.segment_id, "TextMatchIndexTranslator::get_cells()");

    auto index =
        std::make_unique<milvus::index::TextMatchIndex>(file_manager_context_);

    {
        milvus::ScopedTimer timer(
            "text_match_index_load",
            [](double /*us*/) {
                // no specific metric defined for text match index load yet
            },
            milvus::ScopedTimer::LogLevel::Info);
        index->Load(config);
        index->RegisterAnalyzer("milvus_tokenizer",
                                load_info_.analyzer_params.c_str());
    }

    LOG_INFO("load text match index success for field:{} of segment:{}",
             load_info_.field_id,
             load_info_.segment_id);

    if (load_info_.enable_mmap) {
        auto bitmap_bytes = index->ValidityBitmapByteSize();
        index->SetCellSize({bitmap_bytes, index->ByteSize() - bitmap_bytes});
    } else {
        index->SetCellSize({index->ByteSize(), 0});
    }

    std::vector<std::pair<milvus::cachinglayer::cid_t,
                          std::unique_ptr<milvus::index::TextMatchIndex>>>
        result;
    result.emplace_back(std::make_pair(0, std::move(index)));
    return result;
}

milvus::cachinglayer::Meta*
TextMatchIndexTranslator::meta() {
    return &meta_;
}

}  // namespace milvus::segcore::storagev1translator
