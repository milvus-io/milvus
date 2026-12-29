// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "common/OpContext.h"
#include "storage/LocalFileIOPool.h"
#include "index/vector/VectorMemLoader.h"
#include "index/vector/VectorLoadExecution.h"
#include "index/vector/VectorLoadUtils.h"
#include "index/vector/VectorTypeUtils.h"

#include <atomic>
#include <cstdint>
#include <filesystem>
#include <limits>
#include <memory>
#include <string>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/Consts.h"
#include "common/EasyAssert.h"
#include "common/Utils.h"
#include "index/Meta.h"
#include "index/vector/VectorIndexReader.h"
#include "index/vector/VectorIndexValidDataUtils.h"
#include "index/vector/VectorLoadResource.h"
#include "folly/CancellationToken.h"
#include "knowhere/binaryset.h"
#include "knowhere/comp/index_param.h"
#include "nlohmann/json.hpp"
#include "storage/ThreadPools.h"
#include "storage/artifact/LocalDirectory.h"
#include "storage/IndexEntryTarget.h"
#include "storage/MmapManager.h"

namespace milvus::index {
namespace {

using vector_load_params::ArtifactState;
using vector_load_params::DimensionSource;
using vector_load_params::LoadBackend;
using vector_load_params::NormalizedLoadMetadata;
using vector_load_params::ParseIdMapMmapMetadata;
using vector_load_params::ParseNormalizedLoadMetadata;
using vector_load_params::ParseVectorShapeMetadata;
using vector_load_params::ValidateLoadedDimension;
using vector_load_params::ValidateLoadedShape;

using RuntimeParams = NormalizedLoadMetadata;

// Require memory-load routing and normalize vector shape and validity-map
// options.
RuntimeParams
ParseRuntimeParams(const Config& params) {
    auto result = ParseNormalizedLoadMetadata(params, LoadBackend::Memory);
    if (VectorUsesDiskLoad(result.index_type, result.version)) {
        ThrowInfo(UnexpectedError,
                  "disk-load vector index {} was routed to vector_mem",
                  result.index_type);
    }
    ParseVectorShapeMetadata(params, result);
    ParseIdMapMmapMetadata(params, result);
    return result;
}

/**
 * @brief Validated inventory and empty-index state; owns names, not payloads.
 */
struct EntryPlan {
    ArtifactState state{ArtifactState::Normal};
    std::vector<std::string> all_names;
    std::vector<std::string> engine_names;
    bool has_validity{false};
    bool has_emb_meta{false};
    bool has_emb_raw{false};
};

// Validate sidecar combinations and distinguish normal, all-null and
// empty-list payloads.
EntryPlan
PlanEntries(storage::FileSource& source, const RuntimeParams& params) {
    EntryPlan plan;
    plan.all_names = source.EntryNames();
    std::unordered_set<std::string> unique;
    unique.reserve(plan.all_names.size());
    bool has_valid_count = false;
    bool has_valid_data = false;
    bool has_empty_offsets = false;
    for (const auto& name : plan.all_names) {
        if (name.empty() || !unique.insert(name).second) {
            ThrowInfo(DataFormatBroken,
                      "vector artifact has an empty or duplicate entry name");
        }
        if (name == VALID_DATA_COUNT_KEY) {
            has_valid_count = true;
        } else if (name == VALID_DATA_KEY) {
            has_valid_data = true;
        } else if (name == EMPTY_EMB_LIST_OFFSETS_KEY) {
            has_empty_offsets = true;
        } else if (name == knowhere::meta::EMB_LIST_META) {
            plan.has_emb_meta = true;
        } else if (name == knowhere::meta::EMB_LIST_RAW_INDEX) {
            plan.has_emb_raw = true;
        } else {
            plan.engine_names.push_back(name);
        }
    }
    if (has_valid_count != has_valid_data) {
        ThrowInfo(DataFormatBroken,
                  "nullable vector valid_data entries are incomplete");
    }
    plan.has_validity = has_valid_count;

    if (has_empty_offsets) {
        if (params.elem_type == DataType::NONE || !plan.engine_names.empty() ||
            plan.has_emb_meta || plan.has_emb_raw) {
            ThrowInfo(DataFormatBroken,
                      "empty embedding-list artifact contains incompatible "
                      "engine entries");
        }
        plan.state = ArtifactState::EmptyEmbeddingList;
        return plan;
    }

    if (plan.engine_names.empty()) {
        if (!plan.has_validity || plan.has_emb_meta || plan.has_emb_raw) {
            ThrowInfo(DataFormatBroken,
                      "vector artifact has no loadable engine state");
        }
        plan.state = ArtifactState::AllNull;
        return plan;
    }

    // Knowhere writes embedding-list sidecars only for embedding-list metrics;
    // an element-level VECTOR_ARRAY index is serialized as an ordinary index.
    const bool emb_list_metric =
        params.elem_type != DataType::NONE &&
        knowhere::get_el_metric_type(params.metric_type).has_value();
    if (!emb_list_metric) {
        if (plan.has_emb_meta || plan.has_emb_raw) {
            ThrowInfo(DataFormatBroken,
                      "ordinary or element-level vector artifact contains "
                      "embedding-list sidecars");
        }
    } else if (!plan.has_emb_meta) {
        ThrowInfo(DataFormatBroken,
                  "embedding-list vector artifact has no EMB_LIST_META entry");
    }
    return plan;
}

// Transfer entry bytes into BinarySet through shared ownership, without
// copying the buffer.
folly::coro::Task<void>
AppendReadEntry(bool use_async,
                storage::FileSource& source,
                const std::string& name,
                knowhere::BinarySet& entries) {
    auto bytes = co_await source.ReadEntryAsync(name, use_async);
    if (bytes.size() >
        static_cast<size_t>(std::numeric_limits<int64_t>::max())) {
        ThrowInfo(DataFormatBroken,
                  "vector artifact entry {} exceeds BinarySet size",
                  name);
    }
    const auto size = static_cast<int64_t>(bytes.size());
    auto owner = std::make_shared<std::vector<uint8_t>>(std::move(bytes));
    std::shared_ptr<uint8_t[]> data(owner, owner->data());
    entries.Append(name, std::move(data), size);
}

// Read the selected logical entries sequentially into an owning BinarySet.
folly::coro::Task<knowhere::BinarySet>
ReadEntries(bool use_async,
            storage::FileSource& source,
            const std::vector<std::string>& names) {
    knowhere::BinarySet entries;
    for (const auto& name : names) {
        co_await AppendReadEntry(use_async, source, name, entries);
    }
    co_return entries;
}

using detail::EmptyEmbeddingListState;

// Validate an empty-list sidecar before exposing its dimension and offsets to
// Knowhere.
EmptyEmbeddingListState
DecodeEmptyEmbeddingList(const knowhere::BinarySet& entries) {
    const auto entry =
        entries.GetByName(std::string(EMPTY_EMB_LIST_OFFSETS_KEY));
    constexpr auto header_size = detail::kEmptyEmbeddingListHeaderSize;
    if (entry == nullptr || entry->size < 0 ||
        static_cast<uint64_t>(entry->size) < header_size ||
        entry->data == nullptr) {
        ThrowInfo(DataFormatBroken,
                  "empty embedding-list offset entry is invalid");
    }
    auto result = detail::DecodeEmptyEmbeddingListPayload(
        entry->data.get(), static_cast<uint64_t>(entry->size));
    if (!detail::IsValidEmptyEmbeddingListOffsets(result.offsets)) {
        ThrowInfo(DataFormatBroken,
                  "empty embedding-list offsets are not an all-zero prefix "
                  "sum");
    }
    if (!detail::IsValidEmptyEmbeddingListDimension(result.dim)) {
        ThrowInfo(DataFormatBroken,
                  "empty embedding-list dimension {} is invalid",
                  result.dim);
    }
    return result;
}

// Preserve the Knowhere status category while adding deserialization context.
[[noreturn]] void
ThrowDeserializeError(knowhere::Status status) {
    ThrowInfo(KnowhereStatusToErrorCode(status),
              "failed to deserialize vector index: status {} ({})",
              static_cast<int>(status),
              knowhere::Status2String(status));
}

// Keep sidecar bytes in the caller's BinarySet until Deserialize or
// ImportValidity consumes the borrowed validity view.
folly::coro::Task<knowhere::LoadOptions>
ReadValidity(bool use_async,
             storage::FileSource& source,
             const EntryPlan& plan,
             const RuntimeParams& params,
             const std::string& mmap_path_prefix,
             knowhere::BinarySet& entries) {
    if (!plan.has_validity) {
        co_return {};
    }
    if (!entries.Contains(VALID_DATA_COUNT_KEY)) {
        co_await AppendReadEntry(
            use_async, source, VALID_DATA_COUNT_KEY, entries);
        co_await AppendReadEntry(use_async, source, VALID_DATA_KEY, entries);
    }
    const auto mmap_flags =
        mmap_path_prefix.empty() ? IdMapMmapFlags{} : params.id_map_mmap;
    co_return MakeNullableLoadInput(
        LoadValidDataViewFromBinarySet(entries), mmap_flags, mmap_path_prefix);
}

/**
 * @brief Per-load Knowhere engine owner until transfer into VectorIndexReader.
 */
struct OpenedMemState {
    explicit OpenedMemState(const RuntimeParams& params)
        : engine(params.physical_type,
                 params.elem_type,
                 params.index_type,
                 params.metric_type,
                 params.version) {
    }

    KnowhereEngine engine;
};

folly::coro::Task<bool>
SelectDaxIndex(storage::FileSource& source,
               const storage::LoadOptions& options,
               const RuntimeParams& params,
               const EntryPlan& plan,
               bool use_async) {
    const auto& type = params.index_type;
    if (!options.enable_mmap ||
        !storage::MmapManager::GetInstance().GetDaxArena() ||
        !SupportsDaxVectorIndex(type, params.physical_type, params.version) ||
        (params.metric_type != "L2" && params.metric_type != "IP" &&
         params.metric_type != "COSINE") ||
        params.elem_type != DataType::NONE || params.nullable.value_or(false) ||
        plan.state != ArtifactState::Normal || plan.has_validity ||
        plan.has_emb_meta || plan.has_emb_raw ||
        plan.engine_names.size() != 1) {
        co_return false;
    }
    // Decide before reserving arena space. Otherwise even a supported file
    // format such as partitioned HNSW would fail when the DAX arena is full.
    const auto prefix = co_await source.ReadEntryPrefixAsync(
        plan.engine_names.front(), 4, use_async);
    if (prefix.size() != 4) {
        ThrowInfo(DataFormatBroken, "truncated vector index image header");
    }
    const std::string_view header(reinterpret_cast<const char*>(prefix.data()),
                                  prefix.size());
    if (header == "IxRF" || header == "IHMV" ||
        (type == "IVF_FLAT" && (header == "IvFL" || header == "IvFl")) ||
        (type == "IVF_SQ8" && (header == "IwSQ" || header == "IvSQ")) ||
        (type == "IVF_PQ" && header == "IvPQ")) {
        co_return false;
    }
    // Keep this list aligned with Knowhere's borrowed-input contract. Unknown
    // or mismatched headers are corruption, not a reason to retry on a file.
    const bool supported =
        (type == "FLAT" && (header == "IxFl" || header == "IxFI" ||
                            header == "IxF2" || header == "IxF9")) ||
        (type == "HNSW" && (header == "IHNf" || header == "IHNs" ||
                            header == "IHN9" || header == "IHN8")) ||
        (type == "IVF_FLAT" && header == "IwFl") ||
        (type == "IVF_SQ8" && header == "IwSq") ||
        (type == "IVF_PQ" && header == "IwPQ");
    if (!supported) {
        ThrowInfo(DataFormatBroken, "invalid {} index image header", type);
    }
    co_return true;
}

folly::coro::Task<void>
PopulateDaxIndex(bool use_async,
                 OpenedMemState& state,
                 storage::FileSource& source,
                 const EntryPlan& plan,
                 const Config& config,
                 folly::Executor* executor,
                 OpContext* op_ctx,
                 const std::shared_ptr<storage::DaxArena>& arena) {
    const auto& name = plan.engine_names.front();
    const auto size = co_await source.EntrySizeAsync(name, use_async);
    if (size <= 0 ||
        static_cast<uint64_t>(size) > std::numeric_limits<size_t>::max()) {
        ThrowInfo(DataFormatBroken, "invalid DAX index image length: {}", size);
    }
    auto allocation = arena->Allocate(static_cast<size_t>(size));
    auto* data = reinterpret_cast<uint8_t*>(allocation->Data());
    // Destroy the native node before releasing its backing, including when a
    // later dimension check or publication fails. Existing engine pins retain
    // this owner through unload/replacement and deferred iterator consumption.
    state.engine.backing_owner = allocation;
    co_await source.ReadEntryToMemoryAsync(
        name,
        storage::MemoryEntryTarget{allocation, data, static_cast<size_t>(size)},
        use_async);
    knowhere::BinarySet entries;
    entries.Append(name, std::shared_ptr<uint8_t[]>(allocation, data), size);
    knowhere::LoadOptions input;
    input.borrow_index_data = true;
    auto deserialize = [&] {
        const auto status = state.engine.native_index.Deserialize(
            entries, config, input, op_ctx);
        if (status != knowhere::Status::success) {
            ThrowDeserializeError(status);
        }
    };
    co_await RunVectorEngineTask(executor, deserialize);
}

// Populate a per-load engine from legacy entries; native deserialization
// stays synchronous.
folly::coro::Task<void>
PopulateState(bool use_async,
              folly::Executor* executor,
              OpenedMemState& state,
              storage::FileSource& source,
              const storage::LoadOptions& opts,
              const RuntimeParams& params,
              const EntryPlan& plan,
              bool use_dax) {
    const auto priority = milvus::ResolveLoadPriority(opts.op_ctx);
    auto config = params.knowhere_config;
    config.erase(MMAP_FILE_PATH);
    config.erase(EMB_LIST_META_PATH);
    config.erase(EMB_LIST_RAW_INDEX_PATH);

    // The id map's derived arrays may be file-backed, and knowhere removes
    // each backing file with its mapping, so the staging directory only has to
    // outlive the engine. A metadata-only artifact owns no engine file, so it
    // creates that directory on its own when mmap was requested. A non-mmap
    // load also receives a staging parent, but its id map stays in memory
    // because the memory load estimate charges no disk bytes for it.
    const auto id_map_mmap_requested =
        opts.enable_mmap && params.id_map_mmap.Any();
    auto stage_id_map_mmap_dir = [&]() -> folly::coro::Task<std::string> {
        if (!plan.has_validity || !id_map_mmap_requested)
            co_return std::string{};
        std::string path;
        auto local_io = [&] {
            auto local_files =
                storage::LocalDirectory::CreateOwned(opts.mmap_dir_path,
                                                     "vector_id_map_XXXXXX",
                                                     "vector id map mmap");
            path = local_files->Path();
            state.engine.backing_owner = std::move(local_files);
        };
        if (use_async) {
            co_await storage::RunLocalFileIOAsync(local_io, priority);
        } else {
            local_io();
        }
        co_return path;
    };

    auto import_validity =
        [&](const knowhere::LoadOptions& options) -> folly::coro::Task<void> {
        if (options.validity.has_value()) {
            auto engine_task = [&] {
                const auto status = state.engine.native_index.ImportValidity(
                    *options.validity, options.mmap);
                if (status != knowhere::Status::success) {
                    ThrowDeserializeError(status);
                }
            };
            co_await RunVectorEngineTask(executor, engine_task);
        }
    };
    if (plan.state == ArtifactState::EmptyEmbeddingList) {
        auto entries = co_await ReadEntries(use_async, source, plan.all_names);
        auto empty = DecodeEmptyEmbeddingList(entries);
        state.engine.SetDim(empty.dim);
        state.engine.SetEmptyEmbListOffsets(std::move(empty.offsets));
        const auto id_map_path = co_await stage_id_map_mmap_dir();
        const auto input = co_await ReadValidity(
            use_async, source, plan, params, id_map_path, entries);
        co_await import_validity(input);
        ValidateLoadedDimension(params,
                                state.engine.Dim(),
                                DimensionSource::PersistedArtifact,
                                LoadBackend::Memory);
    } else if (plan.state == ArtifactState::AllNull) {
        if (!params.runtime_dim.has_value()) {
            ThrowInfo(UnexpectedError,
                      "validity-only vector artifact requires runtime dim");
        }
        state.engine.SetDim(*params.runtime_dim);
        const auto id_map_path = co_await stage_id_map_mmap_dir();
        knowhere::BinarySet entries;
        const auto input = co_await ReadValidity(
            use_async, source, plan, params, id_map_path, entries);
        co_await import_validity(input);
        ValidateLoadedDimension(params,
                                state.engine.Dim(),
                                DimensionSource::RuntimeMetadata,
                                LoadBackend::Memory);
    } else {
        const bool mmap =
            opts.enable_mmap &&
            KnowhereMmapSupported(state.engine.KnowhereIndexType());
        auto dax_arena = use_dax
                             ? storage::MmapManager::GetInstance().GetDaxArena()
                             : nullptr;
        AssertInfo(!use_dax || (mmap && dax_arena),
                   "selected DAX index backing is unavailable");
        if (dax_arena) {
            co_await PopulateDaxIndex(use_async,
                                      state,
                                      source,
                                      plan,
                                      config,
                                      executor,
                                      opts.op_ctx,
                                      dax_arena);
        } else if (mmap) {
            std::string directory;
            {
                auto local_io = [&] {
                    auto local_files = storage::LocalDirectory::CreateOwned(
                        opts.mmap_dir_path, "vector_mem_XXXXXX", "vector mmap");
                    directory = local_files->Path();
                    state.engine.backing_owner = std::move(local_files);
                };
                if (use_async) {
                    co_await storage::RunLocalFileIOAsync(local_io, priority);
                } else {
                    local_io();
                }
            }
            const auto main_path =
                (std::filesystem::path(directory) / "index").string();
            co_await source.ReadEntriesToLocalFileAsync(
                plan.engine_names, main_path, use_async);
            config[ENABLE_MMAP] = true;
            if (plan.has_emb_meta) {
                const auto meta_path =
                    (std::filesystem::path(directory) / EMB_LIST_META_FILE_NAME)
                        .string();
                co_await source.ReadEntryToLocalFileAsync(
                    knowhere::meta::EMB_LIST_META, meta_path, use_async);
                config[EMB_LIST_META_PATH] = meta_path;
                if (plan.has_emb_raw) {
                    const auto raw_path = (std::filesystem::path(directory) /
                                           EMB_LIST_RAW_INDEX_FILE_NAME)
                                              .string();
                    co_await source.ReadEntryToLocalFileAsync(
                        knowhere::meta::EMB_LIST_RAW_INDEX,
                        raw_path,
                        use_async);
                    config[EMB_LIST_RAW_INDEX_PATH] = raw_path;
                }
            }
            knowhere::BinarySet validity_entries;
            const auto input = co_await ReadValidity(
                use_async, source, plan, params, directory, validity_entries);
            {
                auto engine_task = [&] {
                    const auto status =
                        state.engine.native_index.DeserializeFromFile(
                            main_path, config, input, opts.op_ctx);
                    if (status != knowhere::Status::success) {
                        ThrowDeserializeError(status);
                    }
                };
                co_await RunVectorEngineTask(executor, engine_task);
            }
        } else {
            config[ENABLE_MMAP] = false;
            auto entries =
                co_await ReadEntries(use_async, source, plan.all_names);
            const auto input = co_await ReadValidity(
                use_async, source, plan, params, std::string{}, entries);
            // Drop the full index payload on cancellation while queued. Once
            // the worker claims it, Deserialize borrows both entries and the
            // validity bitmap in entries until it returns.
            const auto token =
                co_await folly::coro::co_current_cancellation_token;
            std::atomic<bool> claimed{false};
            folly::CancellationCallback release_on_cancel(
                token, [&]() noexcept {
                    if (!claimed.exchange(true)) {
                        entries.clear();
                    }
                });
            auto deserialize = [&] {
                if (claimed.exchange(true)) {
                    storage::ThrowIfCancelled(token, "vector load");
                    return;
                }
                const auto status = state.engine.native_index.Deserialize(
                    entries, config, input, opts.op_ctx);
                entries.clear();
                if (status != knowhere::Status::success) {
                    ThrowDeserializeError(status);
                }
            };
            co_await RunVectorEngineTask(executor, deserialize);
        }
        auto loaded_dim = state.engine.native_index.Dim();
        if (plan.has_emb_raw) {
            // The ANN payload is encoded. An empty retrieval reports the raw
            // sidecar's dimension without reading any vector payload.
            auto shape = state.engine.native_index.GetEmbListByIds(
                knowhere::GenIdsDataSet(0, nullptr), params.metric_type);
            if (!shape.has_value()) {
                ThrowDeserializeError(shape.error());
            }
            if (shape.value() == nullptr) {
                ThrowInfo(KnowhereError,
                          "knowhere returned a null embedding-list shape "
                          "dataset");
            }
            loaded_dim = shape.value()->GetDim();
        }
        state.engine.SetDim(loaded_dim);
        ValidateLoadedDimension(params,
                                state.engine.Dim(),
                                DimensionSource::PersistedArtifact,
                                LoadBackend::Memory);
    }

    ValidateLoadedShape(params, plan.state, state.engine, LoadBackend::Memory);
}

}  // namespace

folly::coro::Task<std::unique_ptr<IndexLoader>>
VectorMemLoader::Create(OpenedIndexSource source,
                        storage::LoadOptions options) {
    (void)DeriveCaps(options.params);
    if (!std::holds_alternative<LegacyIndexSource>(source)) {
        ThrowInfo(Unsupported, "vector indexes have no V3 persisted format");
    }
    auto loader = std::unique_ptr<VectorMemLoader>(new VectorMemLoader(
        std::get<LegacyIndexSource>(std::move(source)), std::move(options)));
    const auto params = ParseRuntimeParams(loader->options_.params);
    const auto plan = PlanEntries(*loader->source_->source, params);
    // LoaderEntry binds the source priority and cancellation for Create, then
    // detaches them. The immutable backing decision survives cache reloads.
    loader->use_dax_ = co_await SelectDaxIndex(*loader->source_->source,
                                               loader->options_,
                                               params,
                                               plan,
                                               loader->source_->use_async);
    if (loader->options_.enable_mmap &&
        storage::MmapManager::GetInstance().GetDaxArena()) {
        LOG_INFO(
            "vector index backing selected: index_type={}, backing={}, "
            "reason={}",
            params.index_type,
            loader->use_dax_                           ? "dax"
            : KnowhereMmapSupported(params.index_type) ? "file_mmap"
                                                       : "default",
            loader->use_dax_ ? "supported DAX format"
                             : "type or structure unsupported by DAX");
    }
    co_return loader;
}

IndexPtr
VectorMemLoader::Load(milvus::OpContext* context,
                      const IndexCacheConfig& cache) {
    AssertInfo(source_.has_value(),
               "cached vector construction consumed this loader");

    const auto params = ParseRuntimeParams(options_.params);
    auto effective_cache = cache;
    if (use_dax_) {
        // DAX supports synchronous sealed loads only; never defer allocation
        // until the first query or evict a loaded engine in the background.
        effective_cache.meta.cache_warmup_policy =
            CacheWarmupPolicy::CacheWarmupPolicy_Sync;
        effective_cache.meta.support_eviction = false;
    }
    auto source = std::move(*source_);
    source_.reset();
    auto load = [use_dax = use_dax_](storage::FileSource& input,
                                     const storage::LoadOptions& opts,
                                     bool async,
                                     folly::Executor* executor) {
        return LoadEngine(input, opts, async, executor, use_dax);
    };
    auto slot = CreateVectorSlot(std::move(source),
                                 std::move(options_),
                                 std::move(effective_cache),
                                 context,
                                 load);
    return std::make_shared<VectorIndex>(std::move(slot),
                                         params.physical_type,
                                         params.index_type,
                                         params.metric_type);
}

ReaderCaps
VectorMemLoader::DeriveCaps(const Config& index_meta) {
    (void)ParseRuntimeParams(index_meta);
    // ReaderCaps is scalar-shaped. Family/type metadata identifies this as a
    // vector reader; no vector capability expansion is implied here.
    return {};
}

folly::coro::Task<std::unique_ptr<KnowhereEngine>>
VectorMemLoader::LoadEngine(storage::FileSource& source,
                            const storage::LoadOptions& opts,
                            bool use_async,
                            folly::Executor* executor,
                            bool use_dax) {
    const auto params = ParseRuntimeParams(opts.params);
    if (source.Gen() != storage::Generation::V1V2) {
        ThrowInfo(Unsupported,
                  "in-memory vector indexes have no V3 persisted format");
    }
    const auto plan = PlanEntries(source, params);
    if (plan.has_validity && opts.enable_mmap && params.id_map_mmap.Any() &&
        opts.mmap_dir_path.empty()) {
        ThrowInfo(UnexpectedError,
                  "nullable vector mmap mapping requires a staging parent");
    }
    OpenedMemState state(params);
    co_await PopulateState(
        use_async, executor, state, source, opts, params, plan, use_dax);
    co_return std::make_unique<KnowhereEngine>(std::move(state.engine));
}

}  // namespace milvus::index
