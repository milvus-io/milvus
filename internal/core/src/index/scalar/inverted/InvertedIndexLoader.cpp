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

#include "index/scalar/AvocetOptions.h"
#include "folly/coro/WithCancellation.h"
#include "storage/LoadScheduling.h"
#include "storage/LocalFileIOPool.h"
#include "storage/Crc32cUtil.h"
#include "common/OpContext.h"
#include "common/Utils.h"
#include "index/scalar/inverted/InvertedIndexLoader.h"
#include "index/PackedIndexLoad.h"
#include "index/LegacyIndexLoad.h"
#include "index/LegacyIndexLoad-inl.h"
#include "index/PackedIndexLoad-inl.h"
#include "index/SingleCellIndexStorageTranslator.h"
#include "index/TantivyCacheUtils.h"
#include "index/LoadResource.h"
#include "cachinglayer/Manager.h"

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <filesystem>
#include <limits>
#include <optional>
#include <set>
#include <string_view>
#include <unistd.h>
#include <utility>
#include <vector>

#include "index/ParamUtils.h"
#include "index/IndexLoadUtils.h"
#include "index/scalar/AvocetArtifact.h"
#include "index/scalar/PackedDirectoryLoad.h"
#include <array>
#include "common/Consts.h"
#include "common/EasyAssert.h"
#include "index/scalar/ScalarIndexUtils.h"
#include "storage/ThreadPools.h"
#include "storage/artifact/FileSourceUtils.h"
#include "storage/artifact/LocalDirectory.h"
#include "storage/artifact/LocalFileUtils.h"
#include "common/Slice.h"
#include "index/Families.h"
#include "index/Meta.h"
#include "index/Utils.h"
#include "index/contracts/Registry.h"
#include "index/scalar/inverted/InvertedIndexArtifact.h"
#include "index/scalar/inverted/InvertedIndexReader.h"
#include "index/scalar/json/JsonProjectedIndexLoad.h"
#include "nlohmann/json.hpp"

namespace milvus::index {
namespace {

using inverted_params::IsSupportedType;

constexpr std::string_view kV3NestedKey = "is_nested";

bool
IsNestedMetadataCompatible(const nlohmann::json* packed_metadata,
                           const Config& params,
                           bool runtime_nested) {
    if (packed_metadata != nullptr) {
        if (packed_metadata->contains(kV3NestedKey)) {
            return ReadRequiredIndexMeta<bool>(
                       *packed_metadata, kV3NestedKey.data()) == runtime_nested;
        }
        // V3 packed INVERTED without `is_nested` comes from 3.0.0~3.0.6
        // (already element-domain); 2.6 stepping-stone V3 writes
        // `is_nested = false`, and pre-stepping-stone 2.6 indexes carry
        // `legacy_row_domain = true`.
        return true;
    }
    if (!runtime_nested) {
        return true;
    }
    const auto scalar_version =
        GetValueFromConfig<int32_t>(params, SCALAR_INDEX_ENGINE_VERSION)
            .value_or(1);
    return scalar_version >= 4;
}

void
ValidatePackedNested(const nlohmann::json& metadata,
                     const Config& params,
                     bool runtime_nested) {
    if (IsNestedMetadataCompatible(&metadata, params, runtime_nested)) {
        return;
    }
    if (metadata.contains(kV3NestedKey)) {
        ThrowInfo(DataFormatBroken,
                  "inverted persisted nested flag disagrees with runtime");
    }
    const auto scalar_version =
        GetValueFromConfig<int32_t>(params, SCALAR_INDEX_ENGINE_VERSION)
            .value_or(1);
    ThrowInfo(DataFormatBroken,
              "legacy nested inverted index (version {}) lacks "
              "persisted nested metadata",
              scalar_version);
}

// Mirror the dense host bitmap allocations without loading sidecar payloads.
int64_t
InvertedHostBytes(int64_t rows, bool nullable, bool json) {
    const auto bitmap_bytes = (rows / 64 + (rows % 64 != 0)) * 8;
    return sizeof(InvertedIndexData) + (nullable ? bitmap_bytes : 0) +
           (json ? sizeof(TargetBitmap) + bitmap_bytes : 0);
}

// Resolve the reader before host admission to avoid nested private reservations.
SingleCellIndexStorageTranslator<InvertedIndexData>::EstimateFn
HostEstimator(const std::shared_ptr<TantivyRowCount>& rows,
              const IndexCacheConfig& config,
              bool nullable,
              bool json) {
    return [rows,
            overhead = config.loading_overhead,
            shared_overhead = config.shared_loading_overhead,
            nullable,
            json](OpContext* ctx)
               -> folly::coro::Task<cachinglayer::LoadingResourceUsage> {
        const auto count = co_await rows->Get(ctx);
        co_return cachinglayer::LoadingResourceUsage{
            {InvertedHostBytes(count, nullable, json), 0},
            overhead,
            shared_overhead};
    };
}

/**
 * @brief Normalized runtime field semantics used to interpret persisted data.
 */
struct RuntimeParams {
    DataType field_type{DataType::NONE};
    DataType value_type{DataType::NONE};
    bool nested{false};
};

// Resolve scalar, array-element or JSON-cast types and reject incompatible
// domains.
RuntimeParams
ParseRuntimeParams(const Config& params) {
    RuntimeParams result;
    result.field_type =
        ReadDataTypeParam(params, "field_type").value_or(DataType::NONE);
    const auto element_type =
        ReadCompatibleScalarArrayElementType(params, "inverted");
    const auto configured =
        ReadDataTypeParam(params, "value_type").value_or(DataType::NONE);
    result.nested = ReadRequiredNestedParam(params, "inverted loader");

    if (result.field_type == DataType::ARRAY) {
        if (configured != DataType::NONE && configured != DataType::ARRAY &&
            element_type != DataType::NONE &&
            !ScalarValueTypesMatch(configured, element_type)) {
            ThrowInfo(DataTypeInvalid,
                      "inverted ARRAY value_type {} conflicts with element "
                      "type {}",
                      static_cast<int>(configured),
                      static_cast<int>(element_type));
        }
        result.value_type =
            element_type != DataType::NONE
                ? element_type
                : (configured != DataType::ARRAY ? configured : DataType::NONE);
    } else if (result.field_type == DataType::JSON) {
        if (result.nested) {
            ThrowInfo(DataTypeInvalid,
                      "nested inverted input requires ARRAY field_type");
        }
        result.value_type = configured;
    } else {
        if (result.nested) {
            ThrowInfo(DataTypeInvalid,
                      "nested inverted input requires ARRAY field_type");
        }
        if (element_type != DataType::NONE) {
            ThrowInfo(DataTypeInvalid,
                      "scalar inverted field conflicts with element type {}",
                      static_cast<int>(element_type));
        }
        result.value_type =
            configured != DataType::NONE ? configured : result.field_type;
        if (result.field_type != DataType::NONE &&
            !ScalarValueTypesMatch(result.field_type, result.value_type)) {
            ThrowInfo(DataTypeInvalid,
                      "inverted field type {} conflicts with value type {}",
                      static_cast<int>(result.field_type),
                      static_cast<int>(result.value_type));
        }
    }
    if (!IsSupportedType(result.value_type)) {
        ThrowInfo(DataTypeInvalid,
                  "unsupported inverted value type {}",
                  static_cast<int>(result.value_type));
    }
    return result;
}

/** @brief Resolved local storage preferences for this load. */
struct EffectiveLoadOptions {
    bool mmap{false};
    std::string directory_parent;
};

// Resolve explicit load options and legacy config fallbacks for local
// staging.
EffectiveLoadOptions
ResolveLoadOptions(const storage::LoadOptions& opts) {
    EffectiveLoadOptions result;
    result.mmap = opts.enable_mmap || GetValueFromConfigOrFallback<bool>(
                                          opts.params, ENABLE_MMAP, false);
    result.directory_parent = opts.mmap_dir_path;
    if (result.directory_parent.empty() && opts.params.is_object() &&
        opts.params.contains(MMAP_FILE_PATH)) {
        try {
            result.directory_parent =
                opts.params.at(MMAP_FILE_PATH).get<std::string>();
        } catch (const nlohmann::json::exception& error) {
            ThrowInfo(DataTypeInvalid,
                      "inverted mmap path must be a string: {}",
                      error.what());
        }
    }
    AssertInfo(result.directory_parent.find('\0') == std::string::npos,
               "inverted load options contain an invalid staging path");
    return result;
}

/**
 * @brief Validated legacy inventory separating engine files from null sidecars.
 */
struct PersistedEntries {
    std::vector<std::string> engine_files;
    bool has_null{false};
};

// Validate logical entry names and separate engine files from sidecars; no
// payload I/O.
PersistedEntries
ReadPersistedEntries(storage::FileSource& source) {
    PersistedEntries result;

    result.has_null = source.HasEntry(INDEX_NULL_OFFSET);
    for (const auto& name : source.EntryNames()) {
        storage::ValidateArtifactEntryName(name, "inverted index");
        if (name != INDEX_NULL_OFFSET && name != INDEX_TYPE &&
            name != INDEX_NON_EXIST_OFFSET_FILE_NAME &&
            name != INDEX_FILE_SLICE_META) {
            result.engine_files.push_back(name);
        }
    }

    if (result.engine_files.empty()) {
        ThrowInfo(DataFormatBroken, "inverted artifact has no engine files");
    }
    return result;
}

using storage::LocalEntryGuard;

using storage::FileDescriptorGuard;

// Stage null offsets before allocation; nested indexes retain
// element-versus-row semantics.
folly::coro::Task<std::shared_ptr<const std::vector<size_t>>>
ReadNullOffsets(bool use_async,
                const storage::LoadOptions& opts,
                storage::FileSource& source,
                bool has_null,
                const std::string& staging_parent,
                size_t count,
                bool nested) {
    const auto priority = milvus::ResolveLoadPriority(opts.op_ctx);
    auto run_io =
        [&]() -> folly::coro::Task<std::shared_ptr<const std::vector<size_t>>> {
        if (!has_null) {
            co_return std::make_shared<const std::vector<size_t>>();
        }

        // The sidecar uses a separate owned child so it can never be enumerated
        // as a Tantivy file by the publishable engine directory.
        auto staging = CreateInvertedIndexDirectory(staging_parent);
        auto path = (std::filesystem::path(staging->Path()) / INDEX_NULL_OFFSET)
                        .string();
        LocalEntryGuard local(std::move(path));
        co_await source.ReadEntryToLocalFileAsync(
            INDEX_NULL_OFFSET, local.Path(), use_async);
        const auto bytes = storage::LocalFileSize(
            local.Path(), "failed to determine inverted entry size for");

        // 2.5.0 and 2.5.1 wrote index_null_offset unconditionally (until
        // #38834), so INVERTED and HYBRID-selected INVERTED indexes on a field
        // without nulls carry the entry with an empty payload. The legacy
        // loader read it as no nulls.
        if (bytes == 0) {
            local.RemoveChecked("inverted staging file");
            co_return std::make_shared<const std::vector<size_t>>();
        }
        if (bytes % sizeof(size_t) != 0) {
            ThrowInfo(DataFormatBroken,
                      "invalid inverted null-offset byte size {}",
                      bytes);
        }
        const auto offset_count = bytes / sizeof(size_t);
        if (!nested && offset_count > count) {
            ThrowInfo(DataFormatBroken,
                      "inverted null-offset count {} exceeds row count {}",
                      offset_count,
                      count);
        }

        std::vector<size_t> result(offset_count);
        const auto fd = ::open(local.Path().c_str(), O_RDONLY | O_CLOEXEC);
        if (fd == -1) {
            ThrowInfo(FileOpenFailed,
                      "failed to open inverted staging file {}: {}",
                      local.Path(),
                      std::strerror(errno));
        }
        FileDescriptorGuard descriptor(fd);
        storage::ReadAll(descriptor.Get(),
                         result.data(),
                         bytes,
                         local.Path(),
                         "inverted staging file");
        descriptor.CloseChecked(local.Path(), "inverted staging file");
        local.RemoveChecked("inverted staging file");
        co_return std::make_shared<const std::vector<size_t>>(
            std::move(result));
    };
    if (!use_async)
        co_return co_await run_io();
    co_return co_await folly::coro::co_withExecutor(
        storage::ResolveLoadExecutor(
            storage::LocalFileIOPool::GetInstance().GetExecutor(),
            storage::ResolveLoadSchedulingPriority(
                co_await folly::coro::co_current_executor, priority),
            storage::GetLoadSequence(
                co_await folly::coro::co_current_executor)),
        run_io());
}

// Account for retained payload bytes with overflow checks, using local file
// sizes.
size_t
MaterializedBytes(const std::vector<std::string>& paths,
                  bool ram_payload_only) {
    size_t total = 0;
    for (const auto& path : paths) {
        // Tantivy's MmapDirectory::convert_to_ram_directory copies every
        // regular file except *.lock. Keep heap payload accounting aligned
        // with that exact ownership boundary; mmap readers retain every staged
        // file and therefore do not skip locks.
        if (ram_payload_only && std::string_view(path).ends_with(".lock")) {
            continue;
        }
        std::error_code error;
        const auto bytes = std::filesystem::file_size(path, error);
        if (error) {
            ThrowInfo(FileReadFailed,
                      "failed to inspect inverted entry {}: {}",
                      path,
                      error.message());
        }
        if (bytes > std::numeric_limits<size_t>::max() - total) {
            ThrowInfo(DataFormatBroken,
                      "inverted artifact byte size overflows size_t");
        }
        total += static_cast<size_t>(bytes);
    }
    return total;
}

/**
 * @brief Own the initialized engine and its backing directory until reader
 * creation.
 */
struct InvertedReaderState {
    // Declaration order makes the engine release before its backing directory.
    std::shared_ptr<storage::LocalDirectory> directory;
    std::shared_ptr<milvus::tantivy::TantivyIndexWrapper> engine;
    RuntimeParams params;
    bool mmap{false};
    size_t engine_bytes{0};
};

// Materialize only Tantivy files; host sidecars use the returned reader count.
folly::coro::Task<InvertedReaderState>
LoadReaderState(bool use_async,
                storage::FileSource& source,
                const storage::LoadOptions& opts,
                RuntimeParams params,
                const PersistedEntries& entries,
                const EffectiveLoadOptions& effective) {
    const auto priority = milvus::ResolveLoadPriority(opts.op_ctx);

    // Keep local owners intact until the state has acquired its own shared
    // references. On every exception the engine is released before directory.
    std::shared_ptr<storage::LocalDirectory> directory;
    {
        auto local_io = [&] {
            directory =
                CreateInvertedIndexDirectory(effective.directory_parent);
        };
        if (use_async) {
            co_await storage::RunLocalFileIOAsync(local_io, priority);
        } else {
            local_io();
        }
    }

    const auto paths = co_await source.ReadEntriesToLocalDirAsync(
        entries.engine_files, directory->Path(), use_async);
    if (paths.size() != entries.engine_files.size()) {
        ThrowInfo(DataFormatBroken,
                  "inverted source materialized {} of {} engine entries",
                  paths.size(),
                  entries.engine_files.size());
    }
    for (size_t i = 0; i < paths.size(); ++i) {
        if (std::filesystem::path(paths[i]).filename().string() !=
            entries.engine_files[i]) {
            ThrowInfo(DataFormatBroken,
                      "inverted source materialized entry {} as {}",
                      entries.engine_files[i],
                      paths[i]);
        }
    }
    size_t engine_bytes = 0;
    {
        auto local_io = [&] {
            engine_bytes = MaterializedBytes(paths, !effective.mmap);
        };
        if (use_async) {
            co_await storage::RunLocalFileIOAsync(local_io, priority);
        } else {
            local_io();
        }
    }

    std::shared_ptr<milvus::tantivy::TantivyIndexWrapper> engine;
    {
        auto local_io = [&] {
            if (!tantivy_index_exist(directory->Path().c_str())) {
                ThrowInfo(
                    DataFormatBroken,
                    "materialized inverted artifact is not a Tantivy index");
            }
            engine = std::make_shared<milvus::tantivy::TantivyIndexWrapper>(
                directory->Path().c_str(),
                effective.mmap,
                SetBitsetSealed,
                directory);
        };
        if (use_async) {
            co_await storage::RunLocalFileIOAsync(local_io, priority);
        } else {
            local_io();
        }
    }

    InvertedReaderState result;
    result.directory = directory;
    result.engine = engine;
    result.params = std::move(params);
    result.mmap = effective.mmap;
    result.engine_bytes = engine_bytes;
    co_return result;
}

// Share initialized state with the reader; retain the directory only for
// file-backed use.
template <typename Result, typename F>
Result
DispatchInvertedType(DataType type, F&& make) {
    switch (type) {
        case DataType::BOOL:
            return make.template operator()<bool>();
        case DataType::INT8:
            return make.template operator()<int8_t>();
        case DataType::INT16:
            return make.template operator()<int16_t>();
        case DataType::INT32:
            return make.template operator()<int32_t>();
        case DataType::INT64:
        case DataType::TIMESTAMPTZ:
            return make.template operator()<int64_t>();
        case DataType::FLOAT:
            return make.template operator()<float>();
        case DataType::DOUBLE:
            return make.template operator()<double>();
        case DataType::STRING:
        case DataType::VARCHAR:
        case DataType::TEXT:
            return make.template operator()<std::string_view>();
        default:
            ThrowInfo(DataTypeInvalid,
                      "unsupported inverted value type {}",
                      static_cast<int>(type));
    }
}

template <typename T>
std::unique_ptr<InvertedIndexStorage<T>>
MakeStorage(const InvertedReaderState& state,
            std::shared_ptr<const std::vector<size_t>> null_offsets,
            const storage::LoadOptions& opts) {
    AssertInfo(state.directory != nullptr,
               "inverted load state requires a directory owner");
    AssertInfo(state.engine != nullptr,
               "inverted load state requires an engine");
    AssertInfo(null_offsets != nullptr,
               "inverted load state requires immutable null offsets");
    auto storage = std::make_unique<InvertedIndexStorage<T>>(
        state.mmap ? state.directory : nullptr,
        state.engine,
        std::move(null_offsets),
        state.params.value_type,
        state.params.nested,
        state.mmap,
        state.engine_bytes,
        state.directory->PathHeapBytes());
    if (!state.params.nested) {
        const auto rows =
            GetValueFromConfig<int64_t>(opts.params, INDEX_NUM_ROWS_KEY);
        if (rows && *rows > 0 && *rows != storage->data_.count_) {
            ThrowInfo(
                DataFormatBroken,
                "inverted index count {} disagrees with metadata count {}",
                storage->data_.count_,
                *rows);
        }
    }
    return storage;
}

/**
 * @brief Per-load payload owners and decoding state, retained by IndexLoadPlan.
 */
struct PackedInvertedState {
    std::optional<size_t> row_count;
    PackedDirectoryTargets targets;
    RuntimeParams runtime;
    EffectiveLoadOptions effective;
    JsonProjectedOpenPlan projection;
};

folly::coro::Task<InvertedReaderState>
FinishPackedReaderState(IndexLoadPlan& plan,
                        const storage::LoadOptions& opts,
                        bool use_async) {
    const auto& state =
        std::any_cast<const std::shared_ptr<PackedInvertedState>&>(
            plan.load_context);
    AssertInfo(state != nullptr, "Inverted packed load context is null");
    const auto& directory = state->targets.directory;
    const auto priority = milvus::ResolveLoadPriority(opts.op_ctx);
    std::shared_ptr<milvus::tantivy::TantivyIndexWrapper> engine;
    size_t materialized_bytes = 0;
    auto local_io = [&] {
        if (!tantivy_index_exist(directory->Path().c_str())) {
            ThrowInfo(DataFormatBroken,
                      "materialized Inverted artifact is not a Tantivy index");
        }
        engine = std::make_shared<milvus::tantivy::TantivyIndexWrapper>(
            directory->Path().c_str(),
            state->effective.mmap,
            SetBitsetSealed,
            directory);

        materialized_bytes =
            MaterializedBytes(state->targets.paths, !state->effective.mmap);
    };
    if (use_async) {
        co_await storage::RunLocalFileIOAsync(local_io, priority);
    } else {
        local_io();
    }
    InvertedReaderState loaded;
    loaded.directory = directory;
    loaded.engine = engine;
    loaded.params = state->runtime;
    loaded.mmap = state->effective.mmap;
    loaded.engine_bytes = materialized_bytes;
    co_return loaded;
}
template <typename T>
folly::coro::Task<std::unique_ptr<InvertedIndexStorage<T>>>
FinishPackedStorage(IndexLoadPlan& plan,
                    const storage::LoadOptions& opts,
                    bool use_async) {
    auto reader = co_await FinishPackedReaderState(plan, opts, use_async);
    const auto& state =
        std::any_cast<const std::shared_ptr<PackedInvertedState>&>(
            plan.load_context);
    auto null_offsets =
        FinishPackedNullOffsets(state->targets,
                                static_cast<size_t>(reader.engine->count()),
                                state->runtime.nested);
    auto storage = MakeStorage<T>(reader, std::move(null_offsets), opts);
    storage->data_.json_exists = FinishPackedJsonExists(
        std::move(state->projection), storage->data_.count_);
    co_return storage;
}

// Validate persisted metadata without opening components or registering cells.
folly::coro::Task<avocet::InvertedIndexInfo>
InspectNativeMetadata(const storage::PackedIndexFile& file,
                      const storage::LoadOptions& options,
                      milvus::OpContext* context) {
    auto components = OpenAvocetComponents(
        file,
        GetValueFromConfig<int64_t>(options.params, SCALAR_INDEX_ENGINE_VERSION)
            .value_or(1));
    const auto runtime = ParseRuntimeParams(options.params);
    const auto info =
        co_await avocet::InspectInvertedIndexAsync(components, context);
    const auto count = info.document_count;
    const auto rows =
        GetValueFromConfig<int64_t>(options.params, INDEX_NUM_ROWS_KEY);
    if (!runtime.nested && rows && *rows > 0 && *rows != count)
        ThrowInfo(DataFormatBroken,
                  "inverted index count {} disagrees with metadata count {}",
                  count,
                  *rows);
    ValidateAvocetBackendOptions(options.params);
    const auto backend_options = AvocetProperties(options.params);
    DispatchInvertedType<void>(runtime.value_type, [&]<typename T>() {
        avocet::ValidateInvertedIndexBackend<
            typename InvertedIndexStorage<T>::NativeKey>(info, backend_options);
    });
    co_return info;
}

// Open a stable Avocet handle; its component cache owns payload residency.
template <typename T>
folly::coro::Task<std::unique_ptr<InvertedIndexStorage<T>>>
LoadAvocetHandle(const storage::PackedIndexFile& file,
                 storage::LoadOptions options,
                 milvus::OpContext* parent) {
    IndexLoadContext context(parent, 0);
    context.ctx.cancellation_token = folly::cancellation_token_merge(
        context.ctx.cancellation_token,
        co_await folly::coro::co_current_cancellation_token);
    const auto& token = context.ctx.cancellation_token;
    storage::ThrowIfCancelled(token, "load Avocet index");
    options.op_ctx = &context.ctx;
    co_await InspectNativeMetadata(file, options, &context.ctx);
    const auto runtime = ParseRuntimeParams(options.params);
    auto components = OpenAvocetComponents(
        file,
        GetValueFromConfig<int64_t>(options.params, SCALAR_INDEX_ENGINE_VERSION)
            .value_or(1));
    const auto effective = ResolveLoadOptions(options);
    std::shared_ptr<storage::LocalDirectory> directory;
    avocet::LoadConfig config;
    ValidateAvocetBackendOptions(options.params);
    config.options = AvocetProperties(options.params);
    config.local_file_io = MakeAvocetLocalFileIO(&context.ctx);
    if (effective.mmap) {
        directory = CreateInvertedIndexDirectory(effective.directory_parent);
        config.backing = avocet::CacheBacking::LocalFile;
        config.local_directory = directory->Path();
    }
    auto engine = co_await avocet::OpenInvertedIndexAsync<
        typename InvertedIndexStorage<T>::NativeKey>(
        std::move(components), std::move(config), &context.ctx);
    auto result = std::make_unique<InvertedIndexStorage<T>>(
        directory,
        std::move(engine),
        std::make_shared<const std::vector<size_t>>(),
        runtime.value_type,
        runtime.nested,
        effective.mmap,
        0,
        0);
    storage::ThrowIfCancelled(token, "publish Avocet handle");
    co_return result;
}

// Reload only host sidecars; offsets are transient and the bitmaps are charged
// to their own cache cell. The caller has already validated the document count.
folly::coro::Task<std::unique_ptr<InvertedIndexData>>
LoadAvocetData(const storage::PackedIndexFile& file,
               storage::LoadOptions options,
               milvus::OpContext* parent,
               uint64_t count) {
    IndexLoadContext context(parent, 0);
    context.ctx.cancellation_token = folly::cancellation_token_merge(
        context.ctx.cancellation_token,
        co_await folly::coro::co_current_cancellation_token);
    const auto& token = context.ctx.cancellation_token;
    storage::ThrowIfCancelled(token, "load Avocet index");
    options.op_ctx = &context.ctx;
    const auto runtime = ParseRuntimeParams(options.params);
    std::unique_ptr<InvertedIndexData> data;
    {
        auto null_offsets = std::vector<size_t>{};
        if (file.Directory().HasEntry(INDEX_NULL_OFFSET)) {
            const auto bytes =
                file.Directory().At(INDEX_NULL_OFFSET).plaintext_size;
            if (bytes % sizeof(size_t) != 0 ||
                (!runtime.nested && bytes / sizeof(size_t) > count))
                ThrowInfo(DataFormatBroken,
                          "invalid Avocet null-offset byte size");
            null_offsets.resize(bytes / sizeof(size_t));
            co_await ReadAvocetSidecarAsync(
                file, INDEX_NULL_OFFSET, null_offsets.data(), bytes, token);
        }
        data = std::make_unique<InvertedIndexData>(
            count, null_offsets, runtime.value_type, runtime.nested);
    }
    IndexLoadPlan sidecars;
    auto projection = PreparePackedJsonProjectedOpen(families::kInverted,
                                                     file.Directory(),
                                                     file.IndexMeta(),
                                                     options,
                                                     sidecars,
                                                     count);
    for (const auto& entry : sidecars.entries) {
        const auto& target = std::get<storage::MemoryEntryTarget>(entry.target);
        co_await ReadAvocetSidecarAsync(
            file, entry.name, target.data, target.bytes, token);
    }
    data->json_exists = FinishPackedJsonExists(std::move(projection), count);
    storage::ThrowIfCancelled(token, "publish Avocet host data");
    co_return data;
}

// Host cache reloads inspect only the bounded header, never open an engine.
folly::coro::Task<std::unique_ptr<InvertedIndexData>>
LoadAvocetData(const storage::PackedIndexFile& file,
               storage::LoadOptions options,
               milvus::OpContext* parent) {
    IndexLoadContext context(parent, 0);
    context.ctx.cancellation_token = folly::cancellation_token_merge(
        context.ctx.cancellation_token,
        co_await folly::coro::co_current_cancellation_token);
    const auto info =
        co_await InspectNativeMetadata(file, options, &context.ctx);
    co_return co_await LoadAvocetData(
        file, std::move(options), &context.ctx, info.document_count);
}

// Complete loading retained for direct coroutine callers; production caches
// use the same handle/data loaders with independent lifetimes.
template <typename T>
folly::coro::Task<std::unique_ptr<InvertedIndexStorage<T>>>
LoadAvocetStorage(const storage::PackedIndexFile& file,
                  storage::LoadOptions options,
                  milvus::OpContext* parent) {
    auto result = co_await LoadAvocetHandle<T>(file, options, parent);
    auto data =
        co_await LoadAvocetData(file, options, parent, result->data_.count_);
    result->data_ = std::move(*data);
    co_return result;
}

}  // namespace

folly::coro::Task<std::unique_ptr<IndexLoader>>
InvertedIndexLoader::Create(OpenedIndexSource source,
                            storage::LoadOptions options) {
    auto loader = std::unique_ptr<InvertedIndexLoader>(
        new InvertedIndexLoader(std::move(source), std::move(options)));
    (void)DeriveCaps(loader->options_.params);
    const auto version =
        GetValueFromConfig<int64_t>(loader->options_.params,
                                    SCALAR_INDEX_ENGINE_VERSION)
            .value_or(1);
    if (version >= AVOCET_MINIMUM_SCALAR_INDEX_VERSION) {
        const auto* packed = std::get_if<PackedIndexSource>(&*loader->source_);
        if (!packed ||
            !std::holds_alternative<std::shared_ptr<storage::PackedIndexFile>>(
                packed->reader))
            ThrowInfo(DataFormatBroken,
                      "scalar version requires an Avocet packed source");
    }
    if (const auto* legacy =
            std::get_if<LegacyIndexSource>(&*loader->source_)) {
        (void)ReadPersistedEntries(*legacy->source);
        for (const auto* name :
             {INDEX_NULL_OFFSET, INDEX_NON_EXIST_OFFSET_FILE_NAME}) {
            if (!legacy->source->HasEntry(name))
                continue;
            const auto bytes = co_await legacy->source->EntrySizeAsync(
                name, legacy->use_async);
            if (bytes < 0 || bytes > std::numeric_limits<int64_t>::max() -
                                         loader->legacy_sidecar_bytes_) {
                ThrowInfo(DataFormatBroken,
                          "inverted sidecar sizes exceed resource domain");
            }
            loader->legacy_sidecar_bytes_ += bytes;
            if (std::string_view(name) == INDEX_NULL_OFFSET)
                loader->legacy_has_nulls_ = bytes != 0;
        }
    } else if (const auto* packed =
                   std::get_if<PackedIndexSource>(&*loader->source_)) {
        const auto runtime = ParseRuntimeParams(loader->options_.params);
        ValidatePackedNested(
            packed->Metadata(), loader->options_.params, runtime.nested);
    }
    co_return loader;
}

folly::coro::Task<bool>
InvertedIndexLoader::CheckNestedCompatible(const OpenedIndexSource& source,
                                           const Config& params) {
    const bool runtime_nested =
        ReadRequiredNestedParam(params, "inverted loader");
    const auto* packed = std::get_if<PackedIndexSource>(&source);
    co_return IsNestedMetadataCompatible(
        packed != nullptr ? &packed->Metadata() : nullptr,
        params,
        runtime_nested);
}

template <typename T>
IndexPtr
InvertedIndexLoader::LoadTyped(milvus::OpContext* context,
                               const IndexCacheConfig& cache) {
    const auto runtime = ParseRuntimeParams(options_.params);
    std::optional<int64_t> count;
    // Segment row counts do not describe the element domain of nested indexes.
    if (!runtime.nested) {
        const auto rows =
            GetValueFromConfig<int64_t>(options_.params, INDEX_NUM_ROWS_KEY);
        if (rows && *rows > 0)
            count = *rows;
    }
    auto caps = DeriveCaps(options_.params);
    caps.json_paths = false;
    const IndexMetadata metadata{caps,
                                 runtime.nested ? Domain::Element : Domain::Row,
                                 runtime.value_type,
                                 count};
    const auto* legacy = std::get_if<LegacyIndexSource>(&*source_);
    if (legacy) {
        return LoadLegacySplit<T>(context, cache, metadata);
    }
    if (const auto* packed = std::get_if<PackedIndexSource>(&*source_);
        packed &&
        !std::holds_alternative<std::shared_ptr<storage::PackedIndexFile>>(
            packed->reader)) {
        return LoadPackedSplit<T>(context, cache, metadata);
    }
    auto cache_config = cache;
    auto data_config = cache;
    auto native_file = std::get<std::shared_ptr<storage::PackedIndexFile>>(
        std::get<PackedIndexSource>(*source_).reader);
    // Divide the existing host budget: stable handle metadata is resident,
    // while bitmaps and offset scratch belong to the evictable data cell.
    cache_config.meta.support_eviction = false;
    const auto handle_bytes = std::min<int64_t>(
        cache.loaded_usage.memory_bytes,
        kScalarIndexFixedResidentBytes - sizeof(InvertedIndexData));
    cache_config.loaded_usage = {handle_bytes, 0};
    cache_config.loading_overhead = {};
    cache_config.shared_loading_overhead = {};
    data_config.key += ".host";
    data_config.loaded_usage.memory_bytes -= handle_bytes;
    int64_t sidecar_bytes = 0;
    for (const auto* name :
         {INDEX_NULL_OFFSET, INDEX_NON_EXIST_OFFSET_FILE_NAME}) {
        if (native_file->Directory().HasEntry(name))
            sidecar_bytes += std::min<uint64_t>(
                std::max<int64_t>(0, cache.storage_bytes - sidecar_bytes),
                native_file->Directory().At(name).plaintext_size);
    }
    data_config.storage_bytes = sidecar_bytes;
    cache_config.storage_bytes -= sidecar_bytes;
    source_.reset();
    auto load = [file = native_file, options = options_](OpContext* ctx) {
        return LoadAvocetHandle<T>(*file, options, ctx);
    };
    auto slot =
        cachinglayer::Manager::GetInstance()
            .CreateCacheSlot<InvertedIndexStorage<T>>(
                std::make_unique<
                    SingleCellIndexStorageTranslator<InvertedIndexStorage<T>>>(
                    std::move(cache_config), false, std::move(load)),
                context);
    auto load_data = [file = std::move(native_file),
                      options = options_](OpContext* ctx) {
        return LoadAvocetData(*file, options, ctx);
    };
    auto data_slot =
        cachinglayer::Manager::GetInstance().CreateCacheSlot<InvertedIndexData>(
            std::make_unique<
                SingleCellIndexStorageTranslator<InvertedIndexData>>(
                std::move(data_config), false, std::move(load_data)),
            context);
    auto index = std::make_shared<InvertedIndex<T>>(
        std::move(slot), metadata, std::move(data_slot));
    if (auto spec = JsonProjectedSpec(options_.params, count)) {
        return JsonPathIndex::FromStorage(std::move(index), std::move(*spec));
    }
    return index;
}

template <typename T>
IndexPtr
InvertedIndexLoader::LoadLegacySplit(milvus::OpContext* context,
                                     const IndexCacheConfig& cache,
                                     IndexMetadata metadata) {
    using Resource = milvus::tantivy::TantivyReaderResource;
    auto source = std::get<LegacyIndexSource>(std::move(*source_));
    source_.reset();
    auto reader_config = cache;
    auto host_config = cache;
    host_config.key += ".host";
    const auto rows = metadata.count.value_or(0);
    const bool json =
        ReadDataTypeParam(options_.params, "field_type") == DataType::JSON;
    const auto host_bytes = std::min<int64_t>(
        cache.loaded_usage.memory_bytes,
        InvertedHostBytes(
            rows, legacy_has_nulls_ && !metadata.caps.nested, json));
    host_config.loaded_usage = {host_bytes, 0};
    reader_config.loaded_usage.memory_bytes -= host_bytes;
    host_config.storage_bytes =
        std::min(cache.storage_bytes, legacy_sidecar_bytes_);
    reader_config.storage_bytes -= host_config.storage_bytes;

    ShareLegacyIndexScratch(cache, reader_config, host_config);
    auto load_reader = [source, options = options_](OpContext* ctx) mutable {
        return RunLegacyLoad<std::unique_ptr<Resource>>(
            source,
            options,
            [](storage::FileSource& files,
               const storage::LoadOptions& opts,
               bool async) -> folly::coro::Task<std::unique_ptr<Resource>> {
                (void)PrepareJsonProjectedOpen(
                    families::kInverted, files, opts);
                const auto runtime = ParseRuntimeParams(opts.params);
                const auto effective = ResolveLoadOptions(opts);
                const auto entries = ReadPersistedEntries(files);
                auto reader = co_await LoadReaderState(
                    async, files, opts, runtime, entries, effective);
                auto storage = MakeStorage<T>(
                    reader,
                    std::make_shared<const std::vector<size_t>>(),
                    opts);
                auto usage = storage->CellByteSize();
                // Preserve the existing reader accounting, excluding the host object.
                usage.memory_bytes -= sizeof(InvertedIndexData);
                co_return std::make_unique<Resource>(
                    reader.engine->CreateView(), usage);
            },
            ctx);
    };
    auto wrapper = std::make_shared<milvus::tantivy::TantivyIndexWrapper>(
        std::make_unique<SingleCellIndexStorageTranslator<Resource>>(
            std::move(reader_config), source.use_async, std::move(load_reader)),
        context);
    auto row_count = std::make_shared<TantivyRowCount>(wrapper);
    auto estimate_host =
        HostEstimator(row_count,
                      host_config,
                      legacy_has_nulls_ && !metadata.caps.nested,
                      json);
    auto load_host =
        [source, options = options_, row_count](OpContext* ctx) mutable
        -> folly::coro::Task<std::unique_ptr<InvertedIndexData>> {
        // External admission may skip estimation; resolve before the source lock.
        const auto count = co_await row_count->Get(ctx);
        co_return co_await RunLegacyLoad<std::unique_ptr<InvertedIndexData>>(
            source,
            options,
            [count](storage::FileSource& files,
                    const storage::LoadOptions& opts,
                    bool async)
                -> folly::coro::Task<std::unique_ptr<InvertedIndexData>> {
                auto projection =
                    PrepareJsonProjectedOpen(families::kInverted, files, opts);
                const auto runtime = ParseRuntimeParams(opts.params);
                const auto effective = ResolveLoadOptions(opts);
                auto nulls =
                    co_await ReadNullOffsets(async,
                                             opts,
                                             files,
                                             files.HasEntry(INDEX_NULL_OFFSET),
                                             effective.directory_parent,
                                             count,
                                             runtime.nested);
                auto data = std::make_unique<InvertedIndexData>(
                    count, *nulls, runtime.value_type, runtime.nested);
                nulls.reset();
                data->json_exists = co_await LoadJsonExists(
                    async, std::move(projection), files, count);
                co_return data;
            },
            ctx);
    };
    auto host =
        cachinglayer::Manager::GetInstance().CreateCacheSlot<InvertedIndexData>(
            std::make_unique<
                SingleCellIndexStorageTranslator<InvertedIndexData>>(
                std::move(host_config),
                source.use_async,
                std::move(load_host),
                std::move(estimate_host)),
            context);
    auto index =
        std::make_shared<InvertedIndex<T>>(wrapper, std::move(host), metadata);
    if (auto spec = JsonProjectedSpec(options_.params, metadata.count))
        return JsonPathIndex::FromStorage(std::move(index), std::move(*spec));
    return index;
}

// Keep the packed global stream group, dividing its work between the two cells.
template <typename T>
IndexPtr
InvertedIndexLoader::LoadPackedSplit(milvus::OpContext* context,
                                     const IndexCacheConfig& cache,
                                     IndexMetadata metadata) {
    using Resource = milvus::tantivy::TantivyReaderResource;
    auto source = std::get<PackedIndexSource>(std::move(*source_));
    source_.reset();
    const bool async =
        std::holds_alternative<std::shared_ptr<storage::AsyncIndexEntryReader>>(
            source.reader);
    const auto& directory = source.Directory();
    const bool has_null = directory.HasEntry(INDEX_NULL_OFFSET);
    const auto null_bytes =
        has_null ? directory.At(INDEX_NULL_OFFSET).plaintext_size : uint64_t{0};
    auto read_scratch = has_null
                            ? EstimatePackedEntryReadScratch(
                                  directory.At(INDEX_NULL_OFFSET), async, true)
                                  .total_bytes
                            : uint64_t{0};
    const bool json =
        ReadDataTypeParam(options_.params, "field_type") == DataType::JSON;
    const auto non_exist_bytes =
        json && directory.HasEntry(INDEX_NON_EXIST_OFFSET_FILE_NAME)
            ? directory.At(INDEX_NON_EXIST_OFFSET_FILE_NAME).plaintext_size
            : uint64_t{0};
    if (non_exist_bytes != 0)
        read_scratch = SaturatingAdd(
            read_scratch,
            EstimatePackedEntryReadScratch(
                directory.At(INDEX_NON_EXIST_OFFSET_FILE_NAME), async, true)
                .total_bytes);
    auto reader_config = cache;
    auto host_config = cache;
    host_config.key += ".host";
    const auto rows = metadata.count.value_or(0);
    const auto host_bytes = std::min<int64_t>(
        cache.loaded_usage.memory_bytes,
        InvertedHostBytes(rows, has_null && !metadata.caps.nested, json));
    host_config.loaded_usage = {host_bytes, 0};
    reader_config.loaded_usage.memory_bytes -= host_bytes;
    host_config.storage_bytes = std::min<uint64_t>(
        cache.storage_bytes, SaturatingAdd(null_bytes, non_exist_bytes));
    reader_config.storage_bytes -= host_config.storage_bytes;
    host_config.shared_loading_overhead = {
        static_cast<int64_t>(std::min<uint64_t>(
            cache.shared_loading_overhead.memory_bytes, read_scratch)),
        0};
    reader_config.shared_loading_overhead.memory_bytes -=
        host_config.shared_loading_overhead.memory_bytes;
    const auto private_scratch = SaturatingAdd(
        null_bytes,
        read_scratch - host_config.shared_loading_overhead.memory_bytes);
    host_config.loading_overhead = {
        static_cast<int64_t>(std::min<uint64_t>(
            cache.loading_overhead.memory_bytes, private_scratch)),
        0};
    reader_config.loading_overhead.memory_bytes -=
        host_config.loading_overhead.memory_bytes;

    // The whole-cell estimate includes non-exist offsets in resident memory.
    // They survive only through host decoding, so move that allowance to scratch.
    const auto projection_scratch = static_cast<int64_t>(std::min<uint64_t>(
        std::min(reader_config.loaded_usage.memory_bytes,
                 std::numeric_limits<int64_t>::max() -
                     host_config.loading_overhead.memory_bytes),
        non_exist_bytes));
    reader_config.loaded_usage.memory_bytes -= projection_scratch;
    host_config.loading_overhead.memory_bytes += projection_scratch;

    if (metadata.caps.nested) {
        // Nested offsets are parent rows; stage them without an element-count bound.
        // Keep the original file peak, including mmap's sidecar resident allowance.
        auto remaining = null_bytes;
        auto move_file_budget = [&](int64_t& from, int64_t& to) {
            const auto bytes = static_cast<int64_t>(std::min<uint64_t>(
                remaining,
                std::min(from, std::numeric_limits<int64_t>::max() - to)));
            from -= bytes;
            to += bytes;
            remaining -= bytes;
        };
        move_file_budget(reader_config.loading_overhead.file_bytes,
                         host_config.loading_overhead.file_bytes);
        move_file_budget(reader_config.shared_loading_overhead.file_bytes,
                         host_config.shared_loading_overhead.file_bytes);
        move_file_budget(reader_config.loaded_usage.file_bytes,
                         host_config.loading_overhead.file_bytes);
    }

    // Both plans validate the same immutable inventory before allocating targets.
    auto plan = [](const storage::IndexEntryDirectory& entries,
                   const nlohmann::json& meta,
                   const storage::LoadOptions& opts,
                   PackedDirectoryPart part,
                   std::optional<size_t> count) {
        auto state = std::make_shared<PackedInvertedState>();
        IndexLoadPlan result;
        result.load_context = state;
        state->row_count = count;
        state->runtime = ParseRuntimeParams(opts.params);
        state->effective = ResolveLoadOptions(opts);
        if (part == PackedDirectoryPart::Reader) {
            state->projection = PreparePackedJsonProjectedMetadata(
                kFamily, entries, meta, opts);
            state->targets.directory =
                CreateInvertedIndexDirectory(state->effective.directory_parent);
        } else {
            state->projection = PreparePackedJsonProjectedOpen(
                kFamily, entries, meta, opts, result, count);
        }
        if (part == PackedDirectoryPart::Nulls && state->runtime.nested &&
            entries.HasEntry(INDEX_NULL_OFFSET)) {
            state->targets.null_directory =
                CreateInvertedIndexDirectory(state->effective.directory_parent);
        }
        const std::array<std::string_view, 2> reserved{
            INDEX_TYPE, INDEX_NON_EXIST_OFFSET_FILE_NAME};
        PlanPackedDirectory(entries,
                            meta,
                            reserved,
                            false,
                            state->effective.mmap,
                            state->targets,
                            result,
                            state->runtime.nested ? std::nullopt : count,
                            part);
        return result;
    };
    auto load_reader = [source, options = options_, plan](
                           OpContext* ctx) mutable {
        PackedPlanFn reader_plan = [plan](const auto& entries,
                                          const auto& meta,
                                          const auto& opts) {
            return plan(
                entries, meta, opts, PackedDirectoryPart::Reader, std::nullopt);
        };
        PackedFinish<std::unique_ptr<Resource>> finish =
            +[](IndexLoadPlan& targets,
                const storage::LoadOptions& opts,
                bool async) -> folly::coro::Task<std::unique_ptr<Resource>> {
            auto reader =
                co_await FinishPackedReaderState(targets, opts, async);
            auto storage = MakeStorage<T>(
                reader, std::make_shared<const std::vector<size_t>>(), opts);
            auto usage = storage->CellByteSize();
            usage.memory_bytes -= sizeof(InvertedIndexData);
            co_return std::make_unique<Resource>(reader.engine->CreateView(),
                                                 usage);
        };
        return RunPackedIndexLoad<std::unique_ptr<Resource>>(
            source, options, std::move(reader_plan), std::move(finish), ctx);
    };
    auto wrapper = std::make_shared<milvus::tantivy::TantivyIndexWrapper>(
        std::make_unique<SingleCellIndexStorageTranslator<Resource>>(
            std::move(reader_config), async, std::move(load_reader)),
        context);
    auto row_count = std::make_shared<TantivyRowCount>(wrapper);
    auto estimate_host = HostEstimator(
        row_count, host_config, has_null && !metadata.caps.nested, json);
    auto load_host =
        [source, options = options_, plan, row_count](OpContext* ctx) mutable
        -> folly::coro::Task<std::unique_ptr<InvertedIndexData>> {
        const auto count = co_await row_count->Get(ctx);
        PackedPlanFn host_plan = [plan, count](const auto& entries,
                                               const auto& meta,
                                               const auto& opts) {
            return plan(entries, meta, opts, PackedDirectoryPart::Nulls, count);
        };
        PackedFinish<std::unique_ptr<InvertedIndexData>> finish =
            +[](IndexLoadPlan& targets,
                const storage::LoadOptions& opts,
                bool async)
            -> folly::coro::Task<std::unique_ptr<InvertedIndexData>> {
            const auto& state =
                std::any_cast<const std::shared_ptr<PackedInvertedState>&>(
                    targets.load_context);
            const auto count = state->row_count.value();
            std::shared_ptr<const std::vector<size_t>> nulls;
            auto read_nulls = [&] {
                nulls = FinishPackedNullOffsets(
                    state->targets, count, state->runtime.nested);
            };
            if (async && state->targets.null_file) {
                const auto priority = milvus::ResolveLoadPriority(opts.op_ctx);
                co_await storage::RunLocalFileIOAsync(read_nulls, priority);
            } else {
                read_nulls();
            }
            auto data =
                std::make_unique<InvertedIndexData>(count,
                                                    *nulls,
                                                    state->runtime.value_type,
                                                    state->runtime.nested);
            data->json_exists =
                FinishPackedJsonExists(std::move(state->projection), count);
            co_return data;
        };
        co_return co_await RunPackedIndexLoad<
            std::unique_ptr<InvertedIndexData>>(
            source, options, std::move(host_plan), std::move(finish), ctx);
    };
    auto host =
        cachinglayer::Manager::GetInstance().CreateCacheSlot<InvertedIndexData>(
            std::make_unique<
                SingleCellIndexStorageTranslator<InvertedIndexData>>(
                std::move(host_config),
                async,
                std::move(load_host),
                std::move(estimate_host)),
            context);
    auto index =
        std::make_shared<InvertedIndex<T>>(wrapper, std::move(host), metadata);
    if (auto spec = JsonProjectedSpec(options_.params, metadata.count))
        return JsonPathIndex::FromStorage(std::move(index), std::move(*spec));
    return index;
}

template <typename T>
folly::coro::Task<std::unique_ptr<InvertedIndexStorage<T>>>
InvertedIndexLoader::LoadStorage(OpenedIndexSource& source,
                                 const storage::LoadOptions& options,
                                 milvus::OpContext* context) {
    if (auto* packed = std::get_if<PackedIndexSource>(&source)) {
        if (const auto* native =
                std::get_if<std::shared_ptr<storage::PackedIndexFile>>(
                    &packed->reader)) {
            return LoadAvocetStorage<T>(**native, options, context);
        }
        return RunPackedIndexLoad<std::unique_ptr<InvertedIndexStorage<T>>>(
            *packed, options, &PlanPacked, &FinishPackedStorage<T>, context);
    }
    return RunLegacyLoad<std::unique_ptr<InvertedIndexStorage<T>>>(
        std::get<LegacyIndexSource>(source),
        options,
        [](storage::FileSource& files,
           const storage::LoadOptions& opts,
           bool use_async)
            -> folly::coro::Task<std::unique_ptr<InvertedIndexStorage<T>>> {
            auto projection =
                PrepareJsonProjectedOpen(families::kInverted, files, opts);
            const auto params = ParseRuntimeParams(opts.params);
            // Preserve option validation before inspecting the artifact inventory.
            const auto effective = ResolveLoadOptions(opts);
            const auto entries = ReadPersistedEntries(files);
            std::unique_ptr<InvertedIndexStorage<T>> storage;
            {
                auto reader = co_await LoadReaderState(
                    use_async, files, opts, params, entries, effective);
                auto null_offsets = co_await ReadNullOffsets(
                    use_async,
                    opts,
                    files,
                    entries.has_null,
                    effective.directory_parent,
                    static_cast<size_t>(reader.engine->count()),
                    params.nested);
                storage = MakeStorage<T>(reader, std::move(null_offsets), opts);
            }
            storage->data_.json_exists = co_await LoadJsonExists(
                use_async, std::move(projection), files, storage->data_.count_);
            co_return storage;
        },
        context);
}

// Direct storage-loading tests still exercise these compatibility paths.
template folly::coro::Task<std::unique_ptr<InvertedIndexStorage<int64_t>>>
InvertedIndexLoader::LoadStorage<int64_t>(OpenedIndexSource&,
                                          const storage::LoadOptions&,
                                          milvus::OpContext*);
template folly::coro::Task<std::unique_ptr<InvertedIndexStorage<double>>>
InvertedIndexLoader::LoadStorage<double>(OpenedIndexSource&,
                                         const storage::LoadOptions&,
                                         milvus::OpContext*);

IndexPtr
InvertedIndexLoader::Load(milvus::OpContext* context,
                          const IndexCacheConfig& cache) {
    AssertInfo(source_.has_value(),
               "cached inverted construction consumed this loader");
    return DispatchInvertedType<IndexPtr>(
        ParseRuntimeParams(options_.params).value_type,
        [&]<typename T>() { return LoadTyped<T>(context, cache); });
}

ReaderCaps
InvertedIndexLoader::DeriveCaps(const Config& index_meta) {
    const auto params = ParseRuntimeParams(index_meta);
    return DeriveJsonProjectedCaps(
        families::kInverted,
        index_meta,
        ReaderCaps{
            .predicate = true,
            .pattern_match = IsStringDataType(params.value_type),
            .nested = params.nested,
            .exact = !params.nested,
        });
}

IndexLoadPlan
InvertedIndexLoader::PlanPacked(const storage::IndexEntryDirectory& directory,
                                const nlohmann::json& metadata,
                                const storage::LoadOptions& opts) {
    auto state = std::make_shared<PackedInvertedState>();
    IndexLoadPlan plan;
    plan.load_context = state;
    state->runtime = ParseRuntimeParams(opts.params);
    ValidatePackedNested(metadata, opts.params, state->runtime.nested);
    state->effective = ResolveLoadOptions(opts);
    state->projection = PreparePackedJsonProjectedOpen(
        kFamily, directory, metadata, opts, plan);
    state->targets.directory =
        CreateInvertedIndexDirectory(state->effective.directory_parent);
    const std::array<std::string_view, 2> reserved{
        INDEX_TYPE, INDEX_NON_EXIST_OFFSET_FILE_NAME};
    PlanPackedDirectory(directory,
                        metadata,
                        reserved,
                        false,
                        state->effective.mmap,
                        state->targets,
                        plan);
    return plan;
}

namespace {

const bool kInvertedLoaderRegistered = [] {
    LoaderRegistry::Instance().Register<InvertedIndexLoader>();
    return true;
}();

}  // namespace

}  // namespace milvus::index
