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
#include "common/OpContext.h"
#include "index/scalar/ngram/NgramIndexLoader.h"
#include "index/PackedIndexLoad.h"
#include "index/LegacyIndexLoad.h"
#include "index/SingleCellIndexStorageTranslator.h"
#include "index/TantivyCacheUtils.h"
#include "index/PackedIndexLoad-inl.h"
#include "index/LegacyIndexLoad-inl.h"
#include "common/Utils.h"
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
#include "index/IndexLoadContext.h"
#include "index/LoadResource.h"
#include "index/scalar/AvocetArtifact.h"
#include "storage/EntryStreamUtils.h"
#include "index/scalar/PackedDirectoryLoad.h"
#include <array>
#include "index/scalar/ngram/NgramIndexParams.h"
#include "common/Consts.h"
#include "common/EasyAssert.h"
#include "storage/ThreadPools.h"
#include "storage/artifact/FileSourceUtils.h"
#include "storage/artifact/LocalDirectory.h"
#include "storage/artifact/LocalFileUtils.h"
#include "common/Slice.h"
#include "index/Families.h"
#include "index/Meta.h"
#include "index/Utils.h"
#include "index/contracts/Registry.h"
#include "index/scalar/json/JsonProjectedIndexLoad.h"
#include "index/scalar/ngram/NgramIndexArtifact.h"
#include "index/scalar/ngram/NgramIndexReader.h"
#include "nlohmann/json.hpp"
#include "tantivy-wrapper.h"

namespace milvus::index {
namespace {

using ngram_params::ParseJsonPath;
using ngram_params::ParseString;
using ngram_params::ParseUnsigned;
using ngram_params::Upper;

constexpr std::string_view kAvgRowSizeEntry = "ngram_avg_row_size";
constexpr size_t kDefaultAvgRowSize = 5000;

// Reject element-domain input because NGRAM readers expose row coordinates.
void
ValidateRowDomain(const Config& params) {
    if (ReadNestedConfigParam(params, "NGRAM").value_or(false)) {
        ThrowInfo(DataTypeInvalid,
                  "NGRAM supports only the row coordinate domain");
    }
}

/**
 * @brief Normalized runtime field semantics used to interpret persisted data.
 */
struct RuntimeParams {
    DataType value_type{DataType::VARCHAR};
    uintptr_t min_gram{0};
    uintptr_t max_gram{0};
};

// Validate string/JSON-cast semantics and the resolved gram bounds.
RuntimeParams
ParseRuntimeParams(const Config& params) {
    if (!params.is_object()) {
        ThrowInfo(DataTypeInvalid, "NGRAM load parameters must be an object");
    }
    ValidateRowDomain(params);

    const auto path = ParseJsonPath(params);
    RuntimeParams result;
    const auto field_type =
        ReadDataTypeParam(params, "field_type")
            .value_or(path.has_value() ? DataType::JSON : DataType::VARCHAR);
    const auto configured_value_type =
        ReadDataTypeParam(params, "value_type")
            .value_or(field_type == DataType::JSON ? DataType::VARCHAR
                                                   : field_type);
    if (!IsStringDataType(configured_value_type)) {
        ThrowInfo(DataTypeInvalid,
                  "NGRAM value_type must be STRING, VARCHAR, or TEXT");
    }
    if (field_type == DataType::JSON) {
        if (!path.has_value()) {
            ThrowInfo(DataTypeInvalid, "JSON NGRAM requires json_path");
        }
        if (Upper(ParseString(params, JSON_CAST_TYPE)) != "VARCHAR") {
            ThrowInfo(DataTypeInvalid,
                      "JSON NGRAM requires VARCHAR json_cast_type");
        }
        result.value_type = DataType::VARCHAR;
    } else {
        if (!IsStringDataType(field_type)) {
            ThrowInfo(
                DataTypeInvalid,
                "NGRAM field_type must be STRING, VARCHAR, TEXT, or JSON");
        }
        if (path.has_value() && !path->empty()) {
            ThrowInfo(DataTypeInvalid,
                      "scalar NGRAM must not carry a JSON path");
        }
        result.value_type = configured_value_type;
    }

    const auto min_gram = ParseUnsigned(params, MIN_GRAM, 0, true);
    const auto max_gram = ParseUnsigned(params, MAX_GRAM, 0, true);
    if (min_gram == 0 || max_gram == 0 || min_gram > max_gram ||
        min_gram > std::numeric_limits<uintptr_t>::max() ||
        max_gram > std::numeric_limits<uintptr_t>::max()) {
        ThrowInfo(DataTypeInvalid,
                  "invalid NGRAM range min_gram={} max_gram={}",
                  min_gram,
                  max_gram);
    }
    result.min_gram = static_cast<uintptr_t>(min_gram);
    result.max_gram = static_cast<uintptr_t>(max_gram);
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
        result.directory_parent = ParseString(opts.params, MMAP_FILE_PATH);
    }
    if (result.directory_parent.find('\0') != std::string::npos) {
        ThrowInfo(DataTypeInvalid,
                  "NGRAM staging directory must not contain NUL");
    }
    return result;
}

/**
 * @brief Validated legacy inventory separating engine files from null sidecars.
 */
struct PersistedEntries {
    std::vector<std::string> engine_files;
    bool has_null{false};
    bool has_avg{false};
};

// Validate logical entry names and separate engine files from sidecars; no
// payload I/O.
PersistedEntries
ReadPersistedEntries(storage::FileSource& source) {
    PersistedEntries result;

    result.has_null = source.HasEntry(INDEX_NULL_OFFSET);
    result.has_avg = source.HasEntry(kAvgRowSizeEntry);
    std::set<std::string> unique;
    for (const auto& name : source.EntryNames()) {
        storage::ValidateArtifactEntryName(name, "NGRAM index");
        if (name == INDEX_NULL_OFFSET || name == kAvgRowSizeEntry ||
            name == INDEX_TYPE || name == INDEX_NON_EXIST_OFFSET_FILE_NAME ||
            name == INDEX_FILE_SLICE_META) {
            continue;
        }
        if (!unique.insert(name).second) {
            ThrowInfo(
                DataFormatBroken, "duplicate NGRAM engine entry {}", name);
        }
        result.engine_files.push_back(name);
    }

    if (result.engine_files.empty()) {
        ThrowInfo(DataFormatBroken, "NGRAM artifact has no engine files");
    }
    return result;
}

using storage::LocalEntryGuard;

using storage::FileDescriptorGuard;

// Stage the null sidecar and validate its byte count before allocating the
// offset vector.
folly::coro::Task<std::shared_ptr<const std::vector<size_t>>>
ReadNullOffsets(bool use_async,
                const storage::LoadOptions& opts,
                storage::FileSource& source,
                bool has_null,
                const std::string& staging_parent,
                size_t count) {
    const auto priority = milvus::ResolveLoadPriority(opts.op_ctx);
    auto run_io =
        [&]() -> folly::coro::Task<std::shared_ptr<const std::vector<size_t>>> {
        if (!has_null) {
            co_return std::make_shared<const std::vector<size_t>>();
        }

        // The sidecar uses a separate owned child so it can never be enumerated
        // as a Tantivy file by the publishable engine directory.
        auto staging = CreateNgramIndexDirectory(staging_parent);
        auto path = (std::filesystem::path(staging->Path()) / INDEX_NULL_OFFSET)
                        .string();
        LocalEntryGuard local(std::move(path));
        co_await source.ReadEntryToLocalFileAsync(
            INDEX_NULL_OFFSET, local.Path(), use_async);
        const auto bytes = storage::LocalFileSize(
            local.Path(), "failed to determine NGRAM entry size for");

        if (bytes == 0 || bytes % sizeof(size_t) != 0) {
            ThrowInfo(DataFormatBroken,
                      "invalid NGRAM null-offset byte size {}",
                      bytes);
        }
        const auto offset_count = bytes / sizeof(size_t);
        if (offset_count > count) {
            ThrowInfo(DataFormatBroken,
                      "NGRAM null-offset count {} exceeds row count {}",
                      offset_count,
                      count);
        }

        std::vector<size_t> result(offset_count);
        const auto fd = ::open(local.Path().c_str(), O_RDONLY | O_CLOEXEC);
        if (fd == -1) {
            ThrowInfo(FileOpenFailed,
                      "failed to open NGRAM staging file {}: {}",
                      local.Path(),
                      std::strerror(errno));
        }
        FileDescriptorGuard descriptor(fd);
        storage::ReadAll(descriptor.Get(),
                         result.data(),
                         bytes,
                         local.Path(),
                         "NGRAM staging file");
        descriptor.CloseChecked(local.Path(), "NGRAM staging file");
        local.RemoveChecked("NGRAM staging file");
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

// Read the native-size_t sidecar, using the historical default when it is
// absent.
folly::coro::Task<size_t>
ReadAvgRowSize(bool use_async, storage::FileSource& source, bool has_avg) {
    if (!has_avg) {
        co_return kDefaultAvgRowSize;
    }
    const auto bytes =
        co_await source.ReadEntryAsync(kAvgRowSizeEntry, use_async);
    if (bytes.size() != sizeof(size_t)) {
        ThrowInfo(DataFormatBroken,
                  "invalid NGRAM average-row-size byte size {}",
                  bytes.size());
    }
    size_t result = 0;
    std::memcpy(&result, bytes.data(), sizeof(result));
    co_return result;
}

// Account for retained payload bytes with overflow checks, using local file
// sizes.
size_t
MaterializedBytes(const std::vector<std::string>& paths,
                  bool ram_payload_only) {
    size_t total = 0;
    for (const auto& path : paths) {
        // Tantivy's in-RAM open copies every regular file except *.lock.
        if (ram_payload_only && std::string_view(path).ends_with(".lock")) {
            continue;
        }
        std::error_code error;
        const auto bytes = std::filesystem::file_size(path, error);
        if (error) {
            ThrowInfo(FileReadFailed,
                      "failed to inspect NGRAM entry {}: {}",
                      path,
                      error.message());
        }
        if (bytes > std::numeric_limits<size_t>::max() - total) {
            ThrowInfo(DataFormatBroken,
                      "NGRAM artifact byte size overflows size_t");
        }
        total += static_cast<size_t>(bytes);
    }
    return total;
}

/** @brief Per-load Tantivy engine, sidecars and directory retained until reader creation. */
struct NgramLoadState {
    // Declaration order makes the engine release before its backing directory.
    std::shared_ptr<storage::LocalDirectory> directory;
    std::shared_ptr<milvus::tantivy::TantivyIndexWrapper> engine;
    std::shared_ptr<const std::vector<size_t>> null_offsets;
    RuntimeParams params;
    size_t avg_row_size{0};
    bool mmap{false};
    size_t engine_bytes{0};
};

// Open staged Tantivy files and collect gram, null and resource state for
// reader creation.
folly::coro::Task<NgramLoadState>
LoadState(bool use_async,
          storage::FileSource& source,
          const storage::LoadOptions& opts,
          RuntimeParams params,
          bool include_host = true) {
    const auto priority = milvus::ResolveLoadPriority(opts.op_ctx);
    const auto effective = ResolveLoadOptions(opts);
    const auto entries = ReadPersistedEntries(source);
    const auto avg_row_size =
        include_host
            ? (co_await ReadAvgRowSize(use_async, source, entries.has_avg))
            : kDefaultAvgRowSize;

    // Keep local owners intact until the state has acquired its own shared
    // references. On every exception the engine is released before directory.
    std::shared_ptr<storage::LocalDirectory> directory;
    {
        auto local_io = [&] {
            directory = CreateNgramIndexDirectory(effective.directory_parent);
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
                  "NGRAM source materialized {} of {} engine entries",
                  paths.size(),
                  entries.engine_files.size());
    }
    for (size_t i = 0; i < paths.size(); ++i) {
        if (std::filesystem::path(paths[i]).filename().string() !=
            entries.engine_files[i]) {
            ThrowInfo(DataFormatBroken,
                      "NGRAM source materialized entry {} as {}",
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
                ThrowInfo(DataFormatBroken,
                          "materialized NGRAM artifact is not a Tantivy index");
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

    auto null_offsets =
        include_host
            ? (co_await ReadNullOffsets(use_async,
                                        opts,
                                        source,
                                        entries.has_null,
                                        effective.directory_parent,
                                        static_cast<size_t>(engine->count())))
            : std::make_shared<const std::vector<size_t>>();

    NgramLoadState result;
    result.directory = directory;
    result.engine = engine;
    result.null_offsets = std::move(null_offsets);
    result.params = std::move(params);
    result.avg_row_size = avg_row_size;
    result.mmap = effective.mmap;
    result.engine_bytes = engine_bytes;
    co_return result;
}

// Share initialized state with the reader; retain the directory only for
// file-backed use.
std::unique_ptr<NgramIndexStorage>
MakeStorage(const NgramLoadState& state, const storage::LoadOptions& opts) {
    AssertInfo(state.directory != nullptr,
               "NGRAM load state requires a directory owner");
    AssertInfo(state.engine != nullptr, "NGRAM load state requires an engine");
    AssertInfo(state.null_offsets != nullptr,
               "NGRAM load state requires immutable null offsets");
    auto storage = std::make_unique<NgramIndexStorage>(
        state.mmap ? state.directory : nullptr,
        state.engine,
        state.null_offsets,
        state.params.value_type,
        state.params.min_gram,
        state.params.max_gram,
        state.avg_row_size,
        state.mmap,
        state.engine_bytes);
    const auto rows =
        GetValueFromConfig<int64_t>(opts.params, INDEX_NUM_ROWS_KEY);
    if (rows && *rows > 0 && *rows != storage->data_.count_) {
        ThrowInfo(DataFormatBroken,
                  "ngram index count {} disagrees with metadata count {}",
                  storage->data_.count_,
                  *rows);
    }
    return storage;
}

// Persisted numeric metadata must not rely on JSON's coercing conversions.
size_t
ReadNativeSize(const Config& metadata, std::string_view key) {
    const auto value = metadata.find(key);
    if (value == metadata.end() || !value->is_number_integer() ||
        (!value->is_number_unsigned() && value->get<int64_t>() < 0) ||
        value->get<uint64_t>() > std::numeric_limits<size_t>::max()) {
        ThrowInfo(DataFormatBroken, "invalid native NGRAM metadata {}", key);
    }
    return value->get<size_t>();
}

// Resolve bounds before constructing the lazy Reader, whose capability checks
// must use the same gram vocabulary as the persisted engine.
void
ApplyNativeBounds(const Config& metadata, Config& params) {
    const auto min = ReadNativeSize(metadata, MIN_GRAM);
    const auto max = ReadNativeSize(metadata, MAX_GRAM);
    if (min == 0 || min > max || max > std::numeric_limits<uintptr_t>::max()) {
        ThrowInfo(DataFormatBroken, "invalid native NGRAM gram bounds");
    }
    for (const auto& [key, value] :
         {std::pair{MIN_GRAM, min}, std::pair{MAX_GRAM, max}}) {
        if (params.contains(key) &&
            ParseUnsigned(params, key, 0, true) != value) {
            ThrowInfo(DataFormatBroken,
                      "native NGRAM {} disagrees with load parameters",
                      key);
        }
        params[key] = value;
    }
    (void)ReadNativeSize(metadata, kAvgRowSizeEntry);
    if (ParseUnsigned(params, TANTIVY_INDEX_VERSION, 0, false) != 0) {
        ThrowInfo(DataFormatBroken,
                  "native NGRAM conflicts with Tantivy version");
    }
}

// Reloading host sidecars validates only the bounded component header.
folly::coro::Task<avocet::InvertedIndexInfo>
InspectNativeNgram(const storage::PackedIndexFile& file,
                   const storage::LoadOptions& options,
                   OpContext* context) {
    auto components = OpenAvocetComponents(
        file,
        GetValueFromConfig<int64_t>(options.params, SCALAR_INDEX_ENGINE_VERSION)
            .value_or(2));
    if (components.positions) {
        ThrowInfo(DataFormatBroken, "native NGRAM must not contain positions");
    }
    const auto info =
        co_await avocet::InspectInvertedIndexAsync(components, context);
    if (info.document_count > std::numeric_limits<uint32_t>::max()) {
        ThrowInfo(DataFormatBroken, "native NGRAM count exceeds uint32 domain");
    }
    ValidateAvocetBackendOptions(options.params);
    avocet::ValidateInvertedIndexBackend<avocet::Utf8>(
        info, AvocetProperties(options.params));
    const auto rows =
        GetValueFromConfig<int64_t>(options.params, INDEX_NUM_ROWS_KEY);
    if (rows && *rows > 0 && *rows != info.document_count) {
        ThrowInfo(DataFormatBroken,
                  "NGRAM count {} disagrees with metadata count {}",
                  info.document_count,
                  *rows);
    }
    co_return info;
}

folly::coro::Task<std::unique_ptr<NgramIndexData>>
LoadNativeNgramData(const storage::PackedIndexFile& file,
                    storage::LoadOptions options,
                    OpContext* parent) {
    IndexLoadContext context(parent, 0);
    context.ctx.cancellation_token = folly::cancellation_token_merge(
        context.ctx.cancellation_token,
        co_await folly::coro::co_current_cancellation_token);
    const auto& token = context.ctx.cancellation_token;
    storage::ThrowIfCancelled(token, "load native NGRAM");
    options.op_ctx = &context.ctx;
    const auto runtime = ParseRuntimeParams(options.params);
    const auto info = co_await InspectNativeNgram(file, options, &context.ctx);
    std::unique_ptr<NgramIndexData> data;
    {
        std::vector<size_t> nulls;
        if (file.Directory().HasEntry(INDEX_NULL_OFFSET)) {
            const auto bytes =
                file.Directory().At(INDEX_NULL_OFFSET).plaintext_size;
            if (bytes == 0 || bytes % sizeof(size_t) != 0 ||
                bytes / sizeof(size_t) > info.document_count) {
                ThrowInfo(DataFormatBroken,
                          "invalid native NGRAM null-offset size");
            }
            nulls.resize(bytes / sizeof(size_t));
            co_await ReadAvocetSidecarAsync(
                file, INDEX_NULL_OFFSET, nulls.data(), bytes, token);
        }
        data = std::make_unique<NgramIndexData>(
            static_cast<uint32_t>(info.document_count),
            nulls,
            runtime.value_type,
            runtime.min_gram,
            runtime.max_gram,
            ReadNativeSize(file.IndexMeta(), kAvgRowSizeEntry));
    }
    IndexLoadPlan sidecars;
    auto projection = PreparePackedJsonProjectedOpen(families::kNgram,
                                                     file.Directory(),
                                                     file.IndexMeta(),
                                                     options,
                                                     sidecars,
                                                     info.document_count);
    for (const auto& entry : sidecars.entries) {
        const auto& target = std::get<storage::MemoryEntryTarget>(entry.target);
        co_await ReadAvocetSidecarAsync(
            file, entry.name, target.data, target.bytes, token);
    }
    data->json_exists =
        FinishPackedJsonExists(std::move(projection), info.document_count);
    storage::ThrowIfCancelled(token, "publish native NGRAM data");
    co_return data;
}

folly::coro::Task<std::unique_ptr<NgramIndexStorage>>
LoadNativeNgramHandle(const storage::PackedIndexFile& file,
                      storage::LoadOptions options,
                      OpContext* parent) {
    IndexLoadContext context(parent, 0);
    context.ctx.cancellation_token = folly::cancellation_token_merge(
        context.ctx.cancellation_token,
        co_await folly::coro::co_current_cancellation_token);
    const auto& token = context.ctx.cancellation_token;
    storage::ThrowIfCancelled(token, "load native NGRAM");
    options.op_ctx = &context.ctx;
    const auto runtime = ParseRuntimeParams(options.params);
    (void)co_await InspectNativeNgram(file, options, &context.ctx);
    auto components = OpenAvocetComponents(
        file,
        GetValueFromConfig<int64_t>(options.params, SCALAR_INDEX_ENGINE_VERSION)
            .value_or(2));
    const auto effective = ResolveLoadOptions(options);
    std::shared_ptr<storage::LocalDirectory> directory;
    avocet::LoadConfig config;
    ValidateAvocetBackendOptions(options.params);
    config.options = AvocetProperties(options.params);
    config.local_file_io = MakeAvocetLocalFileIO(&context.ctx);
    if (effective.mmap) {
        directory = CreateNgramIndexDirectory(effective.directory_parent);
        config.backing = avocet::CacheBacking::LocalFile;
        config.local_directory = directory->Path();
    }
    auto engine = co_await avocet::OpenInvertedIndexAsync<avocet::Utf8>(
        std::move(components), std::move(config), &context.ctx);
    auto storage = std::make_unique<NgramIndexStorage>(
        std::move(directory),
        std::move(engine),
        std::make_shared<const std::vector<size_t>>(),
        runtime.value_type,
        runtime.min_gram,
        runtime.max_gram,
        ReadNativeSize(file.IndexMeta(), kAvgRowSizeEntry),
        effective.mmap,
        0);
    storage::ThrowIfCancelled(token, "publish native NGRAM");
    co_return storage;
}

// Uncached loading composes the same independently loadable resources.
folly::coro::Task<std::unique_ptr<NgramIndexStorage>>
LoadNativeNgram(const storage::PackedIndexFile& file,
                storage::LoadOptions options,
                OpContext* parent) {
    auto storage = co_await LoadNativeNgramHandle(file, options, parent);
    auto data = co_await LoadNativeNgramData(file, options, parent);
    AssertInfo(data->count_ == storage->data_.count_,
               "NGRAM host count disagrees with initialized index");
    storage->data_ = std::move(*data);
    co_return storage;
}

/**
 * @brief Per-load payload owners and decoding state, retained by IndexLoadPlan.
 */
struct PackedNgramState {
    std::optional<size_t> row_count;
    PackedDirectoryTargets targets;
    RuntimeParams runtime;
    EffectiveLoadOptions effective;
    JsonProjectedOpenPlan projection;
    std::shared_ptr<size_t> avg_row_size;
};

IndexLoadPlan
PlanPackedNgram(const storage::IndexEntryDirectory& directory,
                const nlohmann::json& metadata,
                const storage::LoadOptions& opts,
                PackedDirectoryPart part,
                std::optional<size_t> count) {
    auto state = std::make_shared<PackedNgramState>();
    IndexLoadPlan plan;
    plan.load_context = state;
    state->row_count = count;
    state->runtime = ParseRuntimeParams(opts.params);
    state->effective = ResolveLoadOptions(opts);
    state->projection =
        part == PackedDirectoryPart::Reader
            ? PreparePackedJsonProjectedMetadata(
                  families::kNgram, directory, metadata, opts)
            : PreparePackedJsonProjectedOpen(
                  families::kNgram, directory, metadata, opts, plan, count);
    if (part != PackedDirectoryPart::Nulls)
        state->targets.directory =
            CreateNgramIndexDirectory(state->effective.directory_parent);
    const std::array<std::string_view, 3> reserved{
        INDEX_TYPE, INDEX_NON_EXIST_OFFSET_FILE_NAME, kAvgRowSizeEntry};
    PlanPackedDirectory(directory,
                        metadata,
                        reserved,
                        false,
                        state->effective.mmap,
                        state->targets,
                        plan,
                        count,
                        part);
    if (!directory.HasEntry(kAvgRowSizeEntry) ||
        directory.At(kAvgRowSizeEntry).plaintext_size != sizeof(size_t)) {
        ThrowInfo(DataFormatBroken,
                  "invalid or missing NGRAM average-row-size entry");
    }
    if (part == PackedDirectoryPart::Reader)
        return plan;
    state->avg_row_size = std::make_shared<size_t>(0);
    plan.entries.push_back(
        {std::string(kAvgRowSizeEntry),
         storage::MemoryEntryTarget{
             state->avg_row_size,
             reinterpret_cast<uint8_t*>(state->avg_row_size.get()),
             sizeof(size_t)}});
    return plan;
}

folly::coro::Task<std::unique_ptr<NgramIndexStorage>>
FinishPackedNgramStorage(IndexLoadPlan& plan,
                         const storage::LoadOptions& opts,
                         bool use_async,
                         bool include_host) {
    const auto& state = std::any_cast<const std::shared_ptr<PackedNgramState>&>(
        plan.load_context);
    AssertInfo(state != nullptr, "Ngram packed load context is null");
    const auto& directory = state->targets.directory;
    const auto priority = milvus::ResolveLoadPriority(opts.op_ctx);
    std::shared_ptr<milvus::tantivy::TantivyIndexWrapper> engine;
    size_t materialized_bytes = 0;
    auto local_io = [&] {
        if (!tantivy_index_exist(directory->Path().c_str())) {
            ThrowInfo(DataFormatBroken,
                      "materialized Ngram artifact is not a Tantivy index");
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
    auto null_offsets =
        include_host ? FinishPackedNullOffsets(
                           state->targets, static_cast<size_t>(engine->count()))
                     : std::make_shared<const std::vector<size_t>>();
    NgramLoadState loaded;
    loaded.directory = directory;
    loaded.engine = engine;
    loaded.null_offsets = null_offsets;
    loaded.params = state->runtime;
    loaded.mmap = state->effective.mmap;
    loaded.engine_bytes = materialized_bytes;
    loaded.avg_row_size =
        include_host ? *state->avg_row_size : kDefaultAvgRowSize;
    auto storage = MakeStorage(loaded, opts);
    if (include_host)
        storage->data_.json_exists = FinishPackedJsonExists(
            std::move(state->projection), storage->data_.count_);
    co_return storage;
}

std::unique_ptr<tantivy::TantivyReaderResource>
MakeNgramReaderResource(std::unique_ptr<NgramIndexStorage> storage) {
    auto usage = storage->CellByteSize();
    usage.memory_bytes -= sizeof(NgramIndexData);
    auto& reader = std::get<std::shared_ptr<tantivy::TantivyIndexWrapper>>(
        storage->engine_);
    return std::make_unique<tantivy::TantivyReaderResource>(
        reader->CreateView(), usage);
}

}  // namespace

folly::coro::Task<std::unique_ptr<IndexLoader>>
NgramIndexLoader::Create(OpenedIndexSource source,
                         storage::LoadOptions options) {
    auto loader = std::unique_ptr<NgramIndexLoader>(
        new NgramIndexLoader(std::move(source), std::move(options)));
    const auto version =
        GetValueFromConfig<int64_t>(loader->options_.params,
                                    SCALAR_INDEX_ENGINE_VERSION)
            .value_or(2);
    const auto* packed = std::get_if<PackedIndexSource>(&*loader->source_);
    const auto* native =
        packed ? std::get_if<std::shared_ptr<storage::PackedIndexFile>>(
                     &packed->reader)
               : nullptr;
    if (native) {
        ApplyNativeBounds((*native)->IndexMeta(), loader->options_.params);
    } else if (version >= AVOCET_MINIMUM_SCALAR_INDEX_VERSION) {
        ThrowInfo(DataFormatBroken,
                  "native NGRAM version requires an Avocet packed source");
    }
    (void)DeriveCaps(loader->options_.params);
    if (const auto* legacy =
            std::get_if<LegacyIndexSource>(&*loader->source_)) {
        (void)ReadPersistedEntries(*legacy->source);
        for (const auto name :
             std::array<std::string_view, 3>{INDEX_NULL_OFFSET,
                                             INDEX_NON_EXIST_OFFSET_FILE_NAME,
                                             kAvgRowSizeEntry}) {
            if (!legacy->source->HasEntry(name))
                continue;
            const auto bytes = co_await legacy->source->EntrySizeAsync(
                name, legacy->use_async);
            if (bytes < 0 || bytes > std::numeric_limits<int64_t>::max() -
                                         loader->legacy_sidecar_bytes_)
                ThrowInfo(DataFormatBroken,
                          "NGRAM sidecar sizes exceed resource domain");
            loader->legacy_sidecar_bytes_ += bytes;
            if (std::string_view(name) == INDEX_NULL_OFFSET)
                loader->legacy_has_nulls_ = bytes != 0;
        }
    }
    co_return loader;
}

IndexPtr
NgramIndexLoader::Load(milvus::OpContext* context,
                       const IndexCacheConfig& cache) {
    AssertInfo(source_.has_value(),
               "cached ngram construction consumed this loader");
    std::optional<int64_t> count;
    const auto rows =
        GetValueFromConfig<int64_t>(options_.params, INDEX_NUM_ROWS_KEY);
    if (rows && *rows > 0)
        count = *rows;
    const auto runtime = ParseRuntimeParams(options_.params);
    auto caps = DeriveCaps(options_.params);
    caps.json_paths = false;
    const IndexMetadata metadata{caps, Domain::Row, runtime.value_type, count};
    std::shared_ptr<storage::PackedIndexFile> native_file;
    if (const auto* packed = std::get_if<PackedIndexSource>(&*source_)) {
        if (const auto* native =
                std::get_if<std::shared_ptr<storage::PackedIndexFile>>(
                    &packed->reader))
            native_file = *native;
    }
    if (!native_file)
        return LoadTantivy(context, cache, metadata);
    auto cache_config = cache;
    auto data_config = cache;
    // Divide the existing host budget: stable handle metadata is resident,
    // while bitmaps and offset scratch belong to the evictable data cell.
    cache_config.meta.support_eviction = false;
    const auto handle_bytes = std::min<int64_t>(
        cache.loaded_usage.memory_bytes,
        kScalarIndexFixedResidentBytes - sizeof(NgramIndexData));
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
        return LoadNativeNgramHandle(*file, options, ctx);
    };
    auto slot =
        cachinglayer::Manager::GetInstance().CreateCacheSlot<NgramIndexStorage>(
            std::make_unique<
                SingleCellIndexStorageTranslator<NgramIndexStorage>>(
                std::move(cache_config), false, std::move(load)),
            context);
    auto load_data = [file = std::move(native_file),
                      options = options_](OpContext* ctx) {
        return LoadNativeNgramData(*file, options, ctx);
    };
    auto data_slot =
        cachinglayer::Manager::GetInstance().CreateCacheSlot<NgramIndexData>(
            std::make_unique<SingleCellIndexStorageTranslator<NgramIndexData>>(
                std::move(data_config), false, std::move(load_data)),
            context);
    auto index = std::make_shared<NgramIndex>(std::move(slot),
                                              metadata,
                                              runtime.min_gram,
                                              runtime.max_gram,
                                              std::move(data_slot));
    if (auto spec = JsonProjectedSpec(options_.params, count)) {
        return JsonPathIndex::FromStorage(std::move(index), std::move(*spec));
    }
    return index;
}

IndexPtr
NgramIndexLoader::LoadTantivy(milvus::OpContext* context,
                              const IndexCacheConfig& cache,
                              IndexMetadata metadata) {
    using Resource = tantivy::TantivyReaderResource;
    auto source = std::move(*source_);
    source_.reset();
    const auto* legacy = std::get_if<LegacyIndexSource>(&source);
    const auto* packed = std::get_if<PackedIndexSource>(&source);
    const bool async =
        legacy ? legacy->use_async
               : std::holds_alternative<
                     std::shared_ptr<storage::AsyncIndexEntryReader>>(
                     packed->reader);
    const bool json =
        JsonProjectedSpec(options_.params, metadata.count).has_value();
    const auto entry_bytes = [&](std::string_view name) -> uint64_t {
        return packed && packed->Directory().HasEntry(name)
                   ? packed->Directory().At(name).plaintext_size
                   : 0;
    };
    const bool nullable =
        legacy ? legacy_has_nulls_ : entry_bytes(INDEX_NULL_OFFSET) != 0;
    auto host_bytes = [nullable, json](int64_t count) -> int64_t {
        const auto bitmap = (count / 64 + (count % 64 != 0)) * 8;
        return sizeof(NgramIndexData) + (nullable ? bitmap : 0) +
               (json ? sizeof(TargetBitmap) + bitmap : 0);
    };
    auto reader_config = cache;
    auto host_config = cache;
    host_config.key += ".host";
    host_config.loaded_usage = {
        std::min(cache.loaded_usage.memory_bytes,
                 host_bytes(metadata.count.value_or(0))),
        0};
    reader_config.loaded_usage.memory_bytes -=
        host_config.loaded_usage.memory_bytes;
    uint64_t sidecar_bytes = legacy_sidecar_bytes_;
    if (legacy) {
        ShareLegacyIndexScratch(cache, reader_config, host_config);
    } else {
        sidecar_bytes = 0;
        uint64_t read_scratch = 0;
        for (const auto name :
             std::array<std::string_view, 3>{INDEX_NULL_OFFSET,
                                             INDEX_NON_EXIST_OFFSET_FILE_NAME,
                                             kAvgRowSizeEntry}) {
            const auto bytes = entry_bytes(name);
            sidecar_bytes = SaturatingAdd(sidecar_bytes, bytes);
            if (bytes != 0)
                read_scratch =
                    SaturatingAdd(read_scratch,
                                  EstimatePackedEntryReadScratch(
                                      packed->Directory().At(name), async, true)
                                      .total_bytes);
        }
        host_config.shared_loading_overhead = {
            static_cast<int64_t>(std::min<uint64_t>(
                cache.shared_loading_overhead.memory_bytes, read_scratch)),
            0};
        reader_config.shared_loading_overhead.memory_bytes -=
            host_config.shared_loading_overhead.memory_bytes;
        // Non-exist offsets were counted as resident by the original whole-cell estimate.
        const auto private_scratch = SaturatingAdd(
            SaturatingAdd(entry_bytes(INDEX_NULL_OFFSET),
                          entry_bytes(kAvgRowSizeEntry)),
            read_scratch - host_config.shared_loading_overhead.memory_bytes);
        host_config.loading_overhead = {
            static_cast<int64_t>(std::min<uint64_t>(
                cache.loading_overhead.memory_bytes, private_scratch)),
            0};
        reader_config.loading_overhead.memory_bytes -=
            host_config.loading_overhead.memory_bytes;
        const auto projection_scratch = static_cast<int64_t>(std::min<uint64_t>(
            std::min(reader_config.loaded_usage.memory_bytes,
                     std::numeric_limits<int64_t>::max() -
                         host_config.loading_overhead.memory_bytes),
            entry_bytes(INDEX_NON_EXIST_OFFSET_FILE_NAME)));
        reader_config.loaded_usage.memory_bytes -= projection_scratch;
        host_config.loading_overhead.memory_bytes += projection_scratch;
    }
    host_config.storage_bytes =
        std::min<uint64_t>(cache.storage_bytes, sidecar_bytes);
    reader_config.storage_bytes -= host_config.storage_bytes;
    auto load_reader = [source, options = options_](OpContext* ctx) mutable
        -> folly::coro::Task<std::unique_ptr<Resource>> {
        if (auto* legacy = std::get_if<LegacyIndexSource>(&source)) {
            co_return co_await RunLegacyLoad<std::unique_ptr<Resource>>(
                *legacy,
                options,
                [](storage::FileSource& files,
                   const storage::LoadOptions& opts,
                   bool async) -> folly::coro::Task<std::unique_ptr<Resource>> {
                    (void)PrepareJsonProjectedOpen(
                        families::kNgram, files, opts);
                    auto storage = MakeStorage(
                        co_await LoadState(async,
                                           files,
                                           opts,
                                           ParseRuntimeParams(opts.params),
                                           false),
                        opts);
                    co_return MakeNgramReaderResource(std::move(storage));
                },
                ctx);
        }
        PackedPlanFn plan = [](const auto& entries,
                               const auto& meta,
                               const auto& opts) {
            return PlanPackedNgram(
                entries, meta, opts, PackedDirectoryPart::Reader, std::nullopt);
        };
        PackedFinish<std::unique_ptr<Resource>> finish =
            +[](IndexLoadPlan& plan,
                const storage::LoadOptions& opts,
                bool async) -> folly::coro::Task<std::unique_ptr<Resource>> {
            auto storage =
                co_await FinishPackedNgramStorage(plan, opts, async, false);
            co_return MakeNgramReaderResource(std::move(storage));
        };
        co_return co_await RunPackedIndexLoad<std::unique_ptr<Resource>>(
            std::get<PackedIndexSource>(source),
            options,
            std::move(plan),
            std::move(finish),
            ctx);
    };
    auto wrapper = std::make_shared<tantivy::TantivyIndexWrapper>(
        std::make_unique<SingleCellIndexStorageTranslator<Resource>>(
            std::move(reader_config), async, std::move(load_reader)),
        context);
    auto rows = std::make_shared<TantivyRowCount>(wrapper);
    auto estimate = [rows,
                     host_bytes,
                     overhead = host_config.loading_overhead,
                     shared =
                         host_config.shared_loading_overhead](OpContext* ctx)
        -> folly::coro::Task<cachinglayer::LoadingResourceUsage> {
        const auto count = co_await rows->Get(ctx);
        co_return cachinglayer::LoadingResourceUsage{
            {host_bytes(count), 0}, overhead, shared};
    };
    auto load_host = [source, options = options_, rows](OpContext* ctx) mutable
        -> folly::coro::Task<std::unique_ptr<NgramIndexData>> {
        const auto count = co_await rows->Get(ctx);
        if (auto* legacy = std::get_if<LegacyIndexSource>(&source)) {
            co_return co_await RunLegacyLoad<std::unique_ptr<NgramIndexData>>(
                *legacy,
                options,
                [count](storage::FileSource& files,
                        const storage::LoadOptions& opts,
                        bool async)
                    -> folly::coro::Task<std::unique_ptr<NgramIndexData>> {
                    auto projection =
                        PrepareJsonProjectedOpen(families::kNgram, files, opts);
                    const auto runtime = ParseRuntimeParams(opts.params);
                    const auto effective = ResolveLoadOptions(opts);
                    const auto avg = co_await ReadAvgRowSize(
                        async, files, files.HasEntry(kAvgRowSizeEntry));
                    auto nulls = co_await ReadNullOffsets(
                        async,
                        opts,
                        files,
                        files.HasEntry(INDEX_NULL_OFFSET),
                        effective.directory_parent,
                        count);
                    auto data =
                        std::make_unique<NgramIndexData>(count,
                                                         *nulls,
                                                         runtime.value_type,
                                                         runtime.min_gram,
                                                         runtime.max_gram,
                                                         avg);
                    nulls.reset();
                    data->json_exists = co_await LoadJsonExists(
                        async, std::move(projection), files, count);
                    co_return data;
                },
                ctx);
        }
        PackedPlanFn plan =
            [count](const auto& entries, const auto& meta, const auto& opts) {
                return PlanPackedNgram(
                    entries, meta, opts, PackedDirectoryPart::Nulls, count);
            };
        PackedFinish<std::unique_ptr<NgramIndexData>> finish =
            +[](IndexLoadPlan& plan,
                const storage::LoadOptions&,
                bool) -> folly::coro::Task<std::unique_ptr<NgramIndexData>> {
            const auto& state =
                std::any_cast<const std::shared_ptr<PackedNgramState>&>(
                    plan.load_context);
            const auto count = state->row_count.value();
            auto nulls = FinishPackedNullOffsets(state->targets, count);
            auto data =
                std::make_unique<NgramIndexData>(count,
                                                 *nulls,
                                                 state->runtime.value_type,
                                                 state->runtime.min_gram,
                                                 state->runtime.max_gram,
                                                 *state->avg_row_size);
            data->json_exists =
                FinishPackedJsonExists(std::move(state->projection), count);
            co_return data;
        };
        co_return co_await RunPackedIndexLoad<std::unique_ptr<NgramIndexData>>(
            std::get<PackedIndexSource>(source),
            options,
            std::move(plan),
            std::move(finish),
            ctx);
    };
    auto host =
        cachinglayer::Manager::GetInstance().CreateCacheSlot<NgramIndexData>(
            std::make_unique<SingleCellIndexStorageTranslator<NgramIndexData>>(
                std::move(host_config),
                async,
                std::move(load_host),
                std::move(estimate)),
            context);
    const auto runtime = ParseRuntimeParams(options_.params);
    auto index = std::make_shared<NgramIndex>(std::move(wrapper),
                                              std::move(host),
                                              metadata,
                                              runtime.min_gram,
                                              runtime.max_gram);
    if (auto spec = JsonProjectedSpec(options_.params, metadata.count))
        return JsonPathIndex::FromStorage(std::move(index), std::move(*spec));
    return index;
}

folly::coro::Task<std::unique_ptr<NgramIndexStorage>>
NgramIndexLoader::LoadStorage(OpenedIndexSource& source,
                              const storage::LoadOptions& options,
                              milvus::OpContext* context) {
    if (auto* packed = std::get_if<PackedIndexSource>(&source)) {
        if (const auto* native =
                std::get_if<std::shared_ptr<storage::PackedIndexFile>>(
                    &packed->reader)) {
            return LoadNativeNgram(**native, options, context);
        }
        return RunPackedIndexLoad<std::unique_ptr<NgramIndexStorage>>(
            *packed, options, &PlanPacked, &FinishPackedStorage, context);
    }
    return RunLegacyLoad<std::unique_ptr<NgramIndexStorage>>(
        std::get<LegacyIndexSource>(source),
        options,
        [](storage::FileSource& files,
           const storage::LoadOptions& opts,
           bool use_async)
            -> folly::coro::Task<std::unique_ptr<NgramIndexStorage>> {
            auto projection =
                PrepareJsonProjectedOpen(families::kNgram, files, opts);
            auto storage = MakeStorage(
                co_await LoadState(
                    use_async, files, opts, ParseRuntimeParams(opts.params)),
                opts);
            storage->data_.json_exists = co_await LoadJsonExists(
                use_async, std::move(projection), files, storage->data_.count_);
            co_return storage;
        },
        context);
}

ReaderCaps
NgramIndexLoader::DeriveCaps(const Config& index_meta) {
    static_cast<void>(ParseRuntimeParams(index_meta));
    return DeriveJsonProjectedCaps(
        families::kNgram,
        index_meta,
        ReaderCaps{.ngram_candidates = true, .exact = false});
}

IndexLoadPlan
NgramIndexLoader::PlanPacked(const storage::IndexEntryDirectory& directory,
                             const nlohmann::json& metadata,
                             const storage::LoadOptions& opts) {
    return PlanPackedNgram(
        directory, metadata, opts, PackedDirectoryPart::All, std::nullopt);
}

folly::coro::Task<std::unique_ptr<NgramIndexStorage>>
NgramIndexLoader::FinishPackedStorage(IndexLoadPlan& plan,
                                      const storage::LoadOptions& opts,
                                      bool use_async) {
    return FinishPackedNgramStorage(plan, opts, use_async, true);
}

namespace {

const bool kNgramLoaderRegistered = [] {
    LoaderRegistry::Instance().Register<NgramIndexLoader>();
    return true;
}();

}  // namespace

}  // namespace milvus::index
