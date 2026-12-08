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
#include "common/Utils.h"
#include "index/scalar/text/TextIndexLoader.h"
#include "index/PackedIndexLoad.h"
#include "index/LegacyIndexLoad.h"
#include "index/SingleCellIndexStorageTranslator.h"
#include "index/TantivyCacheUtils.h"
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
#include "folly/coro/WithCancellation.h"
#include "storage/EntryStreamUtils.h"
#include "tokenizer.h"
#include "index/scalar/PackedDirectoryLoad.h"
#include <array>
#include "common/EasyAssert.h"
#include "storage/ThreadPools.h"
#include "storage/artifact/FileSourceUtils.h"
#include "storage/artifact/LocalDirectory.h"
#include "storage/artifact/LocalFileUtils.h"
#include "index/Meta.h"
#include "index/Utils.h"
#include "index/contracts/Registry.h"
#include "index/scalar/text/TextIndexArtifact.h"
#include "index/scalar/text/TextIndexReader.h"
#include "nlohmann/json.hpp"
#include "tantivy-wrapper.h"

namespace milvus::index {
namespace {

/**
 * @brief Normalized runtime field semantics used to interpret persisted data.
 */
struct RuntimeParams {
    bool nested{false};
    DataType value_type{DataType::NONE};
    std::string analyzer_name;
    std::string analyzer_params;
    std::string analyzer_extra_info;
};

// Validate string input and resolve analyzer settings required by the loaded
// engine.
RuntimeParams
ParseRuntimeParams(const Config& params) {
    if (!params.is_object()) {
        ThrowInfo(DataTypeInvalid, "text load parameters must be an object");
    }

    const auto field_type =
        ReadDataTypeParam(params, "field_type").value_or(DataType::NONE);
    const auto value_type =
        ReadDataTypeParam(params, "value_type").value_or(DataType::NONE);
    if (field_type != DataType::NONE && value_type != DataType::NONE &&
        field_type != value_type &&
        !(IsStringDataType(field_type) && IsStringDataType(value_type))) {
        ThrowInfo(DataTypeInvalid,
                  "text field_type {} disagrees with value_type {}",
                  static_cast<int>(field_type),
                  static_cast<int>(value_type));
    }
    RuntimeParams result;
    result.nested = ReadRequiredNestedParam(params, "text loader");
    result.value_type = field_type != DataType::NONE ? field_type : value_type;
    if (!IsStringDataType(result.value_type)) {
        ThrowInfo(DataTypeInvalid,
                  "text loader requires STRING, VARCHAR, or TEXT value_type");
    }
    result.analyzer_name =
        ReadStringParam(params, "analyzer_name", "milvus_tokenizer", "text");
    result.analyzer_params =
        ReadStringParam(params, "analyzer_params", "{}", "text");
    result.analyzer_extra_info =
        ReadStringParam(params, "analyzer_extra_info", {}, "text");
    if (result.analyzer_name.empty()) {
        ThrowInfo(DataTypeInvalid, "text loader requires an analyzer name");
    }
    return result;
}

/** @brief Resolved local storage preferences for this load. */
struct EffectiveLoadOptions {
    bool file_backed{false};
    std::string directory_parent;
};

// Resolve explicit load options and legacy config fallbacks for local
// staging.
EffectiveLoadOptions
ResolveLoadOptions(const storage::LoadOptions& opts) {
    EffectiveLoadOptions result;
    result.file_backed = opts.enable_mmap;
    result.file_backed =
        result.file_backed ||
        GetValueFromConfigOrFallback<bool>(opts.params, ENABLE_MMAP, false);
    result.directory_parent = opts.mmap_dir_path;
    if (result.directory_parent.empty() && opts.params.is_object() &&
        opts.params.contains(MMAP_FILE_PATH)) {
        result.directory_parent =
            ReadStringParam(opts.params, MMAP_FILE_PATH, {}, "text");
    }
    AssertInfo(result.directory_parent.find('\0') == std::string::npos,
               "text load options contain an invalid staging path");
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
    std::set<std::string> unique;
    for (const auto& name : source.EntryNames()) {
        storage::ValidateArtifactEntryName(name, "text index");
        if (name == INDEX_NULL_OFFSET) {
            continue;
        }
        if (!unique.insert(name).second) {
            ThrowInfo(DataFormatBroken, "duplicate text engine entry {}", name);
        }
        result.engine_files.push_back(name);
    }

    if (result.engine_files.empty()) {
        ThrowInfo(DataFormatBroken, "text artifact has no engine files");
    }
    return result;
}

using storage::LocalEntryGuard;

using storage::FileDescriptorGuard;

// Require strictly increasing, unique null row IDs within the engine row
// count.
void
ValidateNullOffsets(const std::vector<size_t>& offsets, size_t count) {
    size_t previous = 0;
    bool first = true;
    for (const auto offset : offsets) {
        if ((!first && offset <= previous) || offset >= count) {
            ThrowInfo(DataFormatBroken,
                      "invalid text null offset {} for count {}",
                      offset,
                      count);
        }
        previous = offset;
        first = false;
    }
}

// Stage the null sidecar and validate its byte count before allocating the
// offset vector.
folly::coro::Task<std::shared_ptr<const std::vector<size_t>>>
ReadNullOffsets(bool use_async,
                const storage::LoadOptions& opts,
                storage::FileSource& source,
                bool has_null,
                const std::string& staging_parent,
                size_t count) {
    if (!has_null) {
        co_return std::make_shared<const std::vector<size_t>>();
    }
    const auto priority = milvus::ResolveLoadPriority(opts.op_ctx);
    std::shared_ptr<storage::LocalDirectory> directory;
    std::string path;
    auto read = [&]() -> std::shared_ptr<const std::vector<size_t>> {
        LocalEntryGuard local(path);
        std::error_code error;
        const auto observed = std::filesystem::file_size(local.Path(), error);
        if (error || observed > std::numeric_limits<size_t>::max()) {
            ThrowInfo(FileReadFailed,
                      "failed to determine text NULL sidecar size {}: {}",
                      local.Path(),
                      error.message());
        }
        const auto bytes = static_cast<size_t>(observed);
        // 2.5.0 and 2.5.1 wrote index_null_offset unconditionally (until
        // #38834), so a text match index on a field without nulls carries the
        // entry with an empty payload. The legacy loader read it as no nulls.
        if (bytes == 0) {
            local.RemoveChecked("text NULL staging file");
            return std::make_shared<const std::vector<size_t>>();
        }
        if (bytes % sizeof(size_t) != 0) {
            ThrowInfo(DataFormatBroken,
                      "invalid text null-offset byte size {}",
                      bytes);
        }
        const auto offset_count = bytes / sizeof(size_t);
        if (offset_count > count) {
            ThrowInfo(DataFormatBroken,
                      "text null-offset count {} exceeds row count {}",
                      offset_count,
                      count);
        }

        auto result = std::make_shared<std::vector<size_t>>(offset_count);
        const auto fd = ::open(local.Path().c_str(), O_RDONLY | O_CLOEXEC);
        if (fd == -1) {
            ThrowInfo(FileOpenFailed,
                      "failed to open text NULL staging file {}: {}",
                      local.Path(),
                      std::strerror(errno));
        }
        FileDescriptorGuard descriptor(fd);
        storage::ReadAll(descriptor.Get(),
                         result->data(),
                         bytes,
                         local.Path(),
                         "text NULL staging file");
        descriptor.CloseChecked(local.Path(), "text NULL staging file");
        ValidateNullOffsets(*result, count);
        local.RemoveChecked("text NULL staging file");
        return result;
    };
    auto load =
        [&]() -> folly::coro::Task<std::shared_ptr<const std::vector<size_t>>> {
        auto create = [&] {
            // Keep the sidecar outside the engine's serialized inventory.
            directory = CreateTextIndexDirectory(staging_parent, "null");
            path =
                (std::filesystem::path(directory->Path()) / INDEX_NULL_OFFSET)
                    .string();
        };
        if (use_async) {
            co_await storage::RunLocalFileIOAsync(create, priority);
        } else {
            create();
        }
        co_await source.ReadEntryToLocalFileAsync(
            INDEX_NULL_OFFSET, path, use_async);
        std::shared_ptr<const std::vector<size_t>> result;
        if (use_async) {
            co_await storage::RunLocalFileIOAsync([&] { result = read(); },
                                                  priority);
        } else {
            result = read();
        }
        co_return result;
    };
    auto result = co_await folly::coro::co_awaitTry(load());
    if (use_async) {
        co_await storage::RunLocalFileIOAsync([&] { directory.reset(); },
                                              priority);
    } else {
        directory.reset();
    }
    co_return std::move(result).value();
}

/**
 * @brief Own the initialized engine and its backing directory until reader
 * creation.
 */
struct TextLoadState {
    // Declaration order makes the engine release before the final directory
    // owner on every success and exception path.
    std::shared_ptr<storage::LocalDirectory> directory;
    std::shared_ptr<milvus::tantivy::TantivyIndexWrapper> engine;
    std::shared_ptr<const std::vector<size_t>> null_offsets;
    RuntimeParams params;
    int64_t count{0};
    bool reader_file_backed{false};
    size_t payload_bytes{0};
};

// Open staged Tantivy files and register the analyzer; complete-load callers
// may also request the validated NULL sidecar.
folly::coro::Task<void>
LoadState(bool use_async,
          storage::FileSource& source,
          const storage::LoadOptions& opts,
          RuntimeParams params,
          TextLoadState& result,
          bool include_nulls) {
    const auto priority = milvus::ResolveLoadPriority(opts.op_ctx);
    const auto effective = ResolveLoadOptions(opts);
    const auto entries = ReadPersistedEntries(source);

    // The caller retains owners through failure so it can offload cleanup.
    auto& directory = result.directory;
    {
        auto local_io = [&] {
            directory =
                CreateTextIndexDirectory(effective.directory_parent, "loaded");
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
                  "text source materialized {} of {} engine entries",
                  paths.size(),
                  entries.engine_files.size());
    }
    for (size_t i = 0; i < paths.size(); ++i) {
        if (std::filesystem::path(paths[i]).filename().string() !=
            entries.engine_files[i]) {
            ThrowInfo(DataFormatBroken,
                      "text source materialized entry {} as {}",
                      entries.engine_files[i],
                      paths[i]);
        }
    }
    auto& engine = result.engine;
    {
        auto local_io = [&] {
            if (!tantivy_index_exist(directory->Path().c_str())) {
                ThrowInfo(DataFormatBroken,
                          "materialized text artifact is not a Tantivy index");
            }

            engine = std::make_shared<milvus::tantivy::TantivyIndexWrapper>(
                directory->Path().c_str(),
                effective.file_backed,
                SetBitsetSealed,
                directory);
        };
        if (use_async) {
            co_await storage::RunLocalFileIOAsync(local_io, priority);
        } else {
            local_io();
        }
    }

    engine->set_analyzer_extra_info(params.analyzer_extra_info);
    engine->register_tokenizer(params.analyzer_name.c_str(),
                               params.analyzer_params.c_str());
    const auto count = static_cast<int64_t>(engine->count());
    std::shared_ptr<const std::vector<size_t>> null_offsets;
    if (include_nulls) {
        null_offsets = co_await ReadNullOffsets(use_async,
                                                opts,
                                                source,
                                                entries.has_null,
                                                effective.directory_parent,
                                                static_cast<size_t>(count));
    } else {
        null_offsets = std::make_shared<const std::vector<size_t>>();
    }
    size_t payload_bytes = 0;
    {
        auto local_io = [&] {
            payload_bytes = effective.file_backed
                                ? TextIndexDirectoryBytes(*directory)
                                : TextIndexRamPayloadBytes(*engine);
        };
        if (use_async) {
            co_await storage::RunLocalFileIOAsync(local_io, priority);
        } else {
            local_io();
        }
    }

    result.null_offsets = std::move(null_offsets);
    result.params = std::move(params);
    result.count = count;
    result.reader_file_backed = effective.file_backed;
    result.payload_bytes = payload_bytes;
}

// Share initialized state with the reader; retain the directory only for
// file-backed use.
std::unique_ptr<TextIndexStorage>
MakeStorage(const TextLoadState& state, const storage::LoadOptions& opts) {
    AssertInfo(state.directory != nullptr,
               "text load state requires a staging directory");
    AssertInfo(state.engine != nullptr,
               "text load state requires a reader engine");
    AssertInfo(state.null_offsets != nullptr,
               "text load state requires null offsets");
    auto storage = std::make_unique<TextIndexStorage>(
        state.reader_file_backed ? state.directory : nullptr,
        state.engine,
        state.null_offsets,
        state.count,
        state.params.value_type,
        state.reader_file_backed,
        state.payload_bytes);
    const auto rows =
        GetValueFromConfig<int64_t>(opts.params, INDEX_NUM_ROWS_KEY);
    if (rows && *rows > 0 && *rows != storage->count_) {
        ThrowInfo(DataFormatBroken,
                  "text index count {} disagrees with metadata count {}",
                  storage->count_,
                  *rows);
    }
    return storage;
}

// Analyzer configuration is persisted as strings for the existing tokenizer;
// compare JSON objects so whitespace and key ordering cannot cause conflicts.
Config
AnalyzerObject(const std::string& value) {
    const auto parsed =
        Config::parse(value.empty() ? "{}" : value, nullptr, false);
    if (!parsed.is_object()) {
        ThrowInfo(DataFormatBroken,
                  "native text analyzer configuration must be a JSON object");
    }
    return parsed;
}

RuntimeParams
NativeRuntimeParams(const Config& metadata, const Config& params) {
    auto runtime = ParseRuntimeParams(params);
    const auto analyzer = metadata.find(TEXT_ANALYZER);
    if (analyzer == metadata.end() || !analyzer->is_object()) {
        ThrowInfo(DataFormatBroken,
                  "native text artifact requires analyzer metadata");
    }
    const auto read = [&](const char* persisted,
                          const char* option,
                          bool json) {
        const auto entry = analyzer->find(persisted);
        if (entry == analyzer->end() || !entry->is_string()) {
            ThrowInfo(
                DataFormatBroken, "invalid native text analyzer {}", persisted);
        }
        auto value = entry->get<std::string>();
        if (!json && value.empty()) {
            ThrowInfo(DataFormatBroken,
                      "native text analyzer name must not be empty");
        }
        const auto normalized = json ? AnalyzerObject(value) : Config(value);
        if (const auto supplied = params.find(option);
            supplied != params.end()) {
            if (!supplied->is_string() ||
                (json ? AnalyzerObject(supplied->get<std::string>())
                      : *supplied) != normalized) {
                ThrowInfo(
                    DataFormatBroken,
                    "native text analyzer {} disagrees with load parameters",
                    persisted);
            }
        }
        return value;
    };
    runtime.analyzer_name = read("name", "analyzer_name", false);
    runtime.analyzer_params = read("params", "analyzer_params", true);
    runtime.analyzer_extra_info =
        read("extra_info", "analyzer_extra_info", true);
    return runtime;
}

folly::coro::Task<std::unique_ptr<TextIndexStorage>>
LoadNativeTextHandle(const storage::PackedIndexFile& file,
                     const storage::LoadOptions& options,
                     OpContext* parent) {
    IndexLoadContext context(parent, 0);
    context.ctx.cancellation_token = folly::cancellation_token_merge(
        context.ctx.cancellation_token,
        co_await folly::coro::co_current_cancellation_token);
    const auto& token = context.ctx.cancellation_token;
    storage::ThrowIfCancelled(token, "load native text");
    auto components = OpenAvocetComponents(
        file,
        GetValueFromConfig<int64_t>(options.params, SCALAR_INDEX_ENGINE_VERSION)
            .value_or(2));
    if (!components.positions) {
        ThrowInfo(DataFormatBroken,
                  "native text requires a positions component");
    }
    const auto runtime = NativeRuntimeParams(file.IndexMeta(), options.params);
    const auto info =
        co_await avocet::InspectInvertedIndexAsync(components, &context.ctx);
    ValidateAvocetBackendOptions(options.params);
    avocet::ValidateInvertedIndexBackend<avocet::Utf8>(
        info, AvocetProperties(options.params));
    const auto rows =
        GetValueFromConfig<int64_t>(options.params, INDEX_NUM_ROWS_KEY);
    if (rows && *rows > 0 && *rows != info.document_count) {
        ThrowInfo(DataFormatBroken,
                  "text index count {} disagrees with metadata count {}",
                  info.document_count,
                  *rows);
    }
    auto analyzer = std::make_shared<tantivy::Tokenizer>(
        std::string(runtime.analyzer_params),
        std::string(runtime.analyzer_extra_info));
    storage::ThrowIfCancelled(token, "open native text engine");
    const auto effective = ResolveLoadOptions(options);
    std::shared_ptr<storage::LocalDirectory> directory;
    avocet::LoadConfig config;
    ValidateAvocetBackendOptions(options.params);
    config.options = AvocetProperties(options.params);
    config.local_file_io = MakeAvocetLocalFileIO(&context.ctx);
    if (effective.file_backed) {
        directory =
            CreateTextIndexDirectory(effective.directory_parent, "loaded");
        config.backing = avocet::CacheBacking::LocalFile;
        config.local_directory = directory->Path();
    }
    auto engine = co_await avocet::OpenInvertedIndexAsync<avocet::Utf8>(
        std::move(components), std::move(config), &context.ctx);
    auto storage = std::make_unique<TextIndexStorage>(
        std::move(directory),
        TextIndexStorage::Native{std::move(engine), std::move(analyzer)},
        std::make_shared<const std::vector<size_t>>(),
        static_cast<int64_t>(info.document_count),
        runtime.value_type,
        effective.file_backed,
        0);
    storage::ThrowIfCancelled(token, "publish native text");
    co_return storage;
}

folly::coro::Task<std::unique_ptr<TextIndexData>>
LoadNativeTextData(const storage::PackedIndexFile& file,
                   const storage::LoadOptions& options,
                   OpContext* parent) {
    IndexLoadContext context(parent, 0);
    context.ctx.cancellation_token = folly::cancellation_token_merge(
        context.ctx.cancellation_token,
        co_await folly::coro::co_current_cancellation_token);
    const auto& token = context.ctx.cancellation_token;
    storage::ThrowIfCancelled(token, "load native text validity");
    auto components = OpenAvocetComponents(
        file,
        GetValueFromConfig<int64_t>(options.params, SCALAR_INDEX_ENGINE_VERSION)
            .value_or(2));
    const auto info =
        co_await avocet::InspectInvertedIndexAsync(components, &context.ctx);
    ValidateAvocetBackendOptions(options.params);
    avocet::ValidateInvertedIndexBackend<avocet::Utf8>(
        info, AvocetProperties(options.params));
    const auto count = info.document_count;
    auto nulls = std::make_shared<std::vector<size_t>>();
    if (file.Directory().HasEntry(INDEX_NULL_OFFSET)) {
        const auto bytes =
            file.Directory().At(INDEX_NULL_OFFSET).plaintext_size;
        if (bytes % sizeof(size_t) != 0 || bytes / sizeof(size_t) > count) {
            ThrowInfo(DataFormatBroken,
                      "invalid native text null-offset byte size");
        }
        nulls->resize(bytes / sizeof(size_t));
        co_await ReadAvocetSidecarAsync(
            file, INDEX_NULL_OFFSET, nulls->data(), bytes, token);
        ValidateNullOffsets(*nulls, count);
    }
    auto data = std::make_unique<TextIndexData>(TextIndexData{
        SharedValidityBitmap::FromValidatedNullOffsets(count, *nulls)});
    storage::ThrowIfCancelled(token, "publish native text validity");
    co_return data;
}

// Direct loader tests and uncached callers use the same two loading routines.
folly::coro::Task<std::unique_ptr<TextIndexStorage>>
LoadNativeText(const storage::PackedIndexFile& file,
               const storage::LoadOptions& options,
               OpContext* parent) {
    auto storage = co_await LoadNativeTextHandle(file, options, parent);
    auto data = co_await LoadNativeTextData(file, options, parent);
    AssertInfo(data->validity.Count() == static_cast<size_t>(storage->count_),
               "text validity disagrees with initialized index count");
    storage->validity_ = std::move(data->validity);
    co_return storage;
}

/**
 * @brief Per-load payload owners and decoding state, retained by IndexLoadPlan.
 */
struct PackedTextState {
    std::optional<size_t> row_count;
    PackedDirectoryTargets targets;
    RuntimeParams runtime;
    EffectiveLoadOptions effective;
};

folly::coro::Task<std::unique_ptr<TextIndexStorage>>
LoadLegacyTextStorage(storage::FileSource& source,
                      const storage::LoadOptions& opts,
                      bool use_async,
                      bool include_nulls) {
    TextLoadState state;
    auto load = [&]() -> folly::coro::Task<std::unique_ptr<TextIndexStorage>> {
        co_await LoadState(use_async,
                           source,
                           opts,
                           ParseRuntimeParams(opts.params),
                           state,
                           include_nulls);
        co_return MakeStorage(state, opts);
    };
    auto result = co_await folly::coro::co_awaitTry(load());
    const auto priority = milvus::ResolveLoadPriority(opts.op_ctx);
    auto cleanup = [&] {
        state.engine.reset();
        state.directory.reset();
    };
    if (use_async) {
        co_await storage::RunLocalFileIOAsync(cleanup, priority);
    } else {
        cleanup();
    }
    co_return std::move(result).value();
}

IndexLoadPlan
PlanPackedText(const storage::IndexEntryDirectory& directory,
               const nlohmann::json& metadata,
               const storage::LoadOptions& opts,
               PackedDirectoryPart part,
               std::optional<size_t> count) {
    auto state = std::make_shared<PackedTextState>();
    IndexLoadPlan plan;
    plan.load_context = state;
    state->row_count = count;
    state->runtime = ParseRuntimeParams(opts.params);
    state->effective = ResolveLoadOptions(opts);
    if (part != PackedDirectoryPart::Nulls)
        state->targets.directory = CreateTextIndexDirectory(
            state->effective.directory_parent, "loaded");
    PlanPackedDirectory(directory,
                        metadata,
                        {},
                        true,
                        state->effective.file_backed,
                        state->targets,
                        plan,
                        count,
                        part);
    return plan;
}

folly::coro::Task<std::unique_ptr<TextIndexStorage>>
FinishPackedTextStorage(IndexLoadPlan& plan,
                        const storage::LoadOptions& opts,
                        bool use_async,
                        bool include_nulls) {
    const auto& state = std::any_cast<const std::shared_ptr<PackedTextState>&>(
        plan.load_context);
    AssertInfo(state != nullptr, "Text packed load context is null");
    const auto& directory = state->targets.directory;
    const auto priority = milvus::ResolveLoadPriority(opts.op_ctx);
    std::shared_ptr<milvus::tantivy::TantivyIndexWrapper> engine;
    size_t file_bytes = 0;
    auto local_io = [&] {
        if (!tantivy_index_exist(directory->Path().c_str())) {
            ThrowInfo(DataFormatBroken,
                      "materialized Text artifact is not a Tantivy index");
        }
        engine = std::make_shared<milvus::tantivy::TantivyIndexWrapper>(
            directory->Path().c_str(),
            state->effective.file_backed,
            SetBitsetSealed,
            directory);

        if (state->effective.file_backed)
            file_bytes = TextIndexDirectoryBytes(*directory);
    };
    if (use_async) {
        co_await storage::RunLocalFileIOAsync(local_io, priority);
    } else {
        local_io();
    }
    auto null_offsets =
        include_nulls
            ? FinishPackedNullOffsets(state->targets,
                                      static_cast<size_t>(engine->count()))
            : std::make_shared<const std::vector<size_t>>();
    engine->set_analyzer_extra_info(state->runtime.analyzer_extra_info);
    engine->register_tokenizer(state->runtime.analyzer_name.c_str(),
                               state->runtime.analyzer_params.c_str());
    const auto count = static_cast<int64_t>(engine->count());
    ValidateNullOffsets(*null_offsets, static_cast<size_t>(count));
    TextLoadState loaded;
    loaded.directory = directory;
    loaded.engine = engine;
    loaded.null_offsets = null_offsets;
    loaded.params = state->runtime;
    loaded.count = count;
    loaded.reader_file_backed = state->effective.file_backed;
    loaded.payload_bytes = state->effective.file_backed
                               ? file_bytes
                               : TextIndexRamPayloadBytes(*engine);
    co_return MakeStorage(loaded, opts);
}

// Preserve existing reader accounting while charging validity in its own cell.
std::unique_ptr<tantivy::TantivyReaderResource>
MakeTextReaderResource(std::unique_ptr<TextIndexStorage> storage) {
    auto usage = storage->CellByteSize();
    usage.memory_bytes -= sizeof(TextIndexData);
    auto& reader = std::get<std::shared_ptr<tantivy::TantivyIndexWrapper>>(
        storage->engine_);
    return std::make_unique<tantivy::TantivyReaderResource>(
        reader->CreateView(), usage);
}

}  // namespace

folly::coro::Task<std::unique_ptr<IndexLoader>>
TextIndexLoader::Create(OpenedIndexSource source,
                        storage::LoadOptions options) {
    auto loader = std::unique_ptr<TextIndexLoader>(
        new TextIndexLoader(std::move(source), std::move(options)));
    (void)DeriveCaps(loader->options_.params);
    const auto version =
        GetValueFromConfig<int64_t>(loader->options_.params,
                                    SCALAR_INDEX_ENGINE_VERSION)
            .value_or(2);
    if (version >= AVOCET_MINIMUM_SCALAR_INDEX_VERSION) {
        const auto* packed = std::get_if<PackedIndexSource>(&*loader->source_);
        if (!packed ||
            !std::holds_alternative<std::shared_ptr<storage::PackedIndexFile>>(
                packed->reader)) {
            ThrowInfo(DataFormatBroken,
                      "native text version requires an Avocet packed source");
        }
    }
    if (const auto* legacy =
            std::get_if<LegacyIndexSource>(&*loader->source_)) {
        (void)ReadPersistedEntries(*legacy->source);
        if (legacy->source->HasEntry(INDEX_NULL_OFFSET)) {
            const auto bytes = co_await legacy->source->EntrySizeAsync(
                INDEX_NULL_OFFSET, legacy->use_async);
            if (bytes < 0)
                ThrowInfo(DataFormatBroken,
                          "text NULL sidecar has negative size");
            loader->legacy_null_bytes_ = bytes;
        }
    }
    co_return loader;
}

IndexPtr
TextIndexLoader::Load(milvus::OpContext* context,
                      const IndexCacheConfig& cache) {
    AssertInfo(source_.has_value(),
               "cached text construction consumed this loader");
    std::optional<int64_t> count;
    const auto rows =
        GetValueFromConfig<int64_t>(options_.params, INDEX_NUM_ROWS_KEY);
    if (rows && *rows > 0)
        count = *rows;
    const auto runtime = ParseRuntimeParams(options_.params);
    const IndexMetadata metadata{DeriveCaps(options_.params),
                                 runtime.nested ? Domain::Element : Domain::Row,
                                 runtime.value_type,
                                 count};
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
    // Keep the initialized engine/analyzer resident; validity can be evicted.
    cache_config.meta.support_eviction = false;
    const auto handle_bytes = std::min<int64_t>(
        cache.loaded_usage.memory_bytes,
        kScalarIndexFixedResidentBytes - sizeof(TextIndexData));
    cache_config.loaded_usage = {handle_bytes, 0};
    cache_config.loading_overhead = {};
    cache_config.shared_loading_overhead = {};
    data_config.key += ".host";
    data_config.loaded_usage.memory_bytes -= handle_bytes;
    const auto sidecar_bytes =
        native_file->Directory().HasEntry(INDEX_NULL_OFFSET)
            ? std::min<uint64_t>(
                  std::max<int64_t>(0, cache.storage_bytes),
                  native_file->Directory().At(INDEX_NULL_OFFSET).plaintext_size)
            : 0;
    data_config.storage_bytes = sidecar_bytes;
    cache_config.storage_bytes -= sidecar_bytes;
    source_.reset();
    auto load = [file = native_file, options = options_](OpContext* ctx) {
        return LoadNativeTextHandle(*file, options, ctx);
    };
    auto slot =
        cachinglayer::Manager::GetInstance().CreateCacheSlot<TextIndexStorage>(
            std::make_unique<
                SingleCellIndexStorageTranslator<TextIndexStorage>>(
                std::move(cache_config), false, std::move(load)),
            context);
    auto load_data = [file = std::move(native_file),
                      options = options_](OpContext* ctx) {
        return LoadNativeTextData(*file, options, ctx);
    };
    auto data_slot =
        cachinglayer::Manager::GetInstance().CreateCacheSlot<TextIndexData>(
            std::make_unique<SingleCellIndexStorageTranslator<TextIndexData>>(
                std::move(data_config), false, std::move(load_data)),
            context);
    return std::make_shared<TextIndex>(
        std::move(slot), metadata, std::move(data_slot));
}

// Reader initialization and validity loading share a source, not a cache cell.
IndexPtr
TextIndexLoader::LoadTantivy(milvus::OpContext* context,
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
    const auto null_bytes =
        legacy ? static_cast<uint64_t>(legacy_null_bytes_)
               : (packed->Directory().HasEntry(INDEX_NULL_OFFSET)
                      ? packed->Directory().At(INDEX_NULL_OFFSET).plaintext_size
                      : uint64_t{0});
    auto host_bytes = [nullable = null_bytes != 0](int64_t count) -> int64_t {
        return sizeof(TextIndexData) +
               (nullable ? (count / 64 + (count % 64 != 0)) * 8 : 0);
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
    host_config.storage_bytes =
        std::min<uint64_t>(cache.storage_bytes, null_bytes);
    reader_config.storage_bytes -= host_config.storage_bytes;
    if (legacy) {
        ShareLegacyIndexScratch(cache, reader_config, host_config);
    } else {
        const auto read_scratch =
            null_bytes != 0
                ? EstimatePackedEntryReadScratch(
                      packed->Directory().At(INDEX_NULL_OFFSET), async, true)
                      .total_bytes
                : uint64_t{0};
        host_config.shared_loading_overhead = {
            static_cast<int64_t>(std::min<uint64_t>(
                cache.shared_loading_overhead.memory_bytes, read_scratch)),
            0};
        reader_config.shared_loading_overhead.memory_bytes -=
            host_config.shared_loading_overhead.memory_bytes;
        host_config.loading_overhead = {
            static_cast<int64_t>(std::min<uint64_t>(
                cache.loading_overhead.memory_bytes,
                SaturatingAdd(
                    null_bytes,
                    read_scratch -
                        host_config.shared_loading_overhead.memory_bytes))),
            0};
        reader_config.loading_overhead.memory_bytes -=
            host_config.loading_overhead.memory_bytes;
    }
    auto load_reader = [source, options = options_](OpContext* ctx) mutable
        -> folly::coro::Task<std::unique_ptr<Resource>> {
        if (auto* legacy = std::get_if<LegacyIndexSource>(&source)) {
            co_return co_await RunLegacyLoad<std::unique_ptr<Resource>>(
                *legacy,
                options,
                [](storage::FileSource& files,
                   const storage::LoadOptions& opts,
                   bool async) -> folly::coro::Task<std::unique_ptr<Resource>> {
                    auto storage = co_await LoadLegacyTextStorage(
                        files, opts, async, false);
                    co_return MakeTextReaderResource(std::move(storage));
                },
                ctx);
        }
        PackedPlanFn plan = [](const auto& entries,
                               const auto& meta,
                               const auto& opts) {
            return PlanPackedText(
                entries, meta, opts, PackedDirectoryPart::Reader, std::nullopt);
        };
        PackedFinish<std::unique_ptr<Resource>> finish =
            +[](IndexLoadPlan& plan,
                const storage::LoadOptions& opts,
                bool async) -> folly::coro::Task<std::unique_ptr<Resource>> {
            auto storage =
                co_await FinishPackedTextStorage(plan, opts, async, false);
            co_return MakeTextReaderResource(std::move(storage));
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
    auto estimate_host =
        [rows,
         host_bytes,
         overhead = host_config.loading_overhead,
         shared = host_config.shared_loading_overhead](OpContext* ctx)
        -> folly::coro::Task<cachinglayer::LoadingResourceUsage> {
        const auto count = co_await rows->Get(ctx);
        co_return cachinglayer::LoadingResourceUsage{
            {host_bytes(count), 0}, overhead, shared};
    };
    auto load_host = [source, options = options_, rows](OpContext* ctx) mutable
        -> folly::coro::Task<std::unique_ptr<TextIndexData>> {
        const auto count = co_await rows->Get(ctx);
        if (auto* legacy = std::get_if<LegacyIndexSource>(&source)) {
            co_return co_await RunLegacyLoad<std::unique_ptr<TextIndexData>>(
                *legacy,
                options,
                [count](storage::FileSource& files,
                        const storage::LoadOptions& opts,
                        bool async)
                    -> folly::coro::Task<std::unique_ptr<TextIndexData>> {
                    const auto effective = ResolveLoadOptions(opts);
                    auto nulls = co_await ReadNullOffsets(
                        async,
                        opts,
                        files,
                        files.HasEntry(INDEX_NULL_OFFSET),
                        effective.directory_parent,
                        count);
                    co_return std::make_unique<TextIndexData>(
                        SharedValidityBitmap::FromValidatedNullOffsets(count,
                                                                       *nulls));
                },
                ctx);
        }
        PackedPlanFn plan =
            [count](const auto& entries, const auto& meta, const auto& opts) {
                return PlanPackedText(
                    entries, meta, opts, PackedDirectoryPart::Nulls, count);
            };
        PackedFinish<std::unique_ptr<TextIndexData>> finish =
            +[](IndexLoadPlan& plan,
                const storage::LoadOptions&,
                bool) -> folly::coro::Task<std::unique_ptr<TextIndexData>> {
            const auto& state =
                std::any_cast<const std::shared_ptr<PackedTextState>&>(
                    plan.load_context);
            const auto count = state->row_count.value();
            auto nulls = FinishPackedNullOffsets(state->targets, count);
            ValidateNullOffsets(*nulls, count);
            co_return std::make_unique<TextIndexData>(
                SharedValidityBitmap::FromValidatedNullOffsets(count, *nulls));
        };
        co_return co_await RunPackedIndexLoad<std::unique_ptr<TextIndexData>>(
            std::get<PackedIndexSource>(source),
            options,
            std::move(plan),
            std::move(finish),
            ctx);
    };
    auto host =
        cachinglayer::Manager::GetInstance().CreateCacheSlot<TextIndexData>(
            std::make_unique<SingleCellIndexStorageTranslator<TextIndexData>>(
                std::move(host_config),
                async,
                std::move(load_host),
                std::move(estimate_host)),
            context);
    return std::make_shared<TextIndex>(
        std::move(wrapper), std::move(host), metadata);
}

folly::coro::Task<std::unique_ptr<TextIndexStorage>>
TextIndexLoader::LoadStorage(OpenedIndexSource& source,
                             const storage::LoadOptions& options,
                             milvus::OpContext* context) {
    if (auto* packed = std::get_if<PackedIndexSource>(&source)) {
        if (const auto* native =
                std::get_if<std::shared_ptr<storage::PackedIndexFile>>(
                    &packed->reader)) {
            return LoadNativeText(**native, options, context);
        }
        return RunPackedIndexLoad<std::unique_ptr<TextIndexStorage>>(
            *packed, options, &PlanPacked, &FinishPackedStorage, context);
    }
    return RunLegacyLoad<std::unique_ptr<TextIndexStorage>>(
        std::get<LegacyIndexSource>(source),
        options,
        &LoadLegacyStorage,
        context);
}

ReaderCaps
TextIndexLoader::DeriveCaps(const Config& index_meta) {
    const auto runtime = ParseRuntimeParams(index_meta);
    return ReaderCaps{.text_match = true, .nested = runtime.nested};
}

folly::coro::Task<std::unique_ptr<TextIndexStorage>>
TextIndexLoader::LoadLegacyStorage(storage::FileSource& source,
                                   const storage::LoadOptions& opts,
                                   bool use_async) {
    return LoadLegacyTextStorage(source, opts, use_async, true);
}

IndexLoadPlan
TextIndexLoader::PlanPacked(const storage::IndexEntryDirectory& directory,
                            const nlohmann::json& metadata,
                            const storage::LoadOptions& opts) {
    return PlanPackedText(
        directory, metadata, opts, PackedDirectoryPart::All, std::nullopt);
}

folly::coro::Task<std::unique_ptr<TextIndexStorage>>
TextIndexLoader::FinishPackedStorage(IndexLoadPlan& plan,
                                     const storage::LoadOptions& opts,
                                     bool use_async) {
    return FinishPackedTextStorage(plan, opts, use_async, true);
}

namespace {

const bool kTextLoaderRegistered = [] {
    LoaderRegistry::Instance().Register<TextIndexLoader>();
    return true;
}();

}  // namespace

}  // namespace milvus::index
