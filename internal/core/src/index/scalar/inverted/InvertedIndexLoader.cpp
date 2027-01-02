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

#include "folly/coro/WithCancellation.h"
#include "storage/LoadScheduling.h"
#include "storage/EntryStreamUtils.h"
#include "storage/LocalFileIOPool.h"
#include "common/OpContext.h"
#include "index/scalar/inverted/InvertedIndexLoader.h"
#include "index/PackedIndexLoad.h"
#include "index/LegacyIndexLoad.h"
#include "index/LegacyIndexLoad-inl.h"
#include "index/PackedIndexLoad-inl.h"
#include "index/SingleCellIndexStorageTranslator.h"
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

#ifdef MILVUS_INVERTED_TEST_HOOKS
#include <functional>
namespace milvus::index::test {
std::function<void()> on_json_validity_scan;
std::function<void()> on_json_validity_block;
}
#endif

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

/**
 * @brief Normalized runtime field semantics used to interpret persisted data.
 */
struct RuntimeParams {
    DataType field_type{DataType::NONE};
    DataType value_type{DataType::NONE};
    bool nested{false};
    bool element_nullable{false};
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
    result.element_nullable =
        GetValueFromConfigOrFallback<bool>(params, ELEMENT_NULLABLE, false);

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

constexpr size_t kNullOffsetBlockSize = 8192;

// Stream staged null offsets in bounded blocks directly into TargetBitmap so
// loading never allocates a full offset_count * sizeof(size_t) temporary array.
InvertedNullValidity
DecodeStagedNullOffsetsFile(const std::string& path,
                            size_t bytes,
                            size_t count,
                            bool ignore_null_offsets,
                            const char* what) {
    if (bytes == 0) {
        return InvertedNullValidity{};
    }
    if (bytes % sizeof(size_t) != 0) {
        ThrowInfo(DataFormatBroken,
                  "invalid inverted null-offset byte size {}",
                  bytes);
    }
    const auto offset_count = bytes / sizeof(size_t);
    if (!ignore_null_offsets && offset_count > count) {
        ThrowInfo(DataFormatBroken,
                  "inverted null-offset count {} exceeds row count {}",
                  offset_count,
                  count);
    }

    const auto fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
    if (fd == -1) {
        ThrowInfo(FileOpenFailed,
                  "failed to open {} {}: {}",
                  what,
                  path,
                  std::strerror(errno));
    }
    FileDescriptorGuard descriptor(fd);

    InvertedNullValidity result;
    if (!ignore_null_offsets) {
        result.all_valid = false;
        result.valid_bitmap = TargetBitmap(count, true);
    }
    std::vector<size_t> buffer(std::min(offset_count, kNullOffsetBlockSize));
    size_t previous = 0;
    bool first = true;
    size_t remaining = offset_count;
    while (remaining > 0) {
        const size_t chunk = std::min(remaining, kNullOffsetBlockSize);
        storage::ReadAll(descriptor.Get(),
                         buffer.data(),
                         chunk * sizeof(size_t),
                         path,
                         what);
        for (size_t i = 0; i < chunk; ++i) {
            const auto offset = buffer[i];
            if ((!first && offset <= previous) ||
                (!ignore_null_offsets && offset >= count)) {
                ThrowInfo(DataFormatBroken,
                          "invalid inverted null offset {} for count {}",
                          offset,
                          count);
            }
            previous = offset;
            first = false;
            if (!ignore_null_offsets) {
                result.valid_bitmap.reset(offset);
            }
        }
        remaining -= chunk;
    }
    descriptor.CloseChecked(path, what);
    return result;
}

InvertedNullValidity
FinishPackedInvertedValidity(const PackedDirectoryTargets& targets,
                             size_t count,
                             bool ignore_null_offsets) {
    if (targets.null_offsets) {
        AssertInfo(targets.null_offsets->empty(),
                   "inverted packed plan must stage non-empty null offsets");
        return InvertedNullValidity{};
    }
    AssertInfo(targets.null_file != nullptr,
               "missing packed null-offset target");
    return DecodeStagedNullOffsetsFile(targets.null_file->path,
                                       targets.null_file->file_size,
                                       count,
                                       ignore_null_offsets,
                                       "packed null offsets");
}

// Stage null offsets before decoding directly into validity; nested indexes
// retain element-versus-row semantics.
folly::coro::Task<InvertedNullValidity>
ReadNullValidity(bool use_async,
                 const storage::LoadOptions& opts,
                 storage::FileSource& source,
                 bool has_null,
                 const std::string& staging_parent,
                 size_t count,
                 bool ignore_null_offsets) {
    const auto priority = milvus::ResolveLoadPriority(opts.op_ctx);
    auto run_io = [&]() -> folly::coro::Task<InvertedNullValidity> {
        if (!has_null) {
            co_return InvertedNullValidity{};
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
        auto validity = DecodeStagedNullOffsetsFile(local.Path(),
                                                    bytes,
                                                    count,
                                                    ignore_null_offsets,
                                                    "inverted staging file");
        local.RemoveChecked("inverted staging file");
        co_return validity;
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
struct InvertedLoadState {
    // Declaration order makes the engine release before its backing directory.
    std::shared_ptr<storage::LocalDirectory> directory;
    std::shared_ptr<milvus::tantivy::TantivyIndexWrapper> engine;
    InvertedNullValidity validity;
    RuntimeParams params;
    bool mmap{false};
    size_t engine_bytes{0};
};

// Materialize legacy Tantivy files, open the engine, then read sidecars using
// its row count.
folly::coro::Task<InvertedLoadState>
LoadState(bool use_async,
          storage::FileSource& source,
          const storage::LoadOptions& opts,
          RuntimeParams params) {
    const auto priority = milvus::ResolveLoadPriority(opts.op_ctx);
    const auto effective = ResolveLoadOptions(opts);
    const auto entries = ReadPersistedEntries(source);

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
                directory->Path().c_str(), effective.mmap, SetBitsetSealed);
        };
        if (use_async) {
            co_await storage::RunLocalFileIOAsync(local_io, priority);
        } else {
            local_io();
        }
    }

    const bool ignore_null_offsets = params.nested && !params.element_nullable;
    auto validity =
        (co_await ReadNullValidity(use_async,
                                   opts,
                                   source,
                                   entries.has_null,
                                   effective.directory_parent,
                                   static_cast<size_t>(engine->count()),
                                   ignore_null_offsets));

    InvertedLoadState result;
    result.directory = directory;
    result.engine = engine;
    result.validity = std::move(validity);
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

// Engine 4 spans both sides of the scalar JSON writer fix (#50979).
// Only these audited packed writers encode every failed cast. Never grant
// the bypass from a caller-supplied parameter or an unknown future version.
bool
HasCompleteJsonScalarValidity(int32_t version, const Config& params) {
    return (version == 5 || version == 6 || version == 7) &&
           GetValueFromConfig<int32_t>(params, SCALAR_INDEX_ENGINE_VERSION)
                   .value_or(0) == version;
}

// Legacy JSON scalar indexes recorded only field NULLs, but every comparable
// scalar, including an empty keyword, has a posting.
void
RestoreJsonScalarValidity(InvertedLoadState& state,
                          const folly::CancellationToken& token) {
    storage::ThrowIfCancelled(token, "restore JSON scalar validity");
#ifdef MILVUS_INVERTED_TEST_HOOKS
    if (test::on_json_validity_scan) {
        test::on_json_validity_scan();
    }
#endif
    TargetBitmap comparable(state.engine->count());
    // Never unwind through Rust or install a partially populated bitmap.
    const auto cancelled = [](const void* ctx) noexcept {
#ifdef MILVUS_INVERTED_TEST_HOOKS
        if (test::on_json_validity_block) {
            test::on_json_validity_block();
        }
#endif
        return static_cast<const folly::CancellationToken*>(ctx)
            ->isCancellationRequested();
    };
    if (!state.engine->scan_postings(&comparable, &token, cancelled)) {
        ThrowInfo(ErrorCode::FollyCancel,
                  "restore JSON scalar validity cancelled");
    }
    if (!state.validity.all_valid) {
        state.validity.valid_bitmap &= comparable;
    } else if (!comparable.all()) {
        state.validity.all_valid = false;
        state.validity.valid_bitmap = std::move(comparable);
    }
}

// Both layouts have validated their null offsets by this point. Only a
// file-backed scan can fault in the term dictionary and postings.
folly::coro::Task<void>
FinalizeJsonScalarValidity(InvertedLoadState& state,
                           const storage::LoadOptions& opts,
                           bool use_async,
                           int32_t packed_build_version = 0) {
    AssertInfo(state.directory != nullptr,
               "inverted load state requires a directory owner");
    AssertInfo(state.engine != nullptr,
               "inverted load state requires an engine");
    if (state.params.field_type != DataType::JSON ||
        IsJsonArrayProjection(opts.params) ||
        HasCompleteJsonScalarValidity(packed_build_version, opts.params)) {
        co_return;
    }
    const auto token = folly::cancellation_token_merge(
        opts.op_ctx ? opts.op_ctx->cancellation_token
                    : folly::CancellationToken{},
        co_await folly::coro::co_current_cancellation_token);
    auto scan = [&] { RestoreJsonScalarValidity(state, token); };
    if (!use_async || !state.mmap) {
        scan();
        co_return;
    }
    // The local I/O phase drains on cancellation. Poll the original token
    // rather than the worker's shielded coroutine token.
    storage::ThrowIfCancelled(token, "restore JSON scalar validity");
    co_await storage::RunLocalFileIOAsync(
        scan, milvus::ResolveLoadPriority(opts.op_ctx));
}

template <typename T>
std::unique_ptr<InvertedIndexStorage<T>>
MakeStorage(InvertedLoadState state, const storage::LoadOptions& opts) {
    const auto engine_path_bytes = state.directory->PathHeapBytes();
    auto storage = std::make_unique<InvertedIndexStorage<T>>(
        state.mmap ? std::move(state.directory) : nullptr,
        std::move(state.engine),
        std::move(state.validity),
        state.params.value_type,
        state.params.nested,
        state.mmap,
        state.engine_bytes,
        engine_path_bytes);
    if (!state.params.nested) {
        const auto rows =
            GetValueFromConfig<int64_t>(opts.params, INDEX_NUM_ROWS_KEY);
        if (rows && *rows > 0 && *rows != storage->count_) {
            ThrowInfo(
                DataFormatBroken,
                "inverted index count {} disagrees with metadata count {}",
                storage->count_,
                *rows);
        }
    }
    return storage;
}

/**
 * @brief Per-load payload owners and decoding state, retained by IndexLoadPlan.
 */
struct PackedInvertedState {
    int32_t scalar_index_build_version{0};
    PackedDirectoryTargets targets;
    RuntimeParams runtime;
    EffectiveLoadOptions effective;
    JsonProjectedOpenPlan projection;
};

folly::coro::Task<InvertedLoadState>
FinishPackedState(IndexLoadPlan& plan,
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
    InvertedNullValidity validity;
    auto local_io = [&] {
        if (!tantivy_index_exist(directory->Path().c_str())) {
            ThrowInfo(DataFormatBroken,
                      "materialized Inverted artifact is not a Tantivy index");
        }
        engine = std::make_shared<milvus::tantivy::TantivyIndexWrapper>(
            directory->Path().c_str(), state->effective.mmap, SetBitsetSealed);

        materialized_bytes =
            MaterializedBytes(state->targets.paths, !state->effective.mmap);
        const bool ignore_null_offsets =
            state->runtime.nested && !state->runtime.element_nullable;
        validity =
            FinishPackedInvertedValidity(state->targets,
                                         static_cast<size_t>(engine->count()),
                                         ignore_null_offsets);
    };
    if (use_async) {
        co_await storage::RunLocalFileIOAsync(local_io, priority);
    } else {
        local_io();
    }
    InvertedLoadState loaded;
    loaded.directory = directory;
    loaded.engine = engine;
    loaded.validity = std::move(validity);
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
    auto loaded = co_await FinishPackedState(plan, opts, use_async);
    const auto& state =
        std::any_cast<const std::shared_ptr<PackedInvertedState>&>(
            plan.load_context);
    co_await FinalizeJsonScalarValidity(
        loaded, opts, use_async, state->scalar_index_build_version);
    auto storage = MakeStorage<T>(std::move(loaded), opts);
    storage->json_exists =
        FinishPackedJsonExists(std::move(state->projection), storage->count_);
    co_return storage;
}

}  // namespace

folly::coro::Task<std::unique_ptr<IndexLoader>>
InvertedIndexLoader::Create(OpenedIndexSource source,
                            storage::LoadOptions options) {
    auto loader = std::unique_ptr<InvertedIndexLoader>(
        new InvertedIndexLoader(std::move(source), std::move(options)));
    (void)DeriveCaps(loader->options_.params);
    if (const auto* legacy =
            std::get_if<LegacyIndexSource>(&*loader->source_)) {
        (void)ReadPersistedEntries(*legacy->source);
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
    const bool use_async =
        legacy ? legacy->use_async
               : std::holds_alternative<
                     std::shared_ptr<storage::AsyncIndexEntryReader>>(
                     std::get<PackedIndexSource>(*source_).reader);
    auto source = std::move(*source_);
    source_.reset();
    auto load = [source = std::move(source),
                 options = options_](OpContext* ctx) mutable {
        return LoadStorage<T>(source, options, ctx);
    };
    auto slot =
        cachinglayer::Manager::GetInstance()
            .CreateCacheSlot<InvertedIndexStorage<T>>(
                std::make_unique<
                    SingleCellIndexStorageTranslator<InvertedIndexStorage<T>>>(
                    cache, use_async, std::move(load)),
                context);
    auto index = std::make_shared<InvertedIndex<T>>(std::move(slot), metadata);
    if (auto spec = JsonProjectedSpec(options_.params, count)) {
        return JsonPathIndex::FromStorage(std::move(index), std::move(*spec));
    }
    return index;
}

template <typename T>
folly::coro::Task<std::unique_ptr<InvertedIndexStorage<T>>>
InvertedIndexLoader::LoadStorage(OpenedIndexSource& source,
                                 const storage::LoadOptions& options,
                                 milvus::OpContext* context) {
    if (auto* packed = std::get_if<PackedIndexSource>(&source)) {
        return RunPackedIndexLoad<std::unique_ptr<InvertedIndexStorage<T>>>(
            *packed,
            options,
            [version = packed->scalar_index_build_version](
                const auto& directory, const auto& metadata, const auto& opts) {
                return PlanPacked(directory, metadata, opts, version);
            },
            &FinishPackedStorage<T>,
            context);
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
            auto loaded = co_await LoadState(
                use_async, files, opts, ParseRuntimeParams(opts.params));
            co_await FinalizeJsonScalarValidity(loaded, opts, use_async);
            auto storage = MakeStorage<T>(std::move(loaded), opts);
            storage->json_exists = co_await LoadJsonExists(
                use_async, std::move(projection), files, storage->count_);
            co_return storage;
        },
        context);
}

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
                                const storage::LoadOptions& opts,
                                int32_t scalar_index_build_version) {
    auto state = std::make_shared<PackedInvertedState>();
    state->scalar_index_build_version = scalar_index_build_version;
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
