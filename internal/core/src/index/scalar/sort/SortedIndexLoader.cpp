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
#include "storage/LocalFileIOPool.h"
#include "common/OpContext.h"
#include "index/scalar/sort/SortedIndexLoader.h"
#include "index/PackedIndexLoad.h"
#include "index/LegacyIndexLoad.h"
#include "index/LegacyIndexLoad-inl.h"
#include "index/PackedIndexLoad-inl.h"
#include "index/SingleCellIndexStorageTranslator.h"
#include "cachinglayer/Manager.h"

#include <cerrno>
#include <cmath>
#include <cstring>
#include <fcntl.h>
#include <filesystem>
#include <limits>
#include <optional>
#include <string_view>
#include <sys/mman.h>
#include <sys/stat.h>
#include <type_traits>
#include <unistd.h>
#include <utility>
#include <vector>

#include "index/ParamUtils.h"
#include "index/IndexLoadUtils.h"
#include "index/Meta.h"
#include "index/LoadResource.h"
#include "common/EasyAssert.h"
#include "common/OpContext.h"
#include "index/scalar/ScalarIndexUtils.h"
#include "storage/ThreadPools.h"
#include "storage/artifact/LocalFileUtils.h"
#include "index/Families.h"
#include "index/Utils.h"
#include "index/contracts/Registry.h"
#include "index/scalar/json/JsonProjectedIndexLoad.h"
#include "index/scalar/sort/SortedIndexFormat.h"
#include "index/scalar/sort/SortedIndexReader.h"
#include "index/scalar/sort/BlockedSortedIndex.h"
#include "index/scalar/sort/SortedBlockTranslator.h"
#include "nlohmann/json.hpp"

namespace milvus::index {
namespace {

/**
 * @brief Normalized runtime field semantics used to interpret persisted data.
 */
struct RuntimeParams {
    DataType field_type{DataType::NONE};
    DataType value_type{DataType::NONE};
    bool nested{false};
    bool element_nullable{false};
    bool value_lookup{true};
    bool one_value_per_coordinate{true};
};

size_t
ReadBlockCount(const nlohmann::json& meta, std::string_view key) {
    const auto it = meta.find(key);
    if (it == meta.end() || !it->is_number_integer() || *it < 0 ||
        it->get<uint64_t>() > INT32_MAX) {
        ThrowInfo(DataFormatBroken, "invalid sorted block count '{}'", key);
    }
    return it->get<size_t>();
}

bool
UsesBlockedFormat(const nlohmann::json* metadata, const Config& params) {
    const auto engine = sort_format::EngineVersion(params);
    if (!metadata || !metadata->contains(sort_format::kBlockVersion)) {
        if (engine >= sort_format::kMinBlockedEngineVersion) {
            ThrowInfo(DataFormatBroken, "missing sorted block format version");
        }
        return false;
    }
    const auto& version = metadata->at(sort_format::kBlockVersion);
    if (!version.is_number_integer() || version < 0) {
        ThrowInfo(DataFormatBroken,
                  "invalid sorted block version {}",
                  version.dump());
    }
    if (version != sort_format::kBlockedFormatVersion) {
        ThrowInfo(
            Unsupported, "unsupported sorted block version {}", version.dump());
    }
    if (engine < sort_format::kMinBlockedEngineVersion) {
        ThrowInfo(DataFormatBroken,
                  "sorted block layout disagrees with engine version {}",
                  engine);
    }
    return true;
}

// Normalize field/value types and row-versus-element semantics before
// decoding.
RuntimeParams
ParseRuntimeParams(const Config& params) {
    RuntimeParams result;
    result.field_type =
        ReadDataTypeParam(params, "field_type").value_or(DataType::NONE);
    const auto element_type =
        ReadCompatibleScalarArrayElementType(params, "sorted");
    const auto configured =
        ReadDataTypeParam(params, "value_type").value_or(DataType::NONE);
    if (result.field_type == DataType::NONE && element_type != DataType::NONE) {
        result.field_type = DataType::ARRAY;
    }
    result.nested = ReadRequiredNestedParam(params, "sorted loader");
    result.element_nullable =
        GetValueFromConfigOrFallback<bool>(params, ELEMENT_NULLABLE, false);

    if (result.field_type == DataType::JSON) {
        if (result.nested) {
            ThrowInfo(DataTypeInvalid,
                      "nested sorted input requires ARRAY field_type");
        }
        if (element_type != DataType::NONE) {
            ThrowInfo(DataTypeInvalid,
                      "sorted JSON field conflicts with element type {}",
                      static_cast<int>(element_type));
        }
        if (configured == DataType::NONE || configured == DataType::ARRAY ||
            configured == DataType::JSON) {
            ThrowInfo(DataTypeInvalid,
                      "sorted JSON input requires a concrete cast "
                      "value_type");
        }
        result.value_type = configured;
    } else if (result.field_type == DataType::ARRAY) {
        if (configured != DataType::NONE && configured != DataType::ARRAY &&
            element_type != DataType::NONE &&
            !ScalarValueTypesMatch(configured, element_type)) {
            ThrowInfo(DataTypeInvalid,
                      "sorted ARRAY value_type {} conflicts with element type "
                      "{}",
                      static_cast<int>(configured),
                      static_cast<int>(element_type));
        }
        result.value_type =
            element_type != DataType::NONE
                ? element_type
                : (configured != DataType::ARRAY ? configured : DataType::NONE);
    } else {
        if (result.nested) {
            ThrowInfo(DataTypeInvalid,
                      "nested sorted input requires ARRAY field_type");
        }
        if (element_type != DataType::NONE) {
            ThrowInfo(DataTypeInvalid,
                      "sorted scalar field_type {} conflicts with element "
                      "type {}",
                      static_cast<int>(result.field_type),
                      static_cast<int>(element_type));
        }
        if (configured == DataType::ARRAY) {
            ThrowInfo(DataTypeInvalid,
                      "sorted scalar input cannot use ARRAY value_type");
        }
        if (configured != DataType::NONE &&
            result.field_type != DataType::NONE &&
            !ScalarValueTypesMatch(configured, result.field_type)) {
            ThrowInfo(DataTypeInvalid,
                      "sorted value_type {} conflicts with field_type {}",
                      static_cast<int>(configured),
                      static_cast<int>(result.field_type));
        }
        result.value_type =
            configured != DataType::NONE ? configured : result.field_type;
    }
    if (result.value_type == DataType::NONE ||
        result.value_type == DataType::ARRAY) {
        ThrowInfo(DataTypeInvalid,
                  "sorted loader requires a concrete value type");
    }
    result.one_value_per_coordinate = (result.field_type != DataType::ARRAY &&
                                       !IsJsonArrayProjection(params)) ||
                                      result.nested;
    result.value_lookup = result.one_value_per_coordinate;
    return result;
}

// Read one native-layout scalar and require an exact sizeof(T) entry.
template <typename T>
folly::coro::Task<T>
ReadRequiredPod(bool use_async,
                storage::FileSource& source,
                std::string_view name) {
    if (!source.HasEntry(name)) {
        ThrowInfo(
            DataFormatBroken, "sorted artifact entry {} is missing", name);
    }
    const auto bytes = co_await source.ReadEntryAsync(name, use_async);
    if (bytes.size() != sizeof(T)) {
        ThrowInfo(DataFormatBroken,
                  "sorted artifact entry {} has size {}, expected {}",
                  name,
                  bytes.size(),
                  sizeof(T));
    }
    T result;
    std::memcpy(&result, bytes.data(), sizeof(result));
    co_return result;
}

// Treat a missing legacy metadata entry as absent; validate present entries
// strictly.
template <typename T>
folly::coro::Task<std::optional<T>>
ReadOptionalPod(bool use_async,
                storage::FileSource& source,
                std::string_view name) {
    if (!source.HasEntry(name)) {
        co_return std::nullopt;
    }
    co_return (co_await ReadRequiredPod<T>(use_async, source, name));
}

/** @brief Persisted coordinate count and optional legacy nesting metadata. */
struct CommonMeta {
    size_t count{0};
    bool nested{false};
    bool has_nested{false};
};

/** @brief Numeric posting count alongside the shared coordinate-domain metadata. */
struct NumericMeta : CommonMeta {
    size_t index_length{0};
};

// Read numeric metadata, falling back to entry count for legacy artifacts
// without row count.
folly::coro::Task<NumericMeta>
ReadNumericMeta(bool use_async, storage::FileSource& source) {
    NumericMeta result;
    result.index_length = (co_await ReadRequiredPod<size_t>(
        use_async, source, sort_format::kIndexLength));
    result.count = (co_await ReadOptionalPod<size_t>(
                        use_async, source, sort_format::kLegacyNumRows))
                       .value_or(result.index_length);
    if (auto nested = (co_await ReadOptionalPod<bool>(
            use_async, source, sort_format::kLegacyNested))) {
        result.nested = *nested;
        result.has_nested = true;
    }
    co_return result;
}

// Read string metadata and reject unsupported persisted layout versions.
folly::coro::Task<CommonMeta>
ReadStringMeta(bool use_async, storage::FileSource& source) {
    CommonMeta result;
    auto version = (co_await ReadRequiredPod<uint32_t>(
        use_async, source, sort_format::kVersion));
    result.count = (co_await ReadRequiredPod<size_t>(
        use_async, source, sort_format::kLegacyNumRows));
    if (auto nested = (co_await ReadOptionalPod<bool>(
            use_async, source, sort_format::kLegacyNested))) {
        result.nested = *nested;
        result.has_nested = true;
    }
    if (!sort_format::IsSupportedStringVersion(version)) {
        ThrowInfo(Unsupported,
                  "unsupported sorted string version {}, expected {} or {}",
                  version,
                  sort_format::kStringVersion,
                  sort_format::kStringWrappedVersion);
    }
    co_return result;
}

// Reject conflicting persisted/runtime domains; legacy artifacts without
// persisted nested metadata are always row-domain.
void
ResolveNested(CommonMeta& meta, bool runtime_nested) {
    if (meta.nested != runtime_nested) {
        ThrowInfo(DataFormatBroken,
                  "sorted persisted nested value {} disagrees with runtime "
                  "value {}",
                  meta.nested,
                  runtime_nested);
    }
}

bool
ReadPackedNested(const nlohmann::json& metadata) {
    if (!metadata.contains(sort_format::kNested)) {
        return false;
    }
    return ReadRequiredIndexMeta<bool>(metadata, sort_format::kNested.data());
}

// Enforce the int32 coordinate domain used by sorted reverse offsets.
void
CheckCount(size_t count) {
    if (count > static_cast<size_t>(std::numeric_limits<int32_t>::max())) {
        ThrowInfo(DataFormatBroken,
                  "sorted coordinate count {} exceeds int32 domain",
                  count);
    }
}

// Compute persisted payload sizes without wrapping before allocation or
// mapping.
size_t
CheckedMultiply(size_t left, size_t right, std::string_view label) {
    if (right != 0 && left > std::numeric_limits<size_t>::max() / right) {
        ThrowInfo(DataFormatBroken, "sorted {} byte size overflows", label);
    }
    return left * right;
}

// Create a closed staging file whose path guard removes it until ownership
// transfers.
storage::LocalEntryGuard
CreateLocalFile(const std::string& configured_dir, std::string_view prefix) {
    const auto directory = configured_dir.empty()
                               ? std::filesystem::temp_directory_path()
                               : std::filesystem::path(configured_dir);
    std::error_code error;
    std::filesystem::create_directories(directory, error);
    if (error) {
        ThrowInfo(FileCreateFailed,
                  "failed to create sorted staging directory {}: {}",
                  directory.string(),
                  error.message());
    }
    storage::LocalEntryGuard file(
        (directory / (std::string(prefix) + "_XXXXXX")).string());
    const auto fd = mkstemp(file.MutablePath());
    if (fd == -1) {
        const auto error = errno;
        static_cast<void>(file.Release());
        ThrowInfo(FileCreateFailed,
                  "failed to create sorted staging file in {}: {}",
                  directory.string(),
                  std::strerror(error));
    }
    storage::FileDescriptorGuard descriptor(fd);
    return file;
}

// Stage and check the exact entry size before allocating its final typed
// vector.
template <typename T>
folly::coro::Task<std::shared_ptr<std::vector<T>>>
ReadEntryVector(bool use_async,
                const storage::LoadOptions& opts,
                storage::FileSource& source,
                std::string_view name,
                size_t expected_bytes,
                const std::string& staging_dir) {
    const auto priority = milvus::ResolveLoadPriority(opts.op_ctx);
    auto run_io = [&]() -> folly::coro::Task<std::shared_ptr<std::vector<T>>> {
        if (!source.HasEntry(name)) {
            ThrowInfo(
                DataFormatBroken, "sorted artifact entry {} is missing", name);
        }
        if (expected_bytes % sizeof(T) != 0) {
            ThrowInfo(DataFormatBroken,
                      "sorted entry {} size is not element aligned",
                      name);
        }
        auto file = CreateLocalFile(staging_dir, "sorted_heap");
        co_await source.ReadEntryToLocalFileAsync(name, file.Path(), use_async);
        const auto actual = storage::LocalFileSize(
            file.Path(), "failed to size sorted staging file");
        if (actual != expected_bytes) {
            ThrowInfo(DataFormatBroken,
                      "sorted entry {} has size {}, expected {}",
                      name,
                      actual,
                      expected_bytes);
        }
        auto result =
            std::make_shared<std::vector<T>>(expected_bytes / sizeof(T));
        if (expected_bytes == 0) {
            co_return result;
        }
        const auto fd = open(file.Path().c_str(), O_RDONLY);
        if (fd == -1) {
            ThrowInfo(FileOpenFailed,
                      "failed to open sorted staging file {}: {}",
                      file.Path(),
                      std::strerror(errno));
        }
        storage::FileDescriptorGuard descriptor(fd);
        storage::ReadAll(descriptor.Get(),
                         result->data(),
                         expected_bytes,
                         file.Path(),
                         "sorted staging file");
        co_return result;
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

// Stage and map an entry with a retained file owner; an empty entry returns
// null.
folly::coro::Task<std::shared_ptr<SortedMmapOwner>>
MapEntry(bool use_async,
         const storage::LoadOptions& opts,
         storage::FileSource& source,
         std::string_view name,
         const std::string& staging_dir,
         std::optional<size_t> expected_bytes = std::nullopt) {
    const auto priority = milvus::ResolveLoadPriority(opts.op_ctx);
    auto run_io = [&]() -> folly::coro::Task<std::shared_ptr<SortedMmapOwner>> {
        if (!source.HasEntry(name)) {
            ThrowInfo(
                DataFormatBroken, "sorted artifact entry {} is missing", name);
        }
        auto file = CreateLocalFile(staging_dir, "sorted_mmap");
        co_await source.ReadEntryToLocalFileAsync(name, file.Path(), use_async);
        const auto size = storage::LocalFileSize(
            file.Path(), "failed to size sorted staging file");
        if (expected_bytes.has_value() && size != *expected_bytes) {
            ThrowInfo(DataFormatBroken,
                      "sorted entry {} has size {}, expected {}",
                      name,
                      size,
                      *expected_bytes);
        }
        if (size == 0) {
            co_return nullptr;
        }
        storage::MappedRegionGuard mapping;
        {
            const auto fd = open(file.Path().c_str(), O_RDONLY);
            if (fd == -1) {
                ThrowInfo(FileOpenFailed,
                          "failed to open sorted mmap file {}: {}",
                          file.Path(),
                          std::strerror(errno));
            }
            storage::FileDescriptorGuard descriptor(fd);
            auto* mapped = static_cast<char*>(
                mmap(nullptr, size, PROT_READ, MAP_PRIVATE, fd, 0));
            const auto saved_errno = errno;
            if (mapped == MAP_FAILED) {
                ThrowInfo(MmapError,
                          "failed to mmap sorted file {}: {}",
                          file.Path(),
                          std::strerror(saved_errno));
            }
            mapping = storage::MappedRegionGuard(mapped, size);
        }
        auto owner = std::make_shared<SortedMmapOwner>(
            mapping.Data(), size, size, file.Path());
        mapping.Release();
        static_cast<void>(file.Release());
        co_return owner;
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

// Decode byte-packed validity only after checking its length against the row
// count.
TargetBitmap
DecodePackedValidity(const std::vector<uint8_t>& bytes, size_t count) {
    const auto expected = (count + 7) / 8;
    if (bytes.size() != expected) {
        ThrowInfo(DataFormatBroken,
                  "sorted packed validity has size {}, expected {}",
                  bytes.size(),
                  expected);
    }
    TargetBitmap result(count, false);
    for (size_t i = 0; i < count; ++i) {
        if ((bytes[i / 8] & static_cast<uint8_t>(1U << (i % 8))) != 0) {
            result.set(i);
        }
    }
    return result;
}

// Rebuild validity and reverse offsets; require unique coordinates where the
// domain demands it.
template <typename T>
std::pair<TargetBitmap, std::shared_ptr<std::vector<int32_t>>>
RebuildNumericAux(const IndexStructure<T>* data,
                  size_t size,
                  size_t count,
                  const RuntimeParams& params) {
    TargetBitmap validity(count, false);
    auto offsets = std::make_shared<std::vector<int32_t>>(count, -1);
    for (size_t i = 0; i < size; ++i) {
        if (data[i].idx_ < 0 || static_cast<size_t>(data[i].idx_) >= count) {
            ThrowInfo(DataFormatBroken,
                      "sorted numeric row {} exceeds count {}",
                      data[i].idx_,
                      count);
        }
        const auto row = static_cast<size_t>(data[i].idx_);
        if (params.one_value_per_coordinate && validity[row]) {
            ThrowInfo(DataFormatBroken,
                      "sorted scalar row {} has multiple values",
                      row);
        }
        validity.set(row);
        (*offsets)[row] = static_cast<int32_t>(i);
    }
    if (params.nested && !params.element_nullable && !validity.all()) {
        ThrowInfo(DataFormatBroken,
                  "sorted nested data does not cover every element "
                  "coordinate");
    }
    return {std::move(validity), std::move(offsets)};
}

// Load heap or mmap numeric data and rebuild the auxiliary state omitted by
// legacy artifacts.
template <typename T>
folly::coro::Task<typename SortedIndexStorage<T>::OpenArgs>
LoadNumericState(bool use_async,
                 storage::FileSource& source,
                 const storage::LoadOptions& opts,
                 NumericMeta meta,
                 const RuntimeParams& params) {
    static_assert(std::is_trivially_copyable_v<IndexStructure<T>>);
    ResolveNested(meta, params.nested);
    CheckCount(meta.count);
    if (meta.index_length >
        static_cast<size_t>(std::numeric_limits<int32_t>::max())) {
        ThrowInfo(DataFormatBroken,
                  "sorted numeric entry count {} exceeds int32 domain",
                  meta.index_length);
    }
    const auto data_bytes = CheckedMultiply(
        meta.index_length, sizeof(IndexStructure<T>), "numeric data");

    typename SortedIndexStorage<T>::OpenArgs args;
    args.storage.size = meta.index_length;
    if (opts.enable_mmap && data_bytes != 0) {
        auto owner = (co_await MapEntry(use_async,
                                        opts,
                                        source,
                                        sort_format::kIndexData,
                                        opts.mmap_dir_path,
                                        data_bytes));
        args.storage.data =
            reinterpret_cast<const IndexStructure<T>*>(owner->Data());
        args.storage.data_owner = owner;
        args.storage.data_file_bytes = owner->MappedSize();
    } else {
        auto owner = (co_await ReadEntryVector<IndexStructure<T>>(
            use_async,
            opts,
            source,
            sort_format::kIndexData,
            data_bytes,
            opts.mmap_dir_path));
        args.storage.data = owner->data();
        args.storage.data_owner = owner;
        args.storage.data_heap_bytes =
            owner->capacity() * sizeof(IndexStructure<T>);
    }
    auto rebuilt = RebuildNumericAux(
        args.storage.data, args.storage.size, meta.count, params);
    args.state.valid_bitset =
        std::make_shared<const TargetBitmap>(std::move(rebuilt.first));
    args.state.idx_to_offsets = rebuilt.second->data();
    args.state.idx_to_offsets_size = rebuilt.second->size();
    args.state.idx_to_offsets_heap_bytes =
        rebuilt.second->capacity() * sizeof(int32_t);
    args.state.idx_to_offsets_owner = std::move(rebuilt.second);

    args.state.total_num_rows = meta.count;
    args.state.value_type = params.value_type;
    args.state.nested = meta.nested;
    args.state.value_lookup = params.value_lookup;
    co_return args;
}

// Load the legacy string layout and validity, then rebuild reverse offsets.
folly::coro::Task<SortedIndexReader<std::string_view>::OpenArgs>
LoadStringState(bool use_async,
                storage::FileSource& source,
                const storage::LoadOptions& opts,
                CommonMeta meta,
                const RuntimeParams& params) {
    ResolveNested(meta, params.nested);
    CheckCount(meta.count);
    if (!source.HasEntry(sort_format::kIndexData) ||
        !source.HasEntry(sort_format::kValidBitset)) {
        ThrowInfo(DataFormatBroken,
                  "sorted string artifact requires index_data and "
                  "valid_bitset");
    }

    SortedIndexReader<std::string_view>::OpenArgs args;
    if (opts.enable_mmap) {
        auto owner = (co_await MapEntry(use_async,
                                        opts,
                                        source,
                                        sort_format::kIndexData,
                                        opts.mmap_dir_path));
        if (owner == nullptr) {
            ThrowInfo(DataFormatBroken, "sorted string index_data is empty");
        }
        args.storage.layout =
            SortedStringLayout::FromPackedMmap(std::move(owner));
    } else {
        auto packed =
            co_await source.ReadEntryAsync(sort_format::kIndexData, use_async);
        args.storage.layout =
            SortedStringLayout::FromPackedHeap(std::move(packed));
    }
    const auto validity =
        co_await source.ReadEntryAsync(sort_format::kValidBitset, use_async);
    args.state.valid_bitset = std::make_shared<const TargetBitmap>(
        DecodePackedValidity(validity, meta.count));

    auto offsets = std::make_shared<std::vector<int32_t>>(
        args.storage.layout->BuildOffsets(meta.count));
    args.state.idx_to_offsets = offsets->data();
    args.state.idx_to_offsets_size = offsets->size();
    args.state.idx_to_offsets_heap_bytes =
        offsets->capacity() * sizeof(int32_t);
    args.state.idx_to_offsets_owner = std::move(offsets);

    args.state.total_num_rows = meta.count;
    args.state.value_type = params.value_type;
    args.state.nested = meta.nested;
    args.state.value_lookup = params.value_lookup;
    co_return args;
}

/**
 * @brief Per-load payload owners and decoding state, retained by IndexLoadPlan.
 */
enum class SortedPart { Whole, Keys, Forward };

struct PackedSortedState {
    SortedPart part{SortedPart::Whole};
    RuntimeParams params;
    NumericMeta meta;
    JsonProjectedOpenPlan projection;
    size_t projection_rows{0};
    std::shared_ptr<TargetBitmap> validity;
    std::shared_ptr<void> data_owner;
    void* data{nullptr};
    size_t data_bytes{0};
    size_t data_heap_bytes{0};
    std::shared_ptr<std::vector<uint8_t>> string_data;
    std::shared_ptr<std::vector<int32_t>> offsets;
    std::shared_ptr<storage::IndexFileTarget> data_file;
    std::shared_ptr<storage::IndexFileTarget> offsets_file;
    bool has_offsets{false};
};

// Register a prepared mmap destination, transferring temporary-path cleanup
// to the target.
std::shared_ptr<storage::IndexFileTarget>
PlanSortedFile(IndexLoadPlan& plan,
               std::string_view name,
               size_t bytes,
               const storage::LoadOptions& opts) {
    auto local = CreateLocalFile(opts.mmap_dir_path, "sorted_mmap");
    auto file =
        std::make_shared<storage::IndexFileTarget>(local.Path(), bytes, true);
    file->Prepare(storage::io::GetPriorityFromLoadPriority(
        milvus::ResolveLoadPriority(opts.op_ctx)));
    static_cast<void>(local.Release());
    plan.entries.push_back(
        {std::string(name), storage::FileEntryTarget{file, 0, bytes}});
    return file;
}

// Map a completed nonempty target; its owner retains the view and path for
// the reader.
std::shared_ptr<SortedMmapOwner>
MapSortedTarget(const storage::IndexFileTarget& file) {
    AssertInfo(file.Prepared() && file.file_size != 0,
               "sorted mmap target is not prepared");
    const auto fd = ::open(file.path.c_str(), O_RDONLY | O_CLOEXEC);
    if (fd < 0) {
        ThrowInfo(FileOpenFailed,
                  "failed to open sorted target {}: {}",
                  file.path,
                  std::strerror(errno));
    }
    storage::FileDescriptorGuard descriptor(fd);
    auto* data = static_cast<char*>(
        ::mmap(nullptr, file.file_size, PROT_READ, MAP_PRIVATE, fd, 0));
    if (data == MAP_FAILED) {
        ThrowInfo(MmapError,
                  "failed to map sorted target {}: {}",
                  file.path,
                  std::strerror(errno));
    }
    storage::MappedRegionGuard guard(data, file.file_size);
    auto owner = std::make_shared<SortedMmapOwner>(
        data, file.file_size, file.file_size, file.path);
    guard.Release();
    return owner;
}

// Attach persisted auxiliary arrays directly; only missing arrays need a
// payload scan to rebuild them before publication.
template <typename T, typename Cell>
std::unique_ptr<Cell>
FinishPackedSortedState(PackedSortedState& state,
                        std::shared_ptr<SortedMmapOwner> data_mapping,
                        std::shared_ptr<SortedMmapOwner> offsets_mapping) {
    constexpr bool string = std::is_same_v<T, std::string_view>;
    typename SortedIndexStorage<T>::OpenArgs args;
    if (state.part != SortedPart::Forward) {
        if constexpr (string) {
            if (state.data_file) {
                args.storage.layout =
                    SortedStringLayout::FromPackedMmap(std::move(data_mapping));
            } else {
                args.storage.layout = SortedStringLayout::FromPackedHeap(
                    std::move(*state.string_data));
            }
        } else {
            args.storage.size = state.meta.index_length;
            if (state.data_file) {
                auto owner = std::move(data_mapping);
                args.storage.data =
                    reinterpret_cast<const IndexStructure<T>*>(owner->Data());
                args.storage.data_owner = owner;
                args.storage.data_file_bytes = owner->MappedSize();
            } else {
                args.storage.data =
                    static_cast<const IndexStructure<T>*>(state.data);
                args.storage.data_owner = state.data_owner;
                args.storage.data_heap_bytes = state.data_heap_bytes;
            }
        }
    }
    if (state.has_offsets) {
        if (state.offsets_file) {
            auto owner = std::move(offsets_mapping);
            args.state.idx_to_offsets =
                reinterpret_cast<const int32_t*>(owner->Data());
            args.state.idx_to_offsets_owner = owner;
            args.state.idx_to_offsets_file_bytes = owner->MappedSize();
        } else {
            args.state.idx_to_offsets = state.offsets->data();
            args.state.idx_to_offsets_owner = state.offsets;
            args.state.idx_to_offsets_heap_bytes =
                state.offsets->capacity() * sizeof(int32_t);
        }
        args.state.idx_to_offsets_size = state.meta.count;
        args.state.valid_bitset = state.validity;
    } else if (state.part == SortedPart::Keys) {
        // The reverse map has its own cache cells. Never rebuild it from a
        // partial posting stream.
        if constexpr (string) {
            if (args.storage.layout->UniqueCount() != state.meta.index_length) {
                ThrowInfo(
                    DataFormatBroken,
                    "sorted dictionary length disagrees with block directory");
            }
        }
    } else if constexpr (string) {
        auto owner = std::make_shared<std::vector<int32_t>>(
            args.storage.layout->BuildOffsets(state.meta.count));
        args.state.idx_to_offsets = owner->data();
        args.state.idx_to_offsets_size = owner->size();
        args.state.idx_to_offsets_heap_bytes =
            owner->capacity() * sizeof(int32_t);
        args.state.idx_to_offsets_owner = owner;
        args.state.valid_bitset = state.validity;
    } else {
        auto rebuilt = RebuildNumericAux(args.storage.data,
                                         args.storage.size,
                                         state.meta.count,
                                         state.params);
        args.state.valid_bitset =
            std::make_shared<TargetBitmap>(std::move(rebuilt.first));
        args.state.idx_to_offsets = rebuilt.second->data();
        args.state.idx_to_offsets_size = rebuilt.second->size();
        args.state.idx_to_offsets_heap_bytes =
            rebuilt.second->capacity() * sizeof(int32_t);
        args.state.idx_to_offsets_owner = std::move(rebuilt.second);
    }
    args.state.total_num_rows = state.meta.count;
    args.state.value_type = state.params.value_type;
    args.state.nested = state.meta.nested;
    args.state.value_lookup = state.params.value_lookup;
    return std::make_unique<Cell>(std::move(args));
}

}  // namespace

/** @brief Validated metadata reused by Load; no reader or payload ownership. */
struct SortedIndexLoader::PreparedState {
    bool blocked{false};
    SortedPart part{SortedPart::Whole};
    std::optional<size_t> block;
    size_t projection_rows{0};
    RuntimeParams params;
    NumericMeta meta;
};

SortedIndexLoader::SortedIndexLoader(OpenedIndexSource source,
                                     storage::LoadOptions options)
    : source_(std::move(source)), options_(std::move(options)) {
}

SortedIndexLoader::~SortedIndexLoader() = default;

SortedIndexLoader::PreparedState
SortedIndexLoader::PreparePackedState(const storage::IndexEntryDirectory&,
                                      const nlohmann::json& metadata,
                                      const storage::LoadOptions& options) {
    PreparedState state;
    state.params = ParseRuntimeParams(options.params);
    state.meta.count =
        ReadRequiredIndexMeta<size_t>(metadata, sort_format::kNumRows.data());
    CheckCount(state.meta.count);
    state.meta.has_nested = metadata.contains(sort_format::kNested);
    state.meta.nested = ReadPackedNested(metadata);
    ResolveNested(state.meta, state.params.nested);
    const bool string = IsStringDataType(state.params.value_type);
    if (string) {
        const auto it = metadata.find(sort_format::kVersion);
        if (it == metadata.end() || !it->is_number_integer() || *it < 0 ||
            *it > std::numeric_limits<uint32_t>::max()) {
            ThrowInfo(DataFormatBroken,
                      "sorted string version must be a uint32 integer");
        }
        const auto version = it->get<uint32_t>();
        if (!sort_format::IsSupportedStringVersion(version)) {
            ThrowInfo(
                Unsupported, "unsupported sorted string version {}", version);
        }
    } else {
        state.meta.index_length = ReadRequiredIndexMeta<size_t>(
            metadata, sort_format::kIndexLength.data());
        CheckCount(state.meta.index_length);
    }
    return state;
}

folly::coro::Task<std::unique_ptr<IndexLoader>>
SortedIndexLoader::Create(OpenedIndexSource source,
                          storage::LoadOptions options) {
    auto loader = std::unique_ptr<SortedIndexLoader>(
        new SortedIndexLoader(std::move(source), std::move(options)));
    auto state = std::make_unique<PreparedState>();
    if (const auto* packed =
            std::get_if<PackedIndexSource>(&*loader->source_)) {
        const auto& metadata = packed->Metadata();
        if (UsesBlockedFormat(&metadata, loader->options_.params)) {
            state->blocked = true;
            state->params = ParseRuntimeParams(loader->options_.params);
            if (!metadata.contains(sort_format::kValueType) ||
                !metadata.at(sort_format::kValueType).is_number_integer() ||
                metadata.at(sort_format::kValueType) !=
                    static_cast<int>(state->params.value_type)) {
                ThrowInfo(
                    DataFormatBroken,
                    "sorted block value type disagrees with field metadata");
            }
            state->meta.count = ReadBlockCount(metadata, sort_format::kNumRows);
            state->meta.has_nested = true;
            state->meta.nested = ReadRequiredIndexMeta<bool>(
                metadata, sort_format::kNested.data());
            ResolveNested(state->meta, state->params.nested);
            const auto blocks = metadata.find(sort_format::kBlocks);
            const auto forward = metadata.find(sort_format::kForwardBlocks);
            if (!state->meta.count || blocks == metadata.end() ||
                !blocks->is_array() || forward == metadata.end() ||
                !forward->is_array() || forward->empty() ||
                forward->size() > state->meta.count ||
                blocks->size() > INT32_MAX - forward->size()) {
                ThrowInfo(DataFormatBroken, "invalid sorted block directory");
            }
        } else {
            *state = PreparePackedState(
                packed->Directory(), metadata, loader->options_);
        }
    } else {
        UsesBlockedFormat(nullptr, loader->options_.params);
        const auto& legacy = std::get<LegacyIndexSource>(*loader->source_);
        state->params = ParseRuntimeParams(loader->options_.params);
        if (IsStringDataType(state->params.value_type)) {
            static_cast<CommonMeta&>(state->meta) =
                co_await ReadStringMeta(legacy.use_async, *legacy.source);
        } else {
            state->meta =
                co_await ReadNumericMeta(legacy.use_async, *legacy.source);
        }
        ResolveNested(state->meta, state->params.nested);
        CheckCount(state->meta.count);
        CheckCount(state->meta.index_length);
    }
    loader->state_ = std::move(state);
    co_return loader;
}

folly::coro::Task<bool>
SortedIndexLoader::CheckNestedCompatible(const OpenedIndexSource& source,
                                         const Config& params) {
    const bool runtime_nested =
        ReadRequiredNestedParam(params, "sorted loader");
    if (const auto* packed = std::get_if<PackedIndexSource>(&source)) {
        UsesBlockedFormat(&packed->Metadata(), params);
        co_return ReadPackedNested(packed->Metadata()) == runtime_nested;
    }
    UsesBlockedFormat(nullptr, params);
    const auto& legacy = std::get<LegacyIndexSource>(source);
    const auto persisted = co_await ReadOptionalPod<bool>(
        legacy.use_async, *legacy.source, sort_format::kLegacyNested);
    co_return persisted.value_or(false) == runtime_nested;
}

template <typename T>
IndexPtr
SortedIndexLoader::LoadTyped(milvus::OpContext* context,
                             const IndexCacheConfig& cache) {
    auto caps = DeriveCaps(options_.params);
    caps.json_paths = false;
    const IndexMetadata metadata{
        caps,
        state_->meta.nested ? Domain::Element : Domain::Row,
        state_->params.value_type,
        static_cast<int64_t>(state_->meta.count)};
    if (state_->blocked) {
        return LoadBlocks<T>(context, cache, metadata);
    }
    const auto* legacy = std::get_if<LegacyIndexSource>(&*source_);
    const bool use_async =
        legacy ? legacy->use_async
               : std::holds_alternative<
                     std::shared_ptr<storage::AsyncIndexEntryReader>>(
                     std::get<PackedIndexSource>(*source_).reader);
    auto source = std::move(*source_);
    source_.reset();
    auto load = [source = std::move(source),
                 options = options_,
                 prepared = *state_](OpContext* ctx) mutable {
        return LoadStorage<T>(source, options, prepared, ctx);
    };
    auto slot =
        cachinglayer::Manager::GetInstance()
            .CreateCacheSlot<SortedIndexStorage<T>>(
                std::make_unique<
                    SingleCellIndexStorageTranslator<SortedIndexStorage<T>>>(
                    cache, use_async, std::move(load)),
                context);
    auto index = std::make_shared<SortedIndex<T>>(std::move(slot), metadata);
    if (auto spec = JsonProjectedSpec(options_.params, metadata.count)) {
        return JsonPathIndex::FromStorage(std::move(index), std::move(*spec));
    }
    return index;
}

namespace {

template <typename T>
owned_t<T>
ReadBound(const nlohmann::json& value) {
    if constexpr (std::is_same_v<T, std::string_view>) {
        if (!value.is_array() || value.size() > 64) {
            ThrowInfo(DataFormatBroken, "invalid sorted string block bound");
        }
        std::string result;
        for (const auto& byte : value) {
            if (!byte.is_number_unsigned() ||
                byte.get<uint64_t>() > UINT8_MAX) {
                ThrowInfo(DataFormatBroken, "invalid sorted string bound byte");
            }
            result.push_back(static_cast<char>(byte.get<uint8_t>()));
        }
        return result;
    } else {
        if constexpr (std::is_same_v<T, bool>) {
            if (!value.is_boolean())
                ThrowInfo(DataFormatBroken, "invalid sorted bool bound");
        } else if constexpr (std::is_integral_v<T>) {
            if (!value.is_number_integer() ||
                (value.is_number_unsigned()
                     ? value.get<uint64_t>() >
                           static_cast<uint64_t>(std::numeric_limits<T>::max())
                     : value.get<int64_t>() < std::numeric_limits<T>::min() ||
                           value.get<int64_t>() >
                               std::numeric_limits<T>::max())) {
                ThrowInfo(DataFormatBroken, "invalid sorted integer bound");
            }
        } else if (!value.is_number() || !std::isfinite(value.get<T>())) {
            ThrowInfo(DataFormatBroken, "invalid sorted floating-point bound");
        }
        return value.get<T>();
    }
}

}  // namespace

template <typename T>
IndexPtr
SortedIndexLoader::LoadBlocks(OpContext* context,
                              const IndexCacheConfig& cache,
                              IndexMetadata metadata) {
    auto source = std::move(std::get<PackedIndexSource>(*source_));
    source_.reset();
    const auto& directory = source.Directory();
    const auto& records = source.Metadata().at(sort_format::kBlocks);
    const bool use_async =
        std::holds_alternative<std::shared_ptr<storage::AsyncIndexEntryReader>>(
            source.reader);
    const auto projection = JsonProjectedSpec(options_.params, metadata.count);
    const auto& forward = source.Metadata().at(sort_format::kForwardBlocks);
    const auto cells = records.size() + forward.size();
    auto blocks = std::make_shared<SortedBlockDirectory<T>>();
    blocks->keys.reserve(records.size());
    blocks->forward.reserve(forward.size());
    std::vector<PreparedState> states;
    std::vector<typename SortedBlockTranslator<T>::Size> sizes;
    states.reserve(cells);
    sizes.reserve(cells);
    size_t ordinal = 0;
    size_t row = 0;
    constexpr bool string = std::is_same_v<T, std::string_view>;
    for (size_t id = 0; id < cells; ++id) {
        const bool key = id < records.size();
        const auto& record = key ? records[id] : forward[id - records.size()];
        auto& start = key ? ordinal : row;
        const auto count = ReadBlockCount(
            record, key ? sort_format::kIndexLength : sort_format::kNumRows);
        if (!count || count > INT32_MAX - start ||
            ReadBlockCount(record,
                           key ? sort_format::kStartOrdinal
                               : sort_format::kStartRow) != start) {
            ThrowInfo(
                DataFormatBroken, "invalid sorted block {} coordinates", id);
        }
        PreparedState prepared;
        prepared.part = key ? SortedPart::Keys : SortedPart::Forward;
        prepared.params = state_->params;
        prepared.meta = state_->meta;
        prepared.meta.count = key ? 0 : count;
        prepared.meta.index_length = key ? count : 0;
        prepared.block = id;
        prepared.projection_rows = state_->meta.count;
        auto& block = (key ? blocks->keys : blocks->forward).emplace_back();
        block.start = start;
        block.count = count;
        block.id = id;
        start += count;
        size_t data = 0, offsets = 0, bitmap_bytes = 0;
        if (key) {
            if (!record.contains(sort_format::kBounds)) {
                ThrowInfo(DataFormatBroken, "missing sorted key bounds");
            }
            const auto& bounds = record.at(sort_format::kBounds);
            if (!bounds.is_null()) {
                if (!bounds.is_array() || bounds.size() != 2) {
                    ThrowInfo(DataFormatBroken, "invalid sorted key bounds");
                }
                block.bounds.emplace(ReadBound<T>(bounds[0]),
                                     ReadBound<T>(bounds[1]));
                // Numeric ties can cross a cut. A string dictionary entry
                // owns the whole posting list and cannot occur twice.
                const auto* previous =
                    id && blocks->keys[id - 1].bounds
                        ? &blocks->keys[id - 1].bounds->second
                        : nullptr;
                if (block.bounds->second < block.bounds->first ||
                    (previous &&
                     (block.bounds->first < *previous ||
                      (string && block.bounds->first == *previous)))) {
                    ThrowInfo(
                        DataFormatBroken, "unordered sorted key block {}", id);
                }
            } else {
                blocks->bounded = false;
            }
            data = directory
                       .At(sort_format::BlockEntry(id, sort_format::kIndexData))
                       .plaintext_size;
            if constexpr (string) {
                if (!sort_format::IsSupportedStringVersion(
                        ReadBlockCount(record, sort_format::kVersion))) {
                    ThrowInfo(Unsupported,
                              "unsupported sorted string block version");
                }
            } else if (data != CheckedMultiply(count,
                                               sizeof(IndexStructure<T>),
                                               "numeric block")) {
                ThrowInfo(
                    DataFormatBroken, "invalid sorted key block {} size", id);
            }
        } else {
            block.valid_count =
                ReadBlockCount(record, sort_format::kValidCount);
            offsets =
                directory
                    .At(sort_format::BlockEntry(id, sort_format::kIdxToOffsets))
                    .plaintext_size;
            bitmap_bytes = ((count + 63) / 64) * sizeof(uint64_t);
            if (block.valid_count > count || row > state_->meta.count ||
                offsets != count * sizeof(int32_t) ||
                directory
                        .At(sort_format::BlockEntry(id,
                                                    sort_format::kValidBitset))
                        .plaintext_size != bitmap_bytes) {
                ThrowInfo(
                    DataFormatBroken, "invalid sorted forward block {}", id);
            }
            blocks->valid_count += block.valid_count;
        }
        typename SortedBlockTranslator<T>::Size size;
        PackedReadEstimate reads;
        for (auto base : {sort_format::kIndexData,
                          sort_format::kIdxToOffsets,
                          sort_format::kValidBitset}) {
            if ((base == sort_format::kIndexData) != key) {
                continue;
            }
            const auto& entry = directory.At(sort_format::BlockEntry(id, base));
            size.encrypted |=
                std::holds_alternative<storage::EncryptedEntrySource>(
                    entry.source);
            reads.AddEntry(
                entry, use_async, !use_async || options_.enable_mmap);
        }
        if (options_.enable_mmap) {
            size.largest_file = std::max(data, offsets);
        }
        const auto payload = static_cast<int64_t>(data + offsets);
        size.resident =
            options_.enable_mmap
                ? cachinglayer::ResourceUsage{static_cast<int64_t>(
                                                  bitmap_bytes),
                                              payload}
                : cachinglayer::ResourceUsage{
                      static_cast<int64_t>(bitmap_bytes) + payload, 0};
        if (id == 0 && projection) {
            const int64_t json_bitmap_bytes =
                sizeof(TargetBitmap) +
                ((state_->meta.count + 63) / 64) * sizeof(uint64_t);
            size.resident.memory_bytes +=
                json_bitmap_bytes *
                (projection->HasExactPathPredicates() ? 2 : 1);
            for (const auto* name :
                 {INDEX_NON_EXIST_OFFSET_FILE_NAME,
                  INDEX_JSON_NULL_VALUE_OFFSET_FILE_NAME,
                  INDEX_JSON_EMPTY_CONTAINER_OFFSET_FILE_NAME}) {
                if (directory.HasEntry(name)) {
                    const auto& entry = directory.At(name);
                    size.staging += entry.plaintext_size;
                    size.encrypted |=
                        std::holds_alternative<storage::EncryptedEntrySource>(
                            entry.source);
                    reads.AddEntry(entry, use_async, !use_async);
                }
            }
        }
        size.bytes = std::min<uint64_t>(reads.storage_bytes, INT64_MAX);
        size.read_scratch = std::min<uint64_t>(reads.scratch_bytes, INT64_MAX);
        block.bytes = size.bytes;
        sizes.emplace_back(size);
        states.emplace_back(std::move(prepared));
    }
    if (row != state_->meta.count ||
        (state_->params.one_value_per_coordinate &&
         (string ? (ordinal > blocks->valid_count ||
                    (ordinal == 0 && blocks->valid_count != 0))
                 : (ordinal != blocks->valid_count)))) {
        ThrowInfo(DataFormatBroken, "incomplete sorted block coverage");
    }
    using Batch = typename SortedBlockTranslator<T>::Batch;
    auto load = [source = std::move(source),
                 options = options_,
                 states = std::move(states)](
                    size_t first, size_t end, OpContext* ctx) mutable {
        return RunPackedIndexLoad<std::unique_ptr<Batch>>(
            source,
            options,
            [&states, first, end](
                const auto& dir, const auto& meta, const auto& opts) {
                IndexLoadPlan plan;
                std::vector<std::any> contexts;
                contexts.reserve(end - first);
                plan.entries.reserve(3 * (end - first) + 1);
                for (size_t id = first; id < end; ++id) {
                    storage::ThrowIfCancelled(opts.op_ctx->cancellation_token,
                                              "plan sorted block");
                    auto child = PlanPacked(dir, meta, opts, &states.at(id));
                    contexts.push_back(std::move(child.load_context));
                    for (auto& entry : child.entries) {
                        plan.entries.push_back(std::move(entry));
                    }
                    child.entries.clear();
                }
                plan.load_context = std::move(contexts);
                plan.coalesce = true;
                return plan;
            },
            +[](IndexLoadPlan& plan,
                const storage::LoadOptions& opts,
                bool async) -> folly::coro::Task<std::unique_ptr<Batch>> {
                auto contexts = std::any_cast<std::vector<std::any>>(
                    std::move(plan.load_context));
                auto result = std::make_unique<Batch>();
                result->reserve(contexts.size());
                for (auto& context : contexts) {
                    storage::ThrowIfCancelled(opts.op_ctx->cancellation_token,
                                              "initialize sorted block");
                    plan.load_context = std::move(context);
                    result->push_back(
                        co_await FinishPackedStorage<T, SortedBlockStorage<T>>(
                            plan, opts, async));
                }
                co_return result;
            },
            ctx);
    };
    auto slot =
        cachinglayer::Manager::GetInstance()
            .CreateCacheSlot<SortedBlockStorage<T>>(
                std::make_unique<SortedBlockTranslator<T>>(
                    cache, std::move(sizes), use_async, std::move(load)),
                context);
    blocks->slot = std::move(slot);
    blocks->pin_budget = sort_format::kReadBatchBytes *
                         (use_async ? sort_format::kMaxConcurrentBatches : 1);
    auto index = std::make_shared<BlockedSortedIndex<T>>(blocks, metadata);
    if (projection) {
        return std::make_shared<JsonPathIndex>(
            std::move(index),
            *projection,
            [blocks](OpContext* ctx) {
                auto storage = blocks->Pin(0, ctx);
                AssertInfo(storage->json_exists,
                           "sorted JSON block lacks existence bitmap");
                return std::shared_ptr<const TargetBitmap>(
                    storage, storage->json_exists.get());
            },
            [blocks](OpContext* ctx) {
                auto storage = blocks->Pin(0, ctx);
                AssertInfo(storage->json_null_values,
                           "sorted JSON block lacks the JSON null bitmap");
                return std::shared_ptr<const TargetBitmap>(
                    storage, storage->json_null_values.get());
            });
    }
    return index;
}

template <typename T>
folly::coro::Task<std::unique_ptr<SortedIndexStorage<T>>>
SortedIndexLoader::LoadStorage(OpenedIndexSource& source,
                               const storage::LoadOptions& options,
                               const PreparedState& prepared,
                               milvus::OpContext* context) {
    if (auto* packed = std::get_if<PackedIndexSource>(&source)) {
        return RunPackedIndexLoad<std::unique_ptr<SortedIndexStorage<T>>>(
            *packed,
            options,
            [&prepared](
                const auto& directory, const auto& metadata, const auto& opts) {
                return PlanPacked(directory, metadata, opts, &prepared);
            },
            &FinishPackedStorage<T>,
            context);
    }
    return RunLegacyLoad<std::unique_ptr<SortedIndexStorage<T>>>(
        std::get<LegacyIndexSource>(source),
        options,
        [&prepared](storage::FileSource& files,
                    const storage::LoadOptions& opts,
                    bool use_async)
            -> folly::coro::Task<std::unique_ptr<SortedIndexStorage<T>>> {
            auto projection =
                PrepareJsonProjectedOpen(families::kSort, files, opts);
            std::unique_ptr<SortedIndexStorage<T>> storage;
            if constexpr (std::is_same_v<T, std::string_view>) {
                storage = std::make_unique<SortedIndexStorage<T>>(
                    co_await LoadStringState(use_async,
                                             files,
                                             opts,
                                             prepared.meta,
                                             prepared.params));
            } else {
                storage = std::make_unique<SortedIndexStorage<T>>(
                    co_await LoadNumericState<T>(use_async,
                                                 files,
                                                 opts,
                                                 prepared.meta,
                                                 prepared.params));
            }
            storage->json_exists =
                co_await LoadJsonExists(use_async,
                                        std::move(projection),
                                        files,
                                        storage->state.total_num_rows);
            co_return storage;
        },
        context);
}

IndexPtr
SortedIndexLoader::Load(milvus::OpContext* context,
                        const IndexCacheConfig& cache) {
    AssertInfo(source_.has_value(),
               "cached sorted construction consumed this loader");
    if (IsStringDataType(state_->params.value_type)) {
        return LoadTyped<std::string_view>(context, cache);
    }
    return sort_format::DispatchPackedNumeric(
        state_->params.value_type,
        [&]<typename T>() { return LoadTyped<T>(context, cache); });
}

ReaderCaps
SortedIndexLoader::DeriveCaps(const Config& index_meta) {
    const auto params = ParseRuntimeParams(index_meta);
    if (params.value_type == DataType::NONE ||
        params.value_type == DataType::ARRAY) {
        ThrowInfo(DataTypeInvalid,
                  "sorted loader requires value_type or array_element_type");
    }
    return DeriveJsonProjectedCaps(
        families::kSort,
        index_meta,
        ReaderCaps{.predicate = true,
                   .pattern_match = IsStringDataType(params.value_type),
                   .nested = params.nested,
                   .value_lookup = params.value_lookup,
                   .cheap_value_lookup = params.value_lookup,
                   .exact = !params.nested});
}

IndexLoadPlan
SortedIndexLoader::PlanPacked(const storage::IndexEntryDirectory& directory,
                              const nlohmann::json& metadata,
                              const storage::LoadOptions& opts,
                              const PreparedState* cached) {
    std::optional<PreparedState> parsed;
    if (cached == nullptr) {
        parsed = PreparePackedState(directory, metadata, opts);
        cached = &*parsed;
    }
    auto state = std::make_shared<PackedSortedState>();
    state->params = cached->params;
    state->meta = cached->meta;
    const bool string = IsStringDataType(state->params.value_type);
    auto entry_name = [&](std::string_view base) {
        return cached->block ? sort_format::BlockEntry(*cached->block, base)
                             : std::string(base);
    };
    const auto data_name = entry_name(sort_format::kIndexData);
    const auto validity_name = entry_name(sort_format::kValidBitset);
    const auto offsets_name = entry_name(sort_format::kIdxToOffsets);
    state->part = cached->part;
    const bool keys = state->part == SortedPart::Keys;
    const bool forward = state->part == SortedPart::Forward;
    state->has_offsets = directory.HasEntry(offsets_name);
    const bool has_validity = directory.HasEntry(validity_name);
    const bool whole = state->part == SortedPart::Whole;
    if ((keys && (state->has_offsets || has_validity)) ||
        (forward && (!state->has_offsets || !has_validity)) ||
        (whole &&
         (string ? !has_validity : has_validity != state->has_offsets))) {
        ThrowInfo(DataFormatBroken,
                  "sorted V3 auxiliary entries are inconsistent");
    }
    state->data_bytes = forward ? 0 : directory.At(data_name).plaintext_size;
    if (!string) {
        const auto expected = sort_format::DispatchPackedNumeric(
            state->params.value_type, [&]<typename T>() {
                return CheckedMultiply(state->meta.index_length,
                                       sizeof(IndexStructure<T>),
                                       "numeric data");
            });
        if (state->data_bytes != expected) {
            ThrowInfo(DataFormatBroken,
                      "sorted numeric data size disagrees with metadata");
        }
    }
    IndexLoadPlan plan;
    plan.load_context = state;
    plan.entries.reserve(4);
    state->projection_rows =
        cached->block ? cached->projection_rows : state->meta.count;
    if (!cached->block || *cached->block == 0) {
        state->projection =
            PreparePackedJsonProjectedOpen(families::kSort,
                                           directory,
                                           metadata,
                                           opts,
                                           plan,
                                           state->projection_rows);
    }
    if (!forward) {
        if (opts.enable_mmap && state->data_bytes != 0) {
            state->data_file =
                PlanSortedFile(plan, data_name, state->data_bytes, opts);
        } else {
            if (string) {
                state->string_data =
                    std::make_shared<std::vector<uint8_t>>(state->data_bytes);
                state->data = state->string_data->data();
                state->data_owner = state->string_data;
                state->data_heap_bytes = state->string_data->capacity();
            } else {
                sort_format::DispatchPackedNumeric(
                    state->params.value_type, [&]<typename T>() {
                        auto owner =
                            std::make_shared<std::vector<IndexStructure<T>>>(
                                state->meta.index_length);
                        state->data = owner->data();
                        state->data_heap_bytes =
                            owner->capacity() * sizeof(IndexStructure<T>);
                        state->data_owner = std::move(owner);
                    });
            }
            plan.entries.push_back(
                {std::string(data_name),
                 storage::MemoryEntryTarget{state->data_owner,
                                            static_cast<uint8_t*>(state->data),
                                            state->data_bytes}});
        }
    }
    if (has_validity) {
        state->validity =
            std::make_shared<TargetBitmap>(state->meta.count, false);
        const auto bytes = string && !forward
                               ? (state->meta.count + 7) / 8
                               : state->validity->size_in_bytes();
        if (directory.At(validity_name).plaintext_size != bytes) {
            ThrowInfo(DataFormatBroken,
                      "sorted validity size disagrees with row count");
        }
        plan.entries.push_back(
            {std::string(validity_name),
             storage::MemoryEntryTarget{
                 state->validity,
                 reinterpret_cast<uint8_t*>(state->validity->data()),
                 bytes}});
    }
    if (state->has_offsets) {
        const auto bytes = CheckedMultiply(
            state->meta.count, sizeof(int32_t), "reverse offsets");
        if (directory.At(offsets_name).plaintext_size != bytes) {
            ThrowInfo(DataFormatBroken,
                      "sorted reverse-offset size disagrees with row count");
        }
        if (opts.enable_mmap && bytes != 0) {
            state->offsets_file =
                PlanSortedFile(plan, offsets_name, bytes, opts);
        } else {
            state->offsets =
                std::make_shared<std::vector<int32_t>>(state->meta.count);
            plan.entries.push_back(
                {std::string(offsets_name),
                 storage::MemoryEntryTarget{
                     state->offsets,
                     reinterpret_cast<uint8_t*>(state->offsets->data()),
                     bytes}});
        }
    }
    return plan;
}

template <typename T, typename Cell>
folly::coro::Task<std::unique_ptr<Cell>>
SortedIndexLoader::FinishPackedStorage(IndexLoadPlan& plan,
                                       const storage::LoadOptions& opts,
                                       bool use_async) {
    const auto state =
        std::any_cast<std::shared_ptr<PackedSortedState>>(plan.load_context);
    const auto priority = milvus::ResolveLoadPriority(opts.op_ctx);
    std::shared_ptr<SortedMmapOwner> data_mapping;
    std::shared_ptr<SortedMmapOwner> offsets_mapping;
    if (state->data_file || state->offsets_file) {
        auto local_io = [&] {
            if (state->data_file)
                data_mapping = MapSortedTarget(*state->data_file);
            if (state->offsets_file)
                offsets_mapping = MapSortedTarget(*state->offsets_file);
        };
        if (use_async) {
            co_await storage::RunLocalFileIOAsync(local_io, priority);
        } else {
            local_io();
        }
    }
    if constexpr (std::is_same_v<T, std::string_view>) {
        if (state->part == SortedPart::Whole && state->meta.count % 8 != 0) {
            auto* bytes = reinterpret_cast<uint8_t*>(state->validity->data());
            bytes[state->meta.count / 8] &=
                static_cast<uint8_t>((1u << (state->meta.count % 8)) - 1u);
        }
    }
    auto storage = FinishPackedSortedState<T, Cell>(
        *state, std::move(data_mapping), std::move(offsets_mapping));
    auto json = FinishPackedJsonPathPredicates(std::move(state->projection),
                                               state->projection_rows);
    storage->json_exists = std::move(json.exists);
    storage->json_null_values = std::move(json.json_null);
    co_return storage;
}

namespace {

const bool kSortedLoaderRegistered = [] {
    LoaderRegistry::Instance().Register<SortedIndexLoader>();
    return true;
}();

}  // namespace

}  // namespace milvus::index
