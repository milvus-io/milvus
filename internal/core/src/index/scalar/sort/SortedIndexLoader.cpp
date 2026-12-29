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
#include "common/OpContext.h"
#include "index/scalar/sort/SortedIndexLoader.h"
#include "index/PackedIndexLoad.h"
#include "index/LegacyIndexLoad.h"
#include "index/LegacyIndexLoad-inl.h"
#include "index/PackedIndexLoad-inl.h"
#include "index/SingleCellIndexStorageTranslator.h"
#include "cachinglayer/Manager.h"

#include <algorithm>
#include <cerrno>
#include <cmath>
#include <cstring>
#include <fcntl.h>
#include <filesystem>
#include <limits>
#include <optional>
#include <string_view>
#include <sys/mman.h>
#include <type_traits>
#include <unistd.h>
#include <utility>
#include <vector>

#include "index/ParamUtils.h"
#include "index/IndexLoadUtils.h"
#include "index/Meta.h"
#include "common/Consts.h"
#include "common/EasyAssert.h"
#include "common/OpContext.h"
#include "index/LoadResource.h"
#include "index/scalar/ScalarIndexUtils.h"
#include "storage/EntryStreamUtils.h"
#include "storage/LocalFileIOPool.h"
#include "storage/artifact/LocalFileUtils.h"
#include "index/Families.h"
#include "index/Utils.h"
#include "index/contracts/Registry.h"
#include "index/scalar/json/JsonProjectedIndexLoad.h"
#include "index/scalar/sort/SortedIndexFormat.h"
#include "index/scalar/sort/SortedIndexReader.h"
#include "index/scalar/sort/BlockedSortedIndex.h"
#include "index/scalar/sort/SortedBlockTranslator.h"
#include "index/scalar/sort/SortedLayoutStream.h"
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

/**
 * @brief Persisted coordinate count, nesting and, for numeric payloads, the
 * stored pair count.
 */
struct SortedMeta {
    size_t count{0};
    bool nested{false};
    size_t index_length{0};
};

// Reject conflicting persisted/runtime domains; legacy artifacts without
// persisted nested metadata are always row-domain.
void
ResolveNested(const SortedMeta& meta, bool runtime_nested) {
    if (meta.nested != runtime_nested) {
        ThrowInfo(DataFormatBroken,
                  "sorted persisted nested value {} disagrees with runtime "
                  "value {}",
                  meta.nested,
                  runtime_nested);
    }
}

// Read an optional boolean of the packed metadata; an absent key is false.
bool
ReadPackedFlag(const nlohmann::json& metadata, std::string_view key) {
    if (!metadata.contains(key)) {
        return false;
    }
    return ReadRequiredIndexMeta<bool>(metadata, key.data());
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

// Clear the bits past `count` in the last word, which a persisted validity
// payload may leave set.
void
MaskValidityTail(TargetBitmap& validity) {
    const auto count = validity.size();
    if (count % 64 != 0) {
        validity.data()[count / 64] &= (uint64_t{1} << (count % 64)) - 1;
    }
}

/**
 * @brief How numeric and string sorted artifacts differ in what they persist.
 *
 * The loader reaches every such difference through this, never by testing
 * the value type. Validity is a little-endian bit array in both; it is read
 * straight into TargetBitmap words, so only its byte length differs.
 */
template <typename T>
struct SortedFormat {
    static_assert(std::is_arithmetic_v<T>);

    using Stream = SortedPairStream<T>;

    // Legacy numeric artifacts derive validity from the rows.
    static constexpr bool kLegacyValidity = false;

    // V3 metadata beyond the row count: the stored pair count.
    static void
    ReadPackedMeta(const nlohmann::json& metadata, SortedMeta& meta) {
        meta.index_length = ReadRequiredIndexMeta<size_t>(
            metadata, sort_format::kIndexLength.data());
    }

    // Legacy metadata, falling back to the pair count for artifacts without
    // a row count.
    static folly::coro::Task<SortedMeta>
    ReadLegacyMeta(bool use_async, storage::FileSource& source) {
        SortedMeta result;
        result.index_length = (co_await ReadRequiredPod<size_t>(
            use_async, source, sort_format::kIndexLength));
        // Awaited into locals: GCC cannot resolve a member call on a
        // co_await expression inside a class template.
        const std::optional<size_t> count = co_await ReadOptionalPod<size_t>(
            use_async, source, sort_format::kLegacyNumRows);
        const std::optional<bool> nested = co_await ReadOptionalPod<bool>(
            use_async, source, sort_format::kLegacyNested);
        result.count = count.value_or(result.index_length);
        result.nested = nested.value_or(false);
        co_return result;
    }

    // V3 writes validity and reverse offsets together, or neither.
    static void
    CheckEntries(bool has_validity, bool has_offsets) {
        if (has_validity != has_offsets) {
            ThrowInfo(DataFormatBroken,
                      "sorted V3 auxiliary entries are incomplete");
        }
    }

    // index_data holds exactly index_length pairs.
    static void
    CheckData(const SortedMeta& meta, size_t bytes) {
        static_assert(std::is_trivially_copyable_v<IndexStructure<T>>);
        if (bytes != CheckedMultiply(meta.index_length,
                                     sizeof(IndexStructure<T>),
                                     "numeric data")) {
            ThrowInfo(DataFormatBroken,
                      "sorted numeric data size {} disagrees with {} pairs",
                      bytes,
                      meta.index_length);
        }
    }

    // Whole 64-bit words.
    static size_t
    ValidityBytes(size_t count) {
        return (count + 63) / 64 * sizeof(uint64_t);
    }
};

template <>
struct SortedFormat<std::string_view> {
    using Stream = SortedStringStream;

    static constexpr bool kLegacyValidity = true;

    // V3 metadata beyond the row count: a supported payload version.
    static void
    ReadPackedMeta(const nlohmann::json& metadata, SortedMeta&) {
        // json::get<uint32_t> would wrap or truncate an out-of-range value.
        const auto it = metadata.find(sort_format::kVersion);
        if (it == metadata.end() || !it->is_number_integer() || *it < 0 ||
            *it > std::numeric_limits<uint32_t>::max()) {
            ThrowInfo(DataFormatBroken,
                      "sorted string version must be a uint32 integer");
        }
        CheckVersion(it->get<uint32_t>());
    }

    static folly::coro::Task<SortedMeta>
    ReadLegacyMeta(bool use_async, storage::FileSource& source) {
        SortedMeta result;
        CheckVersion(co_await ReadRequiredPod<uint32_t>(
            use_async, source, sort_format::kVersion));
        result.count = (co_await ReadRequiredPod<size_t>(
            use_async, source, sort_format::kLegacyNumRows));
        result.nested = (co_await ReadOptionalPod<bool>(
                             use_async, source, sort_format::kLegacyNested))
                            .value_or(false);
        co_return result;
    }

    // Strings always persist validity.
    static void
    CheckEntries(bool has_validity, bool) {
        if (!has_validity) {
            ThrowInfo(DataFormatBroken,
                      "sorted string artifact requires valid_bitset");
        }
    }

    // The packed payload carries its own sizes; SortedStringStream checks
    // them.
    static void
    CheckData(const SortedMeta&, size_t) {
    }

    // Whole bytes.
    static size_t
    ValidityBytes(size_t count) {
        return (count + 7) / 8;
    }

 private:
    static void
    CheckVersion(uint32_t version) {
        if (!sort_format::IsSupportedStringVersion(version)) {
            ThrowInfo(Unsupported,
                      "unsupported sorted string version {}, expected {} or "
                      "{}",
                      version,
                      sort_format::kStringVersion,
                      sort_format::kStringWrappedVersion);
        }
    }
};

// Read persisted validity of `count` coordinates after checking its length.
template <typename T>
std::shared_ptr<TargetBitmap>
ValidityFromBytes(const std::vector<uint8_t>& bytes, size_t count) {
    if (bytes.size() != SortedFormat<T>::ValidityBytes(count)) {
        ThrowInfo(DataFormatBroken,
                  "sorted validity has size {}, expected {}",
                  bytes.size(),
                  SortedFormat<T>::ValidityBytes(count));
    }
    auto validity = std::make_shared<TargetBitmap>(count, false);
    if (!bytes.empty()) {
        std::memcpy(validity->data(), bytes.data(), bytes.size());
    }
    MaskValidityTail(*validity);
    return validity;
}

// A layout's local file and its mapping. Members are destroyed in reverse
// order, so the mapping goes before the file is unlinked.
struct MappedLayoutFile {
    storage::LocalEntryGuard file;
    storage::MappedRegionGuard mapping;
};

// Regions for layouts on mmap loads: a zero-filled local file mapped
// writable while the layout is built, then unmapped and unlinked with the
// reader. Heap loads return null, which allocates on the heap.
SortedRegionAllocator
RegionAllocator(const storage::LoadOptions& opts) {
    if (!opts.enable_mmap) {
        return nullptr;
    }
    return [dir = opts.mmap_dir_path](size_t bytes) {
        auto file = CreateLocalFile(dir, "sorted_layout");
        const auto fd = ::open(file.Path().c_str(), O_RDWR | O_CLOEXEC);
        if (fd < 0) {
            ThrowInfo(FileOpenFailed,
                      "failed to open sorted layout file {}: {}",
                      file.Path(),
                      std::strerror(errno));
        }
        storage::FileDescriptorGuard descriptor(fd);
        if (::ftruncate(fd, static_cast<off_t>(bytes)) != 0) {
            ThrowInfo(FileWriteFailed,
                      "failed to size sorted layout file {} to {}: {}",
                      file.Path(),
                      bytes,
                      std::strerror(errno));
        }
        auto* data = static_cast<char*>(
            ::mmap(nullptr, bytes, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0));
        if (data == MAP_FAILED) {
            ThrowInfo(MmapError,
                      "failed to map sorted layout file {}: {}",
                      file.Path(),
                      std::strerror(errno));
        }
        auto owner = std::make_shared<MappedLayoutFile>(MappedLayoutFile{
            std::move(file), storage::MappedRegionGuard(data, bytes)});
        return SortedRegion{
            reinterpret_cast<uint8_t*>(data), bytes, std::move(owner), true};
    };
}

template <typename T>
typename SortedLayout<T>::BuildOptions
LayoutOptions(const RuntimeParams& params, const storage::LoadOptions& opts) {
    typename SortedLayout<T>::BuildOptions options;
    options.allocate = RegionAllocator(opts);
    options.one_value_per_coordinate = params.one_value_per_coordinate;
    options.require_full_coverage = params.nested && !params.element_nullable;
    return options;
}

// A key block of a blocked artifact holds a slice of the postings, so its
// layout keeps them as lists in stored order and maps no rows; forward
// blocks map rows and carry validity.
template <typename T>
typename SortedLayout<T>::BuildOptions
KeyBlockOptions(const storage::LoadOptions& opts) {
    typename SortedLayout<T>::BuildOptions options;
    options.allocate = RegionAllocator(opts);
    options.max_bitset_values = 0;
    options.one_value_per_coordinate = false;
    options.keep_order = true;
    options.track_validity = false;
    return options;
}

/**
 * @brief Converts index_data into a SortedLayout as its bytes arrive.
 *
 * Packed loads hand it to the entry reader as a stream target; legacy loads
 * feed it the whole entry. Only the finished layout is ever written to a
 * local file.
 */
template <typename T>
class LayoutStream final : public storage::EntryStreamConsumer {
 public:
    LayoutStream(size_t count,
                 size_t payload_bytes,
                 typename SortedLayout<T>::BuildOptions options)
        : decoder_(count, std::move(options), payload_bytes) {
    }

    void
    Consume(const uint8_t* data, size_t bytes) override {
        decoder_.Consume(data, bytes);
    }

    typename SortedLayout<T>::BuildResult
    Finish() {
        return decoder_.Finish();
    }

 private:
    typename SortedFormat<T>::Stream decoder_;
};

// True when every bit set in `subset` is set in `superset`.
bool
IsSubset(const TargetBitmap& subset, const TargetBitmap& superset) {
    const auto* sub = subset.data();
    const auto* super = superset.data();
    const size_t words = subset.size_in_bytes() / sizeof(uint64_t);
    for (size_t i = 0; i < words; ++i) {
        if ((sub[i] & ~super[i]) != 0) {
            return false;
        }
    }
    return true;
}

// Open arguments for a converted layout and the validity of its rows, both
// load paths. Validity comes from `stored_validity` when the artifact
// persists it, since a valid array row may hold no element and so no value;
// otherwise it is derived from the layout, as for legacy numeric artifacts.
template <typename T>
typename SortedIndexStorage<T>::OpenArgs
MakeOpenArgs(typename SortedLayout<T>::BuildResult built,
             const RuntimeParams& params,
             const SortedMeta& meta,
             std::shared_ptr<TargetBitmap> stored_validity) {
    typename SortedIndexStorage<T>::OpenArgs args;
    args.storage.layout = std::move(built.layout);
    if (stored_validity != nullptr) {
        // Rows with a value must be valid. With one value per row the two
        // must agree exactly, or a valid row would read ordinal 0.
        if (params.one_value_per_coordinate
                ? built.validity != *stored_validity
                : !IsSubset(built.validity, *stored_validity)) {
            ThrowInfo(DataFormatBroken,
                      "sorted validity disagrees with the indexed rows");
        }
        args.state.valid_bitset = std::move(stored_validity);
    } else {
        args.state.valid_bitset =
            std::make_shared<const TargetBitmap>(std::move(built.validity));
    }
    args.state.total_num_rows = meta.count;
    args.state.nested = meta.nested;
    args.state.value_type = params.value_type;
    args.state.value_lookup = params.value_lookup;
    return args;
}

// Load a legacy (V1/V2) artifact: read index_data, convert it to the layout
// and attach its validity. Create() has checked the metadata.
template <typename T>
folly::coro::Task<typename SortedIndexStorage<T>::OpenArgs>
LoadLegacyState(bool use_async,
                storage::FileSource& source,
                const storage::LoadOptions& opts,
                const SortedMeta& meta,
                const RuntimeParams& params) {
    using Format = SortedFormat<T>;
    if (!source.HasEntry(sort_format::kIndexData) ||
        (Format::kLegacyValidity &&
         !source.HasEntry(sort_format::kValidBitset))) {
        ThrowInfo(DataFormatBroken,
                  "sorted artifact lacks index_data or valid_bitset");
    }
    auto data =
        co_await source.ReadEntryAsync(sort_format::kIndexData, use_async);
    Format::CheckData(meta, data.size());
    LayoutStream<T> stream(
        meta.count, data.size(), LayoutOptions<T>(params, opts));
    stream.Consume(data.data(), data.size());
    std::vector<uint8_t>().swap(data);

    std::shared_ptr<TargetBitmap> stored_validity;
    if (Format::kLegacyValidity) {
        stored_validity =
            ValidityFromBytes<T>(co_await source.ReadEntryAsync(
                                     sort_format::kValidBitset, use_async),
                                 meta.count);
    }
    co_return MakeOpenArgs<T>(
        stream.Finish(), params, meta, std::move(stored_validity));
}

// What one cache cell holds: a whole single-cell artifact (engine versions
// up to 6), or one key or forward block of a blocked artifact (engine 7).
enum class SortedPart { Whole, Keys, Forward };

/**
 * @brief Per-load decoding state, retained by IndexLoadPlan.
 */
struct PackedSortedState {
    SortedPart part{SortedPart::Whole};
    RuntimeParams params;
    SortedMeta meta;
    JsonProjectedOpenPlan projection;
    // Rows of the JSON existence bitmap: the artifact's coordinates.
    size_t projection_rows{0};
    // Persisted validity, when the artifact stores it.
    std::shared_ptr<TargetBitmap> validity;
    // LayoutStream<T> for the value type; index_data streams into it.
    std::shared_ptr<storage::EntryStreamConsumer> stream;
    // A forward block's row -> entry map, on the heap or in a local file.
    std::shared_ptr<std::vector<int32_t>> offsets;
    std::shared_ptr<storage::IndexFileTarget> offsets_file;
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

// Map a completed nonempty target read-only. The owner unmaps it and removes
// the file with the reader.
std::shared_ptr<MappedLayoutFile>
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
    return std::make_shared<MappedLayoutFile>(
        MappedLayoutFile{storage::LocalEntryGuard(file.path),
                         storage::MappedRegionGuard(data, file.file_size)});
}

// A forward block: its persisted map and validity, attached as they are.
// Only the current builder writes blocked artifacts, with -1 for null rows.
SortedForwardState
FinishForwardState(PackedSortedState& state,
                   std::shared_ptr<MappedLayoutFile> mapping) {
    SortedForwardState forward;
    if (mapping != nullptr) {
        forward.idx_to_offsets =
            reinterpret_cast<const int32_t*>(mapping->mapping.Data());
        forward.idx_to_offsets_file_bytes = state.offsets_file->file_size;
        forward.idx_to_offsets_owner = std::move(mapping);
    } else {
        forward.idx_to_offsets = state.offsets->data();
        forward.idx_to_offsets_heap_bytes =
            state.offsets->capacity() * sizeof(int32_t);
        forward.idx_to_offsets_owner = std::move(state.offsets);
    }
    MaskValidityTail(*state.validity);
    forward.valid_bitset = std::move(state.validity);
    return forward;
}

// Select the typed decoder for numeric and string value types.
template <typename F>
decltype(auto)
DispatchSorted(DataType type, F&& function) {
    if (IsStringDataType(type)) {
        return function.template operator()<std::string_view>();
    }
    return sort_format::DispatchPackedNumeric(type, std::forward<F>(function));
}

}  // namespace

/** @brief Validated metadata reused by Load; no reader or payload ownership. */
struct SortedIndexLoader::PreparedState {
    bool blocked{false};
    SortedPart part{SortedPart::Whole};
    // The block of a blocked artifact this state loads.
    std::optional<size_t> block;
    // Coordinates of the whole artifact, for a block.
    size_t projection_rows{0};
    RuntimeParams params;
    SortedMeta meta;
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
    state.meta.nested = ReadPackedFlag(metadata, sort_format::kNested);
    ResolveNested(state.meta, state.params.nested);
    DispatchSorted(state.params.value_type, [&]<typename T>() {
        SortedFormat<T>::ReadPackedMeta(metadata, state.meta);
    });
    CheckCount(state.meta.index_length);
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
        state->meta = co_await DispatchSorted(
            state->params.value_type, [&]<typename T>() {
                return SortedFormat<T>::ReadLegacyMeta(legacy.use_async,
                                                       *legacy.source);
            });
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
        co_return ReadPackedFlag(packed->Metadata(), sort_format::kNested) ==
            runtime_nested;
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
            // index_data streams into the layout: async reads hold each
            // slice until its turn to be consumed.
            reads.AddEntry(
                entry, use_async, key || !use_async || options_.enable_mmap);
        }
        // A key block becomes a layout: in a local file on mmap loads, on
        // the heap otherwise. Until the layout is finished, its keys and
        // rows sit in heap vectors of about the same size.
        const auto layout = static_cast<int64_t>(
            key ? SortedKeyBlockBytesBound<T>(count, data) : 0);
        if (options_.enable_mmap) {
            size.largest_file = static_cast<int64_t>(offsets);
        }
        size.staging = layout;
        const auto payload = static_cast<int64_t>(offsets) + layout;
        size.resident =
            options_.enable_mmap
                ? cachinglayer::ResourceUsage{static_cast<int64_t>(
                                                  bitmap_bytes),
                                              payload}
                : cachinglayer::ResourceUsage{
                      static_cast<int64_t>(bitmap_bytes) + payload, 0};
        if (id == 0 && projection) {
            size.resident.memory_bytes +=
                sizeof(TargetBitmap) +
                ((state_->meta.count + 63) / 64) * sizeof(uint64_t);
            if (directory.HasEntry(INDEX_NON_EXIST_OFFSET_FILE_NAME)) {
                const auto& entry =
                    directory.At(INDEX_NON_EXIST_OFFSET_FILE_NAME);
                size.staging += entry.plaintext_size;
                size.encrypted |=
                    std::holds_alternative<storage::EncryptedEntrySource>(
                        entry.source);
                reads.AddEntry(entry, use_async, !use_async);
            }
        }
        size.bytes = std::min<uint64_t>(reads.storage_bytes, INT64_MAX);
        size.read_scratch = std::min<uint64_t>(reads.scratch_bytes, INT64_MAX);
        block.bytes = size.bytes;
        block.encrypted = size.encrypted;
        block.mapped = size.resident.file_bytes != 0;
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
            std::move(index), *projection, [blocks](OpContext* ctx) {
                auto storage = blocks->Pin(0, ctx);
                AssertInfo(storage->json_exists,
                           "sorted JSON block lacks existence bitmap");
                return std::shared_ptr<const TargetBitmap>(
                    storage, storage->json_exists.get());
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
            auto storage = std::make_unique<SortedIndexStorage<T>>(
                co_await LoadLegacyState<T>(
                    use_async, files, opts, prepared.meta, prepared.params));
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
    return DispatchSorted(state_->params.value_type, [&]<typename T>() {
        return LoadTyped<T>(context, cache);
    });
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
    state->part = cached->part;
    auto entry_name = [&](std::string_view base) {
        return cached->block ? sort_format::BlockEntry(*cached->block, base)
                             : std::string(base);
    };
    const auto data_name = entry_name(sort_format::kIndexData);
    const auto validity_name = entry_name(sort_format::kValidBitset);
    const auto offsets_name = entry_name(sort_format::kIdxToOffsets);
    const bool keys = state->part == SortedPart::Keys;
    const bool forward = state->part == SortedPart::Forward;
    const bool has_offsets = directory.HasEntry(offsets_name);
    const bool has_validity = directory.HasEntry(validity_name);
    if ((keys && (has_offsets || has_validity)) ||
        (forward && (!has_offsets || !has_validity))) {
        ThrowInfo(DataFormatBroken,
                  "sorted V3 auxiliary entries are inconsistent");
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
    // Forward blocks persist validity in whole words for every value type.
    size_t validity_bytes = (state->meta.count + 63) / 64 * sizeof(uint64_t);
    if (!forward) {
        const auto data_bytes = directory.At(data_name).plaintext_size;
        DispatchSorted(state->params.value_type, [&]<typename T>() {
            using Format = SortedFormat<T>;
            if (!keys) {
                Format::CheckEntries(has_validity, has_offsets);
                validity_bytes = Format::ValidityBytes(state->meta.count);
            }
            Format::CheckData(state->meta, data_bytes);
            // A key block holds postings of the artifact's rows.
            state->stream = std::make_shared<LayoutStream<T>>(
                state->projection_rows,
                data_bytes,
                keys ? KeyBlockOptions<T>(opts)
                     : LayoutOptions<T>(state->params, opts));
        });
        plan.entries.push_back(
            {data_name, storage::StreamEntryTarget{state->stream, data_bytes}});
    }
    if (has_offsets) {
        const auto bytes = CheckedMultiply(
            state->meta.count, sizeof(int32_t), "reverse offsets");
        if (directory.At(offsets_name).plaintext_size != bytes) {
            ThrowInfo(DataFormatBroken,
                      "sorted reverse-offset size disagrees with row count");
        }
        // A whole artifact's layout maps rows itself, so its stored map is
        // checked but not read. A forward block is that map.
        if (forward) {
            if (opts.enable_mmap && bytes != 0) {
                state->offsets_file =
                    PlanSortedFile(plan, offsets_name, bytes, opts);
            } else {
                state->offsets =
                    std::make_shared<std::vector<int32_t>>(state->meta.count);
                plan.entries.push_back(
                    {offsets_name,
                     storage::MemoryEntryTarget{
                         state->offsets,
                         reinterpret_cast<uint8_t*>(state->offsets->data()),
                         bytes}});
            }
        }
    }
    if (has_validity) {
        state->validity =
            std::make_shared<TargetBitmap>(state->meta.count, false);
        if (directory.At(validity_name).plaintext_size != validity_bytes) {
            ThrowInfo(DataFormatBroken,
                      "sorted validity size disagrees with row count");
        }
        plan.entries.push_back(
            {validity_name,
             storage::MemoryEntryTarget{
                 state->validity,
                 reinterpret_cast<uint8_t*>(state->validity->data()),
                 validity_bytes}});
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
    std::unique_ptr<Cell> cell;
    if constexpr (std::is_same_v<Cell, SortedIndexStorage<T>>) {
        AssertInfo(state->part == SortedPart::Whole,
                   "sorted block loaded as a whole index");
        if (state->validity != nullptr) {
            MaskValidityTail(*state->validity);
        }
        auto stream = std::move(state->stream);
        cell = std::make_unique<SortedIndexStorage<T>>(
            MakeOpenArgs<T>(static_cast<LayoutStream<T>&>(*stream).Finish(),
                            state->params,
                            state->meta,
                            state->validity));
    } else {
        cell = std::make_unique<Cell>();
        if (state->part == SortedPart::Keys) {
            auto stream = std::move(state->stream);
            auto built = static_cast<LayoutStream<T>&>(*stream).Finish();
            stream.reset();
            if constexpr (std::is_same_v<T, std::string_view>) {
                if (built.layout->UniqueCount() != state->meta.index_length) {
                    ThrowInfo(DataFormatBroken,
                              "sorted dictionary length disagrees with block "
                              "directory");
                }
            }
            cell->values.emplace(std::move(built.layout));
        } else {
            AssertInfo(state->part == SortedPart::Forward,
                       "whole sorted index loaded as a block");
            std::shared_ptr<MappedLayoutFile> mapping;
            if (state->offsets_file) {
                auto map = [&] {
                    mapping = MapSortedTarget(*state->offsets_file);
                };
                if (use_async) {
                    co_await storage::RunLocalFileIOAsync(
                        map, milvus::ResolveLoadPriority(opts.op_ctx));
                } else {
                    map();
                }
            }
            cell->state = FinishForwardState(*state, std::move(mapping));
        }
    }
    cell->json_exists = FinishPackedJsonExists(std::move(state->projection),
                                               state->projection_rows);
    co_return cell;
}

namespace {

const bool kSortedLoaderRegistered = [] {
    LoaderRegistry::Instance().Register<SortedIndexLoader>();
    return true;
}();

}  // namespace

}  // namespace milvus::index
