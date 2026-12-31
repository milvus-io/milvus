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

#include "storage/LocalFileIOPool.h"
#include "index/scalar/bitmap/BitmapIndexLoader.h"
#include "index/PackedIndexLoad.h"
#include "index/LegacyIndexLoad.h"
#include "index/LegacyIndexLoad-inl.h"
#include "index/PackedIndexLoad-inl.h"
#include "index/SingleCellIndexStorageTranslator.h"
#include "cachinglayer/Manager.h"

#include <bit>
#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <filesystem>
#include <limits>
#include <map>
#include <optional>
#include <string_view>
#include <sys/mman.h>
#include <sys/stat.h>
#include <type_traits>
#include <unistd.h>
#include <utility>
#include <vector>

#include <folly/ScopeGuard.h>
#include <folly/coro/CurrentExecutor.h>
#include <yaml-cpp/yaml.h>

#include "index/ParamUtils.h"
#include "index/LoadResource.h"
#include "index/IndexLoadUtils.h"
#include "common/Consts.h"
#include "common/EasyAssert.h"
#include "common/File.h"
#include "common/Utils.h"
#include "storage/ThreadPools.h"
#include "storage/artifact/FileSourceUtils.h"
#include "storage/FileWriter.h"
#include "storage/EntryStreamUtils.h"
#include "folly/coro/WithCancellation.h"
#include "common/OpContext.h"
#include "storage/artifact/LocalFileUtils.h"
#include "index/Families.h"
#include "index/Meta.h"
#include "index/Utils.h"
#include "index/contracts/Registry.h"
#include "index/scalar/bitmap/BitmapIndexReader.h"
#include "index/scalar/json/JsonProjectedIndexLoad.h"
#include "nlohmann/json.hpp"

#ifdef MILVUS_BITMAP_TEST_HOOKS
#include "index/test_utils/BitmapLoadTestHooks.h"
#include "storage/test_utils/FileWriterTestAccessor.h"

namespace milvus::index::test {
thread_local std::weak_ptr<BitmapTestSlot> last_bitmap_slot;
std::atomic<size_t> last_frozen_writer_capacity{0};
}  // namespace milvus::index::test
#endif

namespace milvus::index {
namespace {

using bitmap_params::IsStringType;

constexpr size_t kFrozenAlignment = 32;
constexpr uint64_t kMaxCoordinateCount =
    static_cast<uint64_t>(std::numeric_limits<uint32_t>::max()) + 1;
constexpr std::string_view kLegacyNestedKey = "is_nested_index";
constexpr std::string_view kV3NestedKey = "is_nested";

/**
 * @brief Normalized runtime field semantics used to interpret persisted data.
 */
struct RuntimeParams {
    DataType field_type{DataType::NONE};
    DataType value_type{DataType::NONE};
    bool nullable{false};
    bool nested{false};
    bool value_lookup{true};
    bool offset_cache{false};

    bool
    UsesOffsetCache() const {
        return value_lookup && offset_cache;
    }
};

size_t
FrozenWriterBufferSize(const storage::LoadOptions& options) {
    return options.bitmap_writer_buffer_size
               ? *options.bitmap_writer_buffer_size
               : storage::FileWriter::GetBufferSize();
}

BitmapLayout
PostingLayout(size_t cardinality) {
    return cardinality <= DEFAULT_BITMAP_INDEX_BUILD_MODE_BOUND
               ? BitmapLayout::Bitset
               : BitmapLayout::Roaring;
}

// Both file formats build the same BitmapPostingStorage. For heap
// postings the serialized size already includes keys, so use the larger estimate.
uint64_t
ResidentBytes(uint64_t rows,
              size_t cardinality,
              uint64_t index_size,
              bool mmap,
              const RuntimeParams& params,
              uint64_t sidecar_bytes,
              bool has_json_null_bitmap = false) {
    const auto keys = SaturatingMultiply(cardinality, uint64_t{128});
    const auto validity =
        TargetBitmap::policy_type::get_required_size_in_bytes(rows);
    auto bytes = SaturatingAdd(kScalarIndexFixedResidentBytes, validity);
    bytes = SaturatingAdd(bytes, mmap ? keys : std::max(keys, index_size));
    if (params.UsesOffsetCache()) {
        bytes = SaturatingAdd(bytes, SaturatingMultiply(rows, sizeof(void*)));
    }
    if (PostingLayout(cardinality) == BitmapLayout::Bitset) {
        bytes = SaturatingAdd(bytes, SaturatingMultiply(validity, cardinality));
    } else if (!mmap && params.value_lookup && !params.nested) {
        // Heap Roaring stores a key pointer and prefix sum per posting,
        // plus the initial zero in range_prefix.
        const auto range_bytes = SaturatingAdd(
            SaturatingMultiply(cardinality, sizeof(void*) + sizeof(uint64_t)),
            sizeof(uint64_t));
        bytes = SaturatingAdd(bytes, range_bytes);
    }
    if (params.field_type == DataType::JSON) {
        auto path_bytes = validity;
        if (has_json_null_bitmap) {
            // Even a false flag creates an all-zero explicit-null bitmap.
            path_bytes = SaturatingMultiply(path_bytes, uint64_t{2});
        }
        bytes = SaturatingAdd(bytes, SaturatingAdd(sidecar_bytes, path_bytes));
    }
    return bytes;
}

// Resolve the value type and row/element domain used by posting decoding.
RuntimeParams
ParseRuntimeParams(const Config& params) {
    RuntimeParams result;
    result.field_type =
        ReadDataTypeParam(params, "field_type").value_or(DataType::NONE);
    const auto array_element_type =
        ReadDataTypeParam(params, "array_element_type")
            .value_or(DataType::NONE);
    const auto configured_value_type =
        ReadDataTypeParam(params, "value_type").value_or(DataType::NONE);
    if (result.field_type == DataType::NONE &&
        array_element_type != DataType::NONE) {
        result.field_type = DataType::ARRAY;
    }
    result.value_type = result.field_type == DataType::ARRAY &&
                                array_element_type != DataType::NONE
                            ? array_element_type
                            : configured_value_type;
    if ((result.value_type == DataType::NONE ||
         result.value_type == DataType::ARRAY) &&
        result.field_type != DataType::ARRAY) {
        result.value_type = result.field_type;
    }
    result.nested = ReadRequiredNestedParam(params, "bitmap loader");
    result.nullable = result.nested ? GetValueFromConfigOrFallback<bool>(
                                          params, ELEMENT_NULLABLE, false)
                                    : GetValueFromConfigOrFallback<bool>(
                                          params, "nullable", false);
    result.value_lookup = (result.field_type != DataType::ARRAY &&
                           !IsJsonArrayProjection(params)) ||
                          result.nested;
    const auto cache = params.find(ENABLE_OFFSET_CACHE);
    if (cache != params.end() && cache->is_string()) {
        result.offset_cache =
            IsGoBoolTrue(cache->get_ref<const std::string&>());
    } else {
        result.offset_cache = GetValueFromConfigOrFallback<bool>(
            params, ENABLE_OFFSET_CACHE, false);
    }
    return result;
}

/** @brief Persisted posting/coordinate counts and optional legacy nesting metadata. */
struct BitmapMeta {
    size_t index_length{0};
    size_t count{0};
    bool nested{false};
    bool has_nested{false};
};

// Check the JSON numbers before conversion to size_t can wrap or truncate them.
BitmapMeta
ReadJsonCounts(const nlohmann::json& metadata) {
    const auto read_count = [&](const char* key) {
        const auto value = metadata.find(key);
        if (value == metadata.end() || !value->is_number_integer() ||
            *value < 0) {
            ThrowInfo(DataFormatBroken,
                      "bitmap metadata {} must be a non-negative integer",
                      key);
        }
        return value->get<size_t>();
    };
    return {.index_length = read_count(BITMAP_INDEX_LENGTH),
            .count = read_count(BITMAP_INDEX_NUM_ROWS)};
}

// Accept legacy JSON or YAML metadata; YAML is a fallback only for JSON
// syntax errors.
BitmapMeta
ParseLegacyMeta(const std::vector<uint8_t>& encoded) {
    const std::string text(encoded.begin(), encoded.end());
    try {
        const auto json = nlohmann::json::parse(text);
        auto result = ReadJsonCounts(json);
        if (json.contains(kLegacyNestedKey)) {
            result.nested = json.at(kLegacyNestedKey).get<bool>();
            result.has_nested = true;
        }
        return result;
    } catch (const nlohmann::json::parse_error&) {
        try {
            const auto yaml = YAML::Load(text);
            BitmapMeta result{
                .index_length = yaml[BITMAP_INDEX_LENGTH].as<size_t>(),
                .count = yaml[BITMAP_INDEX_NUM_ROWS].as<size_t>()};
            const auto nested = yaml[std::string(kLegacyNestedKey)];
            if (nested) {
                result.nested = nested.as<bool>();
                result.has_nested = true;
            }
            return result;
        } catch (const YAML::Exception& error) {
            ThrowInfo(DataFormatBroken,
                      "invalid bitmap V1/V2 metadata: {}",
                      error.what());
        }
    } catch (const nlohmann::json::exception& error) {
        ThrowInfo(DataFormatBroken,
                  "invalid bitmap V1/V2 metadata: {}",
                  error.what());
    }
}

// Read the metadata entry with the selected transport; leave postings
// unopened.
folly::coro::Task<BitmapMeta>
ReadMeta(bool use_async, storage::FileSource& source) {
    co_return ParseLegacyMeta(
        co_await source.ReadEntryAsync(BITMAP_INDEX_META, use_async));
}

bool
ReadPackedNested(const nlohmann::json& metadata) {
    if (!metadata.contains(kV3NestedKey)) {
        return false;
    }
    return ReadRequiredIndexMeta<bool>(metadata, kV3NestedKey.data());
}

void
ValidateNested(bool persisted_nested, bool runtime_nested) {
    if (persisted_nested != runtime_nested) {
        ThrowInfo(DataFormatBroken,
                  "bitmap persisted nested flag disagrees with runtime");
    }
}

// Check the coordinate domain and posting-count bounds before payload
// allocation.
void
ValidateMeta(const BitmapMeta& meta, const RuntimeParams& params) {
    if (meta.count > kMaxCoordinateCount ||
        (meta.count == 0 && meta.index_length != 0)) {
        ThrowInfo(DataFormatBroken,
                  "bitmap coordinate count {} is invalid for {} postings "
                  "(maximum {})",
                  meta.count,
                  meta.index_length,
                  kMaxCoordinateCount);
    }
    if (params.value_lookup && meta.index_length > meta.count) {
        ThrowInfo(DataFormatBroken,
                  "bitmap scalar posting count {} exceeds coordinate count "
                  "{}",
                  meta.index_length,
                  meta.count);
    }
}

size_t
PackedValidityBytes(size_t count) {
    return count / 8 + static_cast<size_t>(count % 8 != 0);
}

// Decode a byte-packed validity bitmap after checking its exact length.
TargetBitmap
DecodeValidity(const std::vector<uint8_t>& encoded, size_t count) {
    const auto expected = PackedValidityBytes(count);
    if (encoded.size() != expected) {
        ThrowInfo(DataFormatBroken,
                  "bitmap validity size mismatch: expected {}, got {}",
                  expected,
                  encoded.size());
    }
    TargetBitmap result(count, false);
    for (size_t i = 0; i < count; ++i) {
        if ((encoded[i / 8] & static_cast<uint8_t>(1U << (i % 8))) != 0) {
            result.set(i);
        }
    }
    return result;
}

// Expand a posting into the declared coordinate domain, rejecting
// out-of-range IDs.
TargetBitmap
ToBitset(const roaring::Roaring& posting, size_t count) {
    TargetBitmap result(count, false);
    for (auto coordinate : posting) {
        if (coordinate >= count) {
            ThrowInfo(DataFormatBroken,
                      "bitmap posting coordinate {} exceeds count {}",
                      coordinate,
                      count);
        }
        result.set(coordinate);
    }
    return result;
}

// Consume one native-layout key, advancing cursor only within the supplied
// payload.
template <typename T>
T
ReadKey(const uint8_t*& cursor, const uint8_t* end) {
    if constexpr (std::is_same_v<T, std::string>) {
        if (static_cast<size_t>(end - cursor) < sizeof(size_t)) {
            ThrowInfo(DataFormatBroken, "truncated bitmap string key length");
        }
        size_t length = 0;
        std::memcpy(&length, cursor, sizeof(length));
        cursor += sizeof(length);
        if (length > static_cast<size_t>(end - cursor)) {
            ThrowInfo(DataFormatBroken,
                      "truncated bitmap string key: expected {} bytes, got {}",
                      length,
                      end - cursor);
        }
        std::string result(reinterpret_cast<const char*>(cursor), length);
        cursor += length;
        return result;
    } else {
        if (static_cast<size_t>(end - cursor) < sizeof(T)) {
            ThrowInfo(DataFormatBroken, "truncated bitmap numeric key");
        }
        T result;
        std::memcpy(&result, cursor, sizeof(T));
        cursor += sizeof(T);
        return result;
    }
}

// Consume one portable Roaring posting and check its coordinate bounds.
template <typename T>
roaring::Roaring
ReadPosting(const uint8_t*& cursor,
            const uint8_t* end,
            size_t ordinal,
            size_t count) {
    const auto remaining = static_cast<size_t>(end - cursor);
    if (remaining >= 2 * sizeof(uint32_t)) {
        uint32_t cookie, containers;
        std::memcpy(&cookie, cursor, sizeof(cookie));
        std::memcpy(&containers, cursor + sizeof(cookie), sizeof(containers));
        // CRoaring 3.0's size probe does not reject negative int32 counts.
        if (cookie == roaring::internal::SERIAL_COOKIE_NO_RUNCONTAINER &&
            containers > 65536) {
            ThrowInfo(DataFormatBroken,
                      "invalid bitmap posting {} container count {}",
                      ordinal,
                      containers);
        }
    }
    const auto* bytes = reinterpret_cast<const char*>(cursor);
    const auto consumed =
        roaring::api::roaring_bitmap_portable_deserialize_size(bytes,
                                                               remaining);
    if (consumed == 0 || consumed > remaining) {
        ThrowInfo(DataFormatBroken,
                  "truncated or invalid bitmap posting {}",
                  ordinal);
    }
    // The non-allocating probe ruled out malformed framing. The safe C
    // decoder's remaining null-return paths are allocation failures; readSafe
    // collapses these into the same runtime_error as corrupt input.
    auto* decoded =
        roaring::api::roaring_bitmap_portable_deserialize_safe(bytes, consumed);
    if (decoded == nullptr) {
        ThrowInfo(
            MemAllocateFailed, "failed to allocate bitmap posting {}", ordinal);
    }
    roaring::Roaring posting(decoded);
    const char* reason = nullptr;
    if (!roaring::api::roaring_bitmap_internal_validate(&posting.roaring,
                                                        &reason)) {
        ThrowInfo(DataFormatBroken,
                  "invalid bitmap posting {}: {}",
                  ordinal,
                  reason ? reason : "unknown");
    }
    for (auto coordinate : posting) {
        if (coordinate >= count) {
            ThrowInfo(DataFormatBroken,
                      "bitmap posting coordinate {} exceeds count {}",
                      coordinate,
                      count);
        }
    }
    cursor += consumed;
    return posting;
}

// Decode exactly index_length distinct keys; reject truncation and trailing
// bytes.
template <typename T>
BitmapRoaringPostingMap<T>
DecodePostings(const uint8_t* data,
               size_t size,
               size_t index_length,
               size_t count) {
    if (size == 0) {
        if (index_length != 0) {
            ThrowInfo(DataFormatBroken,
                      "bitmap data is empty for {} postings",
                      index_length);
        }
        return {};
    }
    const auto* cursor = data;
    const auto* end = data + size;
    BitmapRoaringPostingMap<T> postings;
    for (size_t i = 0; i < index_length; ++i) {
        auto key = ReadKey<T>(cursor, end);
        auto posting = ReadPosting<T>(cursor, end, i, count);
        const auto inserted =
            postings.emplace(std::move(key), std::move(posting)).second;
        if (!inserted) {
            ThrowInfo(DataFormatBroken,
                      "bitmap data contains duplicate key at posting {}",
                      i);
        }
    }
    if (cursor != end) {
        ThrowInfo(DataFormatBroken,
                  "bitmap data has {} trailing bytes",
                  end - cursor);
    }
    return postings;
}

// Reject overlapping postings when each coordinate may have only one value.
template <typename T>
void
ValidateCoordinateOwnership(const BitmapRoaringPostingMap<T>& postings,
                            bool one_value_per_coordinate) {
    if (!one_value_per_coordinate) {
        return;
    }
    roaring::Roaring occupied;
    for (const auto& [_, posting] : postings) {
        if (occupied.intersect(posting)) {
            ThrowInfo(DataFormatBroken,
                      "bitmap scalar postings contain an overlapping "
                      "coordinate");
        }
        occupied |= posting;
    }
}

/** @brief Close and unlink a temporary payload until ownership is released. */
class TemporaryFileGuard {
 public:
    explicit TemporaryFileGuard(std::string path) : path_(std::move(path)) {
    }

    TemporaryFileGuard(const TemporaryFileGuard&) = delete;
    TemporaryFileGuard&
    operator=(const TemporaryFileGuard&) = delete;

    TemporaryFileGuard(TemporaryFileGuard&& other) noexcept
        : path_(std::move(other.path_)), fd_(std::exchange(other.fd_, -1)) {
    }

    TemporaryFileGuard&
    operator=(TemporaryFileGuard&& other) noexcept {
        if (this != &other) {
            Cleanup();
            path_ = std::move(other.path_);
            fd_ = std::exchange(other.fd_, -1);
        }
        return *this;
    }

    ~TemporaryFileGuard() {
        Cleanup();
    }

    // Replace the mkstemp template with an owned, open file.
    void
    Create() {
        AssertInfo(fd_ == -1, "bitmap temporary file was already created");
        fd_ = mkstemp(path_.MutablePath());
        if (fd_ == -1) {
            const auto error = errno;
            const auto path = path_.Release();
            ThrowInfo(FileCreateFailed,
                      "failed to create bitmap mmap file {}: {}",
                      path,
                      std::strerror(error));
        }
    }

    // Close the descriptor with error reporting, retaining path cleanup.
    void
    Close() {
        AssertInfo(fd_ != -1, "bitmap temporary file is already closed");
        const auto fd = std::exchange(fd_, -1);
        if (close(fd) != 0) {
            ThrowInfo(FileWriteFailed,
                      "failed to close bitmap mmap file {}: {}",
                      path_.Path(),
                      std::strerror(errno));
        }
    }

    const std::string&
    Path() const {
        return path_.Path();
    }

    // Transfer path cleanup only after the descriptor has been closed.
    std::string
    ReleasePath() {
        AssertInfo(fd_ == -1,
                   "bitmap temporary path cannot be released while open");
        return path_.Release();
    }

 private:
    // Best-effort descriptor cleanup; the path member owns unlinking.
    void
    Cleanup() noexcept {
        if (fd_ != -1) {
            close(fd_);
            fd_ = -1;
        }
    }

    storage::LocalEntryGuard path_;
    int fd_{-1};
};

// Create an owned staging file; the guard closes and removes it on failure.
TemporaryFileGuard
CreateTemporaryFile(const std::string& directory, std::string_view prefix) {
    if (directory.empty()) {
        ThrowInfo(FileCreateFailed, "bitmap mmap directory must not be empty");
    }
    std::error_code error;
    std::filesystem::create_directories(directory, error);
    if (error) {
        ThrowInfo(FileCreateFailed,
                  "failed to create bitmap mmap directory {}: {}",
                  directory,
                  error.message());
    }
    TemporaryFileGuard file(
        (std::filesystem::path(directory) / (std::string(prefix) + "_XXXXXX"))
            .string());
    file.Create();
    return file;
}

// Round a frozen posting up to its mmap alignment without overflowing size_t.
size_t
AlignFrozenSize(size_t size) {
    if (size > std::numeric_limits<size_t>::max() - (kFrozenAlignment - 1)) {
        ThrowInfo(DataFormatBroken, "bitmap frozen posting size overflows");
    }
    return (size + kFrozenAlignment - 1) & ~(kFrozenAlignment - 1);
}

uint64_t
FrozenBufferBytes(int64_t num_rows, uint64_t index_size_in_bytes) {
    constexpr uint64_t kValuesPerContainer = uint64_t{1} << 16;
    // CRoaring 3.0: array/bitset payloads need at most two bytes per row;
    // even unoptimized run containers have at most ceil(rows / 2) four-byte
    // runs. Use the full uint32 domain when the caller has no row count.
    const auto rows = num_rows > 0 ? std::min(static_cast<uint64_t>(num_rows),
                                              kMaxCoordinateCount)
                                   : kMaxCoordinateCount;
    const auto containers =
        (rows + kValuesPerContainer - 1) / kValuesPerContainer;
    const auto payload_bytes =
        std::min(index_size_in_bytes, 2 * (rows + rows % 2));
    // Per-container pointers, keys, typecodes, headers and small run-container
    // capacity slack fit in 64 bytes; frozen metadata is smaller still.
    constexpr uint64_t kContainerOverhead = 64;
    const auto posting_bytes = AlignFrozenSize(SaturatingAdd(
        payload_bytes,
        sizeof(roaring::Roaring) + containers * kContainerOverhead));
    // Decoded Roaring and frozen output coexist. Growing the reusable output
    // can briefly retain its old allocation too; each output allocation holds
    // at most one batch prefix plus the largest bitmap.
    return SaturatingAdd(SaturatingMultiply(posting_bytes, uint64_t{3}),
                         uint64_t{2 * kBitmapFrozenBatchBytes});
}

/** @brief Frozen posting views paired with the mapping that keeps them valid. */
template <typename T>
struct FrozenPostings {
    // Declared first so the posting views are destroyed before their mapping.
    std::shared_ptr<BitmapMmapOwner> owner;
    BitmapRoaringPostingMap<T> postings;
};

// Map the frozen file and transfer its lifetime to the owner backing posting
// views.
std::shared_ptr<BitmapMmapOwner>
FinishFrozenFile(TemporaryFileGuard file, size_t file_size) {
    AssertInfo(file_size != 0,
               "bitmap mmap requires at least one non-empty posting file");

    storage::MappedRegionGuard mapping;
    {
        const auto map_fd = open(file.Path().c_str(), O_RDONLY);
        if (map_fd == -1) {
            ThrowInfo(FileOpenFailed,
                      "failed to open bitmap mmap file {}: {}",
                      file.Path(),
                      std::strerror(errno));
        }
        storage::FileDescriptorGuard descriptor(map_fd);
        auto* mapped = static_cast<char*>(
            mmap(nullptr, file_size, PROT_READ, MAP_PRIVATE, map_fd, 0));
        const auto saved_errno = errno;
        if (mapped == MAP_FAILED) {
            ThrowInfo(MmapError,
                      "failed to map bitmap frozen file {}: {}",
                      file.Path(),
                      std::strerror(saved_errno));
        }
        mapping = storage::MappedRegionGuard(mapped, file_size);
    }

    auto owner = std::make_shared<BitmapMmapOwner>(
        mapping.Data(), file_size, file.Path());
    mapping.Release();
    static_cast<void>(file.ReleasePath());
    return owner;
}

// Convert portable postings into an aligned frozen file, decoding one posting
// at a time.
template <typename T>
folly::coro::Task<FrozenPostings<T>>
DecodeFrozenPostings(const uint8_t* data,
                     size_t size,
                     size_t index_length,
                     size_t count,
                     TargetBitmap& validity,
                     bool rebuild_validity,
                     const storage::LoadOptions& opts,
                     const folly::CancellationToken& token,
                     bool use_async) {
    if (size == 0) {
        ThrowInfo(DataFormatBroken,
                  "bitmap mmap data is empty for {} postings",
                  index_length);
    }
    const auto* cursor = data;
    const auto* end = data + size;
    const auto priority = milvus::ResolveLoadPriority(opts.op_ctx);
    std::optional<TemporaryFileGuard> file;
    std::unique_ptr<storage::FileWriter> writer;
    FrozenPostings<T> result;
    std::exception_ptr failure;
    try {
        auto local_io = [&] {
            file.emplace(
                CreateTemporaryFile(opts.mmap_dir_path, "bitmap_frozen"));
            file->Close();
            writer = std::make_unique<storage::FileWriter>(
                file->Path(),
                storage::io::GetPriorityFromLoadPriority(priority),
                opts.bitmap_writer_buffer_size);
#ifdef MILVUS_BITMAP_TEST_HOOKS
            test::last_frozen_writer_capacity =
                storage::FileWriterTestAccessor::BufferSize(*writer);
#endif
        };
        if (use_async) {
            co_await storage::RunLocalFileIOAsync(local_io, priority);
        } else {
            local_io();
        }
        std::map<T, std::pair<size_t, size_t>> locations;
        std::vector<uint8_t> frozen_buffer;
        size_t file_offset = 0;
        for (size_t i = 0; i < index_length; ++i) {
            storage::ThrowIfCancelled(token, "Bitmap::ConvertFrozen");
            auto key = ReadKey<T>(cursor, end);
            if (locations.find(key) != locations.end()) {
                ThrowInfo(DataFormatBroken,
                          "bitmap data contains duplicate key at posting {}",
                          i);
            }
            {
                // Keep only one decoded portable posting resident at a time.
                // The mapped reader later points at the frozen output file.
                auto posting = ReadPosting<T>(cursor, end, i, count);
                if (rebuild_validity) {
                    for (auto coordinate : posting) {
                        validity.set(coordinate);
                    }
                }
                const auto frozen_size = posting.getFrozenSizeInBytes();
                const auto aligned_size = AlignFrozenSize(frozen_size);
                if (aligned_size >
                    std::numeric_limits<size_t>::max() - file_offset) {
                    ThrowInfo(DataFormatBroken,
                              "bitmap frozen file size overflows");
                }
                const auto begin = frozen_buffer.size();
                if (aligned_size > std::numeric_limits<size_t>::max() - begin) {
                    ThrowInfo(DataFormatBroken,
                              "bitmap frozen batch size overflows");
                }
                if (begin + aligned_size > frozen_buffer.capacity()) {
                    frozen_buffer.reserve(std::max(kBitmapFrozenBatchBytes,
                                                   begin + aligned_size));
                }
                frozen_buffer.resize(begin + aligned_size, 0);
                posting.writeFrozen(
                    reinterpret_cast<char*>(frozen_buffer.data() + begin));
                if (frozen_buffer.size() >= kBitmapFrozenBatchBytes ||
                    i + 1 == index_length) {
                    storage::ThrowIfCancelled(token, "Bitmap::WriteFrozen");
                    auto write_batch = [&] {
                        storage::ThrowIfCancelled(token, "Bitmap::WriteFrozen");
                        writer->Write(frozen_buffer.data(),
                                      frozen_buffer.size());
                    };
                    if (use_async) {
                        co_await storage::RunLocalFileIOAsync(write_batch,
                                                              priority);
                    } else {
                        write_batch();
                    }
                    frozen_buffer.clear();
                }
                locations.emplace(std::move(key),
                                  std::make_pair(file_offset, frozen_size));
                file_offset += aligned_size;
            }
            // Release the worker after each bounded write batch. Sync loading has
            // no executor requirement and stays on its caller thread.
            if (use_async && frozen_buffer.empty() && i + 1 < index_length) {
                co_await folly::coro::co_reschedule_on_current_executor;
            }
        }
        if (cursor != end) {
            ThrowInfo(DataFormatBroken,
                      "bitmap data has {} trailing bytes",
                      end - cursor);
        }
        auto finish_file = [&] {
            writer->Finish();
            writer.reset();
            storage::ThrowIfCancelled(token, "Bitmap::MapFrozen");
            result.owner = FinishFrozenFile(std::move(*file), file_offset);
        };
        if (use_async) {
            co_await storage::RunLocalFileIOAsync(finish_file, priority);
        } else {
            finish_file();
        }
        // Drain in key order so long strings transfer their storage to the
        // final map and each temporary node is released immediately.
        while (!locations.empty()) {
            auto node = locations.extract(locations.begin());
            const auto [offset, frozen_size] = node.mapped();
            result.postings.emplace_hint(
                result.postings.end(),
                std::move(node.key()),
                roaring::Roaring::frozenView(result.owner->Data() + offset,
                                             frozen_size));
        }
    } catch (...) {
        failure = std::current_exception();
    }
    auto cleanup = [&] {
        if (failure)
            result = {};
        writer.reset();
        file.reset();
    };
    if (use_async) {
        co_await storage::RunLocalFileIOAsync(cleanup, priority);
    } else {
        cleanup();
    }
    if (failure)
        std::rethrow_exception(failure);
    co_return result;
}

// Recover validity from posting membership when the artifact has no validity
// sidecar.
template <typename T>
void
RebuildValidity(const BitmapRoaringPostingMap<T>& postings,
                TargetBitmap& validity) {
    for (const auto& [_, posting] : postings) {
        for (auto coordinate : posting) {
            validity.set(coordinate);
        }
    }
}

BitmapStorageOptions
MakeStorageOptions(TargetBitmap validity,
                   const BitmapMeta& meta,
                   const RuntimeParams& params) {
    return BitmapStorageOptions{.valid_bitset = std::move(validity),
                                .total_num_rows = meta.count,
                                .nested = meta.nested,
                                .value_lookup = params.value_lookup,
                                .value_type = params.value_type,
                                .offset_cache = params.offset_cache};
}

// Validate decoded postings, rebuild missing validity and create the selected
// heap layout.
template <typename T, typename Posting>
std::unique_ptr<BitmapPostingStorage<T, Posting>>
OpenDecodedStorage(const uint8_t* data,
                   size_t size,
                   const BitmapMeta& meta,
                   const RuntimeParams& params,
                   TargetBitmap validity,
                   bool rebuild_validity) {
    auto postings =
        DecodePostings<T>(data, size, meta.index_length, meta.count);
    ValidateCoordinateOwnership(postings, params.value_lookup);
    if (rebuild_validity) {
        RebuildValidity(postings, validity);
    }
    auto options = MakeStorageOptions(std::move(validity), meta, params);
    if constexpr (std::is_same_v<Posting, roaring::Roaring>) {
        return std::make_unique<BitmapPostingStorage<T, Posting>>(
            std::move(postings), std::move(options));
    } else {
        BitmapBitsetPostingMap<T> bitset_postings;
        for (const auto& [key, posting] : postings) {
            bitset_postings.emplace(key, ToBitset(posting, meta.count));
        }
        return std::make_unique<BitmapPostingStorage<T, Posting>>(
            std::move(bitset_postings), std::move(options));
    }
}

// Build a reader whose frozen posting views retain the mapped-file owner.
template <typename T>
folly::coro::Task<std::unique_ptr<BitmapPostingStorage<T, roaring::Roaring>>>
OpenDecodedMmapStorage(const uint8_t* data,
                       size_t size,
                       const BitmapMeta& meta,
                       const RuntimeParams& params,
                       TargetBitmap validity,
                       bool rebuild_validity,
                       const storage::LoadOptions& opts,
                       const folly::CancellationToken& token,
                       bool use_async) {
    auto frozen = co_await DecodeFrozenPostings<T>(data,
                                                   size,
                                                   meta.index_length,
                                                   meta.count,
                                                   validity,
                                                   rebuild_validity,
                                                   opts,
                                                   token,
                                                   use_async);
    ValidateCoordinateOwnership(frozen.postings, params.value_lookup);
    auto options = MakeStorageOptions(std::move(validity), meta, params);
    co_return std::make_unique<BitmapPostingStorage<T, roaring::Roaring>>(
        std::move(frozen.postings),
        std::move(options),
        std::move(frozen.owner));
}

// Dispatch supported persisted key types without converting their payload
// representation.
template <typename Result, typename F>
Result
DispatchBitmapType(DataType value_type, F&& fn) {
    switch (value_type) {
        case DataType::BOOL:
            return fn.template operator()<bool>();
        case DataType::INT8:
            return fn.template operator()<int8_t>();
        case DataType::INT16:
            return fn.template operator()<int16_t>();
        case DataType::INT32:
            return fn.template operator()<int32_t>();
        case DataType::INT64:
            return fn.template operator()<int64_t>();
        case DataType::FLOAT:
            return fn.template operator()<float>();
        case DataType::DOUBLE:
            return fn.template operator()<double>();
        case DataType::STRING:
        case DataType::VARCHAR:
            return fn.template operator()<std::string>();
        default:
            ThrowInfo(DataTypeInvalid,
                      "unsupported bitmap value type {}",
                      static_cast<int>(value_type));
    }
}

// Load legacy payloads; mmap mode stages portable bytes before producing
// frozen views.
template <typename T, typename Posting>
folly::coro::Task<std::unique_ptr<BitmapPostingStorage<T, Posting>>>
LoadBitmapPayload(bool use_async,
                  storage::FileSource& source,
                  const storage::LoadOptions& opts,
                  const RuntimeParams& params,
                  const BitmapMeta& meta) {
    TargetBitmap validity(meta.count, !params.nullable);
    bool rebuild_validity = params.nullable;
    if (source.HasEntry(BITMAP_INDEX_VALID_BITSET)) {
        auto encoded = co_await source.ReadEntryAsync(BITMAP_INDEX_VALID_BITSET,
                                                      use_async);
        validity = DecodeValidity(encoded, meta.count);
        rebuild_validity = false;
    }

    if constexpr (std::is_same_v<Posting, roaring::Roaring>) {
        if (opts.enable_mmap) {
            const auto priority = milvus::ResolveLoadPriority(opts.op_ctx);
            std::optional<TemporaryFileGuard> portable_file;
            size_t size = 0;
            int fd = -1;
            char* mapped = nullptr;
            std::unique_ptr<BitmapPostingStorage<T, Posting>> storage;
            std::exception_ptr failure;
            try {
                {
                    auto local_io = [&] {
                        portable_file.emplace(CreateTemporaryFile(
                            opts.mmap_dir_path, "bitmap_portable"));
                        portable_file->Close();
                    };
                    if (use_async) {
                        co_await storage::RunLocalFileIOAsync(local_io,
                                                              priority);
                    } else {
                        local_io();
                    }
                }
                co_await source.ReadEntryToLocalFileAsync(
                    BITMAP_INDEX_DATA, portable_file->Path(), use_async);
                {
                    auto local_io = [&] {
                        size = storage::LocalFileSize(
                            portable_file->Path(),
                            "failed to size bitmap mmap input");
                        if (size == 0) {
                            ThrowInfo(DataFormatBroken,
                                      "bitmap data is empty for non-empty mmap "
                                      "index");
                        }
                        fd = open(portable_file->Path().c_str(), O_RDONLY);
                        if (fd == -1) {
                            ThrowInfo(FileOpenFailed,
                                      "failed to open bitmap file {}: {}",
                                      portable_file->Path(),
                                      std::strerror(errno));
                        }
                        mapped = static_cast<char*>(
                            mmap(nullptr, size, PROT_READ, MAP_PRIVATE, fd, 0));
                        const auto saved_errno = errno;
                        if (mapped == MAP_FAILED) {
                            ThrowInfo(MmapError,
                                      "failed to map bitmap file {}: {}",
                                      portable_file->Path(),
                                      std::strerror(saved_errno));
                        }
                        // Conversion scans portable postings once, in order. Best-effort only.
                        (void)::madvise(mapped, size, MADV_SEQUENTIAL);
                    };
                    if (use_async) {
                        co_await storage::RunLocalFileIOAsync(local_io,
                                                              priority);
                    } else {
                        local_io();
                    }
                }
                const auto operation_token =
                    opts.op_ctx ? opts.op_ctx->cancellation_token
                                : folly::CancellationToken{};
                const auto token = folly::cancellation_token_merge(
                    operation_token,
                    co_await folly::coro::co_current_cancellation_token);
                storage = co_await OpenDecodedMmapStorage<T>(
                    reinterpret_cast<const uint8_t*>(mapped),
                    size,
                    meta,
                    params,
                    std::move(validity),
                    rebuild_validity,
                    opts,
                    token,
                    use_async);
            } catch (...) {
                failure = std::current_exception();
            }
            auto cleanup = [&] {
                if (mapped != nullptr && mapped != MAP_FAILED)
                    (void)::munmap(mapped, size);
                if (fd >= 0) {
                    EvictFilePageCache(fd);
                    (void)::close(fd);
                }
                portable_file.reset();
            };
            if (use_async)
                co_await storage::RunLocalFileIOAsync(cleanup, priority);
            else
                cleanup();
            if (failure)
                std::rethrow_exception(failure);
            co_return storage;
        }
    }

    auto data = co_await source.ReadEntryAsync(BITMAP_INDEX_DATA, use_async);
    co_return OpenDecodedStorage<T, Posting>(data.data(),
                                             data.size(),
                                             meta,
                                             params,
                                             std::move(validity),
                                             rebuild_validity);
}

/**
 * @brief Per-load payload owners and decoding state, retained by IndexLoadPlan.
 */
struct PackedBitmapState {
    folly::CancellationToken cancellation_token;
    RuntimeParams params;
    BitmapMeta meta;
    BitmapLayout layout;
    JsonProjectedOpenPlan projection;
    std::shared_ptr<TargetBitmap> validity;
    bool rebuild_validity{false};
    std::shared_ptr<std::vector<uint8_t>> data;
    std::shared_ptr<storage::IndexFileTarget> file;
};

}  // namespace

/** @brief Validated metadata reused by Load; no reader or payload ownership. */
struct BitmapIndexLoader::PreparedState {
    RuntimeParams params;
    BitmapMeta meta;
    BitmapLayout layout;
};

BitmapIndexLoader::BitmapIndexLoader(OpenedIndexSource source,
                                     storage::LoadOptions options)
    : source_(std::move(source)), options_(std::move(options)) {
}

BitmapIndexLoader::~BitmapIndexLoader() = default;

BitmapIndexLoader::PreparedState
BitmapIndexLoader::PreparePackedState(
    const storage::IndexEntryDirectory& directory,
    const nlohmann::json& metadata,
    const storage::LoadOptions& options) {
    PreparedState state;
    state.params = ParseRuntimeParams(options.params);
    const auto& params = state.params;
    if (params.value_type == DataType::NONE ||
        params.value_type == DataType::ARRAY) {
        ThrowInfo(DataTypeInvalid,
                  "bitmap loader requires value_type or array_element_type");
    }
    state.meta = ReadJsonCounts(metadata);
    auto& meta = state.meta;
    meta.has_nested = metadata.contains(kV3NestedKey);
    meta.nested = ReadPackedNested(metadata);
    ValidateNested(meta.nested, params.nested);
    ValidateMeta(meta, params);
    state.layout = PostingLayout(meta.index_length);
    const auto bytes = directory.At(BITMAP_INDEX_DATA).plaintext_size;
    if (directory.HasEntry(BITMAP_INDEX_VALID_BITSET) &&
        directory.At(BITMAP_INDEX_VALID_BITSET).plaintext_size !=
            PackedValidityBytes(meta.count)) {
        ThrowInfo(DataFormatBroken,
                  "bitmap validity size disagrees with row count");
    }
    if (options.enable_mmap && state.layout == BitmapLayout::Roaring &&
        bytes == 0) {
        ThrowInfo(DataFormatBroken, "bitmap mmap payload is empty");
    }
    return state;
}

folly::coro::Task<std::unique_ptr<IndexLoader>>
BitmapIndexLoader::Create(OpenedIndexSource source,
                          storage::LoadOptions options) {
    auto loader = std::unique_ptr<BitmapIndexLoader>(
        new BitmapIndexLoader(std::move(source), std::move(options)));
    auto state = std::make_unique<PreparedState>();
    if (const auto* packed =
            std::get_if<PackedIndexSource>(&*loader->source_)) {
        *state = PreparePackedState(
            packed->Directory(), packed->Metadata(), loader->options_);
    } else {
        const auto& legacy = std::get<LegacyIndexSource>(*loader->source_);
        state->params = ParseRuntimeParams(loader->options_.params);
        const auto& params = state->params;
        if (params.value_type == DataType::NONE ||
            params.value_type == DataType::ARRAY) {
            ThrowInfo(DataTypeInvalid,
                      "bitmap loader requires value_type or "
                      "array_element_type");
        }
        auto& meta = state->meta;
        meta = co_await ReadMeta(legacy.use_async, *legacy.source);
        ValidateNested(meta.nested, params.nested);
        ValidateMeta(meta, params);
        state->layout = PostingLayout(meta.index_length);
        if (!legacy.source->HasEntry(BITMAP_INDEX_DATA)) {
            ThrowInfo(DataFormatBroken, "bitmap artifact data is missing");
        }
    }
    loader->state_ = std::move(state);
    co_return loader;
}

folly::coro::Task<bool>
BitmapIndexLoader::CheckNestedCompatible(const OpenedIndexSource& source,
                                         const Config& params) {
    const bool runtime_nested =
        ReadRequiredNestedParam(params, "bitmap loader");
    if (const auto* packed = std::get_if<PackedIndexSource>(&source)) {
        co_return ReadPackedNested(packed->Metadata()) == runtime_nested;
    }
    const auto& legacy = std::get<LegacyIndexSource>(source);
    if (!legacy.source->HasEntry(BITMAP_INDEX_META)) {
        co_return !runtime_nested;
    }
    const auto meta = co_await ReadMeta(legacy.use_async, *legacy.source);
    co_return meta.nested == runtime_nested;
}

template <typename T, typename Posting>
IndexPtr
BitmapIndexLoader::LoadTyped(milvus::OpContext* context,
                             const IndexCacheConfig& cache) {
    auto caps = DeriveCaps(options_.params);
    caps.json_paths = false;
    const IndexMetadata metadata{
        caps,
        state_->meta.nested ? Domain::Element : Domain::Row,
        state_->params.value_type,
        static_cast<int64_t>(state_->meta.count)};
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
        return LoadStorage<T, Posting>(source, options, prepared, ctx);
    };
    auto slot = cachinglayer::Manager::GetInstance()
                    .CreateCacheSlot<BitmapPostingStorage<T, Posting>>(
                        std::make_unique<SingleCellIndexStorageTranslator<
                            BitmapPostingStorage<T, Posting>>>(
                            cache, use_async, std::move(load)),
                        context);
#ifdef MILVUS_BITMAP_TEST_HOOKS
    if constexpr (std::is_same_v<T, int64_t> &&
                  std::is_same_v<Posting, roaring::Roaring>) {
        test::last_bitmap_slot = slot;
    }
#endif
    return CreateBitmapIndex<T, Posting>(
        std::move(slot),
        metadata,
        JsonProjectedSpec(options_.params, metadata.count));
}

template <typename T, typename Posting>
folly::coro::Task<std::unique_ptr<BitmapPostingStorage<T, Posting>>>
BitmapIndexLoader::LoadStorage(OpenedIndexSource& source,
                               const storage::LoadOptions& options,
                               const PreparedState& prepared,
                               milvus::OpContext* context) {
    const auto operation_token =
        context ? context->cancellation_token : folly::CancellationToken{};
    const auto token = folly::cancellation_token_merge(
        operation_token, co_await folly::coro::co_current_cancellation_token);
    if (auto* packed = std::get_if<PackedIndexSource>(&source)) {
        co_return co_await RunPackedIndexLoad<
            std::unique_ptr<BitmapPostingStorage<T, Posting>>>(
            *packed,
            options,
            [&prepared, token](
                const auto& directory, const auto& metadata, const auto& opts) {
                auto plan = PlanPacked(directory, metadata, opts, &prepared);
                std::any_cast<const std::shared_ptr<PackedBitmapState>&>(
                    plan.load_context)
                    ->cancellation_token = token;
                return plan;
            },
            &FinishPackedStorage<T, Posting>,
            context);
    }
    co_return co_await RunLegacyLoad<
        std::unique_ptr<BitmapPostingStorage<T, Posting>>>(
        std::get<LegacyIndexSource>(source),
        options,
        [&prepared](storage::FileSource& files,
                    const storage::LoadOptions& opts,
                    bool use_async)
            -> folly::coro::Task<
                std::unique_ptr<BitmapPostingStorage<T, Posting>>> {
            auto projection =
                PrepareJsonProjectedOpen(families::kBitmap, files, opts);
            auto storage = co_await LoadBitmapPayload<T, Posting>(
                use_async, files, opts, prepared.params, prepared.meta);
            storage->json_exists =
                co_await LoadJsonExists(use_async,
                                        std::move(projection),
                                        files,
                                        storage->options.total_num_rows);
            co_return storage;
        },
        context);
}

IndexPtr
BitmapIndexLoader::Load(milvus::OpContext* context,
                        const IndexCacheConfig& cache) {
    AssertInfo(source_.has_value(),
               "cached bitmap construction consumed this loader");
    return DispatchBitmapType<IndexPtr>(
        state_->params.value_type, [&]<typename T>() {
            return state_->layout == BitmapLayout::Roaring
                       ? LoadTyped<T, roaring::Roaring>(context, cache)
                       : LoadTyped<T, TargetBitmap>(context, cache);
        });
}

LoadResourceRequest
BitmapIndexLoader::EstimateResource(uint64_t index_size,
                                    bool mmap,
                                    int64_t rows,
                                    uint64_t stream_overhead) {
    LoadResourceRequest request{};
    const auto resident =
        mmap ? PackedValidityBytes(std::max<int64_t>(0, rows)) : index_size;
    request.final_memory_cost =
        SaturatingAdd(resident, kScalarIndexFixedResidentBytes);
    auto scratch = std::max(index_size, stream_overhead);
    if (mmap) {
        scratch =
            SaturatingAdd(FrozenBufferBytes(rows, index_size), stream_overhead);
        request.final_disk_cost = index_size;
        // Both the downloaded input and the frozen file can coexist.
        request.max_disk_cost = SaturatingMultiply(index_size, uint64_t{2});
    }
    request.max_memory_cost = SaturatingAdd(request.final_memory_cost, scratch);
    return request;
}

folly::coro::Task<LoadResourceRequest>
BitmapIndexLoader::EstimateLegacyResource(storage::FileSource& source,
                                          const storage::LoadOptions& options,
                                          uint64_t payload_bytes,
                                          uint64_t sidecar_bytes) {
    const auto meta = co_await ReadMeta(true, source);
    if (meta.count > uint64_t{std::numeric_limits<int64_t>::max()}) {
        ThrowInfo(DataFormatBroken, "legacy bitmap row count exceeds int64");
    }
    // Bitmap coordinates are rows for ordinary arrays and flattened elements
    // for nested arrays. The loader uses this same count for both layouts.
    const auto rows = static_cast<int64_t>(meta.count);
    const auto params = ParseRuntimeParams(options.params);
    const bool dense = PostingLayout(meta.index_length) == BitmapLayout::Bitset;
    const bool mmap = options.enable_mmap && !dense;
    const auto index_size = std::max<uint64_t>(
        std::max<int64_t>(0, options.estimated_bytes), payload_bytes);
    auto request = EstimateResource(index_size, mmap, rows, 0);
    request.final_memory_cost = ResidentBytes(
        rows, meta.index_length, index_size, mmap, params, sidecar_bytes);
    // Heap loads retain the full payload while decoding. Frozen conversion
    // retains the sidecars and writes postings through a sequential writer.
    const auto staging =
        mmap ? SaturatingAdd(sidecar_bytes, FrozenWriterBufferSize(options))
             : payload_bytes;
    request.max_memory_cost = SaturatingAdd(
        std::max(request.max_memory_cost, request.final_memory_cost), staging);
    request.max_disk_cost = std::max(request.max_disk_cost, index_size);
    co_return request;
}

LoadResourceRequest
BitmapIndexLoader::EstimatePackedResource(const PackedIndexSource& source,
                                          const storage::LoadOptions& options,
                                          bool use_async_load) {
    const auto& directory = source.Directory();
    const auto& metadata = source.Metadata();
    const auto meta = ReadJsonCounts(metadata);
    const auto params = ParseRuntimeParams(options.params);
    ValidateMeta(meta, params);
    const bool dense = PostingLayout(meta.index_length) == BitmapLayout::Bitset;
    const bool mmap = options.enable_mmap && !dense;
    const uint64_t index_size = std::max<int64_t>(0, options.estimated_bytes);
    auto request = EstimateResource(index_size, mmap, meta.count, 0);
    auto scratch = request.max_memory_cost - request.final_memory_cost;
    const bool exact_json = params.field_type == DataType::JSON &&
                            metadata.contains(JSON_INDEX_HAS_NULL_VALUES);
    const auto sidecar_bytes =
        params.field_type == DataType::JSON &&
                directory.HasEntry(INDEX_NON_EXIST_OFFSET_FILE_NAME)
            ? directory.At(INDEX_NON_EXIST_OFFSET_FILE_NAME).plaintext_size
            : uint64_t{0};
    request.final_memory_cost = ResidentBytes(meta.count,
                                              meta.index_length,
                                              index_size,
                                              mmap,
                                              params,
                                              sidecar_bytes,
                                              exact_json);
    uint64_t staging = 0;
    if (mmap) {
        scratch = SaturatingAdd(scratch, FrozenWriterBufferSize(options));
    } else {
        staging = directory.At(BITMAP_INDEX_DATA).plaintext_size;
    }
    if (!use_async_load && directory.HasEntry(BITMAP_INDEX_VALID_BITSET)) {
        staging = SaturatingAdd(
            staging, directory.At(BITMAP_INDEX_VALID_BITSET).plaintext_size);
    }
    uint64_t json_staging = 0;
    if (exact_json) {
        // Bitmap knows the row count up front and holds all restored presence
        // offset vectors in memory alongside the posting load.
        for (const auto* name : {INDEX_JSON_NULL_VALUE_OFFSET_FILE_NAME,
                                 INDEX_JSON_EMPTY_CONTAINER_OFFSET_FILE_NAME}) {
            if (directory.HasEntry(name)) {
                json_staging = SaturatingAdd(json_staging,
                                             directory.At(name).plaintext_size);
            }
        }
    }
    request.max_memory_cost =
        SaturatingAdd(request.final_memory_cost,
                      SaturatingAdd(std::max(scratch, staging), json_staging));
    return request;
}

ReaderCaps
BitmapIndexLoader::DeriveCaps(const Config& index_meta) {
    const auto params = ParseRuntimeParams(index_meta);
    return DeriveJsonProjectedCaps(
        families::kBitmap,
        index_meta,
        ReaderCaps{.predicate = true,
                   .pattern_match = IsStringType(params.value_type),
                   .nested = params.nested,
                   .value_lookup = params.value_lookup,
                   .cheap_value_lookup = params.UsesOffsetCache(),
                   .exact = !params.nested});
}

IndexLoadPlan
BitmapIndexLoader::PlanPacked(const storage::IndexEntryDirectory& directory,
                              const nlohmann::json& metadata,
                              const storage::LoadOptions& opts,
                              const PreparedState* cached) {
    std::optional<PreparedState> parsed;
    if (cached == nullptr) {
        parsed = PreparePackedState(directory, metadata, opts);
        cached = &*parsed;
    }
    auto state = std::make_shared<PackedBitmapState>();
    state->params = cached->params;
    state->meta = cached->meta;
    state->layout = cached->layout;
    const bool has_validity = directory.HasEntry(BITMAP_INDEX_VALID_BITSET);
    state->rebuild_validity = !has_validity && state->params.nullable;
    state->validity = std::make_shared<TargetBitmap>(
        state->meta.count, !has_validity && !state->params.nullable);
    IndexLoadPlan plan;
    plan.worker_writes = false;
    plan.load_context = state;
    plan.entries.reserve(3);
    state->projection = PreparePackedJsonProjectedOpen(
        families::kBitmap, directory, metadata, opts, plan, state->meta.count);
    if (has_validity) {
        const auto bytes = PackedValidityBytes(state->meta.count);
        if (directory.At(BITMAP_INDEX_VALID_BITSET).plaintext_size != bytes) {
            ThrowInfo(DataFormatBroken,
                      "bitmap validity size disagrees with row count");
        }
        static_assert(std::endian::native == std::endian::little);
        plan.entries.push_back(
            {BITMAP_INDEX_VALID_BITSET,
             storage::MemoryEntryTarget{
                 state->validity,
                 reinterpret_cast<uint8_t*>(state->validity->data()),
                 bytes}});
    }
    const auto bytes = directory.At(BITMAP_INDEX_DATA).plaintext_size;
    if (opts.enable_mmap && state->layout == BitmapLayout::Roaring) {
        if (bytes == 0) {
            ThrowInfo(DataFormatBroken, "bitmap mmap payload is empty");
        }
        auto file = CreateTemporaryFile(opts.mmap_dir_path, "bitmap_portable");
        file.Close();
        state->file = std::make_shared<storage::IndexFileTarget>(
            file.Path(), bytes, false);
        // The plan must own even an unprepared temporary file on failure.
        state->file->Prepare(storage::io::GetPriorityFromLoadPriority(
            milvus::ResolveLoadPriority(opts.op_ctx)));
        static_cast<void>(file.ReleasePath());
        plan.entries.push_back(
            {BITMAP_INDEX_DATA,
             storage::FileEntryTarget{state->file, 0, bytes}});
    } else {
        state->data = std::make_shared<std::vector<uint8_t>>(bytes);
        plan.entries.push_back({BITMAP_INDEX_DATA,
                                storage::MemoryEntryTarget{
                                    state->data, state->data->data(), bytes}});
    }
    return plan;
}

template <typename T, typename Posting>
folly::coro::Task<std::unique_ptr<BitmapPostingStorage<T, Posting>>>
BitmapIndexLoader::FinishPackedStorage(IndexLoadPlan& plan,
                                       const storage::LoadOptions& opts,
                                       bool use_async) {
    const auto state =
        std::any_cast<std::shared_ptr<PackedBitmapState>>(plan.load_context);
    if (state->meta.count % 8 != 0) {
        // Match legacy decoding: CRC covers all bytes, unused tail bits are ignored.
        auto* bytes = reinterpret_cast<uint8_t*>(state->validity->data());
        bytes[state->meta.count / 8] &=
            static_cast<uint8_t>((1u << (state->meta.count % 8)) - 1u);
    }
    std::unique_ptr<BitmapPostingStorage<T, Posting>> storage;
    if (state->file) {
        const auto priority = milvus::ResolveLoadPriority(opts.op_ctx);
        int fd = -1;
        char* mapped = nullptr;
        std::exception_ptr failure;
        try {
            auto local_io = [&] {
                const auto& path = state->file->path;
                fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
                if (fd < 0) {
                    ThrowInfo(FileOpenFailed,
                              "failed to open bitmap target {}: {}",
                              path,
                              std::strerror(errno));
                }
                mapped = static_cast<char*>(::mmap(nullptr,
                                                   state->file->file_size,
                                                   PROT_READ,
                                                   MAP_PRIVATE,
                                                   fd,
                                                   0));
                if (mapped == MAP_FAILED) {
                    ThrowInfo(MmapError,
                              "failed to map bitmap target {}: {}",
                              path,
                              std::strerror(errno));
                }

                // Conversion scans portable postings once, in order. Best-effort only.
                (void)::madvise(
                    mapped, state->file->file_size, MADV_SEQUENTIAL);
            };
            if (use_async) {
                co_await storage::RunLocalFileIOAsync(local_io, priority);
            } else {
                local_io();
            }
            if constexpr (std::is_same_v<Posting, roaring::Roaring>) {
                storage = co_await OpenDecodedMmapStorage<T>(
                    reinterpret_cast<const uint8_t*>(mapped),
                    state->file->file_size,
                    state->meta,
                    state->params,
                    std::move(*state->validity),
                    state->rebuild_validity,
                    opts,
                    state->cancellation_token,
                    use_async);
            } else {
                AssertInfo(
                    false,
                    "bitmap bitset cannot have a frozen Roaring file target");
            }
        } catch (...) {
            failure = std::current_exception();
        }
        auto cleanup = [&] {
            if (mapped != nullptr && mapped != MAP_FAILED) {
                (void)::munmap(mapped, state->file->file_size);
            }
            if (fd >= 0) {
                EvictFilePageCache(fd);
                (void)::close(fd);
            }
        };
        if (use_async) {
            co_await storage::RunLocalFileIOAsync(cleanup, priority);
        } else {
            cleanup();
        }
        if (failure)
            std::rethrow_exception(failure);
    } else {
        storage = OpenDecodedStorage<T, Posting>(state->data->data(),
                                                 state->data->size(),
                                                 state->meta,
                                                 state->params,
                                                 std::move(*state->validity),
                                                 state->rebuild_validity);
    }
    auto json = FinishPackedJsonPathPredicates(std::move(state->projection),
                                               storage->options.total_num_rows);
    storage->json_exists = std::move(json.exists);
    storage->json_null_values = std::move(json.json_null);
    co_return storage;
}

namespace {

const bool kBitmapLoaderRegistered = [] {
    LoaderRegistry::Instance().Register<BitmapIndexLoader>();
    return true;
}();

}  // namespace

}  // namespace milvus::index
