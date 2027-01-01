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

#include "index/StringIndexSort.h"
#include "index/SortedMembership.h"
#include "index/SortedPositionScan.h"
#include "common/FastMem.h"

#include <assert.h>
#include <fcntl.h>
#include <sys/mman.h>
#include <unistd.h>
#include <algorithm>
#include <cstdint>
#include <exception>
#include <filesystem>
#include <iterator>
#include <limits>
#include <memory>
#include <utility>

#include "bitset/bitset.h"
#include "bitset/detail/element_vectorized.h"
#include "common/Array.h"
#include "common/EasyAssert.h"
#include "common/FieldDataInterface.h"
#include "common/RegexQuery.h"
#include "common/Slice.h"
#include "common/Tracer.h"
#include "common/Types.h"
#include "fmt/core.h"
#include "folly/small_vector.h"
#include "glog/logging.h"
#include "index/Meta.h"
#include "index/Utils.h"
#include "knowhere/binaryset.h"
#include "log/Log.h"
#include "nlohmann/json.hpp"
#include "pb/common.pb.h"
#include "pb/schema.pb.h"
#include "storage/FileWriter.h"
#include "storage/IndexEntryReader.h"
#include "storage/IndexEntryWriter.h"
#include "storage/MemFileManagerImpl.h"
#include "storage/ThreadPools.h"
#include "storage/Types.h"
#include "storage/Util.h"

namespace milvus::index {

namespace {

void
SetIdxToOffset(std::vector<int32_t>& idx_to_offsets,
               uint32_t row_id,
               uint32_t unique_idx) {
    if (static_cast<size_t>(row_id) >= idx_to_offsets.size()) {
        ThrowInfo(milvus::ErrorCode::UnexpectedError,
                  fmt::format("row_id {} exceeds idx_to_offsets size {}",
                              row_id,
                              idx_to_offsets.size()));
    }
    idx_to_offsets[row_id] = unique_idx;
}

// Rows holding the unique values at ordinals [begin, end).
template <typename PostingSize, typename SetRows>
TargetBitmap
SelectOrdinals(size_t count,
               const TargetBitmap& validity,
               const int32_t* positions,
               size_t begin,
               size_t end,
               PostingSize posting_size,
               SetRows set_rows) {
    if (positions != nullptr && begin < end) {
        // Check the posting count alone first, so rows are summed only while
        // the postings stay below the scan budget.
        bool scan = detail::StringScanPays(count, end - begin, 0);
        if (!scan) {
            size_t rows = 0;
            for (size_t i = begin; i < end; ++i) {
                rows += posting_size(i);
            }
            scan = detail::StringScanPays(count, end - begin, rows);
        }
        if (scan) {
            return detail::ScanPositions(
                positions, count, validity, begin, end);
        }
    }
    TargetBitmap bitset(count, false);
    for (size_t i = begin; i < end; ++i) {
        set_rows(bitset, i, true);
    }
    return bitset;
}

// IN (match) or NOT IN over `matched` unique value ordinals, ascending.
template <typename PostingSize, typename SetRows>
TargetBitmap
SelectMembership(size_t count,
                 const TargetBitmap& validity,
                 const int32_t* positions,
                 const std::vector<size_t>& matched,
                 bool match,
                 PostingSize posting_size,
                 SetRows set_rows) {
    if (positions != nullptr && !matched.empty()) {
        detail::SortedRanges ranges;
        size_t rows = 0;
        for (const auto i : matched) {
            detail::AppendSortedRange(ranges, i, i + 1);
            rows += posting_size(i);
        }
        if (detail::StringScanPays(
                count, matched.size(), rows, ranges.size())) {
            return match ? detail::ScanPositionRanges(
                               positions, count, validity, ranges)
                         : detail::ScanPositionRangesComplement(
                               positions, count, validity, ranges);
        }
    }
    // NotIn must keep null rows false, so it starts from the validity bitmap.
    auto bitset = match ? TargetBitmap(count, false) : validity.clone();
    for (const auto i : matched) {
        set_rows(bitset, i, match);
    }
    return bitset;
}

// Posting lists store row ids as uint32.
void
CheckRowCount(size_t total_num_rows) {
    if (total_num_rows > std::numeric_limits<uint32_t>::max()) {
        ThrowInfo(Unsupported,
                  "StringIndexSort supports at most {} rows, got {}",
                  std::numeric_limits<uint32_t>::max(),
                  total_num_rows);
    }
}

bool
IsStringArrayField(const storage::FileManagerContext& file_manager_context) {
    return file_manager_context.Valid() &&
           file_manager_context.fieldDataMeta.field_schema.data_type() ==
               proto::schema::DataType::Array;
}

uint32_t
ReadUint32(const uint8_t* ptr) {
    uint32_t value;
    milvus::fastmem::FastMemcpy(&value, ptr, sizeof(uint32_t));
    return value;
}

// Throws DataFormatBroken unless [begin, begin + length) lies within
// [0, limit).
void
RequireRange(size_t begin, size_t length, size_t limit, const char* what) {
    if (begin > limit || length > limit - begin) {
        ThrowInfo(DataFormatBroken,
                  "StringIndexSort {} [{}, +{}) exceeds payload bound {}",
                  what,
                  begin,
                  length,
                  limit);
    }
}

// Each string or posting entry is a 4-byte length followed by its payload.
// Readers recover offsets stored modulo 2^32 only if every entry is shorter
// than 2^32 bytes, so the entry sizes below are hard format limits.
constexpr size_t kMaxEntryBytes = std::numeric_limits<uint32_t>::max();
constexpr size_t kMaxValueLength = kMaxEntryBytes - sizeof(uint32_t);
constexpr size_t kMaxPostingRows =
    (kMaxEntryBytes - sizeof(uint32_t)) / sizeof(uint32_t);

}  // namespace

StringIndexSortOffsetTable
StringIndexSortOffsetTable::Scan(const uint8_t* table, size_t count) {
    StringIndexSortOffsetTable result;
    if (count == 0) {
        return result;
    }
    AssertInfo(table != nullptr, "StringIndexSort offset table is null");
    if (count > std::numeric_limits<uint32_t>::max()) {
        ThrowInfo(DataFormatBroken,
                  "StringIndexSort offset table has too many entries: {}",
                  count);
    }
    uint32_t previous = ReadUint32(table);
    if (previous != 0) {
        ThrowInfo(DataFormatBroken,
                  "StringIndexSort offset table starts at {}, expected 0",
                  previous);
    }
    for (size_t i = 1; i < count; ++i) {
        const auto current = ReadUint32(table + i * sizeof(uint32_t));
        // Unsigned subtraction recovers the true distance across a wrap.
        const auto delta = static_cast<uint32_t>(current - previous);
        if (delta < sizeof(uint32_t)) {
            ThrowInfo(DataFormatBroken,
                      "StringIndexSort offset {} at entry {} is {} bytes after "
                      "the previous entry, expected at least {}",
                      current,
                      i,
                      delta,
                      sizeof(uint32_t));
        }
        if (current < previous) {
            result.wraps_.push_back(static_cast<uint32_t>(i));
        }
        previous = current;
    }
    return result;
}

StringIndexSortPayloadPlan
PlanStringIndexSortPayload(size_t unique_count,
                           const std::function<size_t(size_t)>& value_length,
                           const std::function<size_t(size_t)>& posting_rows) {
    // idx_to_offsets stores unique value indexes as int32 with -1 for null.
    if (unique_count >
        static_cast<size_t>(std::numeric_limits<int32_t>::max())) {
        ThrowInfo(Unsupported,
                  "StringIndexSort has too many unique values: {}",
                  unique_count);
    }
    const size_t offsets_bytes = unique_count * sizeof(uint32_t);

    size_t string_bytes = 0;
    size_t last_string_start = 0;
    for (size_t i = 0; i < unique_count; ++i) {
        const auto length = value_length(i);
        if (length > kMaxValueLength) {
            ThrowInfo(Unsupported,
                      "StringIndexSort value length {} exceeds limit {}",
                      length,
                      kMaxValueLength);
        }
        last_string_start = string_bytes;
        string_bytes += sizeof(uint32_t) + length;
    }

    size_t posting_bytes = 0;
    size_t last_posting_start = 0;
    for (size_t i = 0; i < unique_count; ++i) {
        const auto rows = posting_rows(i);
        if (rows > kMaxPostingRows) {
            ThrowInfo(Unsupported,
                      "StringIndexSort posting list has {} rows, limit {}",
                      rows,
                      kMaxPostingRows);
        }
        last_posting_start = posting_bytes;
        posting_bytes += sizeof(uint32_t) + rows * sizeof(uint32_t);
    }

    StringIndexSortPayloadPlan plan;
    plan.bytes = sizeof(uint32_t) + offsets_bytes + string_bytes +
                 offsets_bytes + posting_bytes + sizeof(uint64_t);
    // Section start offsets grow monotonically, so the last entry of each
    // section tells whether any stored offset wrapped.
    constexpr size_t kMaxUnwrapped = std::numeric_limits<uint32_t>::max();
    plan.version =
        last_string_start > kMaxUnwrapped || last_posting_start > kMaxUnwrapped
            ? StringIndexSort::WRAPPED_OFFSETS_VERSION
            : StringIndexSort::SERIALIZATION_VERSION;
    return plan;
}

void
StringIndexSort::CheckSerializationVersion(uint32_t version) {
    if (version != SERIALIZATION_VERSION &&
        version != WRAPPED_OFFSETS_VERSION) {
        ThrowInfo(milvus::ErrorCode::Unsupported,
                  "Unsupported StringIndexSort serialization version: {}, "
                  "expected: {} or {}",
                  version,
                  SERIALIZATION_VERSION,
                  WRAPPED_OFFSETS_VERSION);
    }
}

// Locates the sections of a serialized payload. A payload of at most
// UINT32_MAX bytes cannot hold a wrapped offset, so its offset tables are not
// scanned and load keeps a constant number of reads. A larger payload may hold
// offsets stored modulo 2^32, so both offset tables are scanned once to record
// where they wrap.
StringIndexSortImpl::ParsedData
StringIndexSortImpl::ParseBinaryData(const uint8_t* data, size_t data_size) {
    ParsedData result;
    if (data_size < sizeof(uint32_t) + sizeof(uint64_t)) {
        ThrowInfo(DataFormatBroken,
                  "StringIndexSort payload of {} bytes is too small",
                  data_size);
    }

    // Verify magic code at the end first
    uint64_t magic_at_end;
    milvus::fastmem::FastMemcpy(
        &magic_at_end, data + data_size - sizeof(uint64_t), sizeof(uint64_t));
    if (magic_at_end != StringIndexSort::MAGIC_CODE) {
        ThrowInfo(DataFormatBroken,
                  fmt::format("Invalid magic code: expected 0x{:X}, got 0x{:X}",
                              StringIndexSort::MAGIC_CODE,
                              magic_at_end));
    }
    const size_t magic_offset = data_size - sizeof(uint64_t);

    // Read unique count
    result.unique_count = ReadUint32(data);
    const uint8_t* ptr = data + sizeof(uint32_t);

    // Handle all-null case where unique_count is 0
    if (result.unique_count == 0) {
        result.string_offsets = nullptr;
        result.string_data_start = ptr;
        result.post_list_offsets = nullptr;
        result.post_list_data_start = ptr;
        return result;
    }

    const bool may_wrap = data_size > std::numeric_limits<uint32_t>::max();
    const size_t offsets_bytes =
        static_cast<size_t>(result.unique_count) * sizeof(uint32_t);
    const size_t last = result.unique_count - 1;

    // String offsets and string section
    const size_t string_offsets_at = sizeof(uint32_t);
    RequireRange(
        string_offsets_at, offsets_bytes, magic_offset, "string offsets");
    result.string_offsets =
        reinterpret_cast<const uint32_t*>(data + string_offsets_at);
    const size_t string_data_at = string_offsets_at + offsets_bytes;
    result.string_data_start = data + string_data_at;
    if (may_wrap) {
        result.string_table = StringIndexSortOffsetTable::Scan(
            data + string_offsets_at, result.unique_count);
    }
    const size_t last_string = result.StringOffset(last);
    RequireRange(
        string_data_at, last_string, magic_offset, "last string offset");
    RequireRange(string_data_at + last_string,
                 sizeof(uint32_t),
                 magic_offset,
                 "last string length");
    const uint32_t last_str_len =
        ReadUint32(result.string_data_start + last_string);
    const size_t total_string_size =
        last_string + sizeof(uint32_t) + last_str_len;
    RequireRange(
        string_data_at, total_string_size, magic_offset, "string section");

    // Posting list offsets and posting list section
    const size_t post_list_offsets_at = string_data_at + total_string_size;
    RequireRange(post_list_offsets_at,
                 offsets_bytes,
                 magic_offset,
                 "posting list offsets");
    result.post_list_offsets =
        reinterpret_cast<const uint32_t*>(data + post_list_offsets_at);
    const size_t post_list_data_at = post_list_offsets_at + offsets_bytes;
    result.post_list_data_start = data + post_list_data_at;
    if (may_wrap) {
        result.post_list_table = StringIndexSortOffsetTable::Scan(
            data + post_list_offsets_at, result.unique_count);
    }
    const size_t last_post_list = result.PostListOffset(last);
    RequireRange(post_list_data_at,
                 last_post_list,
                 magic_offset,
                 "last posting list offset");
    RequireRange(post_list_data_at + last_post_list,
                 sizeof(uint32_t),
                 magic_offset,
                 "last posting list length");
    const uint32_t last_post_list_len =
        ReadUint32(result.post_list_data_start + last_post_list);
    const size_t total_post_list_size =
        last_post_list + sizeof(uint32_t) +
        static_cast<size_t>(last_post_list_len) * sizeof(uint32_t);
    if (post_list_data_at + total_post_list_size != magic_offset) {
        ThrowInfo(DataFormatBroken,
                  "StringIndexSort posting list section ends at {}, expected "
                  "{}",
                  post_list_data_at + total_post_list_size,
                  magic_offset);
    }

    return result;
}

const std::string STRING_INDEX_SORT_FILE = "string_index_sort";

constexpr size_t STRING_SORT_ALIGNMENT = 32;  // 32-byte alignment

const uint64_t STRING_SORT_MMAP_INDEX_PADDING = 1;

StringIndexSort::StringIndexSort(
    const storage::FileManagerContext& file_manager_context,
    bool is_nested_index)
    : StringIndex(ASCENDING_SORT),
      is_built_(false),
      is_nested_index_(is_nested_index),
      is_array_field_(IsStringArrayField(file_manager_context)) {
    if (file_manager_context.Valid()) {
        field_id_ = file_manager_context.fieldDataMeta.field_id;
        this->file_manager_ =
            std::make_shared<storage::MemFileManagerImpl>(file_manager_context);
    }
}

StringIndexSort::~StringIndexSort() {
    if (mmap_meta_data_ != nullptr && mmap_meta_data_ != MAP_FAILED &&
        mmap_meta_size_ > 0) {
        munmap(mmap_meta_data_, mmap_meta_size_);
    }
    if (!mmap_meta_filepath_.empty()) {
        unlink(mmap_meta_filepath_.c_str());
    }
}

int64_t
StringIndexSort::Count() {
    return total_num_rows_;
}

void
StringIndexSort::Build(size_t n,
                       const std::string* values,
                       const bool* valid_data) {
    if (is_built_)
        return;
    if (n == 0) {
        ThrowInfo(DataIsEmpty, "StringIndexSort cannot build null values!");
    }
    CheckRowCount(n);

    index_build_begin_ = std::chrono::system_clock::now();
    total_num_rows_ = n;
    valid_bitset_ = std::make_shared<TargetBitmap>(total_num_rows_, false);
    idx_to_offsets_.clear();

    // Create MemoryImpl and delegate building to it
    impl_ = std::make_unique<StringIndexSortMemoryImpl>();
    auto* memory_impl = static_cast<StringIndexSortMemoryImpl*>(impl_.get());

    // Let MemoryImpl handle the building process
    memory_impl->BuildFromRawData(
        n, values, valid_data, *valid_bitset_, idx_to_offsets_);
    idx_to_offsets_ptr_ = idx_to_offsets_.data();
    idx_to_offsets_size_ = idx_to_offsets_.size();

    validity_kind_ = BitmapValidity::Classify(*valid_bitset_);
    is_built_ = true;
    total_size_ = CalculateTotalSize();
    ComputeByteSize();
}

void
StringIndexSort::Build(const Config& config) {
    if (is_built_) {
        return;
    }
    config_ = config;
    auto field_datas = storage::CacheRawDataAndFillMissing(
        std::static_pointer_cast<storage::MemFileManagerImpl>(
            this->file_manager_),
        config);
    BuildWithFieldData(field_datas);
}

void
StringIndexSort::BuildWithFieldData(
    const std::vector<FieldDataPtr>& field_datas) {
    if (is_built_)
        return;

    index_build_begin_ = std::chrono::system_clock::now();

    // Calculate total number of rows
    total_num_rows_ = 0;
    if (is_nested_index_) {
        for (const auto& data : field_datas) {
            auto n = data->get_num_rows();
            for (int64_t i = 0; i < n; i++) {
                if (data->is_valid(i)) {
                    // RawValue maps logical->physical so compact nullable array
                    // FieldData is read correctly (Data()[i] would overrun).
                    total_num_rows_ +=
                        reinterpret_cast<const Array*>(data->RawValue(i))
                            ->length();
                }
            }
        }
    } else {
        for (const auto& data : field_datas) {
            total_num_rows_ += data->get_num_rows();
        }
    }

    if (total_num_rows_ == 0) {
        ThrowInfo(DataIsEmpty, "StringIndexSort cannot build null values!");
    }
    if (is_nested_index_) {
        CheckNestedIndexElementCount(total_num_rows_, "StringIndexSort");
    }
    CheckRowCount(total_num_rows_);

    // Initialize structures
    valid_bitset_ = std::make_shared<TargetBitmap>(total_num_rows_, false);
    idx_to_offsets_.clear();

    // Create MemoryImpl and build directly from field data
    impl_ = std::make_unique<StringIndexSortMemoryImpl>();
    if (is_nested_index_) {
        static_cast<StringIndexSortMemoryImpl*>(impl_.get())
            ->BuildFromArrayDataNested(
                field_datas, total_num_rows_, *valid_bitset_, idx_to_offsets_);
    } else {
        static_cast<StringIndexSortMemoryImpl*>(impl_.get())
            ->BuildFromFieldData(
                field_datas, total_num_rows_, *valid_bitset_, idx_to_offsets_);
    }
    idx_to_offsets_ptr_ = idx_to_offsets_.data();
    idx_to_offsets_size_ = idx_to_offsets_.size();

    validity_kind_ = BitmapValidity::Classify(*valid_bitset_);
    is_built_ = true;
    total_size_ = CalculateTotalSize();
    ComputeByteSize();
}

BinarySet
StringIndexSort::Serialize(const Config& config) {
    AssertInfo(is_built_, "index has not been built");
    AssertInfo(impl_ != nullptr, "impl_ is null, cannot serialize");

    BinarySet res_set;

    // Use MemoryImpl to serialize
    auto* memory_impl = static_cast<StringIndexSortMemoryImpl*>(impl_.get());
    const auto plan = memory_impl->PlanSerialization();
    size_t total_size = plan.bytes;

    std::shared_ptr<uint8_t[]> version_buf(new uint8_t[sizeof(uint32_t)]);
    uint32_t version = plan.version;
    milvus::fastmem::FastMemcpy(version_buf.get(), &version, sizeof(uint32_t));
    res_set.Append("version", version_buf, sizeof(uint32_t));

    std::shared_ptr<uint8_t[]> data_buffer(new uint8_t[total_size]);
    size_t offset = 0;
    memory_impl->SerializeToBinary(data_buffer.get(), offset);

    res_set.Append("index_data", data_buffer, total_size);

    // Serialize total number of rows (use same key as ScalarIndexSort)
    std::shared_ptr<uint8_t[]> index_num_rows(new uint8_t[sizeof(size_t)]);
    milvus::fastmem::FastMemcpy(
        index_num_rows.get(), &total_num_rows_, sizeof(size_t));
    res_set.Append("index_num_rows", index_num_rows, sizeof(size_t));

    // Serialize valid_bitset
    size_t valid_bitset_size =
        (total_num_rows_ + 7) / 8;  // Round up to byte boundary
    std::shared_ptr<uint8_t[]> valid_bitset_data(
        new uint8_t[valid_bitset_size]);
    memset(valid_bitset_data.get(), 0, valid_bitset_size);
    for (size_t i = 0; i < total_num_rows_; ++i) {
        if ((*valid_bitset_)[i]) {
            valid_bitset_data[i / 8] |= (1 << (i % 8));
        }
    }
    res_set.Append("valid_bitset", valid_bitset_data, valid_bitset_size);

    // Serialize is_nested_index
    std::shared_ptr<uint8_t[]> is_nested_data(new uint8_t[sizeof(bool)]);
    milvus::fastmem::FastMemcpy(
        is_nested_data.get(), &is_nested_index_, sizeof(bool));
    res_set.Append("is_nested_index", is_nested_data, sizeof(bool));

    milvus::Disassemble(res_set);
    return res_set;
}

IndexStatsPtr
StringIndexSort::Upload(const Config& config) {
    auto index_build_duration =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now() - index_build_begin_)
            .count();
    LOG_INFO(
        "index build done for StringIndexSort, field_id: {}, duration: {}ms",
        field_id_,
        index_build_duration);

    auto binary_set = Serialize(config);
    this->file_manager_->AddFile(binary_set);

    const auto& remote_paths_to_size =
        this->file_manager_->GetRemotePathsToFileSize();
    return IndexStats::NewFromSizeMap(
        this->file_manager_->GetAddedTotalMemSize(), remote_paths_to_size);
}

void
StringIndexSort::Load(const BinarySet& index_binary, const Config& config) {
    milvus::Assemble(const_cast<BinarySet&>(index_binary));
    LoadWithoutAssemble(index_binary, config);
}

void
StringIndexSort::Load(milvus::tracer::TraceContext ctx, const Config& config) {
    auto index_files =
        GetValueFromConfig<std::vector<std::string>>(config, "index_files");
    AssertInfo(index_files.has_value() && !index_files.value().empty(),
               "index_files not found in config");

    auto load_priority =
        GetValueFromConfig<milvus::proto::common::LoadPriority>(
            config, milvus::LOAD_PRIORITY)
            .value_or(milvus::proto::common::LoadPriority::HIGH);

    auto index_datas = this->file_manager_->LoadIndexToMemory(
        index_files.value(), load_priority);

    BinarySet binary_set;
    AssembleIndexDatas(index_datas, binary_set);

    index_datas.clear();

    LoadWithoutAssemble(binary_set, config);
}

void
StringIndexSort::LoadWithoutAssemble(const BinarySet& binary_set,
                                     const Config& config) {
    config_ = config;

    auto index_num_rows = binary_set.GetByName("index_num_rows");
    AssertInfo(index_num_rows != nullptr,
               "Failed to find 'index_num_rows' in binary_set");
    milvus::fastmem::FastMemcpy(
        &total_num_rows_, index_num_rows->data.get(), sizeof(size_t));

    // Initialize idx_to_offsets - it will be rebuilt by LoadFromBinary
    idx_to_offsets_.resize(total_num_rows_);

    auto valid_bitset_data = binary_set.GetByName("valid_bitset");
    AssertInfo(valid_bitset_data != nullptr,
               "Failed to find 'valid_bitset' in binary_set");
    valid_bitset_ = std::make_shared<TargetBitmap>(total_num_rows_, false);
    for (size_t i = 0; i < total_num_rows_; ++i) {
        uint8_t byte = valid_bitset_data->data[i / 8];
        if (byte & (1 << (i % 8))) {
            valid_bitset_->set(i);
        }
    }

    // Deserialize is_nested_index (missing on legacy artifacts -> row domain)
    auto is_nested_data = binary_set.GetByName("is_nested_index");
    if (is_nested_data != nullptr) {
        bool loaded_is_nested_index = false;
        milvus::fastmem::FastMemcpy(
            &loaded_is_nested_index, is_nested_data->data.get(), sizeof(bool));
        is_nested_index_ = loaded_is_nested_index;
    } else {
        is_nested_index_ = false;
    }

    auto version_data = binary_set.GetByName("version");
    AssertInfo(version_data != nullptr,
               "Failed to find 'version' in binary_set");

    uint32_t version;
    milvus::fastmem::FastMemcpy(
        &version, version_data->data.get(), sizeof(uint32_t));
    CheckSerializationVersion(version);

    // Check if mmap is enabled
    if (config.contains(MMAP_FILE_PATH)) {
        LOG_INFO("StringIndexSort: loading with mmap strategy");
        auto mmap_impl = std::make_unique<StringIndexSortMmapImpl>();

        auto mmap_path =
            GetValueFromConfig<std::string>(config, MMAP_FILE_PATH).value();
        mmap_impl->SetMmapFilePath(mmap_path);
        mmap_impl->LoadFromBinary(
            binary_set, total_num_rows_, *valid_bitset_, idx_to_offsets_);
        impl_ = std::move(mmap_impl);
    } else {
        LOG_INFO("StringIndexSort: loading with memory strategy");
        impl_ = std::make_unique<StringIndexSortMemoryImpl>();
        impl_->LoadFromBinary(
            binary_set, total_num_rows_, *valid_bitset_, idx_to_offsets_);
    }
    idx_to_offsets_ptr_ = idx_to_offsets_.data();
    idx_to_offsets_size_ = idx_to_offsets_.size();

    validity_kind_ = BitmapValidity::Classify(*valid_bitset_);
    is_built_ = true;
    total_size_ = CalculateTotalSize();
    ComputeByteSize();
}

const int32_t*
StringIndexSort::RowPositions() const {
    // Each row or nested element holds at most one value, so the map exists
    // whenever it is as long as the row count.
    return total_num_rows_ != 0 && idx_to_offsets_size_ == total_num_rows_
               ? idx_to_offsets_ptr_
               : nullptr;
}

const TargetBitmap
StringIndexSort::In(size_t n, const std::string* values) {
    assert(impl_ != nullptr);
    return impl_->In(
        n, values, total_num_rows_, *valid_bitset_, RowPositions());
}

const TargetBitmap
StringIndexSort::NotIn(size_t n, const std::string* values) {
    assert(impl_ != nullptr);
    return impl_->NotIn(
        n, values, total_num_rows_, *valid_bitset_, RowPositions());
}

const TargetBitmap
StringIndexSort::IsNull() {
    assert(impl_ != nullptr);
    return impl_->IsNull(total_num_rows_, *valid_bitset_);
}

TargetBitmap
StringIndexSort::IsNotNull() {
    assert(impl_ != nullptr);
    return impl_->IsNotNull(*valid_bitset_);
}

const TargetBitmap
StringIndexSort::Range(const std::string& value, OpType op) {
    assert(impl_ != nullptr);
    return impl_->Range(
        value, op, total_num_rows_, *valid_bitset_, RowPositions());
}

const TargetBitmap
StringIndexSort::Range(const std::string& lower_bound_value,
                       bool lb_inclusive,
                       const std::string& upper_bound_value,
                       bool ub_inclusive) {
    assert(impl_ != nullptr);
    return impl_->Range(lower_bound_value,
                        lb_inclusive,
                        upper_bound_value,
                        ub_inclusive,
                        total_num_rows_,
                        *valid_bitset_,
                        RowPositions());
}

const TargetBitmap
StringIndexSort::PrefixMatch(const std::string_view prefix) {
    assert(impl_ != nullptr);
    return impl_->PrefixMatch(prefix, total_num_rows_);
}

const TargetBitmap
StringIndexSort::PatternMatch(const std::string& pattern,
                              proto::plan::OpType op) {
    assert(impl_ != nullptr);

    if (op == proto::plan::OpType::PrefixMatch) {
        return PrefixMatch(pattern);
    }

    // Support Match, PostfixMatch, InnerMatch
    // All can benefit from unique value deduplication
    if (op != proto::plan::OpType::Match &&
        op != proto::plan::OpType::PostfixMatch &&
        op != proto::plan::OpType::InnerMatch &&
        op != proto::plan::OpType::RegexMatch) {
        ThrowInfo(
            Unsupported,
            "StringIndexSort::PatternMatch only supports Match, "
            "PrefixMatch, PostfixMatch, InnerMatch, RegexMatch, got op: {}",
            static_cast<int>(op));
    }

    return impl_->PatternMatch(pattern, op, total_num_rows_);
}

std::optional<std::string>
StringIndexSort::Reverse_Lookup(size_t offset) const {
    assert(impl_ != nullptr);
    return impl_->Reverse_Lookup(offset,
                                 total_num_rows_,
                                 *valid_bitset_,
                                 idx_to_offsets_ptr_,
                                 idx_to_offsets_size_);
}

bool
StringIndexSort::Reverse_Lookup(size_t offset, std::string& output) const {
    assert(impl_ != nullptr);
    return impl_->Reverse_Lookup(offset,
                                 total_num_rows_,
                                 *valid_bitset_,
                                 idx_to_offsets_ptr_,
                                 idx_to_offsets_size_,
                                 output);
}

int64_t
StringIndexSort::Size() {
    return total_size_;
}

int64_t
StringIndexSort::CalculateTotalSize() const {
    int64_t size = 0;

    size += impl_->Size();
    // Add common structures (always present)
    size += idx_to_offsets_size_ * sizeof(int32_t);
    size += valid_bitset_->size() / 8;

    // Add object overhead
    size += sizeof(*this);

    return size;
}

void
StringIndexSort::ComputeByteSize() {
    StringIndex::ComputeByteSize();
    int64_t total = cached_byte_size_;

    // idx_to_offsets_: vector (non-mmap) or mmap'd (mmap mode)
    if (mmap_meta_data_ == nullptr) {
        total += idx_to_offsets_.capacity() * sizeof(int32_t);
    } else {
        total += mmap_meta_size_;
    }

    // valid_bitset_: TargetBitmap
    total += valid_bitset_->size_in_bytes();

    // Add impl-specific memory usage
    if (impl_) {
        total += impl_->ByteSize();
    }

    cached_byte_size_ = total;
}

void
StringIndexSort::WriteEntries(storage::IndexEntryWriter* writer) {
    AssertInfo(is_built_, "index has not been built");
    AssertInfo(impl_ != nullptr, "impl_ is null, cannot write entries");

    auto* memory_impl = dynamic_cast<StringIndexSortMemoryImpl*>(impl_.get());
    AssertInfo(memory_impl != nullptr,
               "WriteEntries requires StringIndexSortMemoryImpl");

    const auto plan = memory_impl->PlanSerialization();
    size_t total_size = plan.bytes;
    std::vector<uint8_t> data_buffer(total_size);
    size_t offset = 0;
    memory_impl->SerializeToBinary(data_buffer.data(), offset);

    size_t valid_bitset_size = (total_num_rows_ + 7) / 8;
    std::vector<uint8_t> valid_bitset_data(valid_bitset_size, 0);
    for (size_t i = 0; i < total_num_rows_; ++i) {
        if ((*valid_bitset_)[i]) {
            valid_bitset_data[i / 8] |= (1 << (i % 8));
        }
    }

    writer->PutMeta("version", plan.version);
    writer->PutMeta("num_rows", total_num_rows_);
    writer->PutMeta("is_nested", is_nested_index_);
    writer->WriteEntry("index_data", data_buffer.data(), total_size);
    writer->WriteEntry(
        "valid_bitset", valid_bitset_data.data(), valid_bitset_size);
    writer->WriteEntry("idx_to_offsets",
                       idx_to_offsets_.data(),
                       idx_to_offsets_.size() * sizeof(int32_t));
}

void
StringIndexSort::LoadEntries(storage::IndexEntryReader& reader,
                             const Config& config) {
    config_ = config;

    CheckSerializationVersion(reader.GetMeta<uint32_t>("version"));
    total_num_rows_ = reader.GetMeta<size_t>("num_rows");
    is_nested_index_ = reader.GetMeta<bool>("is_nested", false);

    const auto expected_valid_bitset_size = (total_num_rows_ + 7) / 8;
    AssertInfo(
        reader.GetEntrySize("valid_bitset") >= expected_valid_bitset_size,
        "invalid valid_bitset size");
    valid_bitset_ = std::make_shared<TargetBitmap>(total_num_rows_, false);
    reader.ReadEntryStreamAt(
        "valid_bitset", [&](size_t offset, const uint8_t* data, size_t len) {
            // Plain and encrypted stream slices begin on 4 KiB boundaries, so
            // concurrent callbacks never update the same bitmap storage word.
            if (offset >= expected_valid_bitset_size)
                return;
            const auto bytes =
                std::min(len, expected_valid_bitset_size - offset);
            for (size_t i = 0; i < bytes; ++i) {
                for (size_t bit = 0; bit < 8; ++bit) {
                    const auto row = (offset + i) * 8 + bit;
                    if (row < total_num_rows_ && (data[i] & (1u << bit))) {
                        valid_bitset_->set(row);
                    }
                }
            }
        });

    auto load_priority =
        GetValueFromConfig<milvus::proto::common::LoadPriority>(
            config, milvus::LOAD_PRIORITY)
            .value_or(milvus::proto::common::LoadPriority::HIGH);
    auto get_idx_to_offsets_bytes = [&]() {
        AssertInfo(total_num_rows_ <=
                       std::numeric_limits<size_t>::max() / sizeof(int32_t),
                   "idx_to_offsets size overflow for {} rows",
                   total_num_rows_);
        auto expected_offsets_bytes = total_num_rows_ * sizeof(int32_t);
        auto offsets_bytes = reader.GetEntrySize("idx_to_offsets");
        AssertInfo(offsets_bytes == expected_offsets_bytes,
                   "invalid idx_to_offsets size: expected {}, got {}",
                   expected_offsets_bytes,
                   offsets_bytes);
        return offsets_bytes;
    };

    if (config.contains(MMAP_FILE_PATH)) {
        LOG_INFO("StringIndexSort::LoadEntries: loading with mmap strategy");
        auto mmap_impl = std::make_unique<StringIndexSortMmapImpl>();
        auto mmap_path =
            GetValueFromConfig<std::string>(config, MMAP_FILE_PATH).value();
        mmap_impl->SetMmapFilePath(mmap_path);

        // Stream index_data directly to mmap file
        std::filesystem::create_directories(
            std::filesystem::path(mmap_path).parent_path());
        auto data_size = reader.GetEntrySize("index_data");
        reader.ReadEntryStreamToFile(
            "index_data",
            mmap_path,
            storage::io::GetPriorityFromLoadPriority(load_priority));
        const auto aligned =
            ((data_size + STRING_SORT_ALIGNMENT - 1) / STRING_SORT_ALIGNMENT) *
            STRING_SORT_ALIGNMENT;
        if (::truncate(mmap_path.c_str(),
                       aligned + STRING_SORT_MMAP_INDEX_PADDING) != 0) {
            const auto saved_errno = errno;
            ::unlink(mmap_path.c_str());
            ThrowInfo(ErrorCode::FileWriteFailed,
                      "failed to extend string mmap file: {}",
                      strerror(saved_errno));
        }

        if (reader.HasEntry("idx_to_offsets")) {
            // Stream idx_to_offsets to meta file, then mmap it
            mmap_meta_filepath_ = mmap_path + "-meta";
            size_t offsets_bytes = get_idx_to_offsets_bytes();
            reader.ReadEntryStreamToFile(
                "idx_to_offsets",
                mmap_meta_filepath_,
                storage::io::GetPriorityFromLoadPriority(load_priority));
            mmap_meta_size_ = offsets_bytes;
            auto meta_file = File::Open(mmap_meta_filepath_, O_RDONLY);
            mmap_meta_data_ = static_cast<char*>(mmap(NULL,
                                                      mmap_meta_size_,
                                                      PROT_READ,
                                                      MAP_PRIVATE,
                                                      meta_file.Descriptor(),
                                                      0));
            if (mmap_meta_data_ == MAP_FAILED) {
                meta_file.Close();
                remove(mmap_meta_filepath_.c_str());
                ThrowInfo(ErrorCode::UnexpectedError,
                          "failed to mmap idx_to_offsets meta: {}",
                          strerror(errno));
            }
            meta_file.Close();

            idx_to_offsets_ptr_ =
                reinterpret_cast<const int32_t*>(mmap_meta_data_);
            idx_to_offsets_size_ = offsets_bytes / sizeof(int32_t);

            mmap_impl->LoadFromFile(data_size,
                                    total_num_rows_,
                                    *valid_bitset_,
                                    idx_to_offsets_,
                                    /*skip_idx_to_offsets=*/true);
        } else {
            // Backward compat: old V3 file without persisted idx_to_offsets
            idx_to_offsets_.resize(total_num_rows_);
            mmap_impl->LoadFromFile(
                data_size, total_num_rows_, *valid_bitset_, idx_to_offsets_);
            idx_to_offsets_ptr_ = idx_to_offsets_.data();
            idx_to_offsets_size_ = idx_to_offsets_.size();
        }
        impl_ = std::move(mmap_impl);
    } else {
        LOG_INFO("StringIndexSort::LoadEntries: loading with memory strategy");
        // Stream to buffer, then use MmapImpl with owned buffer
        // (zero-copy pointer access, no data duplication)
        idx_to_offsets_.resize(total_num_rows_);
        auto data_size = reader.GetEntrySize("index_data");
        std::vector<uint8_t> buf(data_size);
        reader.ReadEntryStreamAt(
            "index_data", [&](size_t offset, const uint8_t* d, size_t len) {
                memcpy(buf.data() + offset, d, len);
            });
        auto mmap_impl = std::make_unique<StringIndexSortMmapImpl>();
        mmap_impl->LoadFromBuffer(
            std::move(buf), total_num_rows_, *valid_bitset_, idx_to_offsets_);
        idx_to_offsets_ptr_ = idx_to_offsets_.data();
        idx_to_offsets_size_ = idx_to_offsets_.size();
        impl_ = std::move(mmap_impl);
    }

    validity_kind_ = BitmapValidity::Classify(*valid_bitset_);
    is_built_ = true;
    total_size_ = CalculateTotalSize();
    ComputeByteSize();
}

void
StringIndexSortMemoryImpl::BuildFromMap(
    std::map<std::string, PostingList>&& map,
    size_t total_num_rows,
    std::vector<int32_t>& idx_to_offsets) {
    unique_values_.clear();
    posting_lists_.clear();
    unique_values_.reserve(map.size());
    posting_lists_.reserve(map.size());

    // Initialize idx_to_offsets
    idx_to_offsets.resize(total_num_rows);
    std::fill(idx_to_offsets.begin(), idx_to_offsets.end(), -1);

    // Convert map to vectors (map is already sorted)
    size_t unique_idx = 0;
    for (auto& [value, posting_list] : map) {
        // Map each row_id to its unique value index
        for (uint32_t row_id : posting_list) {
            idx_to_offsets[row_id] = unique_idx;
        }
        unique_values_.push_back(std::move(value));
        posting_lists_.push_back(std::move(posting_list));
        unique_idx++;
    }
}

void
StringIndexSortMemoryImpl::BuildFromRawData(
    size_t n,
    const std::string* values,
    const bool* valid_data,
    TargetBitmap& valid_bitset,
    std::vector<int32_t>& idx_to_offsets) {
    // Use map to collect unique values and their posting lists
    std::map<std::string, PostingList> map;

    for (size_t i = 0; i < n; ++i) {
        if (!valid_data || valid_data[i]) {
            map[values[i]].push_back(static_cast<uint32_t>(i));
            valid_bitset.set(i);
        }
    }

    BuildFromMap(std::move(map), n, idx_to_offsets);
}

void
StringIndexSortMemoryImpl::BuildFromFieldData(
    const std::vector<FieldDataPtr>& field_datas,
    size_t total_num_rows,
    TargetBitmap& valid_bitset,
    std::vector<int32_t>& idx_to_offsets) {
    // Use map to collect unique values and their posting lists
    // std::map is sorted
    std::map<std::string, PostingList> map;

    size_t row_id = 0;
    for (const auto& field_data : field_datas) {
        auto slice_num = field_data->get_num_rows();
        for (size_t i = 0; i < slice_num; ++i) {
            if (field_data->is_valid(i)) {
                auto value = reinterpret_cast<const std::string*>(
                    field_data->RawValue(i));
                map[*value].push_back(static_cast<int32_t>(row_id));
                valid_bitset.set(row_id);
            }
            row_id++;
        }
    }

    BuildFromMap(std::move(map), total_num_rows, idx_to_offsets);
}

void
StringIndexSortMemoryImpl::BuildFromArrayDataNested(
    const std::vector<FieldDataPtr>& field_datas,
    size_t total_num_rows,
    TargetBitmap& valid_bitset,
    std::vector<int32_t>& idx_to_offsets) {
    // Use map to collect unique values and their posting lists
    // std::map is sorted
    std::map<std::string, PostingList> map;
    size_t element_id = 0;
    for (const auto& field_data : field_datas) {
        auto n = field_data->get_num_rows();
        for (int64_t i = 0; i < n; i++) {
            if (!field_data->is_valid(i)) {
                continue;
            }
            auto* array =
                reinterpret_cast<const Array*>(field_data->RawValue(i));
            for (int64_t j = 0; j < array->length(); j++) {
                auto value = array->get_data_unchecked<std::string>(j);
                map[value].push_back(static_cast<int32_t>(element_id));
                valid_bitset.set(element_id);
                element_id++;
            }
        }
    }
    BuildFromMap(std::move(map), total_num_rows, idx_to_offsets);
}

StringIndexSortPayloadPlan
StringIndexSortMemoryImpl::PlanSerialization() const {
    return PlanStringIndexSortPayload(
        unique_values_.size(),
        [this](size_t i) { return unique_values_[i].size(); },
        [this](size_t i) { return posting_lists_[i].size(); });
}

void
StringIndexSortMemoryImpl::SerializeToBinary(uint8_t* ptr,
                                             size_t& offset) const {
    // Write unique count as uint32_t
    uint32_t unique_count = static_cast<uint32_t>(unique_values_.size());
    milvus::fastmem::FastMemcpy(ptr + offset, &unique_count, sizeof(uint32_t));
    offset += sizeof(uint32_t);

    // Calculate and write string offsets
    size_t string_offsets_start = offset;
    offset += unique_count * sizeof(uint32_t);  // Reserve space for offsets

    size_t string_data_start = offset;
    std::vector<uint32_t> string_offsets;
    string_offsets.reserve(unique_count);

    // Write string data section
    for (size_t i = 0; i < unique_values_.size(); ++i) {
        // Offsets are stored modulo 2^32 on purpose. PlanSerialization keeps
        // adjacent offsets less than 2^32 apart and selects the version that
        // tells readers offsets may have wrapped.
        string_offsets.push_back(
            static_cast<uint32_t>(offset - string_data_start));

        // Write string length and content
        uint32_t str_len = static_cast<uint32_t>(unique_values_[i].size());
        milvus::fastmem::FastMemcpy(ptr + offset, &str_len, sizeof(uint32_t));
        offset += sizeof(uint32_t);
        milvus::fastmem::FastMemcpy(
            ptr + offset, unique_values_[i].data(), str_len);
        offset += str_len;
    }

    // Write string offsets back
    milvus::fastmem::FastMemcpy(ptr + string_offsets_start,
                                string_offsets.data(),
                                string_offsets.size() * sizeof(uint32_t));

    // Calculate and write posting list offsets
    size_t post_list_offsets_start = offset;
    offset += unique_count * sizeof(uint32_t);  // Reserve space for offsets

    size_t post_list_data_start = offset;
    std::vector<uint32_t> post_list_offsets;
    post_list_offsets.reserve(unique_count);

    // Write posting list data section
    for (size_t i = 0; i < posting_lists_.size(); ++i) {
        // Stored modulo 2^32, see the string offsets above.
        post_list_offsets.push_back(
            static_cast<uint32_t>(offset - post_list_data_start));

        // Write posting list length and content
        uint32_t post_list_len =
            static_cast<uint32_t>(posting_lists_[i].size());
        milvus::fastmem::FastMemcpy(
            ptr + offset, &post_list_len, sizeof(uint32_t));
        offset += sizeof(uint32_t);

        for (uint32_t row_id : posting_lists_[i]) {
            milvus::fastmem::FastMemcpy(
                ptr + offset, &row_id, sizeof(uint32_t));
            offset += sizeof(uint32_t);
        }
    }

    // Write posting list offsets back
    milvus::fastmem::FastMemcpy(ptr + post_list_offsets_start,
                                post_list_offsets.data(),
                                post_list_offsets.size() * sizeof(uint32_t));

    // Write magic code at the very end
    uint64_t magic = StringIndexSort::MAGIC_CODE;
    milvus::fastmem::FastMemcpy(ptr + offset, &magic, sizeof(uint64_t));
    offset += sizeof(uint64_t);
}

void
StringIndexSortMemoryImpl::LoadFromBinary(
    const BinarySet& binary_set,
    size_t total_num_rows,
    TargetBitmap& valid_bitset,
    std::vector<int32_t>& idx_to_offsets) {
    auto index_data = binary_set.GetByName("index_data");
    AssertInfo(index_data != nullptr,
               "Failed to find 'index_data' in binary_set");

    LoadFromData(index_data->data.get(),
                 index_data->size,
                 total_num_rows,
                 valid_bitset,
                 idx_to_offsets);
}

void
StringIndexSortMemoryImpl::LoadFromData(const uint8_t* data,
                                        size_t data_size,
                                        size_t total_num_rows,
                                        TargetBitmap& valid_bitset,
                                        std::vector<int32_t>& idx_to_offsets) {
    auto parsed = ParseBinaryData(data, data_size);
    unique_values_.clear();
    posting_lists_.clear();
    unique_values_.reserve(parsed.unique_count);
    posting_lists_.reserve(parsed.unique_count);

    std::fill(idx_to_offsets.begin(), idx_to_offsets.end(), -1);

    // Read strings and posting lists
    for (uint32_t unique_idx = 0; unique_idx < parsed.unique_count;
         ++unique_idx) {
        // Read string
        const uint8_t* str_ptr =
            parsed.string_data_start + parsed.StringOffset(unique_idx);
        uint32_t str_len;
        milvus::fastmem::FastMemcpy(&str_len, str_ptr, sizeof(uint32_t));
        str_ptr += sizeof(uint32_t);
        std::string value(reinterpret_cast<const char*>(str_ptr), str_len);

        // Read posting list
        const uint8_t* post_list_ptr =
            parsed.post_list_data_start + parsed.PostListOffset(unique_idx);
        uint32_t post_list_len;
        milvus::fastmem::FastMemcpy(
            &post_list_len, post_list_ptr, sizeof(uint32_t));
        post_list_ptr += sizeof(uint32_t);

        PostingList posting_list;
        posting_list.reserve(post_list_len);
        const uint32_t* row_ids =
            reinterpret_cast<const uint32_t*>(post_list_ptr);

        for (uint32_t j = 0; j < post_list_len; ++j) {
            uint32_t row_id = row_ids[j];
            posting_list.push_back(row_id);

            // Map each row_id to its unique value index
            SetIdxToOffset(idx_to_offsets, row_id, unique_idx);
        }

        unique_values_.push_back(std::move(value));
        posting_lists_.push_back(std::move(posting_list));
    }
}

std::vector<size_t>
StringIndexSortMemoryImpl::MatchedOrdinals(size_t n,
                                           const std::string* values) const {
    std::vector<size_t> matched;
    detail::VisitSortedStringMatches(
        unique_values_.size(),
        n,
        values,
        [&](size_t i) { return std::string_view(unique_values_[i]); },
        [&](size_t i) { matched.push_back(i); });
    return matched;
}

namespace {

// Posting accessors of the memory layout.
auto
MemoryPostingSize(
    const std::vector<StringIndexSortMemoryImpl::PostingList>& postings) {
    return [&postings](size_t i) { return postings[i].size(); };
}

auto
MemorySetRows(
    const std::vector<StringIndexSortMemoryImpl::PostingList>& postings) {
    return [&postings](TargetBitmap& bitset, size_t i, bool value) {
        // Literal values keep the per-row write a plain set or reset.
        if (value) {
            for (uint32_t row : postings[i]) {
                bitset[row] = true;
            }
        } else {
            for (uint32_t row : postings[i]) {
                bitset[row] = false;
            }
        }
    };
}

}  // namespace

const TargetBitmap
StringIndexSortMemoryImpl::In(size_t n,
                              const std::string* values,
                              size_t total_num_rows,
                              const TargetBitmap& valid_bitset,
                              const int32_t* positions) {
    return SelectMembership(total_num_rows,
                            valid_bitset,
                            positions,
                            MatchedOrdinals(n, values),
                            true,
                            MemoryPostingSize(posting_lists_),
                            MemorySetRows(posting_lists_));
}

const TargetBitmap
StringIndexSortMemoryImpl::NotIn(size_t n,
                                 const std::string* values,
                                 size_t total_num_rows,
                                 const TargetBitmap& valid_bitset,
                                 const int32_t* positions) {
    return SelectMembership(total_num_rows,
                            valid_bitset,
                            positions,
                            MatchedOrdinals(n, values),
                            false,
                            MemoryPostingSize(posting_lists_),
                            MemorySetRows(posting_lists_));
}

const TargetBitmap
StringIndexSortMemoryImpl::IsNull(size_t total_num_rows,
                                  const TargetBitmap& valid_bitset) {
    auto result = valid_bitset.clone();
    result.flip();
    return result;
}

TargetBitmap
StringIndexSortMemoryImpl::IsNotNull(const TargetBitmap& valid_bitset) {
    return valid_bitset.clone();
}

const TargetBitmap
StringIndexSortMemoryImpl::Range(const std::string& value,
                                 OpType op,
                                 size_t total_num_rows,
                                 const TargetBitmap& valid_bitset,
                                 const int32_t* positions) {
    size_t start_idx = 0;
    size_t end_idx = unique_values_.size();

    switch (op) {
        case OpType::GreaterThan: {
            auto it = std::upper_bound(
                unique_values_.begin(), unique_values_.end(), value);
            start_idx = std::distance(unique_values_.begin(), it);
            break;
        }
        case OpType::GreaterEqual: {
            auto it = std::lower_bound(
                unique_values_.begin(), unique_values_.end(), value);
            start_idx = std::distance(unique_values_.begin(), it);
            break;
        }
        case OpType::LessThan: {
            auto it = std::lower_bound(
                unique_values_.begin(), unique_values_.end(), value);
            end_idx = std::distance(unique_values_.begin(), it);
            break;
        }
        case OpType::LessEqual: {
            auto it = std::upper_bound(
                unique_values_.begin(), unique_values_.end(), value);
            end_idx = std::distance(unique_values_.begin(), it);
            break;
        }
        default:
            ThrowInfo(
                milvus::OpTypeInvalid,
                fmt::format("Invalid OperatorType: {}", static_cast<int>(op)));
    }

    return SelectOrdinals(total_num_rows,
                          valid_bitset,
                          positions,
                          start_idx,
                          end_idx,
                          MemoryPostingSize(posting_lists_),
                          MemorySetRows(posting_lists_));
}

const TargetBitmap
StringIndexSortMemoryImpl::Range(const std::string& lower_bound_value,
                                 bool lb_inclusive,
                                 const std::string& upper_bound_value,
                                 bool ub_inclusive,
                                 size_t total_num_rows,
                                 const TargetBitmap& valid_bitset,
                                 const int32_t* positions) {
    auto start_it = lb_inclusive ? std::lower_bound(unique_values_.begin(),
                                                    unique_values_.end(),
                                                    lower_bound_value)
                                 : std::upper_bound(unique_values_.begin(),
                                                    unique_values_.end(),
                                                    lower_bound_value);

    auto end_it = ub_inclusive ? std::upper_bound(unique_values_.begin(),
                                                  unique_values_.end(),
                                                  upper_bound_value)
                               : std::lower_bound(unique_values_.begin(),
                                                  unique_values_.end(),
                                                  upper_bound_value);

    size_t start_idx = std::distance(unique_values_.begin(), start_it);
    size_t end_idx = std::distance(unique_values_.begin(), end_it);

    return SelectOrdinals(total_num_rows,
                          valid_bitset,
                          positions,
                          start_idx,
                          end_idx,
                          MemoryPostingSize(posting_lists_),
                          MemorySetRows(posting_lists_));
}

const TargetBitmap
StringIndexSortMemoryImpl::PrefixMatch(const std::string_view prefix,
                                       size_t total_num_rows) {
    TargetBitmap bitset(total_num_rows, false);

    // Use FindPrefixRange for O(log n) lookup of both start and end
    auto [start_idx, end_idx] = FindPrefixRange(std::string(prefix));

    for (size_t idx = start_idx; idx < end_idx; ++idx) {
        const auto& posting_list = posting_lists_[idx];
        for (uint32_t row_id : posting_list) {
            bitset[row_id] = true;
        }
    }

    return bitset;
}

std::pair<size_t, size_t>
StringIndexSortMemoryImpl::FindPrefixRange(const std::string& prefix) const {
    if (prefix.empty()) {
        return {0, unique_values_.size()};
    }

    // Binary search for start: first value >= prefix
    auto start_it =
        std::lower_bound(unique_values_.begin(), unique_values_.end(), prefix);
    size_t start_idx = std::distance(unique_values_.begin(), start_it);

    // Compute "next prefix" for end boundary: "abc" -> "abd"
    // Range is [prefix, next_prefix), all strings starting with prefix
    std::string next_prefix = prefix;
    bool has_next = false;
    // Find rightmost char that can be incremented (not 0xFF)
    for (int i = next_prefix.size() - 1; i >= 0; --i) {
        if (static_cast<unsigned char>(next_prefix[i]) < 255) {
            ++next_prefix[i];
            next_prefix.resize(i + 1);
            has_next = true;
            break;
        }
    }

    size_t end_idx;
    if (has_next) {
        // Binary search for end: first value >= next_prefix
        auto end_it = std::lower_bound(
            unique_values_.begin(), unique_values_.end(), next_prefix);
        end_idx = std::distance(unique_values_.begin(), end_it);
    } else {
        // All chars are 0xFF, no upper bound
        end_idx = unique_values_.size();
    }

    return {start_idx, end_idx};
}

bool
StringIndexSortMemoryImpl::MatchValue(std::string_view value,
                                      const std::string& pattern,
                                      proto::plan::OpType op) const {
    switch (op) {
        case proto::plan::OpType::PostfixMatch:
            // Suffix match: value ends with pattern
            if (pattern.size() > value.size()) {
                return false;
            }
            return value.compare(value.size() - pattern.size(),
                                 pattern.size(),
                                 pattern) == 0;
        case proto::plan::OpType::InnerMatch:
            // Contains match: value contains pattern
            return value.find(pattern) != std::string::npos;
        default:
            // For Match op, use Pattern matcher (handled separately)
            return false;
    }
}

const TargetBitmap
StringIndexSortMemoryImpl::PatternMatch(const std::string& pattern,
                                        proto::plan::OpType op,
                                        size_t total_num_rows) {
    TargetBitmap bitset(total_num_rows, false);

    // For RegexMatch, use PartialRegexMatcher over all unique values
    if (op == proto::plan::OpType::RegexMatch) {
        PartialRegexMatcher matcher(pattern);
        for (size_t idx = 0; idx < unique_values_.size(); ++idx) {
            if (matcher(unique_values_[idx])) {
                const auto& posting_list = posting_lists_[idx];
                for (uint32_t row_id : posting_list) {
                    bitset[row_id] = true;
                }
            }
        }
        return bitset;
    }

    // For PostfixMatch and InnerMatch, no prefix optimization possible
    // Still benefits from unique value deduplication
    if (op == proto::plan::OpType::PostfixMatch ||
        op == proto::plan::OpType::InnerMatch) {
        // Iterate over all unique values
        for (size_t idx = 0; idx < unique_values_.size(); ++idx) {
            if (MatchValue(unique_values_[idx], pattern, op)) {
                const auto& posting_list = posting_lists_[idx];
                for (uint32_t row_id : posting_list) {
                    bitset[row_id] = true;
                }
            }
        }
        return bitset;
    }

    // For Match op, use prefix optimization + LIKE matcher
    std::string prefix = extract_fixed_prefix_from_pattern(pattern);

    // Find the range of unique values to check
    auto [start_idx, end_idx] = FindPrefixRange(prefix);

    // Build matcher for LIKE pattern
    LikePatternMatcher matcher(pattern);

    // Iterate over unique values in range (each value checked only once)
    for (size_t idx = start_idx; idx < end_idx; ++idx) {
        if (matcher(unique_values_[idx])) {
            // Match found, set all row IDs in posting list
            const auto& posting_list = posting_lists_[idx];
            for (uint32_t row_id : posting_list) {
                bitset[row_id] = true;
            }
        }
    }

    return bitset;
}

std::optional<std::string>
StringIndexSortMemoryImpl::Reverse_Lookup(size_t offset,
                                          size_t total_num_rows,
                                          const TargetBitmap& valid_bitset,
                                          const int32_t* idx_to_offsets_ptr,
                                          size_t idx_to_offsets_size) const {
    if (offset >= total_num_rows || !valid_bitset[offset]) {
        return std::nullopt;
    }

    if (offset < idx_to_offsets_size) {
        size_t unique_idx = idx_to_offsets_ptr[offset];
        if (unique_idx < unique_values_.size()) {
            return unique_values_[unique_idx];
        }
    }

    return std::nullopt;
}

bool
StringIndexSortMemoryImpl::Reverse_Lookup(size_t offset,
                                          size_t total_num_rows,
                                          const TargetBitmap& valid_bitset,
                                          const int32_t* idx_to_offsets_ptr,
                                          size_t idx_to_offsets_size,
                                          std::string& output) const {
    if (offset >= total_num_rows || !valid_bitset[offset]) {
        return false;
    }
    if (offset < idx_to_offsets_size) {
        size_t unique_idx = idx_to_offsets_ptr[offset];
        if (unique_idx < unique_values_.size()) {
            output = unique_values_[unique_idx];
            return true;
        }
    }
    return false;
}

int64_t
StringIndexSortMemoryImpl::Size() {
    size_t size = 0;

    // Size of unique values (actual string data)
    for (const auto& str : unique_values_) {
        size += str.size();
    }

    // Size of posting lists (actual ID data)
    for (const auto& list : posting_lists_) {
        size += list.size() * sizeof(uint32_t);
    }

    return size;
}

int64_t
StringIndexSortMemoryImpl::ByteSize() const {
    int64_t total = 0;

    // unique_values_: vector<string>
    // sizeof(std::string) includes the SSO buffer
    // For heap-allocated strings (capacity > SSO threshold), we need to add external buffer
    const size_t sso_threshold = GetStringSSOThreshold();
    total += unique_values_.capacity() * sizeof(std::string);
    for (const auto& str : unique_values_) {
        // Only add capacity for heap-allocated strings (non-SSO)
        if (str.capacity() > sso_threshold) {
            total += str.capacity();
        }
    }

    // posting_lists_: vector<PostingList>
    // PostingList is folly::small_vector<uint32_t, 4>
    // sizeof(PostingList) includes the inline buffer for 4 elements
    total += posting_lists_.capacity() * sizeof(PostingList);
    for (const auto& list : posting_lists_) {
        // If the capacity exceeds inline capacity (4), it allocates on heap
        if (list.capacity() > 4) {
            total += list.capacity() * sizeof(uint32_t);
        }
    }

    return total;
}

StringIndexSortMmapImpl::~StringIndexSortMmapImpl() {
    if (mmap_data_ != nullptr && mmap_data_ != MAP_FAILED && mmap_size_ > 0) {
        // Only munmap if actually mmap'd (not heap buffer from LoadFromBuffer)
        munmap(mmap_data_, mmap_size_);
    }
    if (!mmap_filepath_.empty()) {
        unlink(mmap_filepath_.c_str());
    }
    // owned_data_ is automatically freed by vector destructor
}

void
StringIndexSortMmapImpl::SetParsedData(ParsedData&& parsed) {
    unique_count_ = parsed.unique_count;
    string_offsets_ = parsed.string_offsets;
    string_data_start_ = parsed.string_data_start;
    post_list_offsets_ = parsed.post_list_offsets;
    post_list_data_start_ = parsed.post_list_data_start;
    string_table_ = std::move(parsed.string_table);
    post_list_table_ = std::move(parsed.post_list_table);
}

void
StringIndexSortMmapImpl::LoadFromBinary(const BinarySet& binary_set,
                                        size_t total_num_rows,
                                        TargetBitmap& valid_bitset,
                                        std::vector<int32_t>& idx_to_offsets) {
    auto index_data = binary_set.GetByName("index_data");
    LoadFromData(index_data->data.get(),
                 index_data->size,
                 total_num_rows,
                 valid_bitset,
                 idx_to_offsets);
}

void
StringIndexSortMmapImpl::LoadFromData(const uint8_t* data,
                                      size_t data_size,
                                      size_t total_num_rows,
                                      TargetBitmap& valid_bitset,
                                      std::vector<int32_t>& idx_to_offsets) {
    AssertInfo(!mmap_filepath_.empty(), "mmap filepath is not set");

    std::filesystem::create_directories(
        std::filesystem::path(mmap_filepath_).parent_path());

    auto aligned_size =
        ((data_size + STRING_SORT_ALIGNMENT - 1) / STRING_SORT_ALIGNMENT) *
        STRING_SORT_ALIGNMENT;
    {
        auto file_writer = storage::FileWriter(mmap_filepath_);
        file_writer.Write(data, data_size);

        if (aligned_size > data_size) {
            std::vector<uint8_t> padding(aligned_size - data_size, 0);
            file_writer.Write(padding.data(), padding.size());
        }
        // write padding in case of all null values
        std::vector<uint8_t> padding(STRING_SORT_MMAP_INDEX_PADDING, 0);
        file_writer.Write(padding.data(), padding.size());
        file_writer.Finish();
    }

    MmapAndParse(data_size, total_num_rows, valid_bitset, idx_to_offsets);
}

void
StringIndexSortMmapImpl::LoadFromFile(size_t data_size,
                                      size_t total_num_rows,
                                      TargetBitmap& valid_bitset,
                                      std::vector<int32_t>& idx_to_offsets,
                                      bool skip_idx_to_offsets) {
    AssertInfo(!mmap_filepath_.empty(), "mmap filepath is not set");
    MmapAndParse(data_size,
                 total_num_rows,
                 valid_bitset,
                 idx_to_offsets,
                 skip_idx_to_offsets);
}

void
StringIndexSortMmapImpl::LoadFromBuffer(std::vector<uint8_t>&& buffer,
                                        size_t total_num_rows,
                                        TargetBitmap& valid_bitset,
                                        std::vector<int32_t>& idx_to_offsets) {
    owned_data_ = std::move(buffer);
    data_size_ = owned_data_.size();
    // Point mmap_data_ to owned buffer (not actually mmap'd)
    mmap_data_ = reinterpret_cast<char*>(owned_data_.data());
    mmap_size_ = 0;  // signals: don't munmap in destructor

    const uint8_t* data_start = reinterpret_cast<const uint8_t*>(mmap_data_);
    SetParsedData(ParseBinaryData(data_start, data_size_));

    std::fill(idx_to_offsets.begin(), idx_to_offsets.end(), -1);
    for (uint32_t unique_idx = 0; unique_idx < unique_count_; ++unique_idx) {
        MmapEntry entry = GetEntry(unique_idx);
        entry.for_each_row_id([&idx_to_offsets, unique_idx](uint32_t row_id) {
            SetIdxToOffset(idx_to_offsets, row_id, unique_idx);
        });
    }
}

void
StringIndexSortMmapImpl::MmapAndParse(size_t data_size,
                                      size_t total_num_rows,
                                      TargetBitmap& valid_bitset,
                                      std::vector<int32_t>& idx_to_offsets,
                                      bool skip_idx_to_offsets) {
    auto aligned_size =
        ((data_size + STRING_SORT_ALIGNMENT - 1) / STRING_SORT_ALIGNMENT) *
        STRING_SORT_ALIGNMENT;

    auto fd = open(mmap_filepath_.c_str(), O_RDONLY);
    if (fd == -1) {
        ThrowInfo(DataFormatBroken, "Failed to open mmap file");
    }

    mmap_size_ = aligned_size + STRING_SORT_MMAP_INDEX_PADDING;
    data_size_ = data_size;
    mmap_data_ = static_cast<char*>(
        mmap(nullptr, mmap_size_, PROT_READ, MAP_PRIVATE, fd, 0));
    close(fd);

    if (mmap_data_ == MAP_FAILED) {
        ThrowInfo(DataFormatBroken, "Failed to mmap file");
    }

    const uint8_t* data_start = reinterpret_cast<const uint8_t*>(mmap_data_);

    SetParsedData(ParseBinaryData(data_start, data_size_));

    if (!skip_idx_to_offsets) {
        // Rebuild idx_to_offsets by iterating through posting lists
        std::fill(idx_to_offsets.begin(), idx_to_offsets.end(), -1);
        for (uint32_t unique_idx = 0; unique_idx < unique_count_;
             ++unique_idx) {
            MmapEntry entry = GetEntry(unique_idx);
            entry.for_each_row_id(
                [&idx_to_offsets, unique_idx](uint32_t row_id) {
                    SetIdxToOffset(idx_to_offsets, row_id, unique_idx);
                });
        }
    }
}

size_t
StringIndexSortMmapImpl::LowerBound(const std::string_view& value) const {
    size_t left = 0, right = unique_count_;
    while (left < right) {
        size_t mid = left + (right - left) / 2;
        if (GetEntry(mid).get_string_view() < value) {
            left = mid + 1;
        } else {
            right = mid;
        }
    }
    return left;
}

size_t
StringIndexSortMmapImpl::UpperBound(const std::string_view& value) const {
    size_t left = 0, right = unique_count_;
    while (left < right) {
        size_t mid = left + (right - left) / 2;
        if (GetEntry(mid).get_string_view() <= value) {
            left = mid + 1;
        } else {
            right = mid;
        }
    }
    return left;
}

std::vector<size_t>
StringIndexSortMmapImpl::MatchedOrdinals(size_t n,
                                         const std::string* values) const {
    std::vector<size_t> matched;
    detail::VisitSortedStringMatches(
        unique_count_,
        n,
        values,
        [&](size_t i) { return GetEntry(i).get_string_view(); },
        [&](size_t i) { matched.push_back(i); });
    return matched;
}

const TargetBitmap
StringIndexSortMmapImpl::In(size_t n,
                            const std::string* values,
                            size_t total_num_rows,
                            const TargetBitmap& valid_bitset,
                            const int32_t* positions) {
    return SelectMembership(total_num_rows,
                            valid_bitset,
                            positions,
                            MatchedOrdinals(n, values),
                            true,
                            PostingSize(),
                            SetRows());
}

const TargetBitmap
StringIndexSortMmapImpl::NotIn(size_t n,
                               const std::string* values,
                               size_t total_num_rows,
                               const TargetBitmap& valid_bitset,
                               const int32_t* positions) {
    return SelectMembership(total_num_rows,
                            valid_bitset,
                            positions,
                            MatchedOrdinals(n, values),
                            false,
                            PostingSize(),
                            SetRows());
}

const TargetBitmap
StringIndexSortMmapImpl::IsNull(size_t total_num_rows,
                                const TargetBitmap& valid_bitset) {
    auto null_bitset = valid_bitset.clone();
    null_bitset.flip();
    return null_bitset;
}

TargetBitmap
StringIndexSortMmapImpl::IsNotNull(const TargetBitmap& valid_bitset) {
    return valid_bitset.clone();
}

const TargetBitmap
StringIndexSortMmapImpl::Range(const std::string& value,
                               OpType op,
                               size_t total_num_rows,
                               const TargetBitmap& valid_bitset,
                               const int32_t* positions) {
    size_t start_idx = 0;
    size_t end_idx = unique_count_;

    switch (op) {
        case OpType::GreaterThan:
            start_idx = UpperBound(value);
            break;
        case OpType::GreaterEqual:
            start_idx = LowerBound(value);
            break;
        case OpType::LessThan:
            end_idx = LowerBound(value);
            break;
        case OpType::LessEqual:
            end_idx = UpperBound(value);
            break;
        default:
            ThrowInfo(
                OpTypeInvalid,
                fmt::format("Invalid OperatorType: {}", static_cast<int>(op)));
    }

    return SelectOrdinals(total_num_rows,
                          valid_bitset,
                          positions,
                          start_idx,
                          end_idx,
                          PostingSize(),
                          SetRows());
}

const TargetBitmap
StringIndexSortMmapImpl::Range(const std::string& lower_bound_value,
                               bool lb_inclusive,
                               const std::string& upper_bound_value,
                               bool ub_inclusive,
                               size_t total_num_rows,
                               const TargetBitmap& valid_bitset,
                               const int32_t* positions) {
    size_t start_idx = lb_inclusive ? LowerBound(lower_bound_value)
                                    : UpperBound(lower_bound_value);
    size_t end_idx = ub_inclusive ? UpperBound(upper_bound_value)
                                  : LowerBound(upper_bound_value);

    return SelectOrdinals(total_num_rows,
                          valid_bitset,
                          positions,
                          start_idx,
                          end_idx,
                          PostingSize(),
                          SetRows());
}

const TargetBitmap
StringIndexSortMmapImpl::PrefixMatch(const std::string_view prefix,
                                     size_t total_num_rows) {
    TargetBitmap bitset(total_num_rows, false);

    // Use FindPrefixRange for O(log n) lookup of both start and end
    auto [start_idx, end_idx] = FindPrefixRange(std::string(prefix));

    for (size_t idx = start_idx; idx < end_idx; ++idx) {
        MmapEntry entry = GetEntry(idx);
        entry.for_each_row_id(
            [&bitset](uint32_t row_id) { bitset.set(row_id); });
    }

    return bitset;
}

std::pair<size_t, size_t>
StringIndexSortMmapImpl::FindPrefixRange(const std::string& prefix) const {
    if (prefix.empty()) {
        return {0, unique_count_};
    }

    // Binary search for start
    size_t start_idx = LowerBound(prefix);

    // Compute "next prefix" for end boundary: "abc" -> "abd"
    std::string next_prefix = prefix;
    bool has_next = false;
    for (int i = next_prefix.size() - 1; i >= 0; --i) {
        if (static_cast<unsigned char>(next_prefix[i]) < 255) {
            ++next_prefix[i];
            next_prefix.resize(i + 1);
            has_next = true;
            break;
        }
    }

    size_t end_idx;
    if (has_next) {
        end_idx = LowerBound(next_prefix);
    } else {
        end_idx = unique_count_;
    }

    return {start_idx, end_idx};
}

bool
StringIndexSortMmapImpl::MatchValue(std::string_view value,
                                    const std::string& pattern,
                                    proto::plan::OpType op) const {
    switch (op) {
        case proto::plan::OpType::PostfixMatch:
            // Suffix match: value ends with pattern
            if (pattern.size() > value.size()) {
                return false;
            }
            return value.compare(value.size() - pattern.size(),
                                 pattern.size(),
                                 pattern) == 0;
        case proto::plan::OpType::InnerMatch:
            // Contains match: value contains pattern
            return value.find(pattern) != std::string::npos;
        default:
            return false;
    }
}

const TargetBitmap
StringIndexSortMmapImpl::PatternMatch(const std::string& pattern,
                                      proto::plan::OpType op,
                                      size_t total_num_rows) {
    TargetBitmap bitset(total_num_rows, false);

    // For RegexMatch, use PartialRegexMatcher over all unique values
    if (op == proto::plan::OpType::RegexMatch) {
        PartialRegexMatcher matcher(pattern);
        for (size_t idx = 0; idx < unique_count_; ++idx) {
            MmapEntry entry = GetEntry(idx);
            std::string_view sv = entry.get_string_view();

            if (matcher(sv)) {
                entry.for_each_row_id(
                    [&bitset](uint32_t row_id) { bitset.set(row_id); });
            }
        }
        return bitset;
    }

    // For PostfixMatch and InnerMatch, no prefix optimization possible
    // Still benefits from unique value deduplication
    if (op == proto::plan::OpType::PostfixMatch ||
        op == proto::plan::OpType::InnerMatch) {
        for (size_t idx = 0; idx < unique_count_; ++idx) {
            MmapEntry entry = GetEntry(idx);
            std::string_view sv = entry.get_string_view();

            if (MatchValue(sv, pattern, op)) {
                entry.for_each_row_id(
                    [&bitset](uint32_t row_id) { bitset.set(row_id); });
            }
        }
        return bitset;
    }

    // For Match op, use prefix optimization + LIKE matcher
    std::string prefix = extract_fixed_prefix_from_pattern(pattern);

    // Find the range of unique values to check
    auto [start_idx, end_idx] = FindPrefixRange(prefix);

    // Build matcher for LIKE pattern
    LikePatternMatcher matcher(pattern);

    // Iterate over unique values in range (each value checked only once)
    for (size_t idx = start_idx; idx < end_idx; ++idx) {
        MmapEntry entry = GetEntry(idx);
        std::string_view sv = entry.get_string_view();

        if (matcher(sv)) {
            // Match found, set all row IDs in posting list
            entry.for_each_row_id(
                [&bitset](uint32_t row_id) { bitset.set(row_id); });
        }
    }

    return bitset;
}

std::optional<std::string>
StringIndexSortMmapImpl::Reverse_Lookup(size_t offset,
                                        size_t total_num_rows,
                                        const TargetBitmap& valid_bitset,
                                        const int32_t* idx_to_offsets_ptr,
                                        size_t idx_to_offsets_size) const {
    if (offset >= total_num_rows || !valid_bitset[offset]) {
        return std::nullopt;
    }

    if (offset < idx_to_offsets_size) {
        int32_t unique_idx = idx_to_offsets_ptr[offset];
        if (unique_idx >= 0 &&
            static_cast<size_t>(unique_idx) < unique_count_) {
            MmapEntry entry = GetEntry(unique_idx);
            // Convert string_view to string for return
            std::string_view sv = entry.get_string_view();
            return std::string(sv);
        }
    }

    return std::nullopt;
}

bool
StringIndexSortMmapImpl::Reverse_Lookup(size_t offset,
                                        size_t total_num_rows,
                                        const TargetBitmap& valid_bitset,
                                        const int32_t* idx_to_offsets_ptr,
                                        size_t idx_to_offsets_size,
                                        std::string& output) const {
    if (offset >= total_num_rows || !valid_bitset[offset]) {
        return false;
    }
    if (offset < idx_to_offsets_size) {
        int32_t unique_idx = idx_to_offsets_ptr[offset];
        if (unique_idx >= 0 &&
            static_cast<size_t>(unique_idx) < unique_count_) {
            auto entry = GetEntry(unique_idx);
            auto value = entry.get_string_view();
            output.assign(value.data(), value.size());
            return true;
        }
    }
    return false;
}

int64_t
StringIndexSortMmapImpl::Size() {
    return mmap_size_ > 0 ? mmap_size_ : data_size_;
}

int64_t
StringIndexSortMmapImpl::ByteSize() const {
    // mmap size (O(n) - the mapped index data)
    return mmap_size_ > 0 ? mmap_size_ : data_size_;
}

}  // namespace milvus::index
