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

#include "index/scalar/sort/SortedIndexArtifact.h"

#include <algorithm>
#include <cmath>
#include <cstring>
#include <limits>
#include <type_traits>
#include <utility>

#include "common/EasyAssert.h"
#include "index/scalar/sort/SortedIndexFormat.h"
#include "index/scalar/sort/SortedIndexReader.h"
#include "nlohmann/json.hpp"

namespace milvus::index {
namespace {

// Each string or posting entry is a 4-byte length followed by its payload.
// Readers recover offsets stored modulo 2^32 only if every entry is shorter
// than 2^32 bytes, so the entry sizes below are hard format limits.
constexpr size_t kMaxPackedEntryBytes = std::numeric_limits<uint32_t>::max();
constexpr size_t kMaxPackedValueLength =
    kMaxPackedEntryBytes - sizeof(uint32_t);
constexpr size_t kMaxPackedPostingRows =
    (kMaxPackedEntryBytes - sizeof(uint32_t)) / sizeof(uint32_t);

void
CheckedAdd(size_t& total, size_t value) {
    if (value > std::numeric_limits<size_t>::max() - total) {
        ThrowInfo(Unsupported,
                  "sorted string serialized size overflows size_t");
    }
    total += value;
}

size_t
CheckedMultiply(size_t left, size_t right) {
    if (right != 0 && left > std::numeric_limits<size_t>::max() / right) {
        ThrowInfo(Unsupported,
                  "sorted string serialized size multiplication overflows");
    }
    return left * right;
}

template <typename T>
void
WritePod(std::vector<uint8_t>& output, size_t& offset, const T& value) {
    AssertInfo(offset <= output.size() && output.size() - offset >= sizeof(T),
               "sorted string serializer exceeded allocated buffer");
    std::memcpy(output.data() + offset, &value, sizeof(T));
    offset += sizeof(T);
}

// Persisted offsets are the true section offsets modulo 2^32. The truncation
// is intended: PlanSortedStringPayload keeps adjacent offsets less than 2^32
// apart and selects the version that tells readers offsets may have wrapped.
uint32_t
StoredOffset(size_t section_offset) {
    return static_cast<uint32_t>(section_offset);
}

struct PackedStrings {
    std::vector<uint8_t> bytes;
    uint32_t version{sort_format::kStringVersion};
};

PackedStrings
SerializeStrings(const SortedStringLayout& layout) {
    const auto plan = PlanSortedStringPayload(layout);
    const auto unique_count = static_cast<uint32_t>(layout.UniqueCount());

    PackedStrings result;
    result.version = plan.version;
    auto& output = result.bytes;
    output.resize(plan.bytes);
    size_t offset = 0;
    WritePod(output, offset, unique_count);

    const auto string_offsets_start = offset;
    offset += layout.UniqueCount() * sizeof(uint32_t);
    const auto string_data_start = offset;
    for (size_t i = 0; i < layout.UniqueCount(); ++i) {
        const auto value = layout.Value(i);
        const auto relative = StoredOffset(offset - string_data_start);
        std::memcpy(output.data() + string_offsets_start + i * sizeof(uint32_t),
                    &relative,
                    sizeof(relative));
        const auto length = static_cast<uint32_t>(value.size());
        WritePod(output, offset, length);
        if (!value.empty()) {
            std::memcpy(output.data() + offset, value.data(), value.size());
            offset += value.size();
        }
    }

    const auto posting_offsets_start = offset;
    offset += layout.UniqueCount() * sizeof(uint32_t);
    const auto posting_data_start = offset;
    for (size_t i = 0; i < layout.UniqueCount(); ++i) {
        const auto posting = layout.Posting(i);
        const auto relative = StoredOffset(offset - posting_data_start);
        std::memcpy(
            output.data() + posting_offsets_start + i * sizeof(uint32_t),
            &relative,
            sizeof(relative));
        const auto length = static_cast<uint32_t>(posting.size);
        WritePod(output, offset, length);
        for (size_t row = 0; row < posting.size; ++row) {
            WritePod(output, offset, posting.At(row));
        }
    }

    WritePod(output, offset, sort_format::kStringMagic);
    AssertInfo(offset == output.size(),
               "sorted string serialized size mismatch");
    return result;
}

std::vector<uint8_t>
SerializePackedValidity(const TargetBitmap& validity, size_t count) {
    std::vector<uint8_t> output((count + 7) / 8, 0);
    for (size_t i = 0; i < count; ++i) {
        if (validity[i]) {
            output[i / 8] |= static_cast<uint8_t>(1U << (i % 8));
        }
    }
    return output;
}

}  // namespace

SortedStringPackedPlan
PlanSortedStringPayload(const SortedStringLayout& layout) {
    const auto unique_count = layout.UniqueCount();
    if (unique_count >
        static_cast<size_t>(std::numeric_limits<int32_t>::max())) {
        ThrowInfo(Unsupported,
                  "sorted string index has too many unique values: {}",
                  unique_count);
    }
    const auto offsets_bytes = CheckedMultiply(unique_count, sizeof(uint32_t));

    size_t string_bytes = 0;
    size_t last_string_start = 0;
    for (size_t i = 0; i < unique_count; ++i) {
        const auto length = layout.Value(i).size();
        if (length > kMaxPackedValueLength) {
            ThrowInfo(Unsupported,
                      "sorted string value length {} exceeds limit {}",
                      length,
                      kMaxPackedValueLength);
        }
        last_string_start = string_bytes;
        CheckedAdd(string_bytes, sizeof(uint32_t));
        CheckedAdd(string_bytes, length);
    }

    size_t posting_bytes = 0;
    size_t last_posting_start = 0;
    for (size_t i = 0; i < unique_count; ++i) {
        const auto rows = layout.Posting(i).size;
        if (rows > kMaxPackedPostingRows) {
            ThrowInfo(Unsupported,
                      "sorted string posting list has {} rows, limit {}",
                      rows,
                      kMaxPackedPostingRows);
        }
        last_posting_start = posting_bytes;
        CheckedAdd(posting_bytes, sizeof(uint32_t));
        CheckedAdd(posting_bytes, CheckedMultiply(rows, sizeof(uint32_t)));
    }

    SortedStringPackedPlan plan;
    plan.bytes = sizeof(uint32_t);
    CheckedAdd(plan.bytes, offsets_bytes);
    CheckedAdd(plan.bytes, string_bytes);
    CheckedAdd(plan.bytes, offsets_bytes);
    CheckedAdd(plan.bytes, posting_bytes);
    CheckedAdd(plan.bytes, sizeof(uint64_t));
    // Section start offsets grow monotonically, so the last entry of each
    // section tells whether any stored offset wrapped.
    constexpr size_t kMaxUnwrapped = std::numeric_limits<uint32_t>::max();
    plan.version =
        last_string_start > kMaxUnwrapped || last_posting_start > kMaxUnwrapped
            ? sort_format::kStringWrappedVersion
            : sort_format::kStringVersion;
    return plan;
}

template <typename T>
SortedIndexArtifact<T>::SortedIndexArtifact(std::vector<IndexStructure<T>> data,
                                            TargetBitmap valid_bitset,
                                            std::vector<int32_t> idx_to_offsets,
                                            size_t total_num_rows,
                                            bool nested)
    : data_(std::move(data)),
      valid_bitset_(std::move(valid_bitset)),
      idx_to_offsets_(std::move(idx_to_offsets)),
      total_num_rows_(total_num_rows),
      nested_(nested) {
    static_assert(std::is_trivially_copyable_v<IndexStructure<T>>);
}

template <typename T>
SortedIndexArtifact<T>::~SortedIndexArtifact() = default;

template <typename T>
nlohmann::json
SortedIndexArtifact<T>::Bounds() const {
    if (data_.empty()) {
        return nullptr;
    }
    if constexpr (std::is_floating_point_v<T>) {
        if (std::any_of(data_.begin(), data_.end(), [](const auto& pair) {
                return !std::isfinite(pair.a_);
            })) {
            return nullptr;
        }
    }
    return nlohmann::json::array({data_.front().a_, data_.back().a_});
}

nlohmann::json
SortedStringIndexArtifact::Bounds() const {
    if (layout_->UniqueCount() == 0) {
        return nullptr;
    }
    const auto first = layout_->Value(0);
    const auto last = layout_->Value(layout_->UniqueCount() - 1);
    // Keep the directory bounded. Byte arrays also handle non-UTF8 keys.
    if (std::max(first.size(), last.size()) > 64) {
        return nullptr;
    }
    return nlohmann::json::array(
        {std::vector<uint8_t>(first.begin(), first.end()),
         std::vector<uint8_t>(last.begin(), last.end())});
}

template <typename T>
void
SortedIndexArtifact<T>::Serialize(storage::FileSink& sink) const {
    SerializeImpl(sink);
}

template <typename T>
void
SortedIndexArtifact<T>::Serialize(storage::IndexEntryWriter& sink) const {
    SerializeImpl(sink);
}

template <typename T>
template <typename Output>
void
SortedIndexArtifact<T>::SerializeImpl(Output& sink) const {
    const auto data_bytes = data_.size() * sizeof(IndexStructure<T>);
    if constexpr (std::is_same_v<Output, storage::FileSink>) {
        const auto index_length = data_.size();
        sink.WriteEntry(
            std::string(sort_format::kIndexData), data_.data(), data_bytes);
        sink.WriteEntry(std::string(sort_format::kIndexLength),
                        &index_length,
                        sizeof(index_length));
        sink.WriteEntry(std::string(sort_format::kLegacyNumRows),
                        &total_num_rows_,
                        sizeof(total_num_rows_));
        sink.WriteEntry(
            std::string(sort_format::kLegacyNested), &nested_, sizeof(nested_));
        return;
    }

    if constexpr (std::is_same_v<Output, storage::IndexEntryWriter>) {
        sink.PutMeta(std::string(sort_format::kIndexLength),
                     nlohmann::json(data_.size()));
        sink.PutMeta(std::string(sort_format::kNumRows),
                     nlohmann::json(total_num_rows_));
        sink.PutMeta(std::string(sort_format::kNested),
                     nlohmann::json(nested_));
        sink.WriteEntry(
            std::string(sort_format::kIndexData), data_.data(), data_bytes);
        sink.WriteEntry(std::string(sort_format::kIdxToOffsets),
                        idx_to_offsets_.data(),
                        idx_to_offsets_.size() * sizeof(int32_t));
        sink.WriteEntry(std::string(sort_format::kValidBitset),
                        valid_bitset_.data(),
                        valid_bitset_.size_in_bytes());
    }
}

SortedStringIndexArtifact::SortedStringIndexArtifact(
    std::vector<std::string> unique_values,
    std::vector<SortedStringPostingList> posting_lists,
    TargetBitmap valid_bitset,
    std::vector<int32_t> idx_to_offsets,
    size_t total_num_rows,
    bool nested)
    : layout_(SortedStringLayout::FromHeap(
          std::move(unique_values), std::move(posting_lists), total_num_rows)),
      valid_bitset_(std::move(valid_bitset)),
      idx_to_offsets_(std::move(idx_to_offsets)),
      total_num_rows_(total_num_rows),
      nested_(nested) {
    AssertInfo(layout_ != nullptr, "sorted string artifact layout is null");
}

SortedStringIndexArtifact::~SortedStringIndexArtifact() = default;

void
SortedStringIndexArtifact::Serialize(storage::FileSink& sink) const {
    SerializeImpl(sink);
}

void
SortedStringIndexArtifact::Serialize(storage::IndexEntryWriter& sink) const {
    SerializeImpl(sink);
}

template <typename Output>
void
SortedStringIndexArtifact::SerializeImpl(Output& sink) const {
    const auto strings = SerializeStrings(*layout_);
    const auto& packed = strings.bytes;
    const auto validity =
        SerializePackedValidity(valid_bitset_, total_num_rows_);
    if constexpr (std::is_same_v<Output, storage::FileSink>) {
        const auto version = strings.version;
        sink.WriteEntry(
            std::string(sort_format::kVersion), &version, sizeof(version));
        sink.WriteEntry(
            std::string(sort_format::kIndexData), packed.data(), packed.size());
        sink.WriteEntry(std::string(sort_format::kLegacyNumRows),
                        &total_num_rows_,
                        sizeof(total_num_rows_));
        sink.WriteEntry(std::string(sort_format::kValidBitset),
                        validity.data(),
                        validity.size());
        sink.WriteEntry(
            std::string(sort_format::kLegacyNested), &nested_, sizeof(nested_));
        return;
    }

    if constexpr (std::is_same_v<Output, storage::IndexEntryWriter>) {
        sink.PutMeta(std::string(sort_format::kVersion),
                     nlohmann::json(strings.version));
        sink.PutMeta(std::string(sort_format::kNumRows),
                     nlohmann::json(total_num_rows_));
        sink.PutMeta(std::string(sort_format::kNested),
                     nlohmann::json(nested_));
        sink.WriteEntry(
            std::string(sort_format::kIndexData), packed.data(), packed.size());
        sink.WriteEntry(std::string(sort_format::kValidBitset),
                        validity.data(),
                        validity.size());
        sink.WriteEntry(std::string(sort_format::kIdxToOffsets),
                        idx_to_offsets_.data(),
                        idx_to_offsets_.size() * sizeof(int32_t));
    }
}

#define INSTANTIATE_SORTED_ARTIFACT(T) template class SortedIndexArtifact<T>;
INSTANTIATE_SORTED_ARTIFACT(bool)
INSTANTIATE_SORTED_ARTIFACT(int8_t)
INSTANTIATE_SORTED_ARTIFACT(int16_t)
INSTANTIATE_SORTED_ARTIFACT(int32_t)
INSTANTIATE_SORTED_ARTIFACT(int64_t)
INSTANTIATE_SORTED_ARTIFACT(float)
INSTANTIATE_SORTED_ARTIFACT(double)
#undef INSTANTIATE_SORTED_ARTIFACT

}  // namespace milvus::index
