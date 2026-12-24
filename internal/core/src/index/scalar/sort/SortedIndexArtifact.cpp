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
#include <span>
#include <type_traits>
#include <utility>

#include "common/EasyAssert.h"
#include "index/scalar/sort/SortedIndexFormat.h"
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

// Packs values [start, start + count) and their postings.
PackedStrings
SerializeStrings(const std::vector<std::string>& all_values,
                 const std::vector<SortedStringPostingList>& all_postings,
                 size_t start,
                 size_t count) {
    const std::span values(all_values.data() + start, count);
    const std::span postings(all_postings.data() + start, count);
    std::vector<size_t> value_sizes;
    std::vector<size_t> posting_sizes;
    value_sizes.reserve(count);
    posting_sizes.reserve(count);
    for (const auto& value : values) {
        value_sizes.push_back(value.size());
    }
    for (const auto& posting : postings) {
        posting_sizes.push_back(posting.size());
    }
    const auto plan = PlanSortedStringPayload(value_sizes, posting_sizes);
    const auto unique_count = static_cast<uint32_t>(count);

    PackedStrings result;
    result.version = plan.version;
    auto& output = result.bytes;
    output.resize(plan.bytes);
    size_t offset = 0;
    WritePod(output, offset, unique_count);

    const auto string_offsets_start = offset;
    offset += values.size() * sizeof(uint32_t);
    const auto string_data_start = offset;
    for (size_t i = 0; i < values.size(); ++i) {
        const auto& value = values[i];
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
    offset += postings.size() * sizeof(uint32_t);
    const auto posting_data_start = offset;
    for (size_t i = 0; i < postings.size(); ++i) {
        const auto& posting = postings[i];
        const auto relative = StoredOffset(offset - posting_data_start);
        std::memcpy(
            output.data() + posting_offsets_start + i * sizeof(uint32_t),
            &relative,
            sizeof(relative));
        const auto length = static_cast<uint32_t>(posting.size());
        WritePod(output, offset, length);
        for (const auto row : posting) {
            WritePod(output, offset, row);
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

// The reverse map is indexed by original coordinate, independently of the
// cuts in the sorted stream. Its entries retain the v6 global ordinals.
void
WriteForward(storage::IndexEntryWriter& writer,
             BlockPolicy policy,
             const TargetBitmap& valid,
             const std::vector<int32_t>& offsets,
             bool nested,
             nlohmann::json keys) {
    const size_t rows = valid.size();
    const size_t step =
        policy.by_rows
            ? policy.limit
            : (policy.limit / (64 * sizeof(int32_t) + sizeof(uint64_t))) * 64;
    auto forward = nlohmann::json::array();
    for (size_t start = 0; start < rows; start += step) {
        const auto count = std::min(rows - start, step);
        const auto id = keys.size() + forward.size();
        const auto bits = valid.view(start, count);
        TargetBitmap mask;
        mask.append(bits);
        writer.WriteEntry(
            sort_format::BlockEntry(id, sort_format::kIdxToOffsets),
            offsets.data() + start,
            count * sizeof(int32_t));
        writer.WriteEntry(
            sort_format::BlockEntry(id, sort_format::kValidBitset),
            mask.data(),
            mask.size_in_bytes());
        forward.push_back({{sort_format::kStartRow, start},
                           {sort_format::kNumRows, count},
                           {sort_format::kValidCount, mask.count()}});
    }
    writer.PutMeta(std::string(sort_format::kNumRows), rows);
    writer.PutMeta(std::string(sort_format::kNested), nested);
    writer.PutMeta(std::string(sort_format::kBlocks), std::move(keys));
    writer.PutMeta(std::string(sort_format::kForwardBlocks),
                   std::move(forward));
}

}  // namespace

SortedStringPackedPlan
PlanSortedStringPayload(const std::vector<size_t>& value_sizes,
                        const std::vector<size_t>& posting_sizes) {
    AssertInfo(value_sizes.size() == posting_sizes.size(),
               "sorted string values and postings differ in count");
    const auto unique_count = value_sizes.size();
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
        const auto length = value_sizes[i];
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
        const auto rows = posting_sizes[i];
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
                                            bool nested,
                                            bool exact_offsets)
    : data_(std::move(data)),
      valid_bitset_(std::move(valid_bitset)),
      idx_to_offsets_(std::move(idx_to_offsets)),
      total_num_rows_(total_num_rows),
      nested_(nested),
      exact_offsets_(exact_offsets) {
    static_assert(std::is_trivially_copyable_v<IndexStructure<T>>);
}

template <typename T>
SortedIndexArtifact<T>::~SortedIndexArtifact() = default;

template <typename T>
void
SortedIndexArtifact<T>::SerializeBlocks(storage::IndexEntryWriter& writer,
                                        BlockPolicy policy) const {
    auto keys = nlohmann::json::array();
    const size_t step = policy.by_rows
                            ? policy.limit
                            : policy.limit / sizeof(IndexStructure<T>);
    for (size_t start = 0; start < data_.size(); start += step) {
        const size_t count = std::min(step, data_.size() - start);
        const auto* first = data_.data() + start;
        const auto* last = first + count;
        nlohmann::json bounds = nullptr;
        bool bounded = true;
        if constexpr (std::is_floating_point_v<T>) {
            bounded = std::all_of(first, last, [](const auto& item) {
                return std::isfinite(item.a_);
            });
        }
        if (bounded) {
            bounds = nlohmann::json::array({first->a_, (last - 1)->a_});
        }
        writer.WriteEntry(
            sort_format::BlockEntry(keys.size(), sort_format::kIndexData),
            first,
            count * sizeof(*first));
        keys.push_back({{sort_format::kStartOrdinal, start},
                        {sort_format::kIndexLength, count},
                        {sort_format::kBounds, std::move(bounds)}});
    }
    WriteForward(writer,
                 policy,
                 valid_bitset_,
                 idx_to_offsets_,
                 nested_,
                 std::move(keys));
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
        if (exact_offsets_) {
            sink.PutMeta(std::string(sort_format::kIdxToOffsetsExact),
                         nlohmann::json(true));
        }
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
    : unique_values_(std::move(unique_values)),
      posting_lists_(std::move(posting_lists)),
      valid_bitset_(std::move(valid_bitset)),
      idx_to_offsets_(std::move(idx_to_offsets)),
      total_num_rows_(total_num_rows),
      nested_(nested) {
    AssertInfo(unique_values_.size() == posting_lists_.size(),
               "sorted string values and postings differ in count");
}

SortedStringIndexArtifact::~SortedStringIndexArtifact() = default;

void
SortedStringIndexArtifact::SerializeBlocks(storage::IndexEntryWriter& writer,
                                           BlockPolicy policy) const {
    auto keys = nlohmann::json::array();
    const size_t unique = unique_values_.size();
    for (size_t start = 0; start < unique;) {
        size_t end = start;
        size_t used = policy.by_rows ? 0 : sizeof(uint32_t) + sizeof(uint64_t);
        // A dictionary entry and all its global postings remain indivisible.
        while (end < unique) {
            const auto rows = posting_lists_[end].size();
            const auto cost = policy.by_rows ? rows
                                             : (4 + rows) * sizeof(uint32_t) +
                                                   unique_values_[end].size();
            if (end != start && used + cost > policy.limit) {
                break;
            }
            used += cost;
            ++end;
        }
        const std::string_view first = unique_values_[start];
        const std::string_view last = unique_values_[end - 1];
        nlohmann::json bounds = nullptr;
        if (std::max(first.size(), last.size()) <= 64) {
            bounds = nlohmann::json::array(
                {std::vector<uint8_t>(first.begin(), first.end()),
                 std::vector<uint8_t>(last.begin(), last.end())});
        }
        const auto packed = SerializeStrings(
            unique_values_, posting_lists_, start, end - start);
        writer.WriteEntry(
            sort_format::BlockEntry(keys.size(), sort_format::kIndexData),
            packed.bytes.data(),
            packed.bytes.size());
        keys.push_back({{sort_format::kStartOrdinal, start},
                        {sort_format::kIndexLength, end - start},
                        {sort_format::kBounds, std::move(bounds)},
                        {sort_format::kVersion, packed.version}});
        start = end;
    }
    WriteForward(writer,
                 policy,
                 valid_bitset_,
                 idx_to_offsets_,
                 nested_,
                 std::move(keys));
}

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
    const auto strings = SerializeStrings(
        unique_values_, posting_lists_, 0, unique_values_.size());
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
