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

#include "index/scalar/sort/SortedLayout.h"

#include <algorithm>
#include <cmath>
#include <cstring>
#include <limits>
#include <memory>
#include <vector>

#include "common/EasyAssert.h"
#include "index/scalar/sort/SortedLayoutStream.h"

namespace milvus::index {

namespace {

size_t
AlignSection(size_t bytes) {
    return (bytes + kSortedSectionAlign - 1) / kSortedSectionAlign *
           kSortedSectionAlign;
}

void
SetBit(uint64_t* words, size_t bit) {
    words[bit / 64] |= uint64_t{1} << (bit % 64);
}

// Row -> ordinal at width W, written once U is known, so no wider copy is
// ever held. Ordinal o is stored as o + bias (see SortedOrdinalBias). Rows
// without a value keep ordinal 0; NaN rows take ordinal U.
template <typename W>
void
WriteOrdinals(W* stored,
              const std::vector<uint32_t>& rows,
              const uint32_t* offsets,
              size_t unique,
              const std::vector<uint32_t>& nan_rows,
              size_t count) {
    constexpr int64_t bias = SortedOrdinalBias<W>();
    // Rows are distinct here, so when they cover every coordinate each slot
    // is written below.
    if (rows.size() + nan_rows.size() != count) {
        std::fill(stored, stored + count, static_cast<W>(bias));
    }
    for (size_t o = 0; o < unique; ++o) {
        const auto value = static_cast<W>(static_cast<int64_t>(o) + bias);
        for (size_t i = offsets[o]; i < offsets[o + 1]; ++i) {
            stored[rows[i]] = value;
        }
    }
    const auto nan_value = static_cast<W>(static_cast<int64_t>(unique) + bias);
    for (const auto row : nan_rows) {
        stored[row] = nan_value;
    }
}

template <typename T>
void
ReleaseVector(std::vector<T>& values) {
    std::vector<T>().swap(values);
}

}  // namespace

template <typename T>
SortedLayoutBuilder<T>::SortedLayoutBuilder(
    size_t count, typename Layout::BuildOptions options)
    : count_(count), options_(std::move(options)) {
    AssertInfo(
        count <= static_cast<size_t>(std::numeric_limits<int32_t>::max()),
        "sorted coordinate count {} exceeds int32 domain",
        count);
    AssertInfo(options_.track_validity || !(options_.one_value_per_coordinate ||
                                            options_.require_full_coverage),
               "sorted layout checks need row validity");
    if (options_.track_validity) {
        validity_ = TargetBitmap(count, false);
    }
}

template <typename T>
void
SortedLayoutBuilder<T>::Reserve(size_t unique, size_t rows, size_t key_bytes) {
    keys_.Reserve(unique, key_bytes);
    posting_offsets_.reserve(unique + 1);
    rows_.reserve(rows);
}

template <typename T>
void
SortedLayoutBuilder<T>::StartOrdinal(size_t ordinal) {
    if (ordinal >= KeyCount() || ordinal + 1 < posting_offsets_.size()) {
        ThrowInfo(DataFormatBroken,
                  "sorted posting for key {} is out of order",
                  ordinal);
    }
    CheckRowCount();
    while (posting_offsets_.size() <= ordinal) {
        posting_offsets_.push_back(static_cast<uint32_t>(rows_.size()));
    }
}

template <typename T>
void
SortedLayoutBuilder<T>::CheckRowCount() const {
    if (rows_.size() > std::numeric_limits<uint32_t>::max()) {
        ThrowInfo(DataFormatBroken, "sorted posting rows exceed uint32 domain");
    }
}

template <typename T>
void
SortedLayoutBuilder<T>::ThrowRowOutOfRange(int64_t row) const {
    ThrowInfo(DataFormatBroken, "sorted row {} exceeds count {}", row, count_);
}

template <typename T>
void
SortedLayoutBuilder<T>::ThrowDuplicateRow(size_t row) const {
    ThrowInfo(
        DataFormatBroken, "sorted scalar row {} has multiple values", row);
}

template <typename T>
std::vector<IndexStructure<T>>
SortedLayoutBuilder<T>::TakePairs()
    requires(!Layout::kString)
{
    std::vector<IndexStructure<T>> pairs;
    pairs.reserve(rows_.size());
    posting_offsets_.push_back(static_cast<uint32_t>(rows_.size()));
    for (size_t o = 0; o + 1 < posting_offsets_.size(); ++o) {
        for (size_t i = posting_offsets_[o]; i < posting_offsets_[o + 1]; ++i) {
            pairs.emplace_back(keys_.Pending(o),
                               static_cast<int32_t>(rows_[i]));
            if (options_.track_validity) {
                validity_.reset(rows_[i]);
            }
        }
    }
    keys_.Clear();
    rows_.clear();
    posting_offsets_.assign(1, 0);
    return pairs;
}

template <typename T>
typename SortedLayoutBuilder<T>::Layout::BuildResult
SortedLayoutBuilder<T>::Finish() {
    const size_t unique = KeyCount();
    CheckRowCount();
    while (posting_offsets_.size() <= unique) {
        posting_offsets_.push_back(static_cast<uint32_t>(rows_.size()));
    }
    if (options_.require_full_coverage && !validity_.all()) {
        ThrowInfo(DataFormatBroken,
                  "sorted nested data does not cover every element "
                  "coordinate");
    }

    const bool has_nan = !nan_rows_.empty();
    const bool bitset_mode =
        unique != 0 && unique <= options_.max_bitset_values;
    const size_t words = (count_ + 63) / 64;
    size_t ordinal_width = 0;
    if (options_.one_value_per_coordinate) {
        const size_t ordinal_count = unique + (has_nan ? 1 : 0);
        ordinal_width = ordinal_count <= (size_t{1} << 8)    ? sizeof(int8_t)
                        : ordinal_count <= (size_t{1} << 16) ? sizeof(int16_t)
                                                             : sizeof(int32_t);
    }

    size_t bytes = 0;
    const auto section = [&bytes](size_t section_bytes) {
        const size_t at = bytes;
        bytes = AlignSection(bytes + section_bytes);
        return at;
    };
    const size_t keys_at = section(keys_.Bytes());
    const size_t offsets_at = section((unique + 1) * sizeof(uint32_t));
    const size_t bitsets_at =
        bitset_mode ? section(unique * words * sizeof(uint64_t)) : 0;
    const size_t postings_at =
        bitset_mode ? 0 : section(rows_.size() * sizeof(uint32_t));
    const size_t nan_at = has_nan ? section(words * sizeof(uint64_t)) : 0;
    const size_t ordinals_at =
        ordinal_width != 0 ? section(count_ * ordinal_width) : 0;

    SortedRegion region;
    if (options_.allocate) {
        region = options_.allocate(bytes);
        AssertInfo(region.data != nullptr && region.size >= bytes,
                   "sorted region of {} bytes is not allocated",
                   bytes);
    } else {
        // Every section is written in full below except the bitsets, which
        // are zeroed there; padding is never read.
        std::shared_ptr<uint64_t[]> block(
            new uint64_t[bytes / sizeof(uint64_t)]);
        region.data = reinterpret_cast<uint8_t*>(block.get());
        region.size = bytes;
        region.owner = std::move(block);
    }
    uint8_t* base = region.data;
    const bool zeroed = static_cast<bool>(options_.allocate);

    std::shared_ptr<Layout> layout(new Layout());
    layout->count_ = count_;
    layout->unique_ = unique;
    layout->words_ = words;

    keys_.WriteTo(base + keys_at);
    layout->keys_ = std::move(keys_);

    auto* offsets = reinterpret_cast<uint32_t*>(base + offsets_at);
    std::copy(posting_offsets_.begin(), posting_offsets_.end(), offsets);
    layout->posting_offsets_ = offsets;
    ReleaseVector(posting_offsets_);

    if (bitset_mode) {
        auto* bits = reinterpret_cast<uint64_t*>(base + bitsets_at);
        if (!zeroed) {
            std::fill(bits, bits + unique * words, uint64_t{0});
        }
        for (size_t o = 0; o < unique; ++o) {
            auto* target = bits + o * words;
            for (size_t i = offsets[o]; i < offsets[o + 1]; ++i) {
                SetBit(target, rows_[i]);
            }
        }
        layout->bitsets_ = bits;
    } else {
        auto* postings = reinterpret_cast<uint32_t*>(base + postings_at);
        if (!rows_.empty()) {
            std::memcpy(
                postings, rows_.data(), rows_.size() * sizeof(uint32_t));
        }
        layout->posting_data_ = postings;
    }
    if (has_nan) {
        auto* nan_words = reinterpret_cast<uint64_t*>(base + nan_at);
        if (!zeroed) {
            std::fill(nan_words, nan_words + words, uint64_t{0});
        }
        for (const auto row : nan_rows_) {
            SetBit(nan_words, row);
        }
        layout->nan_rows_ = nan_words;
    }
    if (ordinal_width != 0) {
        void* stored = base + ordinals_at;
        DispatchOrdinalWidth(ordinal_width, [&](auto tag) {
            using W = decltype(tag);
            WriteOrdinals(static_cast<W*>(stored),
                          rows_,
                          offsets,
                          unique,
                          nan_rows_,
                          count_);
        });
        layout->ordinals_ = stored;
        layout->ordinal_width_ = ordinal_width;
    }
    ReleaseVector(rows_);
    ReleaseVector(nan_rows_);
    layout->region_ = std::move(region);

    typename Layout::BuildResult result;
    result.layout = std::move(layout);
    result.validity = std::move(validity_);
    return result;
}

template <typename T>
typename SortedLayout<T>::BuildResult
SortedLayout<T>::Build(const IndexStructure<T>* data,
                       size_t size,
                       size_t count,
                       const BuildOptions& options)
    requires(!kString)
{
    AssertInfo(size == 0 || data != nullptr, "sorted numeric data is null");
    const auto bytes = size * sizeof(IndexStructure<T>);
    SortedPairStream<T> stream(count, options, bytes);
    stream.Consume(reinterpret_cast<const uint8_t*>(data), bytes);
    return stream.Finish();
}

template <typename T>
typename SortedLayout<T>::BuildResult
SortedLayout<T>::Build(const std::vector<std::string>& values,
                       const std::vector<SortedStringPostingList>& postings,
                       size_t count,
                       const BuildOptions& options)
    requires kString
{
    AssertInfo(values.size() == postings.size(),
               "sorted string values and postings differ in size");
    SortedLayoutBuilder<T> builder(count, options);
    size_t rows = 0;
    size_t key_bytes = 0;
    for (size_t i = 0; i < values.size(); ++i) {
        rows += postings[i].size();
        key_bytes += values[i].size();
    }
    builder.Reserve(values.size(), rows, key_bytes);
    for (const auto& value : values) {
        if (!builder.AddKey(value)) {
            ThrowInfo(DataFormatBroken,
                      "sorted string values are not strictly increasing");
        }
    }
    for (size_t i = 0; i < postings.size(); ++i) {
        for (const auto row : postings[i]) {
            builder.AddRow(i, row);
        }
    }
    return builder.Finish();
}

#define INSTANTIATE_SORTED_LAYOUT(T) \
    template class SortedLayout<T>;  \
    template class SortedLayoutBuilder<T>;
INSTANTIATE_SORTED_LAYOUT(bool)
INSTANTIATE_SORTED_LAYOUT(int8_t)
INSTANTIATE_SORTED_LAYOUT(int16_t)
INSTANTIATE_SORTED_LAYOUT(int32_t)
INSTANTIATE_SORTED_LAYOUT(int64_t)
INSTANTIATE_SORTED_LAYOUT(float)
INSTANTIATE_SORTED_LAYOUT(double)
INSTANTIATE_SORTED_LAYOUT(std::string_view)
#undef INSTANTIATE_SORTED_LAYOUT

}  // namespace milvus::index
