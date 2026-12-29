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

#include "index/scalar/sort/SortedLayoutStream.h"

#include <algorithm>
#include <cmath>
#include <cstring>
#include <limits>
#include <type_traits>
#include <utility>

#include "common/EasyAssert.h"
#include "index/scalar/sort/SortedIndexFormat.h"

namespace milvus::index {

template <typename T>
SortedPairStream<T>::SortedPairStream(size_t count,
                                      typename Layout::BuildOptions options,
                                      size_t payload_bytes)
    : keep_order_(options.keep_order),
      builder_(count, std::move(options)),
      payload_bytes_(payload_bytes) {
    builder_.Reserve(0, payload_bytes / sizeof(IndexStructure<T>));
}

template <typename T>
void
SortedPairStream<T>::Add(const IndexStructure<T>& pair) {
    if constexpr (std::is_floating_point_v<T>) {
        if (!keep_order_ && std::isnan(pair.a_)) {
            has_nan_ = true;
            builder_.AddNaNRow(pair.idx_);
            return;
        }
    }
    AddFinite(pair);
}

template <typename T>
void
SortedPairStream<T>::AddFinite(const IndexStructure<T>& pair) {
    if (sorting_) {
        pending_.push_back(pair);
        return;
    }
    if (builder_.KeyCount() == 0 ||
        std::memcmp(&last_, &pair.a_, sizeof(T)) != 0) {
        if (!builder_.AddKey(pair.a_)) {
            if constexpr (!std::is_floating_point_v<T>) {
                ThrowInfo(DataFormatBroken,
                          "sorted numeric data is out of order");
            }
            pending_ = builder_.TakePairs();
            pending_.push_back(pair);
            sorting_ = true;
            return;
        }
        last_ = pair.a_;
    }
    builder_.AddRow(builder_.KeyCount() - 1, pair.idx_);
}

template <typename T>
void
SortedPairStream<T>::Consume(const uint8_t* data, size_t size) {
    constexpr size_t kRecord = sizeof(IndexStructure<T>);
    if (size > payload_bytes_ - consumed_) {
        ThrowInfo(DataFormatBroken,
                  "sorted numeric data exceeds its size {}",
                  payload_bytes_);
    }
    consumed_ += size;
    IndexStructure<T> pair;
    if (partial_size_ != 0) {
        const auto take = std::min(kRecord - partial_size_, size);
        std::memcpy(partial_.data() + partial_size_, data, take);
        partial_size_ += take;
        data += take;
        size -= take;
        if (partial_size_ < kRecord) {
            return;
        }
        std::memcpy(&pair, partial_.data(), kRecord);
        partial_size_ = 0;
        Add(pair);
    }
    for (; size >= kRecord; data += kRecord, size -= kRecord) {
        std::memcpy(&pair, data, kRecord);
        Add(pair);
    }
    if (size != 0) {
        std::memcpy(partial_.data(), data, size);
        partial_size_ = size;
    }
}

template <typename T>
typename SortedPairStream<T>::Layout::BuildResult
SortedPairStream<T>::Finish() {
    if (consumed_ != payload_bytes_ || partial_size_ != 0) {
        ThrowInfo(DataFormatBroken,
                  "sorted numeric data is truncated at {} of {} bytes",
                  consumed_,
                  payload_bytes_);
    }
    if (sorting_) {
        if (!has_nan_) {
            ThrowInfo(DataFormatBroken, "sorted numeric data is out of order");
        }
        auto pairs = std::move(pending_);
        std::stable_sort(
            pairs.begin(),
            pairs.end(),
            [](const IndexStructure<T>& a, const IndexStructure<T>& b) {
                return a.a_ < b.a_;
            });
        sorting_ = false;
        for (const auto& pair : pairs) {
            AddFinite(pair);
        }
    }
    return builder_.Finish();
}

SortedStringStream::SortedStringStream(size_t count,
                                       Layout::BuildOptions options,
                                       size_t payload_bytes)
    : builder_(count, std::move(options)), payload_bytes_(payload_bytes) {
}

bool
SortedStringStream::Fill(const uint8_t*& data, size_t& size, size_t bytes) {
    const auto take = std::min(bytes - scratch_size_, size);
    std::memcpy(scratch_.data() + scratch_size_, data, take);
    scratch_size_ += take;
    data += take;
    size -= take;
    consumed_ += take;
    return scratch_size_ == bytes;
}

uint32_t
SortedStringStream::TakeUint32() {
    uint32_t value;
    std::memcpy(&value, scratch_.data(), sizeof(value));
    scratch_size_ = 0;
    return value;
}

void
SortedStringStream::NextString(std::string_view key) {
    if (!builder_.AddKey(key)) {
        ThrowInfo(DataFormatBroken,
                  "sorted string values are not strictly increasing");
    }
    if (++index_ < unique_) {
        step_ = Step::kStringLength;
        return;
    }
    // Every remaining byte but the magic is posting offsets, counts and rows.
    const auto posting_bytes =
        Remaining() < sizeof(uint64_t) ? 0 : Remaining() - sizeof(uint64_t);
    if (posting_bytes < 8 * unique_ || posting_bytes % 4 != 0) {
        ThrowInfo(DataFormatBroken, "sorted string postings are truncated");
    }
    builder_.Reserve(unique_, (posting_bytes - 8 * unique_) / 4);
    std::string().swap(key_);
    stored_offsets_.clear();
    index_ = 0;
    section_offset_ = 0;
    step_ = Step::kPostingOffsets;
}

void
SortedStringStream::NextPosting() {
    step_ = ++index_ < unique_ ? Step::kPostingCount : Step::kMagic;
}

void
SortedStringStream::Consume(const uint8_t* data, size_t size) {
    if (size > Remaining()) {
        ThrowInfo(DataFormatBroken,
                  "sorted string payload exceeds its size {}",
                  payload_bytes_);
    }
    while (size != 0) {
        switch (step_) {
            case Step::kCount: {
                if (!Fill(data, size, sizeof(uint32_t))) {
                    return;
                }
                unique_ = TakeUint32();
                // Each value needs two offsets, a length and a row count.
                if (payload_bytes_ < 12 ||
                    unique_ > (payload_bytes_ - 12) / 16) {
                    ThrowInfo(DataFormatBroken,
                              "sorted string unique count {} exceeds payload",
                              unique_);
                }
                stored_offsets_.reserve(unique_);
                step_ = unique_ == 0 ? Step::kMagic : Step::kStringOffsets;
                break;
            }
            case Step::kStringOffsets:
            case Step::kPostingOffsets: {
                if (!Fill(data, size, sizeof(uint32_t))) {
                    return;
                }
                stored_offsets_.push_back(TakeUint32());
                if (stored_offsets_.size() < unique_) {
                    break;
                }
                if (step_ == Step::kStringOffsets) {
                    builder_.Reserve(unique_, 0);
                    step_ = Step::kStringLength;
                } else {
                    step_ = Step::kPostingCount;
                }
                break;
            }
            case Step::kStringLength:
            case Step::kPostingCount: {
                if (!Fill(data, size, sizeof(uint32_t))) {
                    return;
                }
                const bool string = step_ == Step::kStringLength;
                if (static_cast<uint32_t>(section_offset_) !=
                    stored_offsets_[index_]) {
                    ThrowInfo(DataFormatBroken,
                              "sorted string {} offset {} disagrees with "
                              "position {}",
                              string ? "value" : "posting",
                              stored_offsets_[index_],
                              section_offset_);
                }
                left_ = TakeUint32();
                const uint64_t bytes =
                    string ? left_ : uint64_t{left_} * sizeof(uint32_t);
                if (bytes > Remaining()) {
                    ThrowInfo(DataFormatBroken,
                              "sorted string {} {} exceeds payload",
                              string ? "value" : "posting",
                              index_);
                }
                section_offset_ += sizeof(uint32_t) + bytes;
                if (string) {
                    key_.clear();
                    step_ = Step::kStringBytes;
                    if (left_ == 0) {
                        NextString({});
                    }
                } else {
                    step_ = Step::kPostingRows;
                    if (left_ == 0) {
                        NextPosting();
                    }
                }
                break;
            }
            case Step::kStringBytes: {
                const auto take = std::min(left_, size);
                const std::string_view piece(
                    reinterpret_cast<const char*>(data), take);
                data += take;
                size -= take;
                consumed_ += take;
                left_ -= take;
                if (left_ == 0 && key_.empty()) {
                    // The whole string is in this piece: no copy.
                    NextString(piece);
                } else {
                    if (key_.empty()) {
                        key_.reserve(take + left_);
                    }
                    key_.append(piece);
                    if (left_ == 0) {
                        NextString(key_);
                    }
                }
                break;
            }
            case Step::kPostingRows: {
                if (scratch_size_ != 0 || size < sizeof(uint32_t)) {
                    if (!Fill(data, size, sizeof(uint32_t))) {
                        return;
                    }
                    builder_.AddRow(index_, TakeUint32());
                    --left_;
                } else {
                    const auto rows = std::min(left_, size / sizeof(uint32_t));
                    for (size_t i = 0; i < rows; ++i) {
                        uint32_t row;
                        std::memcpy(&row, data + i * sizeof(uint32_t), 4);
                        builder_.AddRow(index_, row);
                    }
                    data += rows * sizeof(uint32_t);
                    size -= rows * sizeof(uint32_t);
                    consumed_ += rows * sizeof(uint32_t);
                    left_ -= rows;
                }
                if (left_ == 0) {
                    NextPosting();
                }
                break;
            }
            case Step::kMagic: {
                if (!Fill(data, size, sizeof(uint64_t))) {
                    return;
                }
                uint64_t magic;
                std::memcpy(&magic, scratch_.data(), sizeof(magic));
                scratch_size_ = 0;
                if (magic != sort_format::kStringMagic) {
                    ThrowInfo(DataFormatBroken,
                              "sorted string payload magic mismatch");
                }
                step_ = Step::kDone;
                break;
            }
            case Step::kDone:
                ThrowInfo(DataFormatBroken,
                          "sorted string payload has trailing bytes");
        }
    }
}

SortedStringStream::Layout::BuildResult
SortedStringStream::Finish() {
    if (step_ != Step::kDone || consumed_ != payload_bytes_) {
        ThrowInfo(DataFormatBroken,
                  "sorted string payload is truncated at {} of {} bytes",
                  consumed_,
                  payload_bytes_);
    }
    return builder_.Finish();
}

template class SortedPairStream<bool>;
template class SortedPairStream<int8_t>;
template class SortedPairStream<int16_t>;
template class SortedPairStream<int32_t>;
template class SortedPairStream<int64_t>;
template class SortedPairStream<float>;
template class SortedPairStream<double>;

}  // namespace milvus::index
