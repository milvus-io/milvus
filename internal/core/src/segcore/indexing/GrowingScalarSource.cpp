// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may not use this file
// except in compliance with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "segcore/indexing/GrowingIndexSet.h"

#include <algorithm>
#include "segcore/ConcurrentVector.h"

namespace milvus::segcore {
namespace {
class ChunkedGrowingStringSource final : public index::GrowingStringSource {
 public:
    explicit ChunkedGrowingStringSource(
        const ConcurrentVector<std::string>& raw,
        ThreadSafeValidDataPtr validity)
        : storage_(raw.share_chunk_storage()),
          validity_(std::move(validity)),
          rows_per_chunk_(raw.get_size_per_chunk()) {
        AssertInfo(!raw.is_mmap() && !raw.is_mapping_storage() &&
                       raw.elements_per_row() == 1 && rows_per_chunk_ > 0,
                   "sorted string source requires flat heap-backed storage");
    }

    std::shared_ptr<const View>
    Pin(int64_t row_end) const override {
        return std::make_shared<PinnedView>(
            storage_, validity_, rows_per_chunk_, row_end);
    }

 private:
    class PinnedView final : public View {
     public:
        PinnedView(std::shared_ptr<ChunkVectorBase<std::string>> storage,
                   ThreadSafeValidDataPtr validity,
                   int64_t rows_per_chunk,
                   int64_t row_end)
            : storage_(std::move(storage)),
              validity_(std::move(validity)),
              snapshot_(storage_->acquire()),
              rows_per_chunk_(rows_per_chunk),
              row_end_(row_end) {
            AssertInfo(row_end >= 0, "negative sorted string source bound");
            if (row_end != 0) {
                const auto last = (row_end - 1) / rows_per_chunk_;
                AssertInfo(last < snapshot_.count &&
                               (row_end - 1) % rows_per_chunk_ <
                                   storage_->get_chunk_size(snapshot_, last),
                           "sorted string source bound exceeds raw chunks");
            }
        }

        bool
        IsNullable() const noexcept override {
            return validity_ != nullptr;
        }

        void
        CopyValidity(int64_t begin, int64_t count, bool* out) const override {
            AssertInfo(begin >= 0 && count >= 0 && begin <= row_end_ &&
                           count <= row_end_ - begin && (count == 0 || out),
                       "invalid sorted string validity range");
            if (validity_)
                validity_->bulk_is_valid_range(begin, count, out);
            else
                std::fill_n(out, count, true);
        }

        void
        VisitRange(int64_t begin,
                   int64_t end,
                   const Visitor& visitor) const override {
            AssertInfo(begin >= 0 && end >= begin && end <= row_end_,
                       "invalid sorted string source range [{}, {})",
                       begin,
                       end);
            for (auto row = begin; row < end;) {
                const auto chunk = row / rows_per_chunk_;
                const auto offset = row % rows_per_chunk_;
                const auto count = std::min(
                    end - row,
                    storage_->get_chunk_size(snapshot_, chunk) - offset);
                AssertInfo(count > 0, "sorted string source has a short chunk");
                const auto* data = static_cast<const std::string*>(
                    storage_->get_chunk_data(snapshot_, chunk));
                visitor(row, {data + offset, static_cast<size_t>(count)});
                row += count;
            }
        }

     private:
        const std::shared_ptr<ChunkVectorBase<std::string>> storage_;
        const ThreadSafeValidDataPtr validity_;
        const ChunkSnapshot snapshot_;
        const int64_t rows_per_chunk_;
        const int64_t row_end_;
    };
    const std::shared_ptr<ChunkVectorBase<std::string>> storage_;
    const ThreadSafeValidDataPtr validity_;
    const int64_t rows_per_chunk_;
};

}  // namespace

std::shared_ptr<const index::GrowingStringSource>
MakeGrowingStringSource(const VectorBase* raw,
                        ThreadSafeValidDataPtr validity) {
    const auto* typed = dynamic_cast<const ConcurrentVector<std::string>*>(raw);
    AssertInfo(typed != nullptr,
               "sorted string source requires VARCHAR raw storage");
    return std::make_shared<ChunkedGrowingStringSource>(*typed,
                                                        std::move(validity));
}

}  // namespace milvus::segcore
