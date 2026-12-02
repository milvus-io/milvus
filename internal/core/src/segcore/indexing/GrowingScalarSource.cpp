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
class ChunkedGrowingScalarSource final : public index::GrowingScalarSource {
 public:
    explicit ChunkedGrowingScalarSource(const ConcurrentVector<int64_t>& raw)
        : storage_(raw.share_chunk_storage()),
          rows_per_chunk_(raw.get_size_per_chunk()) {
        AssertInfo(!raw.is_mmap() && !raw.is_mapping_storage() &&
                       raw.elements_per_row() == 1 && rows_per_chunk_ > 0,
                   "sorted scalar source requires flat heap-backed logical-row "
                   "storage");
    }

    void
    VisitRange(int64_t begin,
               int64_t end,
               const Visitor& visitor) const override {
        AssertInfo(begin >= 0 && end >= begin,
                   "invalid scalar source range [{}, {})",
                   begin,
                   end);
        if (begin == end)
            return;
        // Keep the existing chunk generation alive for the entire operation.
        // Readiness comes from the index's accepted bound, never chunk capacity.
        const auto snapshot = storage_->acquire();
        for (auto row = begin; row < end;) {
            const auto chunk = row / rows_per_chunk_;
            const auto offset = row % rows_per_chunk_;
            AssertInfo(chunk < snapshot.count,
                       "scalar source range exceeds available chunks");
            const auto count = std::min(
                end - row, storage_->get_chunk_size(snapshot, chunk) - offset);
            AssertInfo(count > 0, "scalar source range exceeds chunk storage");
            const auto* data = static_cast<const int64_t*>(
                storage_->get_chunk_data(snapshot, chunk));
            visitor(row, {data + offset, static_cast<size_t>(count)});
            row += count;
        }
    }

 private:
    std::shared_ptr<ChunkVectorBase<int64_t>> storage_;
    const int64_t rows_per_chunk_;
};

}  // namespace

std::shared_ptr<const index::GrowingScalarSource>
MakeGrowingScalarSource(const VectorBase* raw) {
    const auto* typed = dynamic_cast<const ConcurrentVector<int64_t>*>(raw);
    AssertInfo(typed != nullptr,
               "sorted scalar source requires an INT64 raw column");
    return std::make_shared<ChunkedGrowingScalarSource>(*typed);
}

}  // namespace milvus::segcore
