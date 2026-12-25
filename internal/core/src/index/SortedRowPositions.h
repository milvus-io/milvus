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

#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>

#include "common/EasyAssert.h"
#include "common/Types.h"
#include "folly/CancellationToken.h"
#include "index/IndexStructure.h"
#include "storage/EntryStreamUtils.h"

// Passes of ScalarIndexSort over its row -> sorted position map.
namespace milvus::index::detail {

// Rows, or sorted entries, that a pass over the map handles between two
// cancellation checks; 256 KiB of the map. A pass does a few loads and stores
// per row, so one check per chunk costs nothing measurable, and a cancelled
// load stops within one chunk.
constexpr size_t kRowsPerCancellationCheck = size_t{1} << 16;

// Sets offsets[row] to the sorted position of the entry for `row`, and -1 for
// rows without an entry; marks rows with an entry in `validity` when given.
// An entry for a row outside [0, rows) throws `error`: UnexpectedError when
// the entries come from this process's build, DataFormatBroken when they come
// from a persisted file. Every row holds -1 before any row receives its
// position. Checks `token` once per kRowsPerCancellationCheck rows or entries.
template <typename T>
void
FillRowPositions(const IndexStructure<T>* entries,
                 size_t count,
                 size_t rows,
                 int32_t* offsets,
                 TargetBitmap* validity,
                 ErrorCode error,
                 const folly::CancellationToken& token) {
    for (size_t begin = 0; begin < rows; begin += kRowsPerCancellationCheck) {
        storage::ThrowIfCancelled(token, "fill sorted row positions");
        std::fill_n(offsets + begin,
                    std::min(kRowsPerCancellationCheck, rows - begin),
                    -1);
    }
    for (size_t begin = 0; begin < count; begin += kRowsPerCancellationCheck) {
        storage::ThrowIfCancelled(token, "fill sorted row positions");
        const auto end = std::min(count, begin + kRowsPerCancellationCheck);
        for (size_t i = begin; i < end; ++i) {
            const auto row = entries[i].idx_;
            if (row < 0 || static_cast<size_t>(row) >= rows) {
                ThrowInfo(error,
                          "sorted index entry {} holds row {}, outside {} rows",
                          i,
                          row,
                          rows);
            }
            offsets[row] = static_cast<int32_t>(i);
            if (validity != nullptr) {
                validity->set(row);
            }
        }
    }
}

// Valid rows whose position lies outside [0, index_length). One sequential
// pass over the map and the validity words; writes nothing. Checks `token`
// once per kRowsPerCancellationCheck rows, outside the inner loop, which
// stays branch-free.
inline size_t
CountMisplacedValidRows(const int32_t* offsets,
                        const TargetBitmap& validity,
                        size_t index_length,
                        const folly::CancellationToken& token) {
    using Word = TargetBitmap::data_type;
    constexpr size_t kWordBits = sizeof(Word) * 8;
    static_assert(kRowsPerCancellationCheck % kWordBits == 0);
    const auto rows = validity.size();
    const auto* words = validity.data();
    // A negative position converts to a value above any index_length.
    const auto limit = static_cast<uint32_t>(index_length);
    size_t misplaced = 0;
    for (size_t chunk = 0; chunk < rows; chunk += kRowsPerCancellationCheck) {
        storage::ThrowIfCancelled(token, "check sorted row positions");
        const auto chunk_end =
            std::min(rows, chunk + kRowsPerCancellationCheck);
        for (size_t begin = chunk; begin < chunk_end; begin += kWordBits) {
            const auto word = words[begin / kWordBits];
            const auto bits = std::min(kWordBits, chunk_end - begin);
            for (size_t bit = 0; bit < bits; ++bit) {
                const size_t valid = (word >> bit) & 1;
                const size_t outside =
                    static_cast<uint32_t>(offsets[begin + bit]) >= limit;
                misplaced += valid & outside;
            }
        }
    }
    return misplaced;
}

}  // namespace milvus::index::detail
