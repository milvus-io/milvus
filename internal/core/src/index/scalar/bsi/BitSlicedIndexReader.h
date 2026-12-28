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

#include <cstdint>
#include <memory>

#include "cachinglayer/CacheSlot.h"
#include "index/contracts/IIndex.h"
#include "index/contracts/query/ReaderCaps.h"
#include "index/scalar/bsi/BitSlicedIndex.h"

// The "bsi" family's IIndex and request reader over a kernel that lives in a
// cache slot.

namespace milvus::index {

// What every bit-sliced index answers: In / NotIn / Range, exactly. It cannot
// return a row's value, so value lookups stay on the raw column.
inline constexpr ReaderCaps kBitSlicedIndexCaps{.predicate = true};

// The long-lived owner of one loaded index version. `slot` holds the kernel
// as its single cell; `count` is the row count from the artifact's metadata,
// so that Metadata() and a reader's Count() need not load the kernel.
//
// CreateReader returns a reader that implements IScalarPredicateReader<T> and
// INullReader by forwarding to the kernel. The reader pins the kernel on its
// first query, or in Prefetch(), and keeps it pinned until it is destroyed.
template <BitSlicedIndexValue T>
IndexPtr
CreateBitSlicedIndex(
    std::shared_ptr<cachinglayer::CacheSlot<BitSlicedIndex<T>>> slot,
    int64_t count);

// Instantiated in BitSlicedIndexReader.cpp.
extern template IndexPtr
CreateBitSlicedIndex<int8_t>(
    std::shared_ptr<cachinglayer::CacheSlot<BitSlicedIndex<int8_t>>> slot,
    int64_t count);
extern template IndexPtr
CreateBitSlicedIndex<int16_t>(
    std::shared_ptr<cachinglayer::CacheSlot<BitSlicedIndex<int16_t>>> slot,
    int64_t count);
extern template IndexPtr
CreateBitSlicedIndex<int32_t>(
    std::shared_ptr<cachinglayer::CacheSlot<BitSlicedIndex<int32_t>>> slot,
    int64_t count);
extern template IndexPtr
CreateBitSlicedIndex<int64_t>(
    std::shared_ptr<cachinglayer::CacheSlot<BitSlicedIndex<int64_t>>> slot,
    int64_t count);

}  // namespace milvus::index
