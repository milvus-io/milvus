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

#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <utility>

#include "common/Types.h"
#include "knowhere/bitsetview.h"

namespace milvus::query {

// Milvus-to-Knowhere enumerable bitset adapter.
// Shares immutable ownership of the finalized Sparse TargetBitmap across NQ
// worker threads; each reader maintains its own cursor. Non-enumerable
// consumers lazily materialize one thread-safe Dense snapshot without mutating
// the shared Sparse TargetBitmap.
inline knowhere::BitsetView
MakeFilterMapView(std::shared_ptr<const TargetBitmap> bitmap) {
    AssertInfo(bitmap != nullptr, "MakeFilterMapView requires a TargetBitmap");
    bitmap->FinalizeSparse();

    struct Owner {
        explicit Owner(std::shared_ptr<const TargetBitmap> bm)
            : bitmap(std::move(bm)) {
        }

        std::shared_ptr<const TargetBitmap> bitmap;
        mutable std::once_flag dense_once;
        mutable std::optional<TargetBitmap> dense_snapshot;

        const uint8_t*
        Dense() const {
            std::call_once(dense_once, [this]() {
                dense_snapshot.emplace(bitmap->clone_dense());
            });
            return reinterpret_cast<const uint8_t*>(dense_snapshot->data());
        }
    };

    const size_t total_bits = bitmap->size();
    const size_t filtered_count = bitmap->count();
    auto owner = std::make_shared<Owner>(std::move(bitmap));
    const auto* context = owner.get();
    return knowhere::BitsetView::FromEnumerable(
        std::move(owner),
        context,
        total_bits,
        filtered_count,
        [](const void* ptr, size_t& position, int32_t* ids, size_t capacity)
            -> size_t {
            return static_cast<const Owner*>(ptr)->bitmap->ReadUnsetBatch(
                position, ids, capacity);
        },
        [](const void* ptr) -> const uint8_t* {
            return static_cast<const Owner*>(ptr)->Dense();
        });
}

}  // namespace milvus::query
