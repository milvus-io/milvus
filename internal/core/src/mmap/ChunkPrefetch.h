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

#include <memory>
#include <utility>
#include <vector>

#include "cachinglayer/CacheSlot.h"
#include "cachinglayer/Utils.h"
#include "common/PrefetchContext.h"
#include "mmap/CellPrefetchWindow.h"

namespace milvus {

template <typename Cell>
bool
AllCacheCellsResident(const cachinglayer::CacheSlot<Cell>& slot) {
    const auto count = static_cast<cachinglayer::cid_t>(slot.num_cells());
    for (cachinglayer::cid_t id = 0; id < count; ++id) {
        if (!slot.IsCached(id)) {
            return false;
        }
    }
    return true;
}

template <typename Cell>
void
PrefetchColdChunks(cachinglayer::CacheSlot<Cell>& slot,
                   OpContext* ctx,
                   const std::vector<int64_t>& chunks,
                   bool speculative = false) {
    if (chunks.empty() ||
        (ctx && ctx->cancellation_token.isCancellationRequested())) {
        return;
    }
    using Mapping = cachinglayer::CellIdMappingMode;
    const auto mapping = slot.meta()->cell_id_mapping_mode;
    if (mapping == Mapping::ALWAYS_ZERO && slot.IsCached(0)) {
        return;
    }
    ScopedPrefetchOpContext prefetch(ctx);
    if (mapping == Mapping::IDENTICAL) {
        std::vector<int64_t> cold;
        for (auto id : chunks) {
            if (!slot.IsCached(id)) {
                cold.push_back(id);
            }
        }
        if (!cold.empty()) {
            cachinglayer::SemiInlineGet(
                slot.PinCells(prefetch.get(), cold, nullptr, speculative));
        }
    } else {
        // The translator owns custom mappings from chunks to cache cells.
        cachinglayer::SemiInlineGet(
            slot.PinCells(prefetch.get(), chunks, nullptr, speculative));
    }
}

template <typename Cell, typename Project>
detail::CellPrefetchSource
MakeSlotPrefetchSource(std::shared_ptr<cachinglayer::CacheSlot<Cell>> slot,
                       Project project) {
    return {
        [slot](int64_t id) { return slot->estimated_cell_bytes(id); },
        [slot](OpContext* ctx, const auto& ids) {
            PrefetchColdChunks(*slot, ctx, ids, /*speculative=*/true);
        },
        [slot, project = std::move(project)](
            OpContext* ctx, int64_t id, bool* waited) {
            auto ca =
                cachinglayer::SemiInlineGet(slot->PinCells(ctx, {id}, waited));
            auto* chunk = project(ca->get_cell_of(id));
            AssertInfo(chunk != nullptr, "missing chunk in loaded cell {}", id);
            return cachinglayer::PinWrapper<Chunk*>(std::move(ca), chunk);
        }};
}

}  // namespace milvus
