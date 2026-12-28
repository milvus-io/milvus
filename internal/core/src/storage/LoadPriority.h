// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#pragma once

#include <array>
#include <compare>
#include <cstddef>
#include <cstdint>
#include <optional>
#include "cachinglayer/LoadAdmissionController.h"
#include "common/LoadSchedulingPriority.h"
#include "common/OpContext.h"
#include "pb/common.pb.h"

namespace milvus {

// Only High and Low can come from a configured or wire priority.
inline constexpr LoadSchedulingPriority
ToLoadSchedulingPriority(
    proto::common::LoadPriority configured_priority) noexcept {
    return configured_priority == proto::common::LoadPriority::HIGH
               ? LoadSchedulingPriority::High
               : LoadSchedulingPriority::Low;
}

// Two-class readers service Urgent as High.
inline proto::common::LoadPriority
ResolveLoadPriority(const OpContext* ctx) noexcept {
    const auto priority =
        cachinglayer::LoadAdmissionController::ResolvePriority(ctx);
    return priority == LoadSchedulingPriority::Low
               ? proto::common::LoadPriority::LOW
               : proto::common::LoadPriority::HIGH;
}

}  // namespace milvus

namespace milvus::storage {

struct LoadSchedulingKey {
    LoadSchedulingPriority priority{LoadSchedulingPriority::High};
    uint64_t sequence{0};

    // Inherit a matching binding or start from the caller's own sequence.
    LoadSchedulingKey
    ForLoad(const OpContext* parent,
            std::optional<proto::common::LoadPriority> configured) const;

    auto
    operator<=>(const LoadSchedulingKey&) const = default;
};

LoadSchedulingKey
CurrentLoadSchedulingKey();

// Queue and byte admission use independent rounds. Only granted work spends quota.
class LoadPriorityRound {
 public:
    template <typename Ready>
    size_t
    Select(Ready ready) const noexcept {
        for (size_t i = 0; i < weights.size(); ++i) {
            auto index = (next_ + i) % weights.size();
            if (ready(index)) {
                return index;
            }
        }
        return weights.size();
    }

    void
    Consume(size_t index) noexcept {
        if (next_ != index) {
            next_ = index;
            left_ = weights[index];
        }
        if (--left_ == 0) {
            next_ = (next_ + 1) % weights.size();
            left_ = weights[next_];
        }
    }

 private:
    // Index by the shared enum, starting each round at Urgent.
    static_assert(static_cast<size_t>(LoadSchedulingPriority::High) == 0);
    static_assert(static_cast<size_t>(LoadSchedulingPriority::Low) == 1);
    static_assert(static_cast<size_t>(LoadSchedulingPriority::Urgent) == 2);
    static constexpr std::array<size_t, 3> weights{8, 1, 32};
    size_t next_{static_cast<size_t>(LoadSchedulingPriority::Urgent)};
    size_t left_{weights[next_]};
};

}  // namespace milvus::storage
