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
#include <functional>
#include <memory>
#include <optional>
#include <vector>

#include <cstdint>
#include "common/PrefetchExecutor.h"
#include "exec/PrefetchTask.h"

namespace milvus {
class Chunk;
class ChunkStorage;
struct OpContext;
namespace cachinglayer {
template <typename T>
class PinWrapper;
}
}  // namespace milvus
namespace milvus::detail {
using cachinglayer::PinWrapper;

// Each callback owns the cache generation it addresses. Sparse Take results
// can consequently outlive the column that created them.
struct CellPrefetchSource {
    std::function<int64_t(int64_t)> estimate;
    std::function<void(OpContext*, const std::vector<int64_t>&)> read;
    std::function<PinWrapper<Chunk*>(OpContext*, int64_t, bool*)> pin;
};

class CellPrefetchWindow {
 public:
    using Candidate = std::function<int64_t(int64_t)>;  // negative means skip

    CellPrefetchWindow(CellPrefetchSource source,
                       OpContext* ctx,
                       PrefetchExecutor executor,
                       int64_t count,
                       Candidate candidate,
                       int64_t initial_bytes);
    ~CellPrefetchWindow();
    void
    Prime(int64_t first);
    void
    Seek(int64_t position);
    PinWrapper<Chunk*>
    Pin(int64_t position, int64_t cell);

    // Take may already know the exclusive end of a run sharing one pin.
    PinWrapper<Chunk*>
    PinRun(int64_t position, int64_t cell, int64_t end);
    void
    AdvanceRun(int64_t end) {
        // Get(i) may jump outside both planned ranges while the same cell
        // is still pinned. Rebase lookahead without acquiring a second pin.
        if (end <= current_.begin || (next_.begin >= 0 && end > next_.end)) {
            PlanRun(end - 1, end);
        } else if (next_.resume_at >= 0 && end >= next_.resume_at) {
            PlanNext(std::max(end, next_.end));
        }
    }

 private:
    struct Batch {
        int64_t begin{-1};
        int64_t end{-1};
        int64_t last_cell{-1};
        int64_t resume_at{-1};
        std::unique_ptr<exec::BestEffortPrefetchTask> task;
        bool grew{false};
        bool
        Contains(int64_t position) const {
            return begin <= position && position < end;
        }
    };
    Batch
    Submit(int64_t begin, int64_t previous_cell = -1);
    void
    PlanRun(int64_t position, int64_t end);
    void
    PlanNext(int64_t begin);
    void
    Retire(Batch& batch);

    CellPrefetchSource source_;
    OpContext* ctx_;
    PrefetchExecutor executor_;
    int64_t count_;
    Candidate candidate_;
    int64_t initial_bytes_;
    int level_{0};
    int64_t pinned_cell_{-1};
    Batch current_;
    Batch next_;
    std::vector<std::unique_ptr<exec::BestEffortPrefetchTask>> draining_;
};

std::unique_ptr<CellPrefetchWindow>
MakeCellPrefetchWindow(const ChunkStorage& column,
                       OpContext* ctx,
                       std::optional<uint64_t> group,
                       int64_t count,
                       CellPrefetchWindow::Candidate candidate);

}  // namespace milvus::detail
