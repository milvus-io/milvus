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

#include "mmap/CellPrefetchWindow.h"

#include <algorithm>
#include <unordered_set>
#include <utility>
#include <folly/CancellationToken.h>
#include "cachinglayer/CacheSlot.h"
#include "common/PrefetchContext.h"
#include "mmap/ChunkStorage.h"
#include "segcore/storagev2translator/GroupCTMeta.h"

namespace milvus {

detail::CellPrefetchSource
ChunkStorage::MakeCellPrefetchSource(OpContext*) const {
    return {};
}

}  // namespace milvus

namespace milvus::detail {
CellPrefetchWindow::CellPrefetchWindow(CellPrefetchSource source,
                                       OpContext* ctx,
                                       PrefetchExecutor executor,
                                       int64_t count,
                                       Candidate candidate,
                                       int64_t initial_bytes)
    : source_(std::move(source)),
      ctx_(ctx),
      executor_(std::move(executor)),
      count_(count),
      candidate_(std::move(candidate)),
      initial_bytes_(std::clamp<int64_t>(initial_bytes, 1, INT64_MAX / 4)) {
}

CellPrefetchWindow::~CellPrefetchWindow() {
    if (current_.task)
        current_.task->Cancel();
    if (next_.task)
        next_.task->Cancel();
    // Detached tasks never reference ctx_; task destructors still join running
    // cache fills before source_ is destroyed.
}

CellPrefetchWindow::Batch
CellPrefetchWindow::Submit(int64_t begin, int64_t previous_cell) {
    Batch batch{begin, begin, previous_cell};
    if (executor_.StopToken().isCancellationRequested() || begin >= count_) {
        return batch;
    }
    std::vector<int64_t> cells;
    std::unordered_set<int64_t> seen;
    int64_t remaining = initial_bytes_ << level_;
    int64_t last_candidate = -1;
    // Bound planner work even when metadata reports tiny or pruned cells.
    while (batch.end < count_ && batch.end - begin < 256) {
        auto cell = candidate_(batch.end);
        // A run can straddle a byte or position boundary. Ignore the rest
        // of that run, but allow a later revisit after a different cell.
        if (cell >= 0) {
            if (cell != batch.last_cell && seen.insert(cell).second) {
                auto bytes = std::max<int64_t>(1, source_.estimate(cell));
                if (!cells.empty() && bytes > remaining)
                    break;
                cells.push_back(cell);
                remaining -= std::min(bytes, remaining);
            }
            batch.last_cell = cell;
            last_candidate = batch.end;
        }
        ++batch.end;
        if (!remaining)
            break;
    }
    if (cells.empty() && batch.end < count_) {
        // Masked positions never reach Get(). Resume when the last actual
        // candidate is consumed, skipping the already inspected suffix.
        batch.resume_at = last_candidate < 0 ? batch.end : last_candidate + 1;
    } else if (!cells.empty()) {
        auto ctx = ScopedPrefetchOpContext::MakeDetached(ctx_);
        // A started cache fill can have waiters from another request. Keep
        // cancellation_token empty so issued shared reads finish, and pass the
        // merged stop token via prefetch_stop_token so unsubmitted batches stop.
        ctx->ctx.cancellation_token = {};
        batch.task = std::make_unique<exec::BestEffortPrefetchTask>();
        batch.task->Start(executor_,
                          [ctx, read = source_.read, cells = std::move(cells)](
                              const auto& stop) {
                              if (stop.isCancellationRequested()) {
                                  return;
                              }
                              ctx->ctx.prefetch_stop_token =
                                  folly::cancellation_token_merge(
                                      ctx->ctx.prefetch_stop_token, stop);
                              read(ctx->get(), cells);
                          });
    }
    return batch;
}

void
CellPrefetchWindow::Prime(int64_t first) {
    TryPrefetch([&] { current_ = Submit(first); });
}

void
CellPrefetchWindow::Retire(Batch& batch) {
    if (batch.task) {
        batch.task->Cancel();
        if (!batch.task->IsReady())
            draining_.emplace_back(std::move(batch.task));
    }
    batch = {};
    std::erase_if(draining_, [](const auto& task) { return task->IsReady(); });
}

void
CellPrefetchWindow::Seek(int64_t position) {
    if (current_.Contains(position))
        return;
    Retire(current_);
    if (next_.Contains(position)) {
        current_ = std::exchange(next_, {});
    } else {
        Retire(next_);
    }
}

PinWrapper<Chunk*>
CellPrefetchWindow::Pin(int64_t position, int64_t cell) {
    return PinRun(position, cell, position + 1);
}

void
CellPrefetchWindow::PlanNext(int64_t begin) {
    // A failed speculative lookup must not be retried on every row.
    next_.resume_at = -1;
    TryPrefetch([&] { next_ = Submit(begin, current_.last_cell); });
}

void
CellPrefetchWindow::PlanRun(int64_t position, int64_t end) {
    Seek(position);
    if (!current_.Contains(position)) {
        current_ = Batch{position, end, pinned_cell_};
    }
    if (next_.begin < 0) {
        current_.end = std::max(current_.end, end);
        if (current_.end < count_) {
            PlanNext(current_.end);
        }
    }
}

PinWrapper<Chunk*>
CellPrefetchWindow::PinRun(int64_t position, int64_t cell, int64_t end) {
    pinned_cell_ = cell;
    PlanRun(position, end);
    bool waited = false;
    auto pin = source_.pin(ctx_, cell, &waited);
    // An unprimed first demand has no prefetch task and cannot tune the window.
    if (waited && current_.task && !current_.grew) {
        level_ = std::min(level_ + 1, 2);
        current_.grew = true;
    }
    return pin;
}

std::unique_ptr<CellPrefetchWindow>
MakeCellPrefetchWindow(const ChunkStorage& column,
                       OpContext* ctx,
                       std::optional<uint64_t> group,
                       int64_t count,
                       CellPrefetchWindow::Candidate candidate) {
    std::unique_ptr<CellPrefetchWindow> window;
    if (group && *group != 0 && count > 1) {
        TryPrefetch([&] {
            auto source = column.MakeCellPrefetchSource(ctx);
            if (!source.read)
                return;
            window = std::make_unique<CellPrefetchWindow>(
                std::move(source),
                ctx,
                PrefetchExecutor::ForRequest(
                    *group,
                    ctx ? ctx->cancellation_token : folly::CancellationToken{}),
                count,
                std::move(candidate),
                segcore::storagev2translator::GetCellTargetSizeBytes());
        });
    }
    return window;
}

}  // namespace milvus::detail
