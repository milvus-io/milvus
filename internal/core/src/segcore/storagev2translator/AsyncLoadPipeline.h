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

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <utility>
#include <vector>

#include "common/GroupChunk.h"
#include "common/OpContext.h"
#include "folly/Executor.h"
#include "folly/coro/Task.h"
#include "milvus-storage/reader.h"
#include "pb/common.pb.h"
#include "segcore/memory_planner.h"

namespace milvus::segcore::storagev2translator {

struct AsyncLoadPipelineOptions {
    // Empty uses the process default. Explicit values must be positive bytes.
    std::optional<size_t> read_window_bytes;
    milvus::proto::common::LoadPriority load_priority{
        milvus::proto::common::LoadPriority::HIGH};
    // Empty uses the process default. A single-priority custom executor is
    // scheduled through add(); executors reporting multiple priorities must
    // implement addWithPriority(). Every custom executor must defer submitted
    // work because Folly Task does not support inline-like executors. A dummy
    // keep-alive token does not extend lifetime, so its executor must otherwise
    // outlive the returned task and all work started by it.
    // The selected submission method (add() or addWithPriority()) must accept
    // initial tasks and every continuation without rejecting work or throwing.
    // Apply backpressure before dispatch; queue-full rejection is unsupported.
    folly::Executor::KeepAlive<> executor{};
    // Empty means finalization runs on executor. Mmap callers may provide a
    // dedicated non-inline local-file executor so Arrow-to-local
    // materialization and the blocking file operations run as one scheduled
    // task. The provider is called after remote reads complete so they do not
    // keep that executor alive while waiting on storage. A returned executor
    // must satisfy the same lifetime and submission requirements as executor.
    std::function<folly::Executor::KeepAlive<>()>
        finalization_executor_provider{};
    // Cells in one window are finalized sequentially under a single lease.
    size_t finalization_scratch_bytes{0};
};

// Invoked concurrently for independent cells. request_index identifies the
// original request slot; captured state must outlive the task. Arrow buffers
// must not be retained after this callback returns.
using CellReadCallback =
    std::function<void(std::span<std::shared_ptr<arrow::RecordBatch>>,
                       const CellSpec&,
                       size_t request_index,
                       const folly::CancellationToken&)>;

// Uses shared admission and concurrent windows, draining all started work on
// failure. Callbacks run under the window lease; the first failure cancels peers.
[[nodiscard]] folly::coro::Task<void>
ReadCellsAsync(const milvus::OpContext* ctx,
               int64_t segment_id,
               std::vector<CellSpec> cells,
               std::shared_ptr<milvus_storage::api::ChunkReader> chunk_reader,
               CellReadCallback consume_cell,
               AsyncLoadPipelineOptions options = {});

// The token includes cancellation from a failed sibling window.
using AsyncCellFinalizeFunc =
    std::function<folly::coro::Task<std::unique_ptr<milvus::GroupChunk>>(
        const std::vector<std::shared_ptr<arrow::Table>>&,
        int64_t,
        const folly::CancellationToken&)>;

using AsyncCellResult =
    std::pair<milvus::cachinglayer::cid_t, std::unique_ptr<milvus::GroupChunk>>;

// Lazy coroutine: admission, storage read, and finalization start when the task
// is awaited. segment_id is required for diagnostics. The executor keep-alive
// and ctx cancellation token are captured when this function is called.
// Exceptions that propagate from setup or awaited work preserve SegcoreError
// codes; allocation and Folly failures are classified, and untyped failures
// become UnexpectedError. Executor submission exceptions in Folly's noexcept
// scheduling paths terminate the process and cannot be classified here.
[[nodiscard]] folly::coro::Task<std::vector<AsyncCellResult>>
LoadCellsAsync(const milvus::OpContext* ctx,
               int64_t segment_id,
               std::vector<CellSpec> cells,
               std::shared_ptr<milvus_storage::api::ChunkReader> chunk_reader,
               AsyncCellFinalizeFunc finalize_cell,
               AsyncLoadPipelineOptions options = {});

}  // namespace milvus::segcore::storagev2translator
