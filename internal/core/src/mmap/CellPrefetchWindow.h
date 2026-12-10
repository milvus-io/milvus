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

 private:
    struct Batch {
        int64_t begin{-1};
        int64_t end{-1};
        std::unique_ptr<exec::BestEffortPrefetchTask> task;
        bool grew{false};
        bool
        Contains(int64_t position) const {
            return begin <= position && position < end;
        }
    };
    Batch
    Submit(int64_t begin);
    void
    Retire(Batch& batch);

    CellPrefetchSource source_;
    OpContext* ctx_;
    PrefetchExecutor executor_;
    int64_t count_;
    Candidate candidate_;
    int64_t initial_bytes_;
    int level_{0};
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
