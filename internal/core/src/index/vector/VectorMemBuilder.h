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
#include <optional>

#include "common/Types_fwd.h"
#include "index/contracts/build/IArtifactBuilder.h"
#include "index/contracts/build/VectorBuildInput.h"
#include "index/vector/KnowhereEngine.h"
#include "index/vector/VectorMemArtifact.h"
#include "knowhere/operands.h"

namespace milvus::index {

// Half-open prefix of non-empty physical rows, including the entire chunk
// crossing the threshold. A single non-empty chunk is always borrowed.
struct InterimBuildBatch {
    size_t first = 0;
    size_t end = 0;
    int64_t rows = 0;

    bool
    NeedsMerge() const {
        return end > first + 1;
    }
};

// Both cache admission and the builder must use compact (non-null) row counts.
template <typename RowsAt>
InterimBuildBatch
PlanInterimBuild(size_t count, int64_t threshold, RowsAt rows_at) {
    InterimBuildBatch batch;
    for (size_t i = 0; i < count; ++i) {
        const auto rows = rows_at(i);
        if (rows == 0) {
            continue;
        }
        if (batch.rows == 0) {
            batch.first = i;
        }
        batch.end = i + 1;
        batch.rows += rows;
        if (batch.rows >= threshold) {
            break;
        }
    }
    return batch;
}

// Complete chunked input used only by the sealed interim DataView path. The
// ordered spans form one compact physical row domain. Build borrows them
// synchronously; the separately injected ViewData callback owns the column
// pins that keep its future row pointers valid.
template <typename T>
struct InterimVectorBuildInput {
    using value_type = typename VectorBuildInput<T>::value_type;

    std::span<const std::span<const value_type>> physical_chunks;
    int64_t logical_rows{0};
    int64_t physical_rows{0};
    int64_t dim{0};
    ValidityView parent_validity;
    int64_t build_threshold{0};
};

// One-shot builder for resident knowhere families. The ordinary path takes
// an owned tensor or borrows a contiguous view for the synchronous call.
// The interim DataView overload likewise borrows a complete ordered set
// of chunk views for synchronous Build/Add; only the independently injected
// callback, which owns its column pins, remains in the resulting engine.
template <typename T>
class VectorMemBuilder final : public IArtifactBuilder<VectorBuildInput<T>> {
 public:
    VectorMemBuilder(DataType elem_type,
                     IndexType index_type,
                     MetricType metric_type,
                     IndexVersion version,
                     int64_t dim,
                     knowhere::Json build_params,
                     bool use_knowhere_build_pool = true);

    // Interim DataView indexes retain `view_data` (compact offsets) through
    // the base knowhere engine, while MRL refinement separately uses
    // `mrl_view_data_scope` (logical offsets, search-scoped pins).
    VectorMemBuilder(DataType elem_type,
                     IndexType index_type,
                     MetricType metric_type,
                     IndexVersion version,
                     int64_t dim,
                     knowhere::Json build_params,
                     knowhere::ViewDataOp view_data,
                     bool use_knowhere_build_pool = true);

    VectorMemBuilder(DataType elem_type,
                     IndexType index_type,
                     MetricType metric_type,
                     IndexVersion version,
                     int64_t dim,
                     knowhere::Json build_params,
                     std::optional<knowhere::ViewDataOp> view_data,
                     knowhere::ViewDataScopeOp mrl_view_data_scope,
                     bool use_knowhere_build_pool = true);

    ~VectorMemBuilder() override = default;

    BuilderInputSpec
    InputSpec() const override;

    bool
    TryReserveBuild(const BuildInputShape& shape) override;

    storage::ArtifactPtr
        Build(VectorBuildInput<T>&& input) &&
        override;

    std::unique_ptr<VectorMemArtifact>
    Build(const InterimVectorBuildInput<T>& input) &&;

 private:
    void
    EnsureOpen(const char* operation) const;

    KnowhereEngine engine_;
    knowhere::Json build_params_;
    DataType elem_type_{DataType::NONE};
    std::optional<int64_t> expected_rows_;
    bool sealed_{false};
    bool failed_{false};
};

}  // namespace milvus::index
