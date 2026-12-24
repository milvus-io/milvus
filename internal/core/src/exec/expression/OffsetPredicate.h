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
#include <exception>
#include <memory>
#include <mutex>
#include <optional>

#include "common/BitsetView.h"
#include "exec/QueryContext.h"
#include "expr/ITypeExpr.h"

namespace milvus::exec {

// Lives in the query context until the synchronous vector search has joined its tasks.
class OffsetPredicate {
 public:
    static constexpr int32_t kDefaultSampleRows = kDefaultInFilterSampleRows;

    OffsetPredicate(expr::TypedExprPtr predicate, QueryContext* query);
    ~OffsetPredicate();

    const CandidateEvaluatorView&
    view() const {
        return view_;
    }

    void
    SetEstimatedFilterRatio(float ratio) noexcept {
        view_.estimated_filter_ratio = ratio;
    }

    // Verifies that every leaf in the predicate tree can evaluate random row
    // offsets on this sealed segment (either via raw column chunks or a
    // scalar index exposing IScalarValueReader / INullReader).
    bool
    IsAdmissibleForExplicitInFilter() const;

    // Validates AST + ExprExecPath admissibility for auto in-filtering
    // (pure metadata/index-selection check, zero row I/O and zero cold vector
    // index pin) and caches the validated worker for subsequent sampling.
    bool
    PrepareForAutoSampling() const;

    // Evaluates segment filter ratio via stratified uniform sampling (bounding
    // unloaded multi-chunk cold columns to at most 2 chunks). Non-positive
    // requested_rows defaults to kDefaultSampleRows.
    std::optional<double>
    SampleFilterRatio(int32_t requested_rows = kDefaultSampleRows) const;

    void
    RethrowIfFailed() const;

 private:
    struct Worker;
    std::unique_ptr<Worker>
    BuildValidatedWorker(bool require_heavy_scan) const;
    void
    CaptureFailure() const noexcept;

    expr::TypedExprPtr predicate_;
    QueryContext* query_;
    CandidateEvaluatorView view_;
    mutable std::mutex mutex_;
    mutable std::unique_ptr<Worker> prebuilt_worker_;
    mutable std::exception_ptr failure_;
};

}  // namespace milvus::exec
