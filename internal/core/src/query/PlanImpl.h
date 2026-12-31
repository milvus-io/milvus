// Copyright (C) 2019-2020 Zilliz. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied. See the License for the specific language governing permissions and limitations under the License

#pragma once

#include <map>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "Plan.h"
#include "PlanNode.h"
#include "ProjectionItem.h"
#include "common/AlignedVector.h"
#include "common/EasyAssert.h"
#include "common/Consts.h"
#include "common/Schema.h"
#include "common/Utils.h"

namespace milvus::query {

using Json = nlohmann::json;

struct ExtractedPlanInfo {
 public:
    explicit ExtractedPlanInfo(int64_t size) : involved_fields_(size) {
    }

    void
    add_involved_field(FieldId field_id) {
        auto pos = field_id.get() - START_USER_FIELDID;
        AssertInfo(0 <= pos && pos < involved_fields_.size(),
                   "invalid field id, field_id:{}, schema size:{}",
                   field_id.get(),
                   involved_fields_.size());
        involved_fields_.set(pos);
    }

 public:
    BitsetType involved_fields_;
};

struct Plan {
 public:
    explicit Plan(SchemaPtr schema) : schema_(std::move(schema)) {
    }

 public:
    SchemaPtr schema_;
    std::unique_ptr<VectorPlanNode> plan_node_;
    std::map<std::string, FieldId> tag2field_;  // PlaceholderName -> FieldId
    // Requested output fields, kept in request order for result materialization.
    // access_entries_ also includes them for external manifest checks.
    std::vector<FieldId> target_entries_;
    // Fields referenced by search execution or output. For external
    // collections this drives manifest-column checks, not data readiness.
    std::vector<FieldId> access_entries_;
    std::vector<std::string> target_dynamic_fields_;
    bool take_for_output_allowed_{true};
    // Virtual-column output items of the request. They are not listed in
    // target_entries_: the QueryNode computes $seg_id and $seg_offset from
    // its reduce record, and $distance is a column of the per-segment
    // result export.
    std::vector<ProjectionItem> projection_items_;

    bool
    OutputsDistance() const {
        for (const auto& item : projection_items_) {
            if (item.column ==
                proto::plan::VirtualColumn::VirtualColumnDistance) {
                return true;
            }
        }
        return false;
    }

    const ProjectionItem*
    FindProjectionItem(FieldId id) const {
        return query::FindProjectionItem(projection_items_, id);
    }

 public:
    std::optional<ExtractedPlanInfo> extra_info_opt_;
    // TODO: add move extra info
};

struct Placeholder {
    std::string tag_;
    // note: for embedding list search, num_of_queries_ stands for the number of vectors.
    // offsets_ records the offsets of embedding list in the flattened vector and
    // hence offsets_.size() - 1 is the number of queries in embedding list search.
    int64_t num_of_queries_;
    // TODO(SPARSE): add a dim_ field here, use the dim passed in search request
    // instead of the dim in schema, since the dim of sparse float column is
    // dynamic. This change will likely affect lots of code, thus I'll do it in
    // a separate PR, and use dim=0 for sparse float vector searches for now.

    // only one of blob_ and sparse_matrix_ should be set. blob_ is used for
    // dense vector search and sparse_matrix_ is for sparse vector search.
    aligned_vector<char> blob_;
    std::unique_ptr<knowhere::sparse::SparseRow<SparseValueType>[]>
        sparse_matrix_;
    // offsets for embedding list
    aligned_vector<size_t> offsets_;
    bool element_level_{false};

    const void*
    get_blob() const {
        if (blob_.empty()) {
            return sparse_matrix_.get();
        }
        return blob_.data();
    }

    void*
    get_blob() {
        if (blob_.empty()) {
            return sparse_matrix_.get();
        }
        return blob_.data();
    }

    const size_t*
    get_offsets() const {
        return offsets_.data();
    }

    size_t*
    get_offsets() {
        return offsets_.data();
    }
};

enum class RetrieveMode { Normal = 0, Candidates = 1 };

struct RetrievePlan {
 public:
    explicit RetrievePlan(SchemaPtr schema) : schema_(std::move(schema)) {
    }

 public:
    SchemaPtr schema_;
    std::unique_ptr<RetrievePlanNode> plan_node_;
    // Requested output fields, kept in request order for retrieve results.
    // access_entries_ also includes them for external manifest checks.
    // Virtual-column output items follow the stored fields; they have no
    // schema entry, see projection_items_.
    std::vector<FieldId> field_ids_;
    // Fields referenced by retrieve execution or output. For external
    // collections this drives manifest-column checks, not data readiness.
    std::vector<FieldId> access_entries_;
    std::vector<std::string> target_dynamic_fields_;
    bool take_for_output_allowed_{true};
    // Virtual-column output items of the request, also listed in field_ids_.
    std::vector<ProjectionItem> projection_items_;

    const ProjectionItem*
    FindProjectionItem(FieldId id) const {
        return query::FindProjectionItem(projection_items_, id);
    }

    // field_ids_ without the projection items: the IDs that name schema or
    // system fields.
    std::vector<FieldId>
    StoredFieldIds() const {
        if (projection_items_.empty()) {
            return field_ids_;
        }
        std::vector<FieldId> ids;
        ids.reserve(field_ids_.size());
        for (auto id : field_ids_) {
            if (FindProjectionItem(id) == nullptr) {
                ids.push_back(id);
            }
        }
        return ids;
    }
    // Request-local execution option, set before segment fan-out. Candidate
    // retrieval ignores the result limit and returns offsets without field data.
    // Explicit retrieval by offsets continues to use field_ids_ unchanged.
    RetrieveMode mode_{RetrieveMode::Normal};
};

using PlanPtr = std::unique_ptr<Plan>;

struct PlaceholderGroup : std::vector<Placeholder> {
    using std::vector<Placeholder>::vector;
};

}  // namespace milvus::query
