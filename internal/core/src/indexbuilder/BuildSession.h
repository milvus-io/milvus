// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may not use this file
// except in compliance with the License. You may obtain a copy of the License
// at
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
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <variant>
#include <vector>

#include "common/Types_fwd.h"
#include "common/OpContext.h"
#include "index/contracts/Registry.h"
#include "storage/FileManager.h"
#include "storage/artifact/Artifact.h"
#include "storage/artifact/ArtifactStats.h"
#include "storage/artifact/FileSink.h"

namespace arrow {
class RecordBatchReader;
}

namespace milvus::indexbuilder {

class BuildInputMaterializer;

// Native projection of the field schema needed by build orchestration.
// Protobuf/default-value interpretation remains inside BuildSession.
struct BuildFieldSpec {
    // TODO: Replace these flat types with TypeSchema when recursive schema
    // integration reaches build orchestration.
    DataType field_type{DataType::NONE};
    DataType element_type{DataType::NONE};
    bool nullable{false};
    // VECTOR_ARRAY elements may be null; element-level vector indexes then
    // carry element-domain validity.
    bool element_nullable{false};
    size_t estimated_missing_row_bytes{1};
};

struct V1BinlogBuildSource {
    std::vector<std::string> files;
};

struct StorageV2BuildSource {
    std::vector<std::vector<std::string>> files;
};

struct ManifestBuildSource {
    std::string manifest_path;
};

using BuildSource = std::
    variant<V1BinlogBuildSource, StorageV2BuildSource, ManifestBuildSource>;

struct BuildOutputSpec {
    storage::Generation generation{storage::Generation::V1V2};
    storage::ArtifactStorageNamespace storage_namespace{
        storage::ArtifactStorageNamespace::Index};

    // Required for V3 and unused for V1/V2. Publication owns remote naming.
    std::string packed_file_name;
};

// Native request assembled by the C-ABI adapter.
// The source shape and output transport are explicit; neither is inferred from
// a family or engine version here.
struct BuildRequest {
    index::IndexFamily family;
    index::BuildParams params;

    // Actual value type indexed by the selected builder, independent of the
    // source transport. A JSON column cast to DOUBLE uses DOUBLE; an
    // ARRAY<INT64> field uses INT64.
    DataType value_type{DataType::NONE};
    FieldId field_id;

    // Binlog files, column groups, or a manifest only describe how source
    // field data is transported; they do not determine value_type.
    BuildSource source{V1BinlogBuildSource{}};

    // Final logical row count for the field. A source holds only the rows
    // written with the field, so rows written before the field was added form
    // an absent leading prefix. The session derives that prefix as
    // expected_rows minus the rows it actually decodes, and fills it with the
    // schema default when present, otherwise null for a nullable field; a
    // non-nullable field without a default is rejected. Disk-vector sources
    // stream once without a prefix; only after successful exhaustion, a short
    // source is replayed into fresh staging after the prefix. A changed row
    // count between passes is an error. Decoding more than expected_rows rows
    // is an error, and a listed source file that cannot be read or decoded
    // fails the build instead of becoming missing rows.
    int64_t expected_rows{0};
    // Positive only when DataCoord delegates the nullable vector row check.
    int64_t min_effective_rows{0};
    // Initial payload capacity in bytes for nullable dense and vector-array input.
    int64_t field_size{0};
    int64_t read_batch_bytes{0};

    // Borrowed parent for family-owned build staging. The session injects it
    // into normalized builder parameters but never removes it.
    std::string staging_parent;
    BuildOutputSpec output;

    // Authoritative JSON root for this request. Empty denotes the document
    // root; any path aliases already present in params must match it.
    std::string json_path;

    // Ordered final vector row-stat logs (MCLV), already resolved from V1 metadata or V3
    // manifest by the worker. These are never engine JSON parameters.
    std::vector<std::string> vector_cluster_log_files;

    // Expected segment cluster_group_id to verify against the MCLV footer when > 0.
    int64_t expected_cluster_group_id{0};
};

// Explicit Artifact-or-SkippedEmpty outcome of a build, not an artifact base
// abstraction. SkippedEmpty means the build produced no Artifact.
class BuildProduct {
 public:
    enum class Kind {
        Artifact,
        SkippedEmpty,
    };

    static BuildProduct
    FromArtifact(storage::ArtifactPtr artifact);

    static BuildProduct
    SkippedEmpty();

    BuildProduct(BuildProduct&&) noexcept = default;
    BuildProduct&
    operator=(BuildProduct&&) noexcept = default;

    BuildProduct(const BuildProduct&) = delete;
    BuildProduct&
    operator=(const BuildProduct&) = delete;

    bool
    IsSkippedEmpty() const {
        return kind_ == Kind::SkippedEmpty;
    }

    const storage::Artifact&
    GetArtifact() const;

 private:
    BuildProduct(Kind kind, storage::ArtifactPtr artifact)
        : kind_(kind), artifact_(std::move(artifact)) {
    }

    Kind kind_;
    storage::ArtifactPtr artifact_;
};

// One source-backed build lifecycle: materialize a complete input, invoke the
// selected typed builder once, retain the outcome, and publish it.
class BuildSession final {
 public:
    BuildSession(BuildRequest request,
                 storage::FileManagerContext file_manager_context);

    ~BuildSession();

    BuildSession(const BuildSession&) = delete;
    BuildSession&
    operator=(const BuildSession&) = delete;

    BuildSession(BuildSession&&) = delete;
    BuildSession&
    operator=(BuildSession&&) = delete;

    // Build exactly once. A failed build poisons the session; a successful
    // build retains its outcome until the session is destroyed.
    void
    BuildFromSource();

    // Completes decoding before requesting build admission.
    void
    LoadData();

    // Consumes sorted strings synchronously. Build owns the decoded values.
    void
    LoadTextData(arrow::RecordBatchReader& reader);

    // False retains the prepared input for retry; success belongs to Build.
    bool
    TryReserveBuild();

    void
    Build();

    // Publish the retained outcome. Artifact writes may upload incrementally;
    // Finish finalizes publication. A failure leaves the outcome available for
    // another Publish attempt; SkippedEmpty returns empty file stats.
    storage::ArtifactStats
    Publish() const;

 private:
    enum class State {
        Ready,
        Loaded,
        Artifact,
        SkippedEmpty,
        Failed,
    };

    std::unique_ptr<BuildInputMaterializer>
    Materialize();

    void
    NormalizeAndValidateRequest();

    void
    ValidateInputSpec(const index::BuilderInputSpec& spec) const;

    template <typename Materializer>
    bool
    ReadDenseInput(Materializer& materializer);

    BuildRequest req_;
    storage::FileManagerContext file_manager_context_;
    BuildFieldSpec field_spec_;
    milvus::OpContext build_context_;
    std::unique_ptr<BuildInputMaterializer> materializer_;
    std::optional<BuildProduct> product_;
    State state_{State::Ready};
};

}  // namespace milvus::indexbuilder
