// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may not use this file
// except in compliance with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#pragma once

#include <memory>

#include "common/FieldData.h"
#include "index/contracts/Registry.h"
#include "index/contracts/build/IArtifactBuilder.h"
#include "storage/artifact/Artifact.h"

namespace arrow {
class RecordBatchReader;
}

namespace milvus::indexbuilder {

// The materializer owns prepared input until Build. Streaming builders can
// consume a borrowed batch during Add and release its source immediately.
class BuildInputMaterializer {
 public:
    virtual ~BuildInputMaterializer() = default;

    virtual const index::BuilderInputSpec&
    InputSpec() const = 0;

    virtual void
    Add(const FieldDataPtr& batch) = 0;

    // Feed missing struct rows directly without materializing synthetic ARRAY
    // batches or placeholder strings.
    virtual void
    AddMissingStructRows(int64_t rows, size_t null_documents) {
        ThrowInfo(Unsupported,
                  "materializer does not support missing struct text rows");
    }

    // Scalar materializers do not reserve vector build capacity. Vector
    // materializers delegate reservations to their selected engine.
    virtual bool
    TryReserveBuild() {
        return true;
    }

    virtual storage::ArtifactPtr
    Build() && = 0;
};

using BuildInputMaterializerPtr = std::unique_ptr<BuildInputMaterializer>;

// Consume borrowed string views before returning the prepared text input.
BuildInputMaterializerPtr
MaterializeSortedText(arrow::RecordBatchReader& reader,
                      DataType source_type,
                      bool nullable,
                      int64_t expected_rows,
                      const index::BuildParams& params);

BuildInputMaterializerPtr
MakeScalarBuildInputMaterializer(DataType source_type,
                                 DataType value_type,
                                 int64_t expected_rows,
                                 const index::IndexFamily& family,
                                 const index::BuildParams& params);

// StructElementOffsets uses int32 coordinates and Tantivy reserves INT32_MAX.
// Count logical slots, including nulls, across all batches of one segment.
void
AddNestedElementCount(size_t& count, size_t slots);

}  // namespace milvus::indexbuilder
