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

#include <vector>

#include "common/Types_fwd.h"
#include "storage/artifact/Artifact.h"

// One-shot builders consume a caller-materialized complete input. The input type
// describes its physical shape; scalar batches, vector tensors, and prepared
// local files do not share a forced common layout.

namespace milvus::index {

struct BuilderInputSpec {
    // Additional fields that must be materialized into the concrete Input before
    // Build. The input type defines their value channel and representation.
    std::vector<FieldId> side_inputs;

    // Disk-vector inputs stream to a raw file unless the builder opts into a
    // resident dense tensor. Variable-length inputs retain their file layout.
    bool use_memory = false;
};

// Shape of the materialized input; no payload is read during admission.
struct BuildInputShape {
    // Physical vectors before embedding-list encoding, excluding null parents.
    int64_t rows;
    int64_t dim;
    // Valid lists, including empty lists; zero for non-array input.
    int64_t embedding_list_count = 0;
    bool has_cluster_data = false;
};

// A materialized input can opt into consumption alongside its definition.
template <typename Input>
struct BuildArgument {
    using type = const Input&;
};

template <typename Input>
class IArtifactBuilder {
 public:
    virtual ~IArtifactBuilder() = default;

    // Stable for this builder's lifetime. The complete input is materialized
    // once after reading these requirements. Most builders need no side input;
    // builders with additional requirements override this default.
    virtual BuilderInputSpec
    InputSpec() const {
        return {};
    }

    // A successful reservation is retained by the builder until Build or
    // destruction. A busy device leaves the prepared input available to retry.
    virtual bool
    TryReserveBuild(const BuildInputShape& shape) {
        return true;
    }

    // Build consumes the one-shot builder. Only explicitly owned input may
    // transfer to the engine. All borrowed views are valid for this synchronous
    // call only and must not be retained by the builder or returned Artifact.
    virtual storage::ArtifactPtr
    Build(typename BuildArgument<Input>::type input) && = 0;
};

}  // namespace milvus::index
