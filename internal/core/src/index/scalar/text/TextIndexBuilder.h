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

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "index/scalar/AvocetBuildOptions.h"
#include "common/Types.h"
#include "index/contracts/Registry.h"
#include "index/contracts/build/IArtifactBuilder.h"
#include "index/contracts/build/ScalarBuildInput.h"
#include "storage/artifact/Artifact.h"
#include "index/scalar/text/TextIndexArtifact.h"

namespace milvus::tantivy {
struct TantivyIndexWrapper;
}

namespace milvus {
struct OpContext;
}

namespace milvus::storage {
class LocalDirectory;
}

// One-shot text builder for service builds and sealed in-place builds. local_dir
// chooses file-backed versus RAM storage; native builds emit components.
// Growing input/publication belongs to index/growing/TantivyGrowingTextIndex.

namespace milvus::index {

// Family-specific build parameters, supplied at construction rather than added
// as text-only methods on the shared builder interface.
struct TextIndexBuildParams {
    // Build-service text indexes use the decimal FIELD_ID; sealed in-place and
    // RAM builds use unique_id as the Tantivy schema field name. The registry
    // parser selects the appropriate spelling.
    std::string field_name;
    DataType value_type{DataType::VARCHAR};
    std::string analyzer_name{"milvus_tokenizer"};
    std::string analyzer_params{"{}"};
    // Additional analyzer metadata supplied by the build service.
    std::string analyzer_extra_info;
    uint32_t tantivy_index_version{0};
    // Distinguishes concurrent builds sharing a directory.
    std::string unique_id;
    // Empty => native heap payloads or a legacy Tantivy RAM directory.
    // Non-empty => private staging under this parent; native payload files need
    // O_TMPFILE support and remain alive through the artifact's ownership.
    std::string local_dir;
    // Versions >= 6 select native components; the build mode is persisted.
    int64_t scalar_version{2};
    avocet::Properties avocet_options;
    std::optional<AvocetInputSpill> avocet_input_spill;
};

// Family-private streaming source for sealed in-place builds. `produce` is
// synchronous: every borrowed string_view and validity buffer only needs to
// remain valid until the matching ConsumeBatch call returns.
struct TextIndexBuildSource {
    using ConsumeBatch =
        std::function<void(const ScalarBuildBatch<std::string_view>&)>;

    size_t row_count{0};
    std::function<void(const ConsumeBatch&)> produce;
    // Borrowed for the complete synchronous Build call; null disables cancellation.
    milvus::OpContext* op_context{nullptr};
};

class TextIndexBuilder final
    : public IArtifactBuilder<ScalarBuildInput<std::string_view>> {
 public:
    explicit TextIndexBuilder(TextIndexBuildParams params);

    ~TextIndexBuilder() override;

    storage::ArtifactPtr
        Build(const ScalarBuildInput<std::string_view>& input) &&
        override;

    // Consumes borrowed values and validity synchronously; the caller may
    // advance its source cursor as soon as AddBatch returns.
    void
    AddBatch(const ScalarBuildBatch<std::string_view>& batch);

    // Append empty-array placeholder documents for null elements without
    // materializing placeholder string views or arrays.
    void
    AddNullDocuments(size_t count);

    std::unique_ptr<TextIndexArtifact>
    Finish(size_t expected_rows) &&;

    std::unique_ptr<TextIndexArtifact>
    Build(const TextIndexBuildSource& source) &&;

 private:
    std::unique_ptr<TextIndexArtifact>
    FinishArtifact();

    std::unique_ptr<TextIndexArtifact>
    BuildNative(const TextIndexBuildSource& source);

    TextIndexBuildParams params_;

    // Declared before engine_ so the writer is destroyed before its owned
    // on-disk child on constructor failure and ordinary destruction.
    std::shared_ptr<storage::LocalDirectory> directory_;

    // Writer-mode Tantivy wrapper.
    std::shared_ptr<milvus::tantivy::TantivyIndexWrapper> engine_;

    // Row offsets whose value was null. Serialized as the `INDEX_NULL_OFFSET`
    // side entry.
    std::vector<size_t> null_offsets_;

    size_t count_{0};
    bool consumed_{false};
};

std::unique_ptr<TextIndexBuilder>
CreateTextIndexBuilder(const BuildParams& params);

}  // namespace milvus::index
