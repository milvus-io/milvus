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
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "storage/artifact/Artifact.h"
#include "avocet/inverted_index.h"
#include "storage/artifact/FileSink.h"

// Owns the completed NGRAM build. The host writer publishes its components;
// native mode, gram bounds and row-size metadata are fixed at build time.

namespace milvus::storage {
class LocalDirectory;
}

namespace milvus::index {

std::shared_ptr<storage::LocalDirectory>
CreateNgramIndexDirectory(const std::string& parent);

class NgramIndexArtifact final : public storage::Artifact {
 public:
    NgramIndexArtifact(std::shared_ptr<storage::LocalDirectory> directory,
                       std::vector<size_t> null_offsets,
                       size_t avg_row_size);

    struct NativeBuild {
        avocet::IndexBuildResult result;
        int64_t scalar_version;
        uintptr_t min_gram;
        uintptr_t max_gram;
    };
    NgramIndexArtifact(NativeBuild native,
                       std::vector<size_t> null_offsets,
                       size_t avg_row_size);

    ~NgramIndexArtifact() override;

    void
    Serialize(storage::FileSink& sink) const override;
    void
    Serialize(storage::IndexEntryWriter& writer) const override;

 private:
    // Share encoding while selecting the existing format at compile time.
    template <typename Output>
    void
    SerializeImpl(Output& sink) const;

    std::shared_ptr<storage::LocalDirectory> directory_;
    std::optional<NativeBuild> native_;
    std::vector<size_t> null_offsets_;
    size_t avg_row_size_{0};
};

}  // namespace milvus::index
