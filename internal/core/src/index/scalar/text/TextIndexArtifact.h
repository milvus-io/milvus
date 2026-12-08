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
#include <memory>
#include <optional>

#include "avocet/inverted_index.h"
#include <string>
#include <string_view>
#include <vector>

#include "common/Types.h"
#include "storage/artifact/Artifact.h"
#include "storage/artifact/FileSink.h"

namespace milvus::tantivy {
struct TantivyIndexWrapper;
}

namespace milvus::storage {
class LocalDirectory;
}

// Artifact produced by TextIndexBuilder::Build. Legacy persisted mode streams
// Tantivy files; native mode streams Avocet components through the V3 writer.
// The sealed Tantivy RAM mode supports consuming conversion but cannot export.

namespace milvus::index {

size_t
TextIndexRamPayloadBytes(milvus::tantivy::TantivyIndexWrapper& engine);

std::shared_ptr<storage::LocalDirectory>
CreateTextIndexDirectory(const std::string& parent, std::string_view unique_id);

size_t
TextIndexDirectoryBytes(const storage::LocalDirectory& directory);

struct TextIndexStorage;

class TextIndexArtifact final : public storage::Artifact {
 public:
    TextIndexArtifact(
        std::shared_ptr<storage::LocalDirectory> directory,
        std::shared_ptr<milvus::tantivy::TantivyIndexWrapper> engine,
        std::vector<size_t> null_offsets,
        int64_t count,
        DataType value_type,
        bool reader_file_backed,
        size_t payload_bytes);

    // Native components remain owned until consumed. Analyzer identity is
    // persisted by Milvus; Avocet receives only analyzed terms and positions.
    struct NativeBuild {
        avocet::IndexBuildResult result;
        int64_t scalar_version;
        std::string analyzer_name;
        std::string analyzer_params;
        std::string analyzer_extra_info;
    };
    TextIndexArtifact(NativeBuild native,
                      std::vector<size_t> null_offsets,
                      int64_t count,
                      DataType value_type);

    ~TextIndexArtifact() override;

    void
    Serialize(storage::FileSink& sink) const override;
    void
    Serialize(storage::IndexEntryWriter& writer) const override;

    /** @brief Transfer a completed engine and null state into a storage cache cell.
     * Native dictionaries retain their build buffers, charged to memory. No
     * serialization or index-file I/O. After conversion starts, failure may consume
     * the artifact; callers must not assume they can retry or serialize it again.
     */
    std::unique_ptr<TextIndexStorage>
    IntoStorage() &&;

    /** @brief Write native components to an owned local V3 file and open storage.
     * config.local_directory is the parent for a unique owned directory;
     * config.backing selects cache memory versus mmap, not the built format.
     * The returned storage charges the source file separately from engine caches.
     * Failure before storage construction preserves the artifact for retry.
     */
    std::unique_ptr<TextIndexStorage>
    MaterializeLocalStorage(avocet::LoadConfig config,
                            milvus::OpContext* context) &&;

 private:
    void
    SerializeNative(storage::IndexEntryWriter& writer,
                    milvus::OpContext* context) const;

    // Share encoding while selecting the existing format at compile time.
    template <typename Output>
    void
    SerializeImpl(Output& sink) const;

    // Declared before engine_ so the engine is destroyed before its backing
    // directory when this artifact is the last owner.
    std::shared_ptr<storage::LocalDirectory> directory_;
    std::shared_ptr<milvus::tantivy::TantivyIndexWrapper> engine_;
    std::optional<NativeBuild> native_;
    std::vector<size_t> null_offsets_;
    int64_t count_{0};
    DataType value_type_{DataType::NONE};
    // Whether the consumed reader needs the transferred directory owner.
    // RAM artifacts have no directory and transfer only their engine.
    bool reader_file_backed_{false};
    // Managed Tantivy payload bytes. File-backed payload is charged to the
    // file tier; RAM-directory payload is charged to the memory tier.
    size_t payload_bytes_{0};
};

}  // namespace milvus::index
