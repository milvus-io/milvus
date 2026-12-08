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
#include <cstddef>
#include <memory>
#include <mutex>
#include <optional>
#include "tantivy-index-view.h"
#include <string_view>
#include <vector>
#include <variant>
#include "cachinglayer/CacheSlot.h"
#include "avocet/inverted_index.h"

#include "common/Types.h"
#include "index/SharedValidityBitmap.h"
#include "index/contracts/IIndex.h"
#include "index/contracts/query/IIndexReaderBase.h"
#include "index/contracts/query/INullReader.h"
#include "index/contracts/query/ITextMatchReader.h"

namespace milvus::tantivy {
struct TantivyIndexWrapper;
struct Tokenizer;
}  // namespace milvus::tantivy

// Text-match reader over a composed, stable engine snapshot. Construction and
// loading are separate from querying. Validity is frozen with the same
// snapshot so match results and SQL validity always share one row generation.

namespace milvus::storage {
class LocalDirectory;
}

namespace milvus::index {

struct TextIndexData {
    SharedValidityBitmap::Snapshot validity;
    cachinglayer::ResourceUsage
    CellByteSize() const;
};

/** @brief Owns one text engine, validity and its backing directory. */
struct TextIndexStorage {
    /** @brief Positioned sealed engine and analyzer prototype cloned by each request. */
    struct Native {
        std::shared_ptr<avocet::InvertedIndex<avocet::Utf8>> engine;
        std::shared_ptr<milvus::tantivy::Tokenizer> analyzer;
    };
    using Engine =
        std::variant<std::shared_ptr<milvus::tantivy::TantivyIndexWrapper>,
                     Native>;

    TextIndexStorage(std::shared_ptr<storage::LocalDirectory> directory,
                     Engine engine,
                     std::shared_ptr<const std::vector<size_t>> null_offsets,
                     int64_t count,
                     DataType value_type,
                     bool file_backed,
                     size_t payload_bytes);

    // Growing snapshots share complete words and own a private partial word.
    TextIndexStorage(std::shared_ptr<storage::LocalDirectory> directory,
                     Engine engine,
                     SharedValidityBitmap::Snapshot validity,
                     int64_t count,
                     DataType value_type,
                     bool file_backed,
                     size_t payload_bytes);

    int64_t
    MemoryUsage() const;
    cachinglayer::ResourceUsage
    CellByteSize() const;

    // Destroy the engine before the optional mmap directory owner.
    std::shared_ptr<storage::LocalDirectory> directory_;

    // Composed immutable engine snapshot. Writer locks, commit timing, and append
    // state belong to the growing owner, not this query reader.
    Engine engine_;

    SharedValidityBitmap::Snapshot validity_;

    int64_t count_{0};
    DataType value_type_{DataType::NONE};
    bool file_backed_{false};
    size_t payload_bytes_{0};
};

class TextIndexReader;

/** @brief Shares a text storage version across request readers. */
class TextIndex final : public IIndex,
                        public std::enable_shared_from_this<TextIndex> {
 public:
    TextIndex(std::shared_ptr<storage::LocalDirectory> directory,
              std::shared_ptr<milvus::tantivy::TantivyIndexWrapper> engine,
              std::shared_ptr<const std::vector<size_t>> null_offsets,
              int64_t count,
              DataType value_type,
              bool file_backed,
              size_t payload_bytes);

    // Growing snapshots share complete words and own a private partial word.
    TextIndex(std::shared_ptr<storage::LocalDirectory> directory,
              std::shared_ptr<milvus::tantivy::TantivyIndexWrapper> engine,
              SharedValidityBitmap::Snapshot validity,
              int64_t count,
              DataType value_type,
              bool file_backed,
              size_t payload_bytes);

    explicit TextIndex(std::shared_ptr<const TextIndexStorage> storage,
                       Domain domain = Domain::Row);
    TextIndex(
        std::shared_ptr<cachinglayer::CacheSlot<TextIndexStorage>> slot,
        IndexMetadata metadata,
        std::shared_ptr<cachinglayer::CacheSlot<TextIndexData>> data_slot = {});

    // Sealed reader and validity have independent cache lifetimes.
    TextIndex(std::shared_ptr<milvus::tantivy::TantivyIndexWrapper> reader,
              std::shared_ptr<cachinglayer::CacheSlot<TextIndexData>> data_slot,
              IndexMetadata metadata);

    IndexMetadata
    Metadata() const override;
    IIndexReaderBasePtr
    CreateReader(milvus::OpContext* op_ctx) const override;
    void
    CancelWarmup() const override;

 private:
    friend class TextIndexReader;
    friend struct LoaderTestAccess;
    std::shared_ptr<const TextIndexStorage>
    PinStorage(milvus::OpContext* op_ctx) const;
    std::shared_ptr<const SharedValidityBitmap::Snapshot>
    PinValidity(
        milvus::OpContext* op_ctx,
        const std::shared_ptr<const TextIndexStorage>& initialized) const;
    struct CachedStorage {
        std::shared_ptr<cachinglayer::CacheSlot<TextIndexStorage>> slot;
        IndexMetadata metadata;
        std::shared_ptr<cachinglayer::CacheSlot<TextIndexData>> data_slot;
    };
    struct CachedTantivy {
        std::shared_ptr<milvus::tantivy::TantivyIndexWrapper> reader;
        std::shared_ptr<cachinglayer::CacheSlot<TextIndexData>> data_slot;
        IndexMetadata metadata;
    };
    std::variant<std::shared_ptr<const TextIndexStorage>,
                 CachedStorage,
                 CachedTantivy>
        storage_;
    const Domain domain_;
};

/** @brief Binds one request; calls on the same reader must be serialized. */
class TextIndexReader final : public IIndexReaderBase,
                              public ITextMatchReader,
                              public INullReader {
 public:
    // Constructed by TextIndexLoader::Create or by consuming a completed
    // TextIndexArtifact. The constructor accepts ready state rather than
    // building or loading it.
    TextIndexReader(
        std::shared_ptr<storage::LocalDirectory> directory,
        std::shared_ptr<milvus::tantivy::TantivyIndexWrapper> engine,
        std::shared_ptr<const std::vector<size_t>> null_offsets,
        int64_t count,
        DataType value_type,
        bool file_backed,
        size_t payload_bytes);

    // Growing snapshots share complete words and own a private partial word.
    TextIndexReader(
        std::shared_ptr<storage::LocalDirectory> directory,
        std::shared_ptr<milvus::tantivy::TantivyIndexWrapper> engine,
        SharedValidityBitmap::Snapshot validity,
        int64_t count,
        DataType value_type,
        bool file_backed,
        size_t payload_bytes);

    ~TextIndexReader() override;

    TextIndexReader(const TextIndexReader&) = delete;
    TextIndexReader&
    operator=(const TextIndexReader&) = delete;

    // ---- IIndexReaderBase ----------------------------------------

    void
    Prefetch() const override;

    ReaderCaps
    Caps() const override;

    Domain
    CoordDomain() const override;

    int64_t
    Count() const override;

    DataType
    ValueType() const override;

    // ---- Resource accounting -----------------------------------------------

    // ---- ITextMatchReader ----------------------------------------

    TargetBitmap
    MatchQuery(std::string_view query,
               uint32_t min_should_match) const override;

    TargetBitmap
    PhraseMatchQuery(std::string_view query, uint32_t slop) const override;

    TargetBitmap
    FuzzyMatchQuery(std::string_view query,
                    uint32_t max_edit_distance) const override;

    // ---- INullReader ---------------------------------------------

    TargetBitmap
    IsNull() const override;

    TargetBitmap
    IsNotNull() const override;

    std::shared_ptr<const SharedValidityBitmap::Snapshot>
    Validity() const;

 private:
    friend class TextIndex;
    TextIndexReader(std::shared_ptr<const TextIndex> index,
                    milvus::OpContext* op_ctx);

    std::shared_ptr<const TextIndex> index_;
    milvus::OpContext* const op_ctx_;
    mutable std::once_flag view_once_;
    mutable std::once_flag tantivy_count_once_;
    mutable std::shared_ptr<const SharedValidityBitmap::Snapshot> validity_;
    mutable std::optional<tantivy::TantivyIndexView> tantivy_view_;
    mutable std::unique_ptr<avocet::InvertedIndexView<avocet::Utf8>>
        native_view_;
    mutable std::unique_ptr<milvus::tantivy::Tokenizer> native_analyzer_;

    const SharedValidityBitmap::Snapshot&
    GetValidity() const;

    // Bind the reader only for text queries and validate the validity row domain.
    tantivy::TantivyIndexView&
    GetTantivyView() const;

    TargetBitmap
    ExecuteNative(const avocet::Query<avocet::Utf8>& query,
                  size_t count,
                  avocet::ResultMode mode = avocet::ResultMode::Union) const;
};

}  // namespace milvus::index
