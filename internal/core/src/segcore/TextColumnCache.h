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

#include <arrow/filesystem/filesystem.h>
#include <google/protobuf/repeated_ptr_field.h>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/OpContext.h"
#include "milvus-storage/common/lrucache.h"
#include "milvus-storage/properties.h"
#include "milvus-storage/lob_column/lob_column_reader.h"
#include "milvus-storage/lob_column/lob_column_manager.h"

namespace milvus::segcore {

inline constexpr size_t kTextLobIndexBuildBatchSize = 1024;

inline milvus_storage::lob_column::EncodedRef
MakeTextLobEncodedRef(const void* data, size_t size) {
    return {static_cast<const uint8_t*>(data), size};
}

// Empty and inline TEXT values have no backing LOB file.
std::optional<std::string>
TextLobFileId(std::string_view encoded);

struct TextColumnCacheConfig {
    size_t max_file_readers = 64;  // Maximum number of cached file readers
};

using TextLobReaderFactory = std::function<
    arrow::Result<std::unique_ptr<milvus_storage::lob_column::LobColumnReader>>(
        std::shared_ptr<arrow::fs::FileSystem>,
        const milvus_storage::lob_column::LobColumnConfig&)>;

// Native LobColumnReader supports concurrent reads and retains in-flight resources.
struct CachedTextLobReader {
    explicit CachedTextLobReader(
        std::shared_ptr<milvus_storage::lob_column::LobColumnReader> reader)
        : reader(std::move(reader)) {
    }

    std::shared_ptr<milvus_storage::lob_column::LobColumnReader> reader;
};

// Owns all payload buffers; validity is separate from empty TEXT values.
struct TextReadBatch {
    milvus_storage::lob_column::LobBatchViews payload;
    std::vector<uint8_t> validity;
};

// TextColumnCache provides caching for TEXT column reading
//
// Caches open LobColumnReader instances (FileReaderCache):
//   - Always enabled
//   - Avoids repeated file open/close overhead
//   - Leverages reader's internal caching
//
// Thread safety: All methods are thread-safe
class TextColumnCache {
 public:
    explicit TextColumnCache(
        const TextColumnCacheConfig& config = TextColumnCacheConfig());
    TextColumnCache(const TextColumnCacheConfig& config,
                    TextLobReaderFactory reader_factory);
    ~TextColumnCache();

    // Non-copyable, non-movable
    TextColumnCache(const TextColumnCache&) = delete;
    TextColumnCache&
    operator=(const TextColumnCache&) = delete;
    TextColumnCache(TextColumnCache&&) = delete;
    TextColumnCache&
    operator=(TextColumnCache&&) = delete;

    std::shared_ptr<void>
    PinFiles(OpContext& ctx,
             const std::string& local_root,
             const std::string& lob_base_path,
             std::shared_ptr<arrow::fs::FileSystem> fs,
             const std::shared_ptr<const milvus_storage::api::Properties>&
                 properties,
             std::unordered_set<std::string> file_ids);

    // Get or create a LobColumnReader for the given lob_base_path
    //
    // Parameters:
    //   - lob_base_path: Base path for LOB files (e.g., {partition}/lobs/{field_id})
    //   - fs: Arrow filesystem to use
    //   - properties: Properties for the reader
    //
    // Returns: Shared pointer to the cached reader holder.
    std::shared_ptr<CachedTextLobReader>
    GetOrCreateReader(
        const std::string& lob_base_path,
        std::shared_ptr<arrow::fs::FileSystem> fs,
        const std::shared_ptr<const milvus_storage::api::Properties>&
            properties);

    // Consumes/copies encoded references before returning. The future retains
    // its reader and output, not this cache or caller buffers; returned LOB
    // views retain their immutable Arrow buffers until the consumer releases
    // them. Deferred work must be driven by the caller (via an executor or
    // SemiInlineGet).
    folly::SemiFuture<milvus_storage::lob_column::LobBatchViews>
    ReadBatchViewsAsync(
        const std::string& lob_base_path,
        std::shared_ptr<arrow::fs::FileSystem> fs,
        const std::shared_ptr<const milvus_storage::api::Properties>&
            properties,
        const std::vector<milvus_storage::lob_column::EncodedRef>&
            encoded_refs);

    std::vector<std::string>
    ReadBatch(const std::string& lob_base_path,
              std::shared_ptr<arrow::fs::FileSystem> fs,
              const std::shared_ptr<const milvus_storage::api::Properties>&
                  properties,
              const std::vector<milvus_storage::lob_column::EncodedRef>&
                  encoded_refs);

    // Read multiple texts directly into destination (zero-copy optimization)
    // Parameters:
    //   - lob_base_path: Base path for LOB files
    //   - fs: Arrow filesystem
    //   - properties: Properties for the reader
    //   - encoded_refs: Vector of encoded references with sizes
    //   - dst: Destination to write decoded texts (must be pre-sized to encoded_refs.size())
    void
    ReadBatchInto(
        const std::string& lob_base_path,
        std::shared_ptr<arrow::fs::FileSystem> fs,
        const std::shared_ptr<const milvus_storage::api::Properties>&
            properties,
        const std::vector<milvus_storage::lob_column::EncodedRef>& encoded_refs,
        google::protobuf::RepeatedPtrField<std::string>* dst);

    void
    Clear();

 private:
    struct PinRegistry;
    std::shared_ptr<PinRegistry> pins_;

    std::shared_ptr<CachedTextLobReader>
    ReaderForBatch(
        const std::string& path,
        const std::shared_ptr<arrow::fs::FileSystem>& fs,
        const std::shared_ptr<const milvus_storage::api::Properties>&
            properties,
        const std::vector<milvus_storage::lob_column::EncodedRef>& refs);

    TextColumnCacheConfig config_;
    TextLobReaderFactory reader_factory_;

    // Key: lob_base_path
    // Value: shared LobColumnReader; no cache lock is held across I/O.
    mutable std::mutex reader_cache_mutex_;
    milvus_storage::LRUCache<std::string, std::shared_ptr<CachedTextLobReader>>
        reader_cache_;

    mutable std::atomic<size_t> file_cache_hits_{0};
    mutable std::atomic<size_t> file_cache_misses_{0};
};

TextColumnCache&
GetGlobalTextColumnCache();

}  // namespace milvus::segcore
