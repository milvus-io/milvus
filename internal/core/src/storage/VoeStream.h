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
#include <span>
#include <string>
#include <unordered_map>
#include <vector>

#include "folly/CancellationToken.h"
#include "folly/coro/Task.h"
#include "storage/VoeFileReader.h"

namespace arrow::fs {
class FileSystem;
}

namespace milvus::storage {

// The directory is immutable after all files have been added. Each file
// owns its entry metadata for as long as any stream references it.
class VoeDirectory {
 public:
    void
    AddFile(const std::shared_ptr<arrow::fs::FileSystem>& fs,
            const std::string& path,
            int64_t collection_id = 0,
            const OpContext* ctx = nullptr);

    // Cells retain the factory and may call it concurrently after this directory
    // is gone. Own the captures and reopen the same immutable file on every call.
    void
    AddFile(VoeFileReader::OpenInput open,
            int64_t collection_id = 0,
            const OpContext* ctx = nullptr);

    bool
    Contains(const std::string& name) const;

    int64_t
    MemoryUsage() const;

 private:
    friend class VoeStream;
    void
    AddRanges(const std::shared_ptr<VoeFileReader>& file,
              const std::string& bytes,
              const folly::CancellationToken& token);

    struct Range {
        int64_t begin;
        int64_t end;
        size_t entry_index;
    };
    struct File {
        std::shared_ptr<const VoeFileReader> reader;
        std::unordered_map<std::string, std::vector<Range>> ranges;
    };
    std::vector<File> files_;
};

class VoeStream {
 public:
    // Consumes only already-open file metadata. A missing stream returns
    // nullopt. A partially covered stream is a malformed directory.
    // For N parent positions, expected_size counts N validity bits or N + 1
    // offset boundaries. An empty array domain still has one boundary.
    static std::optional<VoeStream>
    Open(const VoeDirectory& directory,
         const std::string& stream,
         int64_t expected_size);

    struct Cell {
        int64_t begin;
        int64_t end;
        std::shared_ptr<const VoeFileReader> file;
        size_t entry_index;
        size_t file_index;  // Identifies the manifest path in fallback logs.

        // The Cell's reader owns this entry.
        const EntryMeta&
        Entry() const&;
        const EntryMeta&
        Entry() const&& = delete;

        std::string
        Read(const OpContext* ctx = nullptr) const;

        // The task retains the reader and borrows ctx until completion.
        folly::coro::Task<std::string>
        ReadAsync(const OpContext* ctx) const;
    };

    // Keep the stream alive while using the span. Copy a Cell to retain it.
    std::span<const Cell>
    Cells() const& {
        return cells_;
    }
    std::span<const Cell>
    Cells() const&& = delete;

    // For offsets, position is a boundary index. The two boundaries of row i
    // are at i and i + 1 and can belong to different Cells or files.
    size_t
    CellIndex(int64_t position) const;

 private:
    VoeStream(const std::string& stream, int64_t size, std::vector<Cell> cells);

    int64_t size_;
    std::vector<Cell> cells_;
};

}  // namespace milvus::storage
