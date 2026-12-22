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
#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <unordered_map>
#include <vector>

#include "folly/CancellationToken.h"
#include "nlohmann/json.hpp"

namespace arrow::fs {
class FileSystem;
}
struct CPluginContext;

namespace milvus::storage {

class IndexEntryReader;
class IndexEntryWriter;

// One writer per physical file. The supplied V3 writer must outlive it.
// A write or Finish failure makes this file ineligible for publication.
class VoeFileWriter {
 public:
    struct Input {
        std::string key;
        int64_t positions;
        const uint8_t* bitmap;
        const int64_t* offsets;
        int64_t begin = 0;
    };

    static void
    Write(const std::shared_ptr<arrow::fs::FileSystem>& fs,
          const std::string& path,
          const CPluginContext* plugin,
          std::span<const Input> streams);

    explicit VoeFileWriter(IndexEntryWriter& writer) : writer_(&writer) {
    }
    VoeFileWriter(const VoeFileWriter&) = delete;
    VoeFileWriter&
    operator=(const VoeFileWriter&) = delete;

    // Returns the next logical position only after writing the complete Cell.
    int64_t
    WriteCell(const std::string& stream,
              const std::string& entry,
              int64_t begin,
              int64_t positions,
              std::span<const uint8_t> data);
    void
    Finish();

 private:
    IndexEntryWriter* writer_;
    nlohmann::json ranges_ = nlohmann::json::object();
};

// One immutable group directory. Entry names belong to the V3 readers.
class VoeDirectory {
 public:
    void
    AddFile(std::shared_ptr<IndexEntryReader> file);

    bool
    Contains(const std::string& name) const {
        return ranges_.contains(name);
    }

    int64_t
    MemoryUsage() const;

 private:
    friend class VoeStream;
    struct Range {
        int64_t begin;
        int64_t end;
        size_t file;
        const std::string* entry;
    };
    std::vector<std::shared_ptr<IndexEntryReader>> files_;
    std::unordered_map<std::string, std::vector<Range>> ranges_;
};

class VoeStream {
 public:
    // Depth starts at zero for each named field, including Struct children.
    static std::string
    Key(int64_t field_id, size_t depth, bool offsets);

    static std::string
    JsonKey(int64_t field_id, const std::string& column, bool offsets);

    // Consumes only already-open file metadata. A missing stream returns
    // nullopt. A partially covered stream is a malformed directory.
    static std::optional<VoeStream>
    Open(const VoeDirectory& directory,
         const std::string& stream,
         int64_t expected_size);

    // The consumer borrows one verified entry and receives [begin,end)
    // relative to it. Discard partial results if a later Cell fails.
    using CellConsumer = std::function<void(
        std::span<const uint8_t> data, int64_t begin, int64_t end)>;

    void
    ReadCells(int64_t begin, int64_t end, const CellConsumer& consume) const;

    // The boundaries for parent positions [begin,end) include offsets[end].
    void
    ReadOffsets(int64_t begin, int64_t end, const CellConsumer& consume) const;

    struct Cell {
        int64_t begin;
        int64_t end;
        std::shared_ptr<IndexEntryReader> file;
        std::string entry;
        size_t file_index;

        void
        Read(std::vector<uint8_t>& bytes,
             folly::CancellationToken token = {}) const;
    };

    std::span<const Cell>
    Cells() const {
        return cells_;
    }

    size_t
    CellIndex(int64_t position) const;

 private:
    VoeStream(int64_t size, std::vector<Cell> cells);

    int64_t size_;
    std::vector<Cell> cells_;
};

}  // namespace milvus::storage
