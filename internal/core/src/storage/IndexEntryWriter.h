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
#include <optional>
#include <cstdint>
#include <functional>
#include <string>
#include <unordered_set>
#include <vector>

#include "common/EasyAssert.h"
#include "nlohmann/json.hpp"

namespace milvus {
class OutputStream;
}

namespace milvus::storage {

constexpr char MILVUS_V3_MAGIC[] = "MVSIDXV3";
constexpr size_t MILVUS_V3_MAGIC_SIZE = 8;
constexpr size_t MILVUS_V3_FOOTER_SIZE = 32;
constexpr uint16_t MILVUS_V3_FORMAT_VERSION = 3;
constexpr char MILVUS_V3_META_ENTRY_NAME[] = "__meta__";

struct DirectoryEntry {
    std::string name;
    // Offset within the Data Region (i.e., bytes after the 8-byte magic header).
    // To get the absolute file position, add MILVUS_V3_MAGIC_SIZE.
    uint64_t offset;
    uint64_t size;
    uint32_t crc32;
};

struct SliceMeta {
    // Offset within the Data Region (i.e., bytes after the 8-byte magic header).
    // To get the absolute file position, add MILVUS_V3_MAGIC_SIZE.
    uint64_t offset;
    uint64_t size;
};

class IndexEntryWriter {
 public:
    virtual ~IndexEntryWriter() = default;
    virtual void
    WriteEntry(const std::string& name, const void* data, size_t size) = 0;
    virtual void
    WriteEntry(const std::string& name, int fd, size_t size) = 0;
    // Produce one contiguous entry synchronously. The borrowed stream's Tell()
    // is entry-relative; do not close or retain it. The writer owns CRC/layout.
    // After a producer or output failure, discard the writer and its output.
    virtual void
    WriteEntryStream(
        const std::string& name,
        const std::function<void(milvus::OutputStream&)>& produce) {
        ThrowInfo(Unsupported, "index writer does not support entry producers");
    }
    template <typename T>
    void
    PutMeta(const std::string& key, T&& value) {
        AssertInfo(!meta_json_.contains(key), "Duplicate meta key: {}", key);
        meta_json_[key] = std::forward<T>(value);
    }

    // Report the concrete writer mode, not global plugin availability.
    virtual std::optional<bool>
    IsEncrypted() const {
        return std::nullopt;
    }

    virtual void
    Finish() = 0;
    virtual size_t
    GetTotalBytesWritten() const = 0;

    IndexEntryWriter(const IndexEntryWriter&) = delete;
    IndexEntryWriter&
    operator=(const IndexEntryWriter&) = delete;

 protected:
    IndexEntryWriter() : meta_json_(nlohmann::json::object()) {
    }

    void
    CheckDuplicateName(const std::string& name) {
        auto [it, inserted] = written_names_.insert(name);
        AssertInfo(inserted, "Duplicate entry name: {}", name);
    }

    std::unordered_set<std::string> written_names_;
    nlohmann::json meta_json_;
};

}  // namespace milvus::storage
