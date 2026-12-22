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
#include <span>
#include <string>

#include "nlohmann/json.hpp"

namespace arrow::fs {
class FileSystem;
}
struct CPluginContext;

namespace milvus::storage {

namespace plugin {
class IEncryptor;
}
class RemoteOutputStream;

class VoeFileWriter {
 public:
    struct Input {
        std::string key;
        int64_t begin = 0;
        // Each fragment starts at bit zero, independent of its global begin.
        int64_t bit_count = 0;
        std::span<const uint8_t> bitmap{};
        // The span counts boundaries, including the initial zero only once.
        std::span<const int64_t> offsets{};
    };

    // Skip writing and publishing a file when there are no streams.
    // Pack adjacent fragments of each stream into one Input.
    // Each Input starts a new Cell and is split independently.
    static void
    Write(const std::shared_ptr<arrow::fs::FileSystem>& fs,
          const std::string& path,
          const CPluginContext* plugin,
          std::span<const Input> streams);

 private:
    VoeFileWriter(const std::shared_ptr<arrow::fs::FileSystem>& fs,
                  const std::string& path,
                  const CPluginContext* plugin);
    ~VoeFileWriter();

    void
    WriteEntry(const std::string& name, std::span<const uint8_t> data);
    void
    Finish();

    std::unique_ptr<RemoteOutputStream> output_;
    std::shared_ptr<plugin::IEncryptor> encryptor_;
    size_t offset_ = 0;  // Relative to the end of the V3 magic.
    nlohmann::json directory_;
    nlohmann::json ranges_ = nlohmann::json::object();
};

}  // namespace milvus::storage
