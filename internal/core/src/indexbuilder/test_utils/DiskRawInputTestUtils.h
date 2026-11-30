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

#include <filesystem>
#include <memory>
#include <stdexcept>
#include <string>
#include <utility>

#include "index/vector/VectorTypeUtils.h"
#include "indexbuilder/VectorDiskBuildMaterializer.h"

namespace milvus::indexbuilder::test {

// The engine borrows its input files during Build. Copy them to the fixture's
// directory so the test can inspect exactly what the materializer handed off.
template <typename T>
class CaptureDiskRawInput final
    : public index::IArtifactBuilder<index::PreparedVectorBuildFiles<T>> {
 public:
    explicit CaptureDiskRawInput(std::string path) : path_(std::move(path)) {
    }

    storage::ArtifactPtr
        Build(const index::PreparedVectorBuildFiles<T>& input) &&
        override {
        std::filesystem::copy_file(input.raw_path, path_);
        if (input.validity_path) {
            std::filesystem::copy_file(*input.validity_path, path_ + ".valid");
        }
        return nullptr;
    }

 private:
    std::string path_;
};

inline VectorDiskBuildMaterializer
CaptureDiskInput(const std::string& directory,
                 DataType type,
                 int64_t dim,
                 int64_t rows,
                 bool nullable = false) {
    static constexpr char family[] = "test_capture_disk_raw_input";
    auto register_builder = []<typename T>() {
        static const bool registered = [] {
            index::BuilderRegistry<
                index::PreparedVectorBuildFiles<T>>::Instance()
                .Register(family, [](const index::BuildParams& params) {
                    return std::make_unique<CaptureDiskRawInput<T>>(
                        params.at("capture_path").get<std::string>());
                });
            return true;
        }();
        static_cast<void>(registered);
    };
    index::DispatchPhysicalVectorDataType(type, register_builder, [] {
        throw std::invalid_argument("unsupported disk input test type");
    });
    return {directory,
            type,
            type,
            dim,
            nullable,
            false,
            rows,
            family,
            {{"capture_path", directory + "/captured.raw"}}};
}

}  // namespace milvus::indexbuilder::test
