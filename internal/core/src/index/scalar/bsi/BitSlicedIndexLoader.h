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
#include <memory>
#include <optional>
#include <string_view>

#include "folly/coro/Task.h"
#include "index/Families.h"
#include "index/IndexLoadInput.h"
#include "index/IndexLoader.h"
#include "index/contracts/IIndex.h"
#include "index/contracts/query/ReaderCaps.h"
#include "storage/artifact/LoadOptions.h"

namespace milvus::index {

// Loader of the "bsi" family, registered in LoaderRegistry. It loads the
// packed V3 artifact that BitSlicedIndexArtifact<T> writes; T follows the
// field's type in the load parameters. There is no V1/V2 representation.
class BitSlicedIndexLoader final : public IndexLoader {
 public:
    static constexpr std::string_view kFamily = families::kBsi;

    // Capabilities from the load parameters alone, without I/O. Throws
    // DataTypeInvalid when they do not describe an INT8, INT16, INT32 or
    // INT64 field.
    static ReaderCaps
    DeriveCaps(const Config& index_meta);

    // Validates the load parameters, and the artifact's metadata and
    // directory against them, without reading payload. `source` must be a
    // packed source; the loader takes ownership of it.
    static folly::coro::Task<std::unique_ptr<IndexLoader>>
    Create(OpenedIndexSource source, storage::LoadOptions options);

    // Returns an index whose kernel is loaded through a cache slot. Consumes
    // the loader: a second call fails.
    IndexPtr
    Load(milvus::OpContext* context, const IndexCacheConfig& cache) override;

 private:
    BitSlicedIndexLoader(PackedIndexSource source,
                         storage::LoadOptions options,
                         DataType value_type,
                         int64_t count);

    template <typename T>
    IndexPtr
    LoadTyped(milvus::OpContext* context, const IndexCacheConfig& cache);

    // Empty once Load has moved the source into the cache slot.
    std::optional<PackedIndexSource> source_;
    storage::LoadOptions options_;
    DataType value_type_;
    // Row count the artifact's metadata declares.
    int64_t count_;
};

}  // namespace milvus::index
