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

#include <array>
#include <string>
#include <string_view>

#include "common/JsonCastType.h"
#include "common/Types_fwd.h"
#include "index/Families.h"
#include "index/contracts/Registry.h"

namespace milvus::storage {
class FileSource;
}

namespace milvus::index {

struct IndexTypeAdapterRequest {
    std::string index_type;
    DataType field_type{DataType::NONE};
    DataType element_type{DataType::NONE};
    // The version supplied by the existing build/load boundary. Zero preserves
    // knowhere's established default-version behavior.
    IndexVersion index_engine_version{0};
    Config params = Config::object();
    // Authoritative schema/boundary value. Any nested aliases already present
    // in params must agree before the adapter writes canonical runtime keys.
    bool is_nested{false};
    bool is_text_match{false};
};

struct AdaptedIndexType {
    IndexFamily family;
    DataType value_type{DataType::NONE};
    Config params = Config::object();

    // The outer scalar type controls the established V3 file name. HYBRID
    // keeps HYBRID here even though ResolveLoadFamily returns its concrete
    // bitmap/inverted/sort/marisa family.
    ScalarIndexType artifact_type{ScalarIndexType::NONE};
};

AdaptedIndexType
AdaptIndexType(const IndexTypeAdapterRequest& request);

// Normalized build-contract keys Milvus writes for its own build families
// (AdaptIndexType and the build session). None of them is an engine
// parameter: knowhere forwards undeclared keys to vanilla FAISS, which rejects
// unknown ones, so a builder removes them before handing its params to an
// index engine.
inline constexpr std::array<std::string_view, 7> kNormalizedBuildContractKeys{
    "field_type",
    "value_type",
    "array_element_type",
    "nested",
    "is_nested",
    "local_dir",
    "nullable"};

inline void
EraseNormalizedBuildContract(Config& params) {
    for (const auto key : kNormalizedBuildContractKeys) {
        params.erase(std::string(key));
    }
}

// The cast a JSON index with this persisted index type and cast runs with.
// AdaptIndexType writes it to JSON_CAST_TYPE; segment index registration must
// use it instead of the persisted cast so that the registered cast, family and
// value type describe the same reader.
JsonCastType
RuntimeJsonCastType(const std::string& index_type,
                    const JsonCastType& persisted_cast);

// Resolve the legacy HYBRID selector without opening an index. For V1/V2 this
// reads only the existing one-byte `index_type` entry; for V3 it reads the
// existing typed `index_type` meta value already parsed by FileSource.
//
// A HYBRID artifact can legitimately carry NO selector at all: 3.0.0 routed a
// struct-array sub-field HYBRID index through the plain sort factory, so the
// physical file is a standalone `milvus_packed_stlsort_index.v3` whose meta
// lacks `index_type`, while collection metadata still says HYBRID (issue
// #52620). `load_params` optionally supplies the load config so the physical
// family can be recovered from the packed file name -- the authoritative
// discriminator, since the writer picked that name from the physical type. With
// no usable file name the resolution falls back to the physical families' own
// meta keys.
IndexFamily
ResolvePackedLoadFamily(const IndexFamily& requested_family,
                        const nlohmann::json& metadata,
                        const Config& load_params = Config::object());

IndexFamily
ResolveLoadFamily(const IndexFamily& requested_family,
                  storage::FileSource& source,
                  const Config& load_params = Config::object());

// Async selector inspection retains the same family validation as sync loads.
folly::coro::Task<IndexFamily>
ResolveLoadFamilyAsync(const IndexFamily& requested_family,
                       storage::FileSource& source,
                       const Config& load_params,
                       bool use_async = true);

IndexFamily
FamilyFromScalarIndexType(ScalarIndexType type);

std::string
PackedScalarIndexFileName(ScalarIndexType type);

}  // namespace milvus::index
