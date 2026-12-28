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

#include "index/contracts/build/IArtifactBuilder.h"
#include "index/contracts/build/ScalarBuildInput.h"
#include "index/scalar/bsi/BitSlicedIndex.h"
#include "storage/artifact/Artifact.h"

// Builder of the "bsi" family: turns the rows of one INT8, INT16, INT32 or
// INT64 field into a BitSlicedIndexArtifact<T>. Registered in
// BuilderRegistry<ScalarBuildInput<T>> for those four types.

namespace milvus::index {

template <BitSlicedIndexValue T>
class BitSlicedIndexBuilder final
    : public IArtifactBuilder<ScalarBuildInput<T>> {
 public:
    // Throws DataIsEmpty when the input has no rows, as the sort and bitmap
    // builders do.
    storage::ArtifactPtr
        Build(const ScalarBuildInput<T>& input) &&
        override;
};

}  // namespace milvus::index
