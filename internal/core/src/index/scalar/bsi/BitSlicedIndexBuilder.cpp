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

#include "index/scalar/bsi/BitSlicedIndexBuilder.h"

#include <memory>
#include <utility>

#include "common/EasyAssert.h"
#include "index/Families.h"
#include "index/contracts/Registry.h"
#include "index/scalar/ScalarIndexUtils.h"
#include "index/scalar/bsi/BitSlicedIndexArtifact.h"
#include "index/scalar/bsi/BitSlicedIndexParams.h"

namespace milvus::index {

template <BitSlicedIndexValue T>
storage::ArtifactPtr
BitSlicedIndexBuilder<T>::Build(const ScalarBuildInput<T>& input) && {
    BitSlicedIndex<T> index(input);
    if (index.Count() == 0) {
        ThrowInfo(DataIsEmpty, "bit-sliced index cannot build empty input");
    }
    return std::make_unique<BitSlicedIndexArtifact<T>>(std::move(index));
}

namespace {

template <BitSlicedIndexValue T>
bool
RegisterBitSlicedIndexBuilder() {
    BuilderRegistry<ScalarBuildInput<T>>::Instance().Register(
        families::kBsi, [](const BuildParams& params) {
            // The registry has already chosen T from the input; parameters
            // that name a type must name the same one.
            const auto type = ReadBitSlicedIndexValueType(params);
            if (type.has_value() && *type != CppDataType<T>()) {
                ThrowInfo(DataTypeInvalid,
                          "bit-sliced index input of type {} does not match "
                          "the declared value type {}",
                          static_cast<int>(CppDataType<T>()),
                          static_cast<int>(*type));
            }
            return std::make_unique<BitSlicedIndexBuilder<T>>();
        });
    return true;
}

const bool kBsiBuilderRegistered = RegisterBitSlicedIndexBuilder<int8_t>() &&
                                   RegisterBitSlicedIndexBuilder<int16_t>() &&
                                   RegisterBitSlicedIndexBuilder<int32_t>() &&
                                   RegisterBitSlicedIndexBuilder<int64_t>();

}  // namespace

template class BitSlicedIndexBuilder<int8_t>;
template class BitSlicedIndexBuilder<int16_t>;
template class BitSlicedIndexBuilder<int32_t>;
template class BitSlicedIndexBuilder<int64_t>;

}  // namespace milvus::index
