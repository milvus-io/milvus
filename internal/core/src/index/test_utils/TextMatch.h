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
#include <string_view>

#include "index/contracts/query/IIndexReaderBase.h"
#include "index/contracts/query/ITextMatchReader.h"

namespace milvus::index::test {

// Run a one-shot query over the whole test index.
inline TargetBitmap
TextHits(const ITextMatchReader& reader,
         std::string_view text,
         TextQueryKind kind = TextQueryKind::Match,
         uint32_t parameter = 1) {
    const auto count = dynamic_cast<const IIndexReaderBase&>(reader).Count();
    return reader.Prepare(kind, text, parameter)
        ->Match({count, count})
        .value()
        .hits;
}

}  // namespace milvus::index::test
