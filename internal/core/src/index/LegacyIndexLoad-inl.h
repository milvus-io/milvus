// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#pragma once

#include <utility>

#include "common/OpContext.h"

namespace milvus::index {

template <typename Result>
folly::coro::Task<Result>
RunLegacyLoad(LegacyIndexSource& source,
              const storage::LoadOptions& fixed_options,
              std::type_identity_t<LegacyLoad<Result>> load,
              milvus::OpContext* context) {
    Result reader;
    detail::ErasedLegacyLoad erased_load =
        [&reader, load = std::move(load)](
            storage::FileSource& file_source,
            const storage::LoadOptions& opts,
            bool use_async) -> folly::coro::Task<void> {
        reader = co_await load(file_source, opts, use_async);
    };
    auto has_result = [](const void* slot) -> bool {
        return *static_cast<const Result*>(slot) != nullptr;
    };
    co_await detail::RunLegacyLoadErased(source,
                                         fixed_options,
                                         std::move(erased_load),
                                         has_result,
                                         &reader,
                                         context);
    co_return std::move(reader);
}

}  // namespace milvus::index
