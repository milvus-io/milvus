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

#include "folly/coro/Task.h"
#include "index/contracts/Registry.h"
#include "index/IndexLoadInput.h"
#include <functional>
#include <type_traits>
#include "storage/FileManager.h"

namespace milvus::index {

/** @brief Family payload decoding invoked within a legacy loading operation. */
template <typename Result>
using LegacyLoad = std::function<folly::coro::Task<Result>(
    storage::FileSource&, const storage::LoadOptions&, bool)>;
using LegacyLoadFn = LegacyLoad<IndexPtr>;

namespace detail {

using ErasedLegacyLoad = std::function<folly::coro::Task<void>(
    storage::FileSource&, const storage::LoadOptions&, bool)>;

folly::coro::Task<void>
RunLegacyLoadErased(LegacyIndexSource& source,
                    const storage::LoadOptions& fixed_options,
                    ErasedLegacyLoad load,
                    bool (*has_result)(const void*),
                    void* result_slot,
                    milvus::OpContext* context);

}  // namespace detail

/**
 * @brief Execute family decoding with a per-call legacy source context.
 * @param source Shared source and pinned transport; no concurrent use is
 * allowed.
 * @param options Fixed family configuration; copied with context for this call.
 * @param load Family payload decoder; owns its targets until I/O and cleanup
 * finish.
 * @param context Borrowed only until task completion; may be null.
 * @return A smart pointer to storage or an index after final cancellation checks.
 * @note Source context is reset on success and failure. Sync stays on the
 * caller; async orchestration uses the loading executor. Families offload
 * blocking file phases to the local-file executor.
 */
template <typename Result = IndexPtr>
folly::coro::Task<Result>
RunLegacyLoad(LegacyIndexSource& source,
              const storage::LoadOptions& options,
              std::type_identity_t<LegacyLoad<Result>> load,
              milvus::OpContext* context);

}  // namespace milvus::index

#include "index/LegacyIndexLoad-inl.h"
