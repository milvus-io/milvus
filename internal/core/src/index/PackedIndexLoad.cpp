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

#include "index/PackedIndexLoad.h"

#include "folly/Try.h"

#include "folly/coro/WithCancellation.h"
#include "storage/EntryStreamUtils.h"

#include "folly/coro/BlockingWait.h"
#include "common/OpContext.h"
#include "storage/LoadConfig.h"
#include "storage/LoadScheduling.h"
#include "storage/MemFileManagerImpl.h"
#include "storage/ThreadPools.h"
#include "storage/PluginLoader.h"
#include "index/Meta.h"

namespace milvus::index {
namespace {

bool
HasAvocetEngine(const storage::IndexEntryDirectory& directory,
                const nlohmann::json& metadata,
                int64_t scalar_version) {
    const auto engine = metadata.find(INVERTED_ENGINE);
    if (engine == metadata.end()) {
        if (directory.HasEntry(AVOCET_INDEX_DIRECTORY) ||
            directory.HasEntry(AVOCET_DICTIONARY) ||
            directory.HasEntry(AVOCET_POSTINGS) ||
            directory.HasEntry(AVOCET_POSITIONS)) {
            ThrowInfo(DataFormatBroken,
                      "Avocet artifact is missing its engine marker");
        }
        return false;
    }
    if (*engine != AVOCET_ENGINE ||
        scalar_version < AVOCET_MINIMUM_SCALAR_INDEX_VERSION ||
        !metadata.contains(SCALAR_INDEX_ENGINE_VERSION) ||
        !metadata.at(SCALAR_INDEX_ENGINE_VERSION).is_number_integer() ||
        metadata.at(SCALAR_INDEX_ENGINE_VERSION) != scalar_version) {
        ThrowInfo(DataFormatBroken, "packed engine or scalar version mismatch");
    }
    return true;
}

// Read only directory/metadata for family selection; the caller owns the blocking boundary.
folly::coro::Task<PackedIndexSource>
InspectPackedScalarIndex(const std::vector<std::string>& files,
                         const storage::FileManagerContext& context,
                         storage::ArtifactStorageNamespace storage_namespace,
                         bool use_async_load,
                         proto::common::LoadPriority priority,
                         folly::CancellationToken token,
                         int64_t scalar_version) {
    storage::ThrowIfCancelled(token, "inspect packed index metadata");
    AssertInfo(files.size() == 1 && context.Valid(),
               "Async scalar load requires one V3 file and a valid context");
    storage::MemFileManagerImpl manager(context);
    const bool is_index_file =
        storage_namespace == storage::ArtifactStorageNamespace::Index;
    folly::Try<std::shared_ptr<InputStream>> opened;
    if (use_async_load) {
        auto metadata_lease =
            co_await storage::AcquireMetadataLoadSlotAsync(priority, token);
        storage::ThrowIfCancelled(token, "open packed index metadata");
        opened =
            co_await folly::coro::co_awaitTry(folly::coro::co_withCancellation(
                folly::CancellationToken{},
                manager.OpenInputStreamAsync(files.front(), is_index_file)));
    } else {
        auto open = folly::via(&milvus::ThreadPools::GetExecutor(
                                   milvus::PriorityForLoad(priority)),
                               [&] {
                                   auto input = manager.OpenInputStream(
                                       files.front(), is_index_file);
                                   AssertInfo(input != nullptr,
                                              "Failed to open packed index");
                                   return input;
                               })
                        .semi();
        opened =
            co_await folly::coro::co_awaitTry(folly::coro::co_withCancellation(
                folly::CancellationToken{}, std::move(open)));
    }
    storage::ThrowIfCancelled(token, "open packed index metadata");
    auto input = std::move(opened).value();
    AssertInfo(input != nullptr, "Failed to open packed scalar index");
    co_return co_await OpenPackedIndexStream(
        std::move(input),
        context.fieldDataMeta.collection_id,
        scalar_version,
        use_async_load,
        priority,
        std::move(token));
}

}  // namespace

folly::coro::Task<PackedIndexSource>
OpenPackedIndexStream(std::shared_ptr<InputStream> input,
                      int64_t collection_id,
                      int64_t scalar_version,
                      bool use_async,
                      proto::common::LoadPriority priority,
                      folly::CancellationToken token) {
    token = folly::cancellation_token_merge(
        token, co_await folly::coro::co_current_cancellation_token);
    storage::ThrowIfCancelled(token, "open packed index stream");
    AssertInfo(input != nullptr, "packed index input is null");
    const auto pool_priority = milvus::PriorityForLoad(priority);
    if (scalar_version >= AVOCET_MINIMUM_SCALAR_INDEX_VERSION) {
        auto cipher = storage::PluginLoader::GetInstance().getCipherPlugin();
        std::shared_ptr<storage::PackedIndexFile> file;
        if (use_async) {
            file = co_await storage::PackedIndexFile::OpenAsync(
                input, collection_id, std::move(cipher), token);
        } else {
            auto open =
                folly::via(
                    &milvus::ThreadPools::GetExecutor(pool_priority),
                    [&] {
                        return storage::PackedIndexFile::Open(
                            input, collection_id, std::move(cipher), token);
                    })
                    .semi();
            file = co_await folly::coro::co_withCancellation(
                folly::CancellationToken{}, std::move(open));
        }
        if (HasAvocetEngine(
                file->Directory(), file->IndexMeta(), scalar_version))
            co_return PackedIndexSource{std::move(file)};
        // shortcut: other version-6 families reparse metadata in their existing readers;
        // share parsed metadata when those readers adopt the immutable file source.
    }
    PackedIndexSource source;
    if (use_async) {
        source.reader = std::shared_ptr<storage::AsyncIndexEntryReader>(
            co_await storage::AsyncIndexEntryReader::Open(
                std::move(input), collection_id, priority, token));
    } else {
        auto size_future =
            folly::via(&milvus::ThreadPools::GetExecutor(pool_priority), [&] {
                return input->Size();
            }).semi();
        const auto size = co_await folly::coro::co_withCancellation(
            folly::CancellationToken{}, std::move(size_future));
        source.reader = std::shared_ptr<storage::IndexEntryReader>(
            co_await storage::IndexEntryReader::OpenAsync(
                std::move(input), size, collection_id, pool_priority, token));
    }
    (void)HasAvocetEngine(
        source.Directory(), source.Metadata(), scalar_version);
    storage::ThrowIfCancelled(token, "opened packed index stream");
    co_return source;
}

PackedIndexSource
InspectPackedIndexFile(const std::vector<std::string>& files,
                       const storage::FileManagerContext& context,
                       storage::ArtifactStorageNamespace storage_namespace,
                       milvus::OpContext* op_ctx,
                       int64_t scalar_version) {
    const bool use_async = context.use_async_load.value_or(
        milvus::storage::LoadAsyncReadEnabled());
    const auto priority = milvus::ResolveLoadPriority(op_ctx);
    auto task = InspectPackedScalarIndex(
        files,
        context,
        storage_namespace,
        use_async,
        priority,
        op_ctx ? op_ctx->cancellation_token : folly::CancellationToken{},
        scalar_version);
    return use_async ? folly::coro::blockingWait(folly::coro::co_withExecutor(
                           storage::ResolveLoadExecutor({}, op_ctx, priority),
                           std::move(task)))
                     : folly::coro::blockingWait(std::move(task));
}

}  // namespace milvus::index
