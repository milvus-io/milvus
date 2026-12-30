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

#include "index/IndexLoader.h"
#include "index/contracts/Registry.h"
#include "common/OpContext.h"
#include "folly/ScopeGuard.h"
#include "folly/coro/BlockingWait.h"
#include "folly/coro/WithCancellation.h"
#include "storage/LoadConfig.h"
#include "storage/LoadContext.h"
#include "storage/LoadScheduling.h"
#include "storage/EntryStreamUtils.h"
#include "storage/MemFileManagerImpl.h"
#include "storage/ThreadPools.h"

namespace milvus::index {
namespace {

// Bind/reset retained source context; async packed reads take context per operation.
void
SetSourceContext(OpenedIndexSource& source,
                 const OpContext* context,
                 folly::CancellationToken token) {
    if (auto* legacy = std::get_if<LegacyIndexSource>(&source)) {
        AssertInfo(legacy->source != nullptr, "Null legacy source");
        if (auto* remote =
                dynamic_cast<storage::V1RemoteSource*>(legacy->source.get())) {
            remote->SetLoadContext(
                cachinglayer::LoadAdmissionController::ResolvePriority(
                    context, LoadSchedulingPriority::High),
                std::move(token),
                context ? context->sequence_id : 0);
        }
    } else {
        auto& packed = std::get<PackedIndexSource>(source);
        std::visit(
            [&](auto& reader) {
                AssertInfo(reader != nullptr, "Null packed source");
                if constexpr (std::is_same_v<
                                  std::decay_t<decltype(reader)>,
                                  std::shared_ptr<storage::IndexEntryReader>>) {
                    reader->SetLoadContext(context, std::move(token));
                }
            },
            packed.reader);
    }
}

// Open storage metadata or retain an existing source; family decoding happens later.
folly::coro::Task<OpenedIndexSource>
OpenIndexSource(const IndexLoadRequest& request,
                storage::LoadContext& operation) {
    const auto& token = operation.ctx.cancellation_token;
    storage::ThrowIfCancelled(token, "open index source");
    if (const auto* source = std::get_if<OpenedIndexSource>(&request.source)) {
        // Context binding belongs to the complete loader-creation scope below.
        auto result = *source;
        co_return result;
    }
    const auto& files = std::get<IndexFiles>(request.source);
    const bool use_async = files.context.use_async_load.value_or(
        milvus::storage::LoadAsyncReadEnabled());
    if (const auto* legacy =
            std::get_if<LegacyIndexStorageConfig>(&files.storage_config)) {
        // The source retains only token/priority, never this temporary context.
        // Include inherited cancellation even during its synchronous constructor.
        auto open_options = request.options;
        open_options.op_ctx = &operation.ctx;
        std::shared_ptr<storage::FileSource> source;
        source = co_await folly::coro::co_withCancellation(
            token,
            storage::V1RemoteSource::OpenAsync(files.context,
                                               files.paths,
                                               open_options,
                                               legacy->storage_namespace,
                                               legacy->layout,
                                               use_async));
        storage::ThrowIfCancelled(token, "opened legacy source");

        co_return OpenedIndexSource{
            LegacyIndexSource{std::move(source), use_async}};
    }
    AssertInfo(files.paths.size() == 1,
               "Packed scalar index requires one file");
    const auto priority = milvus::ResolveLoadPriority(&operation.ctx);
    storage::MemFileManagerImpl manager(files.context);
    const auto storage_namespace =
        std::get<PackedIndexStorageConfig>(files.storage_config)
            .storage_namespace;
    const bool is_index_file =
        storage_namespace == storage::ArtifactStorageNamespace::Index;
    if (use_async) {
        // Stream opening must drain before manager/input owners leave this frame.
        auto metadata_lease = co_await storage::AcquireMetadataLoadSlotAsync(
            *operation.ctx.runtime_load_priority, token);
        storage::ThrowIfCancelled(token, "open packed index");
        auto opened =
            co_await folly::coro::co_awaitTry(folly::coro::co_withCancellation(
                folly::CancellationToken{},
                manager.OpenInputStreamAsync(files.paths.front(),
                                             is_index_file)));
        storage::ThrowIfCancelled(token, "open packed index");
        auto input = std::move(opened).value();
        metadata_lease.Release();
        auto source = co_await storage::AsyncIndexEntryReader::Open(
            std::move(input),
            files.context.fieldDataMeta.collection_id,
            priority,
            token);
        co_return OpenedIndexSource{
            PackedIndexSource{std::shared_ptr<storage::AsyncIndexEntryReader>(
                std::move(source))}};
    }
    const auto pool_priority = milvus::PriorityForLoad(priority);
    auto open =
        folly::via(
            storage::BindLoadWorker(pool_priority,
                                    *operation.ctx.runtime_load_priority,
                                    operation.ctx.sequence_id),
            [&] {
                storage::ThrowIfCancelled(token, "open packed index");
                auto input =
                    manager.OpenInputStream(files.paths.front(), is_index_file);
                AssertInfo(input != nullptr, "Failed to open packed index");
                auto size = input->Size();
                return std::pair{std::move(input), size};
            })
            .semi();
    auto [input, size] = co_await folly::coro::co_withCancellation(
        folly::CancellationToken{}, std::move(open));
    storage::ThrowIfCancelled(token, "open packed index");
    auto source = co_await storage::IndexEntryReader::OpenAsync(
        std::move(input),
        size,
        files.context.fieldDataMeta.collection_id,
        *operation.ctx.runtime_load_priority,
        token,
        operation.ctx.sequence_id);

    co_return OpenedIndexSource{PackedIndexSource{
        std::shared_ptr<storage::IndexEntryReader>(std::move(source))}};
}

// Open the requested source and create prepared family load state. Source
// context is detached before the returned loader escapes this function.
folly::coro::Task<std::unique_ptr<IndexLoader>>
CreateIndexLoader(const LoaderEntry& loader_entry, IndexLoadRequest request) {
    AssertInfo(loader_entry.create != nullptr,
               "Index family has no loader factory");
    storage::LoadContext operation(
        request.options.op_ctx,
        proto::common::LoadPriority::HIGH,
        co_await folly::coro::co_current_cancellation_token);
    const auto& token = operation.ctx.cancellation_token;
    auto source = co_await OpenIndexSource(request, operation);
    SetSourceContext(source, request.options.op_ctx, token);
    // Detach the retained source even if family validation throws.
    auto detach =
        folly::makeGuard([&] { SetSourceContext(source, nullptr, {}); });
    // Family state may outlive this call; only inherited cancellation crosses
    // into construction, never the borrowed OpContext pointer.
    request.options.op_ctx = nullptr;
    storage::ThrowIfCancelled(token, "create index loader");
    // Keep this shared source copy alive so the guard can detach the context
    // after the family moves its copy into the loader.
    auto loader = co_await folly::coro::co_withCancellation(
        token, loader_entry.create(source, std::move(request.options)));
    AssertInfo(loader != nullptr, "Index factory returned null loader");
    storage::ThrowIfCancelled(token, "created index loader");
    co_return loader;
}

}  // namespace

IndexPtr
LoaderEntry::Load(IndexLoadRequest request) const {
    bool use_async;
    if (auto* files = std::get_if<IndexFiles>(&request.source)) {
        use_async = files->context.use_async_load.value_or(
            milvus::storage::LoadAsyncReadEnabled());
        // Executor selection and storage opening must use the same snapshot.
        files->context.use_async_load = use_async;
    } else {
        const auto& opened_source = std::get<OpenedIndexSource>(request.source);
        const auto* legacy = std::get_if<LegacyIndexSource>(&opened_source);
        use_async =
            legacy ? legacy->use_async
                   : std::holds_alternative<
                         std::shared_ptr<storage::AsyncIndexEntryReader>>(
                         std::get<PackedIndexSource>(opened_source).reader);
    }
    auto* context = request.options.op_ctx;
    auto cache = std::move(request.cache);
    auto prepare = CreateIndexLoader(*this, std::move(request));
    auto loader = use_async
                      ? folly::coro::blockingWait(folly::coro::co_withExecutor(
                            storage::ResolveLoadExecutor({}, context),
                            std::move(prepare)))
                      : folly::coro::blockingWait(std::move(prepare));
    // Synchronous warmup must not block the executor that loads its cells.
    return loader->Load(context, cache);
}

}  // namespace milvus::index
