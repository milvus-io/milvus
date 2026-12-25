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

#include <cstdlib>
#include <cstring>
#include <exception>
#include <optional>
#include <span>

#include "folly/ScopeGuard.h"
#include "folly/coro/WithCancellation.h"
#include "common/OpContext.h"
#include "storage/EntryStreamUtils.h"
#include "storage/LoadScheduling.h"
#include "storage/LocalFileIOPool.h"
#include "storage/ThreadPools.h"

namespace milvus::index {
namespace detail {

// Families own executor switches within finalization; synchronous callbacks stay inline.
template <typename Result>
folly::coro::Task<Result>
FinishPackedLoad(PackedFinish<Result> finish,
                 IndexLoadPlan& plan,
                 const storage::LoadOptions& options,
                 bool use_async) {
    if (const auto* sync = std::get_if<PackedSyncFinish<Result>>(&finish)) {
        co_return (*sync)(plan, options);
    }
    co_return co_await std::get<PackedAsyncFinish<Result>>(finish)(
        plan, options, use_async);
}

}  // namespace detail

template <typename Result>
folly::coro::Task<Result>
RunPackedIndexLoad(PackedIndexSource& source,
                   storage::LoadOptions options,
                   PackedPlanFn make_plan,
                   std::type_identity_t<PackedFinish<Result>> finish,
                   milvus::OpContext* context) {
    options.op_ctx = context;
    const auto priority = milvus::ResolveLoadPriority(context);
    const auto operation_token =
        context ? context->cancellation_token : folly::CancellationToken{};
    const auto caller_token =
        co_await folly::coro::co_current_cancellation_token;
    const auto token =
        folly::cancellation_token_merge(operation_token, caller_token);
    const storage::LocalFileWriteContext writes{
        storage::GetLoadOrder(
            co_await folly::coro::co_current_executor, context, priority),
        storage::AsyncFileIO::GetBackend()};
    options.local_writes = writes;
    if (const auto* sync =
            std::get_if<std::shared_ptr<storage::IndexEntryReader>>(
                &source.reader)) {
        // HIGH/LOW workers read slices and release the worker while writes drain.
        auto& entry_reader = **sync;
        entry_reader.SetLoadContext(context, token);
        auto reset =
            folly::makeGuard([&] { entry_reader.SetLoadContext(nullptr, {}); });
        storage::ThrowIfCancelled(token, "plan packed index");
        auto plan = make_plan(
            entry_reader.Directory(), entry_reader.IndexMeta(), options);
        const auto files = storage::CollectIndexFileTargets(plan.entries);
        for (const auto& file : files) {
            co_await file->PrepareAsync(priority, writes, token);
        }
        const bool combined =
            plan.coalesce &&
            co_await entry_reader.TryReadContiguousAsync(plan.entries);
        const auto remaining =
            combined ? std::span<const storage::EntryLoadPlan>{}
                     : std::span<const storage::EntryLoadPlan>(plan.entries);
        for (const auto& entry : remaining) {
            storage::ThrowIfCancelled(token, "read packed index");
            const auto expected =
                entry_reader.Directory().At(entry.name).plaintext_size;
            AssertInfo(expected <= storage::EntryTargetSize(entry.target),
                       "packed entry exceeds planned destination: {}",
                       entry.name);
            auto write = [&](size_t offset,
                             const uint8_t* bytes,
                             size_t size) -> folly::coro::Task<void> {
                storage::ThrowIfCancelled(token, "read packed index");
                AssertInfo(offset <= expected && size <= expected - offset,
                           "packed entry exceeds declared size: {}",
                           entry.name);
                if (const auto* memory =
                        std::get_if<storage::MemoryEntryTarget>(
                            &entry.target)) {
                    if (size != 0) {
                        std::memcpy(memory->data + offset, bytes, size);
                    }
                } else {
                    const auto& file =
                        std::get<storage::FileEntryTarget>(entry.target);
                    AssertInfo(
                        file.offset <= file.staging->file_size &&
                            offset <= file.staging->file_size - file.offset &&
                            size <=
                                file.staging->file_size - file.offset - offset,
                        "packed file target exceeds file size: {}",
                        entry.name);
                    const auto absolute = file.offset + offset;
                    const auto full_padding =
                        (-size) & storage::FileWriterConfig::ALIGNMENT_MASK;
                    const auto padding =
                        std::min(full_padding,
                                 file.staging->file_size - absolute - size);
                    if (plan.worker_writes && padding != 0 &&
                        absolute + size != file.staging->file_size &&
                        file.staging->write_mode !=
                            storage::WriteMode::BUFFERED) {
                        // Match the async plan's per-entry alignment region.
                        // Aligned scratch avoids another bounce buffer in WriteAtAsync.
                        AssertInfo(offset <= file.bytes &&
                                       size <= file.bytes - offset &&
                                       padding <= file.bytes - offset - size &&
                                       padding <= file.staging->file_size -
                                                      absolute - size,
                                   "packed entry lacks alignment padding: {}",
                                   entry.name);
                        if (padding != full_padding) {
                            // Some plans reserve only a small EOF safety pad
                            // (FM-index), not a complete aligned block. Write
                            // the aligned prefix first, then a small EOF tail;
                            // do not retain two whole-slice bounce buffers.
                            const auto prefix =
                                size &
                                ~storage::FileWriterConfig::ALIGNMENT_MASK;
                            if (prefix != 0) {
                                co_await file.staging->WriteAtAsync(
                                    absolute, bytes, prefix);
                            }
                            std::vector<uint8_t> tail(size - prefix + padding,
                                                      0);
                            std::memcpy(
                                tail.data(), bytes + prefix, size - prefix);
                            co_await file.staging->WriteAtAsync(
                                absolute + prefix, tail.data(), tail.size());
                            co_return;
                        }
                        auto* padded = static_cast<uint8_t*>(std::aligned_alloc(
                            storage::FileWriterConfig::ALIGNMENT_BYTES,
                            size + padding));
                        if (padded == nullptr) {
                            ThrowInfo(ErrorCode::MemAllocateFailed,
                                      "cannot allocate aligned packed slice");
                        }
                        auto release =
                            folly::makeGuard([&] { std::free(padded); });
                        std::memcpy(padded, bytes, size);
                        std::memset(padded + size, 0, padding);
                        co_await file.staging->WriteAtAsync(
                            absolute, padded, size + padding);
                    } else {
                        co_await file.staging->WriteAtAsync(
                            absolute, bytes, size);
                    }
                }
            };
            if (plan.worker_writes) {
                co_await entry_reader.ReadEntryStreamAtAsync(entry.name, write);
            } else {
                size_t offset = 0;
                co_await entry_reader.ReadEntryStreamAsync(
                    entry.name,
                    [&](const uint8_t* bytes,
                        size_t size) -> folly::coro::Task<void> {
                        co_await write(offset, bytes, size);
                        offset += size;
                    });
                AssertInfo(
                    offset == expected, "short packed entry: {}", entry.name);
            }
        }
        for (const auto& file : files) {
            co_await file->FinishAsync(token);
        }
        storage::ThrowIfCancelled(token, "initialize packed index");
        auto reader = co_await detail::FinishPackedLoad<Result>(
            finish, plan, options, false);
        AssertInfo(reader != nullptr, "packed loader returned a null result");
        storage::ThrowIfCancelled(token, "publish packed index");
        plan.Commit();
        co_return reader;
    }
    auto& entry_reader =
        *std::get<std::shared_ptr<storage::AsyncIndexEntryReader>>(
            source.reader);
    storage::ThrowIfCancelled(token, "plan packed index");
    std::optional<IndexLoadPlan> plan;
    Result reader;
    std::exception_ptr failure;
    // A failed plan owns no files to clean up.
    co_await storage::RunLocalFileWriteAsync(
        [&] {
            storage::ThrowIfCancelled(token, "plan packed index");
            plan.emplace(make_plan(
                entry_reader.Directory(), entry_reader.IndexMeta(), options));
        },
        writes.order,
        writes.backend);
    try {
        storage::ThrowIfCancelled(token, "read packed index");
        // The reader drains issued reads/writes before propagating failure;
        // plan targets must remain alive until this await completes.
        if (!plan->coalesce || !(co_await entry_reader.TryReadContiguousAsync(
                                   plan->entries, writes.order, token))) {
            co_await entry_reader.ReadEntriesAsync(
                plan->entries, priority, writes, token);
        }
        storage::ThrowIfCancelled(token, "initialize packed index");
        // Each family switches only its blocking file phases; CPU conversion
        // resumes on the caller's loading executor.
        reader = co_await detail::FinishPackedLoad<Result>(
            finish, *plan, options, true);
        AssertInfo(reader != nullptr, "packed loader returned a null result");
        storage::ThrowIfCancelled(token, "publish packed index");
    } catch (...) {
        failure = std::current_exception();
    }
    // A failed result may own mappings into planned files. Destroy it before
    // removing those files; release the plan's context on the local executor.
    co_await storage::RunLocalFileWriteAsync(
        [&] {
            // Cancellation can arrive while this final local task is queued.
            if (!failure) {
                try {
                    storage::ThrowIfCancelled(token, "publish packed index");
                } catch (...) {
                    failure = std::current_exception();
                }
            }
            if (failure) {
                reader.reset();
            } else {
                plan->Commit();
            }
            plan.reset();
        },
        writes.order,
        writes.backend);
    if (failure) {
        std::rethrow_exception(failure);
    }
    co_return std::move(reader);
}

}  // namespace milvus::index
