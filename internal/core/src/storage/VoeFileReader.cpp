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

#include "storage/VoeFileReader.h"

#include <algorithm>
#include <cstring>
#include <folly/OperationCancelled.h>
#include <folly/coro/BlockingWait.h>
#include <folly/coro/WithCancellation.h>
#include <folly/memory/UninitializedMemoryHacks.h>
#include <limits>
#include <span>
#include <tuple>
#include <utility>
#include <variant>
#include <vector>

#include "cachinglayer/LoadAdmissionController.h"
#include "common/EasyAssert.h"
#include "common/OpContext.h"
#include "common/Utils.h"
#include "storage/Crc32cUtil.h"
#include "storage/EntryStreamUtils.h"
#include "storage/LoadConfig.h"
#include "storage/LoadScheduling.h"
#include "storage/PluginLoader.h"
#include "storage/ThreadPools.h"
#include "storage/VoeFormat.h"

namespace milvus::storage {

// Estimate wire bytes, parsed metadata and JSON scratch as in LegacyIndexFileIO.
static size_t
MetadataScratchBytes(size_t bytes) {
    return SaturatingAdd(SaturatingMultiply(bytes, size_t{32}), size_t{4096});
}

static folly::coro::Task<cachinglayer::LoadAdmissionLease>
AcquireVoeLoadAsync(size_t bytes,
                    const OpContext* ctx,
                    const folly::CancellationToken& token) {
    auto& budget = cachinglayer::LoadAdmissionController::GetInstance();
    try {
        co_return co_await budget.AcquireAsync({bytes, 1},
                                               budget.ResolvePriority(ctx),
                                               token,
                                               ctx ? ctx->sequence_id : 0);
    } catch (const folly::OperationCancelled&) {
        ThrowInfo(ErrorCode::FollyCancel, "VOE load admission cancelled");
    }
}

VoeFileReader::VoeFileReader(OpenInput open, int64_t collection_id)
    : open_(std::move(open)),
      collection_id_(collection_id),
      async_(LoadAsyncReadEnabled()) {
}

folly::Executor::KeepAlive<>
VoeFileReader::LoadExecutor(const OpContext* ctx) const {
    folly::Executor::KeepAlive<> executor;
    if (!async_) {
        auto& pool =
            ThreadPools::GetExecutor(PriorityForLoad(ResolveLoadPriority(ctx)));
        executor = folly::getKeepAliveToken(&pool);
    }
    return ResolveLoadExecutor(std::move(executor), ctx);
}

folly::coro::Task<void>
VoeFileReader::ReadExactly(milvus::InputStream& input,
                           size_t offset,
                           void* data,
                           size_t bytes,
                           const folly::CancellationToken& token) const {
    if (async_) {
        co_await ReadInputStreamExactlyAsync(
            input, offset, static_cast<uint8_t*>(data), bytes, token);
        co_return;
    }
    ThrowIfCancelled(token, "VOE read");
    const auto n = input.ReadAt(data, offset, bytes);
    ThrowIfCancelled(token, "VOE read");
    if (n != bytes) {
        ThrowInfo(ErrorCode::FileReadFailed,
                  "Short VOE read at {}: expected {}, got {}",
                  offset,
                  bytes,
                  n);
    }
}

void
VoeFileReader::Open(const OpContext* ctx,
                    folly::FunctionRef<void(std::string&&)> consume) {
    folly::coro::blockingWait(folly::coro::co_withExecutor(
        LoadExecutor(ctx), OpenAsync(ctx, consume)));
}

folly::coro::Task<void>
VoeFileReader::OpenAsync(const OpContext* ctx,
                         folly::FunctionRef<void(std::string&&)> consume) {
    const auto token =
        ctx ? ctx->cancellation_token : folly::CancellationToken{};
    std::shared_ptr<milvus::InputStream> input;
    {
        // ReadEntry acquires its own slot, so release this one first.
        auto slot = co_await AcquireMetadataLoadSlotAsync(
            cachinglayer::LoadAdmissionController::ResolvePriority(ctx), token);
        ThrowIfCancelled(token, "VOE open");
        input = co_await open_(async_);
        AssertInfo(input, "Missing VOE input stream");
        const auto size = input->Size();
        if (size < MILVUS_V3_MAGIC_SIZE + MILVUS_V3_FOOTER_SIZE ||
            size > std::numeric_limits<int64_t>::max()) {
            ThrowInfo(ErrorCode::DataFormatBroken, "Invalid VOE file size");
        }
        char magic[MILVUS_V3_MAGIC_SIZE];
        co_await ReadExactly(*input, 0, magic, sizeof(magic), token);
        if (std::memcmp(magic, MILVUS_V3_MAGIC, sizeof(magic)) != 0) {
            ThrowInfo(ErrorCode::DataFormatBroken, "Invalid VOE file magic");
        }
        std::vector<uint8_t> tail(std::min(size, kIndexEntryTailReadBytes));
        co_await ReadExactly(
            *input, size - tail.size(), tail.data(), tail.size(), token);
        const auto directory_bytes = IndexEntryDirectorySize(
            std::span(tail).last(MILVUS_V3_FOOTER_SIZE), size);
        const auto needed = directory_bytes + MILVUS_V3_FOOTER_SIZE;
        if (needed > tail.size()) {
            // Replace the initial lease before growing the buffer, even with one slot.
            slot.Release();
            slot = co_await AcquireVoeLoadAsync(
                MetadataScratchBytes(needed), ctx, token);
            ThrowIfCancelled(token, "VOE directory");
            const auto missing = needed - tail.size();
            tail.insert(tail.begin(), missing, 0);
            co_await ReadExactly(
                *input, size - needed, tail.data(), missing, token);
        }
        std::tie(directory_, encryption_) = ParseIndexEntryDirectory(
            std::span(tail).subspan(tail.size() - needed, directory_bytes),
            size);
    }
    if (encryption_) {
        cipher_ = PluginLoader::GetInstance().getCipherPlugin();
        if (!cipher_) {
            ThrowInfo(ErrorCode::ConfigInvalid, "Missing VOE cipher plugin");
        }
    }
    co_await ReadEntry(directory_.At(MILVUS_V3_META_ENTRY_NAME),
                       ctx,
                       consume,
                       std::move(input));
}

size_t
VoeFileReader::MemoryUsage() const {
    const auto& entries = directory_.Entries();
    size_t bytes = sizeof(*this) + entries.capacity() * sizeof(EntryMeta);
    if (encryption_) {
        bytes += encryption_->edek.size();
    }
    for (const auto& entry : entries) {
        bytes += entry.name.size();
        if (const auto* encrypted =
                std::get_if<EncryptedEntrySource>(&entry.source)) {
            bytes +=
                encrypted->slices.capacity() * sizeof(EncryptedSliceSource);
        }
    }
    return bytes;
}

folly::coro::Task<std::string>
VoeFileReader::ReadCellAsync(size_t index, const OpContext* ctx) const {
    const auto& entries = directory_.Entries();
    AssertInfo(index < entries.size() && IsVoeDataEntry(entries[index].name),
               "Invalid VOE data entry index {}",
               index);
    std::string bytes;
    auto consume = [&](auto&& data) { bytes = std::move(data); };
    co_await folly::coro::co_withExecutor(
        LoadExecutor(ctx), ReadEntry(entries[index], ctx, consume));
    co_return bytes;
}

folly::coro::Task<void>
VoeFileReader::ReadEntry(const EntryMeta& entry,
                         const OpContext* ctx,
                         folly::FunctionRef<void(std::string&&)> consume,
                         std::shared_ptr<milvus::InputStream> input) const {
    const auto* encrypted = std::get_if<EncryptedEntrySource>(&entry.source);
    const bool single_slice = encrypted && encrypted->slices.size() == 1;
    size_t scratch = 0;
    size_t ciphertext_bytes = 0;
    if (encrypted) {
        size_t previous_end = 0;
        for (const auto& slice : encrypted->slices) {
            if (slice.remote_offset < previous_end ||
                slice.plaintext_bytes > kVoeSliceBytes) {
                ThrowInfo(ErrorCode::DataFormatBroken,
                          "Invalid encrypted VOE slice range or size");
            }
            previous_end = slice.remote_offset + slice.remote_bytes;
            ciphertext_bytes += slice.remote_bytes;
            // Decrypt materializes the full slice even if original_size
            // understates it. V3 ciphertext includes IV and tag bytes.
            const auto decrypted =
                std::max(slice.remote_bytes, slice.plaintext_bytes);
            scratch =
                std::max(scratch, SaturatingAdd(slice.remote_bytes, decrypted));
        }
    }
    // A single decrypted slice is the output. Only multiple slices need a copy.
    auto transient =
        single_slice ? scratch : SaturatingAdd(entry.plaintext_size, scratch);
    if (entry.name == MILVUS_V3_META_ENTRY_NAME) {
        transient =
            std::max(transient, MetadataScratchBytes(entry.plaintext_size));
    }
    if (transient > std::numeric_limits<int64_t>::max()) {
        ThrowInfo(ErrorCode::DataFormatBroken, "Invalid VOE load size");
    }
    auto token = co_await folly::coro::co_current_cancellation_token;
    if (ctx) {
        token = folly::cancellation_token_merge(token, ctx->cancellation_token);
    }
    auto slot = co_await AcquireVoeLoadAsync(transient, ctx, token);
    ThrowIfCancelled(token, "VOE entry");
    if (!input) {
        input = co_await open_(async_);
        AssertInfo(input, "Missing VOE input stream");
    }
    // Consume or transfer the buffer before returning the load slot.
    std::string bytes;
    if (encrypted) {
        if (!single_slice) {
            // Never allocate from an unverified original_size alone.
            bytes.reserve(std::min(entry.plaintext_size, ciphertext_bytes));
        }
        for (const auto& slice : encrypted->slices) {
            auto data =
                std::make_unique_for_overwrite<uint8_t[]>(slice.remote_bytes);
            co_await ReadExactly(*input,
                                 slice.remote_offset,
                                 data.get(),
                                 slice.remote_bytes,
                                 token);
            auto plain = CallVoeCipher("decrypt", [&] {
                auto decryptor = cipher_->GetDecryptor(
                    encryption_->ez_id, collection_id_, encryption_->edek);
                if (!decryptor) {
                    ThrowInfo(ErrorCode::ConfigInvalid,
                              "Missing VOE decryptor");
                }
                return decryptor->Decrypt(data.get(), slice.remote_bytes);
            });
            if (plain.size() != slice.plaintext_bytes) {
                ThrowInfo(ErrorCode::DataFormatBroken,
                          "Invalid VOE decrypted size");
            }
            if (single_slice) {
                bytes = std::move(plain);
            } else {
                bytes.append(plain);
            }
        }
    } else {
        const auto& plain = std::get<PlainEntrySource>(entry.source);
        folly::resizeWithoutInitialization(bytes, entry.plaintext_size);
        co_await ReadExactly(
            *input, plain.remote_offset, bytes.data(), bytes.size(), token);
    }
    ThrowIfCancelled(token, "VOE entry");
    if (Crc32cValue(bytes.data(), bytes.size()) != entry.expected_crc) {
        ThrowInfo(ErrorCode::DataFormatBroken,
                  "CRC-32C mismatch for VOE entry '{}'",
                  entry.name);
    }
    consume(std::move(bytes));
}

}  // namespace milvus::storage
