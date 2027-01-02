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

#include "segcore/TextColumnCache.h"

#include <exception>
#include <new>

#include "common/EasyAssert.h"
#include "cachinglayer/Utils.h"
#include "folly/OperationCancelled.h"
#include "folly/futures/Future.h"
#include "milvus-storage/common/extend_status.h"
#include "milvus-storage/lob_column/lob_reference.h"

namespace milvus::segcore {

namespace {

arrow::Result<std::unique_ptr<milvus_storage::lob_column::LobColumnReader>>
DefaultTextLobReaderFactory(
    std::shared_ptr<arrow::fs::FileSystem> fs,
    const milvus_storage::lob_column::LobColumnConfig& config) {
    return milvus_storage::lob_column::CreateLobColumnReader(std::move(fs),
                                                             config);
}

// The caller chooses how to drive deferred work. Retain the reader until
// fan-in and preserve the synchronous API's exception classification.
template <bool Views = false>
auto
ReadLobBatchAsync(
    const std::shared_ptr<CachedTextLobReader>& cached_reader,
    const std::vector<milvus_storage::lob_column::EncodedRef>& refs,
    const std::string& lob_base_path) {
    const size_t expected_count = refs.size();
    return folly::makeSemiFutureWith([&] {
               if constexpr (Views)
                   return cached_reader->reader->ReadBatchViewsAsync(refs);
               else
                   return cached_reader->reader->ReadBatchAsync(refs);
           })
        .defer([cached_reader, lob_base_path, expected_count](
                   auto&& completed) {
            try {
                auto result =
                    std::forward<decltype(completed)>(completed).value();
                if (!result.ok()) {
                    auto error =
                        milvus_storage::ToSegcoreError(result.status());
                    ThrowInfo(error.get_error_code(),
                              "Failed to read text batch from {}: {}",
                              lob_base_path,
                              error.what());
                }
                auto batch = std::move(result).ValueOrDie();
                if constexpr (Views) {
                    AssertInfo(batch.values.size() == expected_count,
                               "LOB batch returned an unexpected row count");
                } else {
                    AssertInfo(batch.size() == expected_count,
                               "LOB batch returned an unexpected row count");
                }
                return batch;
            } catch (const std::bad_alloc& error) {
                throw SegcoreError(ErrorCode::MemAllocateFailed, error.what());
            } catch (const folly::OperationCancelled& error) {
                throw SegcoreError(ErrorCode::FollyCancel, error.what());
            } catch (const folly::FutureCancellation& error) {
                throw SegcoreError(ErrorCode::FollyCancel, error.what());
            } catch (const folly::FutureException& error) {
                throw SegcoreError(ErrorCode::FollyOtherException,
                                   error.what());
            } catch (const std::exception&) {
                // Preserve typed errors and let the caller's boundary classify other
                // standard exceptions. Keep allocation/cancellation codes above.
                throw;
            } catch (...) {
                // Async callers do not all have a non-standard exception catch tail.
                throw SegcoreError(ErrorCode::UnexpectedError,
                                   "Unknown async load exception");
            }
        });
}

}  // namespace

TextColumnCache::TextColumnCache(const TextColumnCacheConfig& config)
    : TextColumnCache(config, DefaultTextLobReaderFactory) {
}

TextColumnCache::TextColumnCache(const TextColumnCacheConfig& config,
                                 TextLobReaderFactory reader_factory)
    : config_(config),
      reader_factory_(std::move(reader_factory)),
      reader_cache_(config.max_file_readers) {
}

TextColumnCache::~TextColumnCache() {
    Clear();
}

std::shared_ptr<CachedTextLobReader>
TextColumnCache::GetOrCreateReader(
    const std::string& lob_base_path,
    std::shared_ptr<arrow::fs::FileSystem> fs,
    const std::shared_ptr<const milvus_storage::api::Properties>& properties,
    milvus_storage::KeyRetriever key_retriever) {
    // Isolate cached readers by key_retriever presence so plaintext and
    // CMEK-backed lookups on the same base path never reuse the wrong reader.
    // Callers are assumed to pass either nullptr or the process-global
    // stateless retriever (storage::MakeManifestKeyRetriever); callers needing
    // distinct per-context keysets on the same path must not share this cache.
    std::string cache_key;
    cache_key.reserve(lob_base_path.size() + 2);
    cache_key.push_back(key_retriever ? '\x01' : '\x00');
    cache_key.push_back('\x00');
    cache_key.append(lob_base_path);

    {
        std::lock_guard<std::mutex> lock(reader_cache_mutex_);
        auto cached = reader_cache_.get(cache_key);
        if (cached.has_value()) {
            file_cache_hits_.fetch_add(1, std::memory_order_relaxed);
            return cached.value();
        }
    }

    file_cache_misses_.fetch_add(1, std::memory_order_relaxed);

    milvus_storage::lob_column::LobColumnConfig config;
    config.lob_base_path = lob_base_path;
    config.properties = properties;
    config.key_retriever = std::move(key_retriever);

    auto reader_result = reader_factory_(std::move(fs), config);
    if (!reader_result.ok()) {
        auto error = milvus_storage::ToSegcoreError(reader_result.status());
        ThrowInfo(error.get_error_code(),
                  "Failed to create LobColumnReader for {}: {}",
                  lob_base_path,
                  error.what());
    }

    auto reader = std::shared_ptr<milvus_storage::lob_column::LobColumnReader>(
        std::move(reader_result).ValueOrDie().release());
    auto cached_reader =
        std::make_shared<CachedTextLobReader>(std::move(reader));

    {
        std::lock_guard<std::mutex> lock(reader_cache_mutex_);
        auto cached = reader_cache_.get(cache_key);
        if (cached.has_value()) {
            return cached.value();
        }
        reader_cache_.put(cache_key, cached_reader);
    }

    return cached_reader;
}

folly::SemiFuture<milvus_storage::lob_column::LobBatchViews>
TextColumnCache::ReadBatchViewsAsync(
    const std::string& lob_base_path,
    std::shared_ptr<arrow::fs::FileSystem> fs,
    const std::shared_ptr<const milvus_storage::api::Properties>& properties,
    const std::vector<milvus_storage::lob_column::EncodedRef>& encoded_refs,
    milvus_storage::KeyRetriever key_retriever) {
    if (encoded_refs.empty()) {
        return folly::makeSemiFuture(
            milvus_storage::lob_column::LobBatchViews{});
    }

    std::vector<std::string> results;
    std::vector<size_t>
        pending_indices;  // Indices that need to be read from file
    std::vector<milvus_storage::lob_column::EncodedRef> pending_refs;

    for (size_t i = 0; i < encoded_refs.size(); i++) {
        const auto& ref = encoded_refs[i];

        if (ref.data == nullptr || ref.size == 0) {
            if (results.empty()) {
                results.resize(encoded_refs.size());
            }
            continue;
        }

        if (milvus_storage::lob_column::IsInlineData(ref.data)) {
            if (results.empty()) {
                results.resize(encoded_refs.size());
            }
            results[i] = milvus_storage::lob_column::DecodeInlineText(ref.data,
                                                                      ref.size);
            continue;
        }

        pending_indices.push_back(i);
        pending_refs.push_back(ref);
    }

    if (!pending_refs.empty()) {
        auto cached_reader = GetOrCreateReader(
            lob_base_path, fs, properties, std::move(key_retriever));
        auto future =
            ReadLobBatchAsync<true>(cached_reader, pending_refs, lob_base_path);
        if (pending_refs.size() == encoded_refs.size()) {
            return future;
        }

        return std::move(future).deferValue(
            [results = milvus_storage::lob_column::LobBatchViews::FromStrings(
                 std::move(results)),
             pending_indices = std::move(pending_indices)](
                milvus_storage::lob_column::LobBatchViews texts) mutable {
                for (size_t i = 0; i < pending_indices.size(); ++i) {
                    results.values[pending_indices[i]] = texts.values[i];
                }
                results.owners.insert(
                    results.owners.end(),
                    std::make_move_iterator(texts.owners.begin()),
                    std::make_move_iterator(texts.owners.end()));
                return std::move(results);
            });
    }
    return folly::makeSemiFuture(
        milvus_storage::lob_column::LobBatchViews::FromStrings(
            std::move(results)));
}

std::vector<std::string>
TextColumnCache::ReadBatch(
    const std::string& lob_base_path,
    std::shared_ptr<arrow::fs::FileSystem> fs,
    const std::shared_ptr<const milvus_storage::api::Properties>& properties,
    const std::vector<milvus_storage::lob_column::EncodedRef>& encoded_refs,
    milvus_storage::KeyRetriever key_retriever) {
    if (encoded_refs.empty()) {
        return {};
    }

    std::vector<std::string> results(encoded_refs.size());
    std::vector<size_t>
        pending_indices;  // Indices that need to be read from file
    std::vector<milvus_storage::lob_column::EncodedRef> pending_refs;

    for (size_t i = 0; i < encoded_refs.size(); i++) {
        const auto& ref = encoded_refs[i];

        if (ref.data == nullptr || ref.size == 0) {
            results[i] = "";
            continue;
        }

        if (milvus_storage::lob_column::IsInlineData(ref.data)) {
            results[i] = milvus_storage::lob_column::DecodeInlineText(ref.data,
                                                                      ref.size);
            continue;
        }

        pending_indices.push_back(i);
        pending_refs.push_back(ref);
    }

    if (!pending_refs.empty()) {
        auto cached_reader = GetOrCreateReader(
            lob_base_path, fs, properties, std::move(key_retriever));

        auto texts = cachinglayer::SemiInlineGet(
            ReadLobBatchAsync(cached_reader, pending_refs, lob_base_path));
        for (size_t i = 0; i < pending_indices.size(); ++i) {
            results[pending_indices[i]] = std::move(texts[i]);
        }
    }

    return results;
}

void
TextColumnCache::ReadBatchInto(
    const std::string& lob_base_path,
    std::shared_ptr<arrow::fs::FileSystem> fs,
    const std::shared_ptr<const milvus_storage::api::Properties>& properties,
    const std::vector<milvus_storage::lob_column::EncodedRef>& encoded_refs,
    google::protobuf::RepeatedPtrField<std::string>* dst,
    milvus_storage::KeyRetriever key_retriever) {
    if (encoded_refs.empty()) {
        return;
    }

    std::vector<size_t> pending_indices;
    std::vector<milvus_storage::lob_column::EncodedRef> pending_refs;

    for (size_t i = 0; i < encoded_refs.size(); i++) {
        const auto& ref = encoded_refs[i];

        if (ref.data == nullptr || ref.size == 0) {
            dst->Mutable(i)->clear();
            continue;
        }

        if (milvus_storage::lob_column::IsInlineData(ref.data)) {
            *dst->Mutable(i) = milvus_storage::lob_column::DecodeInlineText(
                ref.data, ref.size);
            continue;
        }

        pending_indices.push_back(i);
        pending_refs.push_back(ref);
    }

    if (!pending_refs.empty()) {
        auto cached_reader = GetOrCreateReader(
            lob_base_path, fs, properties, std::move(key_retriever));

        auto texts = cachinglayer::SemiInlineGet(
            ReadLobBatchAsync(cached_reader, pending_refs, lob_base_path));

        for (size_t i = 0; i < pending_indices.size(); ++i) {
            *dst->Mutable(pending_indices[i]) = std::move(texts[i]);
        }
    }
}

void
TextColumnCache::Clear() {
    std::lock_guard<std::mutex> lock(reader_cache_mutex_);
    reader_cache_.clean();
}

static std::unique_ptr<TextColumnCache> g_text_column_cache;
static std::once_flag g_text_column_cache_init_flag;

TextColumnCache&
GetGlobalTextColumnCache() {
    std::call_once(g_text_column_cache_init_flag, []() {
        g_text_column_cache = std::make_unique<TextColumnCache>();
    });
    return *g_text_column_cache;
}

}  // namespace milvus::segcore
