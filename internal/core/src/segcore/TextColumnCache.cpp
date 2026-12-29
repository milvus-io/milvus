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

#include "common/EasyAssert.h"
#include "log/Log.h"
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
    const milvus_storage::api::Properties& properties,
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

std::vector<std::string>
TextColumnCache::ReadBatch(
    const std::string& lob_base_path,
    std::shared_ptr<arrow::fs::FileSystem> fs,
    const milvus_storage::api::Properties& properties,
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

        std::vector<std::string> texts;
        {
            std::lock_guard<std::mutex> reader_lock(cached_reader->mutex);
            auto batch_result = cached_reader->reader->ReadBatch(pending_refs);
            if (!batch_result.ok()) {
                auto error =
                    milvus_storage::ToSegcoreError(batch_result.status());
                ThrowInfo(error.get_error_code(),
                          "Failed to read text batch from {}: {}",
                          lob_base_path,
                          error.what());
            }
            texts = std::move(batch_result).ValueOrDie();
        }

        for (size_t i = 0; i < pending_indices.size() && i < texts.size();
             i++) {
            size_t original_idx = pending_indices[i];
            results[original_idx] = std::move(texts[i]);
        }
    }

    return results;
}

void
TextColumnCache::ReadBatchInto(
    const std::string& lob_base_path,
    std::shared_ptr<arrow::fs::FileSystem> fs,
    const milvus_storage::api::Properties& properties,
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

        std::vector<std::string> texts;
        {
            std::lock_guard<std::mutex> reader_lock(cached_reader->mutex);
            auto batch_result = cached_reader->reader->ReadBatch(pending_refs);
            if (!batch_result.ok()) {
                auto error =
                    milvus_storage::ToSegcoreError(batch_result.status());
                ThrowInfo(error.get_error_code(),
                          "Failed to read text batch from {}: {}",
                          lob_base_path,
                          error.what());
            }
            texts = std::move(batch_result).ValueOrDie();
        }

        for (size_t i = 0; i < pending_indices.size() && i < texts.size();
             i++) {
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
