// Copyright (C) 2019-2020 Zilliz. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied. See the License for the specific language governing permissions and limitations under the License

#pragma once

#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <boost/filesystem.hpp>

#include "cachinglayer/Manager.h"
#include "index/InvertedIndexTantivy.h"
#include "index/IndexStats.h"

namespace milvus::index {

enum class TextQueryKind { Match, Phrase, Fuzzy };

// One evaluation on one reader. Each query owns its text and reuses
// its own execution state. Construction does not open or analyze anything.
class TextMatchQuery {
 public:
    TextMatchQuery(TextQueryKind kind,
                   std::string_view text,
                   uint32_t parameter);
    ~TextMatchQuery();

    TextMatchQuery(const TextMatchQuery&) = delete;
    TextMatchQuery&
    operator=(const TextMatchQuery&) = delete;

    const TextQueryKind kind;
    const std::string text;
    // Minimum should match, phrase slop or maximum edit distance.
    const uint32_t parameter;

 private:
    friend class TextMatchIndex;
    struct State;
    std::unique_ptr<State> state_;
};

// Row or element coordinates. By default, match the full visible prefix.
// A length requests every row of [start, start + length). Alternatively,
// a mask selects slots at start + i, or offsets[i] when provided.
// Offsets can repeat and arrive in any order. Both views are borrowed.
struct TextMatchInput {
    int64_t covered;
    int64_t visible;
    int64_t start = 0;
    std::span<const int32_t> offsets{};
    TargetBitmapView mask{};
    std::optional<size_t> length{};
};

struct TextMatchResult {
    TargetBitmap hits;
    TargetBitmap valid;
    // Published prefix in document (or element) coordinates.
    int64_t covered = 0;
};

using stdclock = std::chrono::high_resolution_clock;
class TextMatchIndex : public InvertedIndexTantivy<std::string> {
 public:
    // In-memory writer used by both growing segments and sealed interim index
    // builds. Growing segments enable background merge because periodic
    // commits would otherwise grow the segment count unbounded; sealed builds
    // use INT64_MAX as the commit interval and disable background merge to
    // avoid merge write amplification.
    explicit TextMatchIndex(int64_t commit_interval_in_ms,
                            const char* unique_id,
                            const char* analyzer_name,
                            const char* analyzer_params,
                            bool enable_background_merge);
    // for sealed segment to create index from raw data during loading.
    explicit TextMatchIndex(const std::string& path,
                            const char* unique_id,
                            uint32_t tantivy_index_version,
                            const char* analyzer_name,
                            const char* analyzer_params);
    // for building index.
    explicit TextMatchIndex(const storage::FileManagerContext& ctx,
                            uint32_t tantivy_index_version,
                            const char* analyzer_name,
                            const char* analyzer_params,
                            const char* analyzer_extra_info);
    // for loading built index
    explicit TextMatchIndex(const storage::FileManagerContext& ctx);

    using InvertedIndexTantivy<std::string>::Load;

 public:
    IndexStatsPtr
    Upload(const Config& config) override;

    IndexStatsPtr
    UploadUnified(const Config& config) override;

    void
    Load(const Config& config);

 public:
    void
    AddTextSealed(const std::string& text, const bool valid, int64_t offset);

    void
    AddNullSealed(int64_t offset);

    void
    AddTextsGrowing(size_t n,
                    const std::string* texts,
                    const bool* valids,
                    int64_t offset_begin);

    void
    Build(const Config& config = {}) override;

    void
    BuildFromArrow(arrow::RecordBatchReader& reader, int64_t rows);

    void
    BuildWithFieldData(const std::vector<FieldDataPtr>& field_datas) override;

    void
    BuildIndexFromFieldData(const std::vector<FieldDataPtr>& field_datas,
                            bool nullable);

    void
    Finish();

    void
    Commit();

    void
    Reload();

    // Wait for the growing reader to cover all documents added before this call.
    void
    EnsureAddedDocumentsVisible();

 public:
    void
    CreateReader(SetBitsetFn set_bitset);

    void
    RegisterAnalyzer(const char* analyzer_name, const char* analyzer_params);

    // Full requests return visible bits. Selections can decline to the full
    // result path. Reuse the same query to keep a stable searcher across batches.
    std::optional<TextMatchResult>
    Match(TextMatchQuery& query, const TextMatchInput& input);

    TargetBitmap
    MatchQuery(const std::string& query, uint32_t min_should_match);

    TargetBitmap
    PhraseMatchQuery(const std::string& query, uint32_t slop);

    TargetBitmap
    FuzzyMatchQuery(const std::string& query, uint32_t max_edit_distance);

 private:
    void
    RefreshReader();

    TargetBitmap
    MatchAll(const std::string& query, bool phrase, uint32_t parameter);

    bool
    shouldTriggerCommit();

 private:
    mutable std::mutex mtx_;
    std::atomic<stdclock::time_point> last_commit_time_;
    int64_t commit_interval_in_ms_;
    std::atomic<int64_t> added_count_{0};
    std::atomic<int64_t> committed_count_{0};
    std::atomic<int64_t> reloaded_count_{0};
};

class TextMatchIndexHolder {
 public:
    explicit TextMatchIndexHolder(
        std::unique_ptr<milvus::index::TextMatchIndex> index, bool mmap_enabled)
        : index_(std::move(index)), loaded_size_([&]() {
              if (!index_) {
                  return milvus::cachinglayer::ResourceUsage(0, 0);
              }
              if (mmap_enabled) {
                  auto bitmap_bytes = index_->ValidityBitmapByteSize();
                  return milvus::cachinglayer::ResourceUsage(
                      bitmap_bytes, index_->ByteSize() - bitmap_bytes);
              } else {
                  return milvus::cachinglayer::ResourceUsage(index_->ByteSize(),
                                                             0);
              }
          }()) {
        milvus::cachinglayer::Manager::GetInstance().ChargeLoadedResource(
            loaded_size_);
    }

    ~TextMatchIndexHolder() {
        milvus::cachinglayer::Manager::GetInstance().RefundLoadedResource(
            loaded_size_);
    }

    milvus::index::TextMatchIndex*
    get() const {
        return index_.get();
    }

 private:
    std::unique_ptr<milvus::index::TextMatchIndex> index_;
    const milvus::cachinglayer::ResourceUsage loaded_size_;
};

}  // namespace milvus::index
