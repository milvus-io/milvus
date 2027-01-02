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

#include <limits>
#include <optional>
#include <string>
#include <boost/filesystem.hpp>

#include "cachinglayer/Manager.h"
#include "index/InvertedIndexTantivy.h"
#include "index/IndexStats.h"

namespace milvus::index {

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
    CreateReader(SetBitsetFn set_bitset, bool manual_reload = false);

    void
    RegisterAnalyzer(const char* analyzer_name, const char* analyzer_params);

    // A relaxed read can reuse the current reader if it covers [0, required_end).
    // Without a floor, retain the interval-based publication policy.
    TargetBitmap
    MatchQuery(const std::string& query,
               uint32_t min_should_match,
               std::optional<int64_t> required_end = std::nullopt);

    TargetBitmap
    PhraseMatchQuery(const std::string& query,
                     uint32_t slop,
                     std::optional<int64_t> required_end = std::nullopt);

    TargetBitmap
    FuzzyMatchQuery(const std::string& query,
                    uint32_t max_edit_distance,
                    std::optional<int64_t> required_end = std::nullopt);

 private:
    friend struct TextMatchIndexTestAccess;

    void
    CommitLocked();

    void
    ReloadLocked();

    void
    RefreshReader(int64_t required, bool wait);

    TargetBitmap
    PrepareBitset(std::optional<int64_t> required_end);

    bool
    shouldTriggerCommit();

 private:
    mutable std::mutex mtx_;
    std::atomic<stdclock::time_point> last_commit_time_;
    int64_t commit_interval_in_ms_;
    std::atomic<int64_t> added_count_{0};
    std::atomic<int64_t> committed_count_{0};
    std::atomic<int64_t> reloaded_count_{0};

    // Counts above track additions through AddTextsGrowing. Document offsets
    // can start after a binlog-loaded prefix, so track them separately.
    static constexpr int64_t kNoPending = std::numeric_limits<int64_t>::max();
    int64_t first_uncommitted_{kNoPending};  // guarded by mtx_
    std::atomic<int64_t> first_unpublished_{kNoPending};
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
