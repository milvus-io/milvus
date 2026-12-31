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

#include <boost/uuid/random_generator.hpp>
#include "common/FastMem.h"
#include <boost/uuid/uuid_io.hpp>
#include <memory>
#include <arrow/api.h>
#include <shared_mutex>

#include "index/TextMatchIndex.h"
#include <algorithm>
#include "monitor/Monitor.h"
#include "common/ArrayTextValues.h"
#include "common/Utils.h"
#include "common/FieldData.h"
#include "index/InvertedIndexUtil.h"
#include "index/Utils.h"
#include "storage/StatusToErrorCode.h"
#include "storage/ThreadPools.h"

namespace milvus::index {

namespace {
std::string
StripTextLogPrefix(const std::string& path, const std::string& base_prefix) {
    if (path.size() > base_prefix.size() &&
        path.compare(0, base_prefix.size(), base_prefix) == 0) {
        return path.substr(base_prefix.size());
    }
    return path;
}
// Growing collectors discard hits outside the preallocated bitmap. A newer
// searcher cannot extend it, and an older searcher only covers its own prefix.
void
TruncateToSearcherCoverage(TargetBitmap& bitset, uint32_t covered) {
    if (covered < bitset.size()) {
        bitset.resize(covered);
    }
}
}  // namespace

TextMatchIndex::TextMatchIndex(int64_t commit_interval_in_ms,
                               const char* unique_id,
                               const char* analyzer_name,
                               const char* analyzer_params,
                               bool enable_background_merge)
    : commit_interval_in_ms_(commit_interval_in_ms),
      last_commit_time_(stdclock::now()) {
    d_type_ = TantivyDataType::Text;
    auto memory_budget_in_bytes =
        commit_interval_in_ms == std::numeric_limits<int64_t>::max()
            ? milvus::tantivy::DEFAULT_OVERALL_MEMORY_BUDGET_IN_BYTES
            : milvus::tantivy::GROWING_TEXT_MEMORY_BUDGET_IN_BYTES;
    wrapper_ = std::make_shared<TantivyIndexWrapper>(
        unique_id,
        true,
        "",
        TANTIVY_INDEX_LATEST_VERSION /* Growing segment has no reason to use old version index*/
        ,
        analyzer_name,
        analyzer_params,
        /*analyzer_extra_info=*/"",
        milvus::tantivy::DEFAULT_NUM_THREADS,
        memory_budget_in_bytes,
        enable_background_merge);
    set_is_growing(true);
}

TextMatchIndex::TextMatchIndex(const std::string& path,
                               const char* unique_id,
                               uint32_t tantivy_index_version,
                               const char* analyzer_name,
                               const char* analyzer_params)
    : commit_interval_in_ms_(std::numeric_limits<int64_t>::max()),
      last_commit_time_(stdclock::now()) {
    d_type_ = TantivyDataType::Text;
    boost::filesystem::path prefix = path;
    boost::filesystem::path sub_path = unique_id;
    path_ = (prefix / sub_path).string();
    boost::filesystem::create_directories(path_);
    wrapper_ = std::make_shared<TantivyIndexWrapper>(unique_id,
                                                     false,
                                                     path_.c_str(),
                                                     tantivy_index_version,
                                                     analyzer_name,
                                                     analyzer_params);
}

TextMatchIndex::TextMatchIndex(const storage::FileManagerContext& ctx,
                               uint32_t tantivy_index_version,
                               const char* analyzer_name,
                               const char* analyzer_params,
                               const char* analyzer_extra_info)
    : commit_interval_in_ms_(std::numeric_limits<int64_t>::max()),
      last_commit_time_(stdclock::now()) {
    schema_ = ctx.fieldDataMeta.field_schema;
    this->file_manager_ = std::make_shared<MemFileManager>(ctx);
    disk_file_manager_ = std::make_shared<DiskFileManager>(ctx);
    is_index_file_ = false;

    path_ = disk_file_manager_->GetLocalTempTextIndexPrefix();

    boost::filesystem::create_directories(path_);
    d_type_ = TantivyDataType::Text;
    std::string field_name =
        std::to_string(disk_file_manager_->GetFieldDataMeta().field_id);
    wrapper_ = std::make_shared<TantivyIndexWrapper>(field_name.c_str(),
                                                     false,
                                                     path_.c_str(),
                                                     tantivy_index_version,
                                                     analyzer_name,
                                                     analyzer_params,
                                                     analyzer_extra_info);
}

TextMatchIndex::TextMatchIndex(const storage::FileManagerContext& ctx)
    : commit_interval_in_ms_(std::numeric_limits<int64_t>::max()),
      last_commit_time_(stdclock::now()) {
    schema_ = ctx.fieldDataMeta.field_schema;
    this->file_manager_ = std::make_shared<MemFileManager>(ctx);
    disk_file_manager_ = std::make_shared<DiskFileManager>(ctx);
    is_index_file_ = false;
    d_type_ = TantivyDataType::Text;
}

IndexStatsPtr
TextMatchIndex::Upload(const Config& config) {
    finish();

    boost::filesystem::path p(path_);
    boost::filesystem::directory_iterator end_iter;

    for (boost::filesystem::directory_iterator iter(p); iter != end_iter;
         iter++) {
        auto path_str = iter->path().string();
        if (boost::filesystem::is_directory(*iter)) {
            LOG_WARN("{} is a directory", path_str);
        } else {
            LOG_INFO("trying to add text log: {}", path_str);
            disk_file_manager_->AddTextLog(path_str);
            LOG_INFO("text log: {} added", path_str);
        }
    }

    const auto& remote_paths_to_size =
        disk_file_manager_->GetRemotePathsToFileSize();

    auto binary_set = Serialize(config);
    this->file_manager_->AddTextLog(binary_set);
    const auto& remote_mem_path_to_size =
        this->file_manager_->GetRemotePathsToFileSize();

    // Strip the remote basePath prefix to return relative file paths.
    // This makes the returned paths consistent with JsonKeyStats::Upload()
    // which also returns relative paths.
    auto base_prefix = disk_file_manager_->GetRemoteTextLogPrefix() + "/";

    std::vector<SerializedIndexFileInfo> index_files;
    index_files.reserve(remote_paths_to_size.size() +
                        remote_mem_path_to_size.size());
    for (auto& file : remote_paths_to_size) {
        index_files.emplace_back(StripTextLogPrefix(file.first, base_prefix),
                                 file.second);
    }
    for (auto& file : remote_mem_path_to_size) {
        index_files.emplace_back(StripTextLogPrefix(file.first, base_prefix),
                                 file.second);
    }
    return IndexStats::New(this->file_manager_->GetAddedTotalMemSize() +
                               disk_file_manager_->GetAddedTotalFileSize(),
                           std::move(index_files));
}

IndexStatsPtr
TextMatchIndex::UploadUnified(const Config& config) {
    auto stats = ScalarIndex<std::string>::UploadUnified(config);

    auto base_prefix = this->file_manager_->GetRemoteTextLogPrefix() + "/";
    std::vector<SerializedIndexFileInfo> index_files;
    const auto& uploaded = stats->GetSerializedIndexFileInfo();
    index_files.reserve(uploaded.size());
    for (const auto& file : uploaded) {
        index_files.emplace_back(
            StripTextLogPrefix(file.file_name, base_prefix), file.file_size);
    }

    return IndexStats::New(
        stats->GetMemSize(), std::move(index_files), stats->IsEncrypted());
}

void
TextMatchIndex::Load(const Config& config) {
    auto index_files =
        GetValueFromConfig<std::vector<std::string>>(config, INDEX_FILES);
    AssertInfo(index_files.has_value(),
               "index file paths is empty when load text log index");

    // Detect V3 format: single file ending with ".v3"
    auto& files_value = index_files.value();
    if (files_value.size() == 1) {
        const auto& file = files_value[0];
        auto filename = file.substr(file.find_last_of('/') + 1);
        if (filename.size() > 3 &&
            filename.substr(filename.size() - 3) == ".v3") {
            LOG_INFO("TextMatchIndex::Load V3 format detected: {}", file);
            InvertedIndexTantivy<std::string>::LoadUnified(config);
            return;
        }
    }

    auto load_priority =
        GetValueFromConfig<milvus::proto::common::LoadPriority>(
            config, milvus::LOAD_PRIORITY)
            .value_or(milvus::proto::common::LoadPriority::HIGH);
    // V2: existing multi-file load path
    auto prefix = disk_file_manager_->GetLocalTextIndexPrefix();
    // Files are relative paths; prepend base_path to construct absolute remote paths.
    // This must happen before extracting index_null_offset so all files have full paths.
    auto base_path =
        GetValueFromConfig<std::string>(config, STATS_BASE_PATH_KEY)
            .value_or("");
    AssertInfo(!base_path.empty(),
               "stats_base_path is required for loading text index");
    for (auto& f : files_value) {
        f = base_path + "/" + f;
    }

    // Reuse the base metadata loader so both the legacy single null-offset
    // sidecar and Disassemble()-generated slices are reconstructed. Remove all
    // metadata sidecars before passing the remaining Tantivy files to the disk
    // file manager.
    LoadIndexMetas(files_value, config);
    RetainTantivyIndexFiles(files_value);
    disk_file_manager_->CacheTextLogToDisk(files_value, load_priority);
    AssertInfo(
        tantivy_index_exist(prefix.c_str()), "index not exist: {}", prefix);

    auto load_in_mmap =
        GetValueFromConfig<bool>(config, ENABLE_MMAP).value_or(true);

    wrapper_ = std::make_shared<TantivyIndexWrapper>(
        prefix.c_str(), load_in_mmap, milvus::index::SetBitsetSealed);

    if (!load_in_mmap) {
        // the index is loaded in ram, so we can remove files in advance
        disk_file_manager_->RemoveTextLogFiles();
    }

    // V2 has its own multi-file loader and therefore does not pass through
    // InvertedIndexTantivy::Load()/LoadEntries().
    FinalizeSealed(/*release_null_offsets=*/true);
}

// Add text for sealed segment
void
TextMatchIndex::AddTextSealed(const std::string& text,
                              const bool valid,
                              int64_t offset) {
    if (!valid) {
        AddNullSealed(offset);
        return;
    }
    wrapper_->add_data(&text, 1, offset);
}

// Add null for sealed segment
void
TextMatchIndex::AddNullSealed(int64_t offset) {
    null_offset_.push_back(offset);
    // still need to add null to make offset is correct
    static const std::string empty;
    wrapper_->add_array_data(&empty, 0, offset);
}

// Add texts for growing segment
void
TextMatchIndex::AddTextsGrowing(size_t n,
                                const std::string* texts,
                                const bool* valids,
                                int64_t offset_begin) {
    // Record NULLs before indexing so validity is final for every visible document.
    if (valids != nullptr) {
        std::vector<size_t> null_offsets;
        for (int i = 0; i < n; i++) {
            auto offset = i + offset_begin;
            if (!valids[i]) {
                null_offsets.push_back(offset);
            }
        }
        if (!null_offsets.empty()) {
            std::unique_lock<folly::SharedMutex> lock(mutex_);
            null_offset_.insert(
                null_offset_.end(), null_offsets.begin(), null_offsets.end());
        }
    }
    {
        // Adding documents and committing both mutate the same Tantivy writer.
        std::lock_guard lock(mtx_);
        wrapper_->add_data(texts, n, offset_begin);
        if (n > 0) {
            added_count_.fetch_add(static_cast<int64_t>(n),
                                   std::memory_order_release);
        }
    }
    if (shouldTriggerCommit()) {
        Commit();
    }
}

void
TextMatchIndex::Build(const Config& config) {
    if (schema_.data_type() != proto::schema::DataType::Array) {
        InvertedIndexTantivy<std::string>::Build(config);
        return;
    }
    AssertInfo(IsStructSubField(schema_.name()) &&
                   schema_.element_type() == proto::schema::DataType::VarChar,
               "array text index requires VarChar elements");
    auto mem_fm = std::static_pointer_cast<MemFileManager>(this->file_manager_);
    auto field_datas = mem_fm->CacheRawDataToMemory(config);
    const auto expected_rows =
        index::GetValueFromConfig<int64_t>(config, INDEX_NUM_ROWS_KEY);
    int64_t decoded_rows = 0;
    for (const auto& data : field_datas) {
        decoded_rows += data->get_num_rows();
    }
    if (field_datas.empty() && mem_fm->HasStructTextSource()) {
        const int64_t null_docs =
            mem_fm->CountMissingStructTextElements(config);
        null_offset_.reserve(null_docs);
        for (int64_t doc = 0; doc < null_docs; ++doc) {
            AddNullSealed(doc);
        }
        return;
    }
    if (expected_rows.has_value() && decoded_rows != *expected_rows) {
        ThrowInfo(DataFormatBroken,
                  "struct text field {} does not cover every segment row; "
                  "missing row positions are unknown",
                  schema_.fieldid());
    }
    BuildWithFieldData(field_datas);
}

void
TextMatchIndex::BuildFromArrow(arrow::RecordBatchReader& reader, int64_t rows) {
    AssertInfo(
        rows >= 0 && schema_.data_type() != proto::schema::DataType::Array,
        "expected a scalar text field and a non-negative row count");
    int64_t offset = 0;
    while (true) {
        std::shared_ptr<arrow::RecordBatch> batch;
        auto status = reader.ReadNext(&batch);
        if (!status.ok()) {
            ThrowInfo(storage::ArrowStatusToErrorCode(status),
                      "Cannot read sorted text: {}",
                      status.ToString());
        }
        if (!batch) {
            break;
        }
        AssertInfo(batch->num_columns() == 1 &&
                       batch->column(0)->type_id() == arrow::Type::STRING &&
                       batch->num_rows() <= rows - offset,
                   "invalid sorted text batch at row {}",
                   offset);
        const auto& strings =
            static_cast<const arrow::StringArray&>(*batch->column(0));
        AssertInfo(schema_.nullable() || strings.null_count() == 0,
                   "unexpected null in non-nullable text field");
        for (int64_t i = 0; i < strings.length(); ++i, ++offset) {
            if (strings.IsNull(i)) {
                AddNullSealed(offset);
            } else {
                // Tantivy consumes the view before the stream advances.
                const auto view = strings.GetView(i);
                wrapper_->add_data(&view, 1, offset);
            }
        }
    }
    AssertInfo(offset == rows, "expected {} text rows, got {}", rows, offset);
}

void
TextMatchIndex::BuildWithFieldData(
    const std::vector<FieldDataPtr>& field_datas) {
    if (schema_.data_type() != proto::schema::DataType::Array) {
        InvertedIndexTantivy<std::string>::BuildWithFieldData(field_datas);
        return;
    }
    AssertInfo(IsStructSubField(schema_.name()) &&
                   schema_.element_type() == proto::schema::DataType::VarChar,
               "array text index requires VarChar elements");
    int64_t document = 0;
    ArrayTextValues docs;
    for (const auto& data : field_datas) {
        const bool native =
            dynamic_cast<const FieldData<ArrayValue>*>(data.get()) != nullptr;
        for (int64_t i = 0; i < data->get_num_rows(); ++i) {
            if (schema_.nullable() && !data->is_valid(i))
                continue;
            docs.Clear();
            if (native) {
                docs.Append(
                    static_cast<const ArrayValue*>(data->RawValue(i))->View());
            } else {
                docs.Append(*static_cast<const Array*>(data->RawValue(i)));
            }
            for (size_t j = 0; j < docs.values.size(); ++j) {
                AddTextSealed(docs.values[j],
                              docs.valid.empty() || docs.valid[j],
                              document++);
            }
        }
    }
}

// schema_ may not be initialized so we need this `nullable` parameter
void
TextMatchIndex::BuildIndexFromFieldData(
    const std::vector<FieldDataPtr>& field_datas, bool nullable) {
    int64_t offset = 0;
    if (nullable) {
        for (const auto& data : field_datas) {
            auto n = data->get_num_rows();
            auto null_count = data->get_null_count();
            std::vector<size_t> null_offsets;
            null_offsets.reserve(null_count);
            for (int i = 0; i < n; i++) {
                if (!data->is_valid(i)) {
                    null_offsets.push_back(offset + i);
                }
            }
            if (!null_offsets.empty()) {
                std::unique_lock<folly::SharedMutex> lock(mutex_);
                null_offset_.insert(null_offset_.end(),
                                    null_offsets.begin(),
                                    null_offsets.end());
            }
            for (int i = 0; i < n; i++) {
                if (!data->is_valid(i)) {
                    // add empty array doc to register offset in tantivy,
                    // same as AddNullSealed
                    static const std::string empty;
                    wrapper_->add_array_data(&empty, 0, offset);
                } else {
                    wrapper_->add_data(
                        static_cast<const std::string*>(data->RawValue(i)),
                        1,
                        offset);
                }
                offset++;
            }
        }
    } else {
        for (const auto& data : field_datas) {
            auto n = data->get_num_rows();
            wrapper_->add_data(
                static_cast<const std::string*>(data->Data()), n, offset);
            offset += n;
        }
    }
}

void
TextMatchIndex::Finish() {
    finish();
}

bool
TextMatchIndex::shouldTriggerCommit() {
    if (commit_interval_in_ms_ == std::numeric_limits<int64_t>::max()) {
        return false;
    }
    const auto added = added_count_.load(std::memory_order_acquire);
    const auto committed = committed_count_.load(std::memory_order_acquire);
    if (added <= committed) {
        return false;
    }
    if (committed == 0) {
        return true;
    }
    auto span = (std::chrono::duration<double, std::milli>(
                     stdclock::now() - last_commit_time_.load()))
                    .count();
    return span > commit_interval_in_ms_;
}

void
TextMatchIndex::Commit() {
    std::unique_lock<std::mutex> lck(mtx_, std::defer_lock);
    if (lck.try_lock()) {
        const auto target = added_count_.load(std::memory_order_acquire);
        wrapper_->commit();
        committed_count_.store(target, std::memory_order_release);
        last_commit_time_.store(stdclock::now());
    }
}

void
TextMatchIndex::Reload() {
    std::unique_lock<std::mutex> lck(mtx_, std::defer_lock);
    if (lck.try_lock()) {
        const auto target = committed_count_.load(std::memory_order_acquire);
        wrapper_->reload();
        reloaded_count_.store(target, std::memory_order_release);
    }
}

void
TextMatchIndex::CreateReader(SetBitsetFn set_bitset) {
    wrapper_->create_reader(set_bitset);
}

void
TextMatchIndex::RegisterAnalyzer(const char* analyzer_name,
                                 const char* analyzer_params) {
    wrapper_->register_tokenizer(analyzer_name, analyzer_params);
}

void
TextMatchIndex::EnsureAddedDocumentsVisible() {
    // Counts track documents, not a contiguous row prefix. Inserts can finish
    // out of order and a struct array row can contribute multiple documents.
    const auto required = added_count_.load(std::memory_order_acquire);
    if (reloaded_count_.load(std::memory_order_acquire) >= required) {
        return;
    }

    // Commit() and Reload() use try_lock for periodic maintenance. A read
    // requiring visibility must wait for the writer and recheck both stages.
    std::lock_guard lock(mtx_);
    if (committed_count_.load(std::memory_order_acquire) < required) {
        const auto target = added_count_.load(std::memory_order_acquire);
        wrapper_->commit();
        committed_count_.store(target, std::memory_order_release);
        last_commit_time_.store(stdclock::now());
    }
    if (reloaded_count_.load(std::memory_order_acquire) < required) {
        const auto committed = committed_count_.load(std::memory_order_acquire);
        wrapper_->reload();
        reloaded_count_.store(committed, std::memory_order_release);
    }
}

// Resolve commit/reload before taking the searcher's coverage snapshot.
void
TextMatchIndex::RefreshReader() {
    if (commit_interval_in_ms_ != std::numeric_limits<int64_t>::max()) {
        const bool initial_publish =
            reloaded_count_.load(std::memory_order_acquire) == 0 &&
            added_count_.load(std::memory_order_acquire) > 0;
        if (initial_publish) {
            EnsureAddedDocumentsVisible();
        } else if (shouldTriggerCommit()) {
            Commit();
            Reload();
        } else if (committed_count_.load(std::memory_order_acquire) >
                   reloaded_count_.load(std::memory_order_acquire)) {
            Reload();
        }
    }
}

TargetBitmap
TextMatchIndex::MatchAll(const std::string& text,
                         bool phrase,
                         uint32_t parameter) {
    RefreshReader();
    const auto count = static_cast<size_t>(Count());
    auto match = wrapper_->text_match(text, phrase, parameter);
    TargetBitmap hits(match.coverage());
    match.match_into(hits);
    if (hits.size() > count) {
        hits.resize(count);
    }
    return hits;
}

TargetBitmap
TextMatchIndex::MatchQuery(const std::string& query,
                           uint32_t min_should_match) {
    tracer::AutoSpan span("TextMatchIndex::MatchQuery", tracer::GetRootSpan());
    return MatchAll(query, false, min_should_match);
}

TargetBitmap
TextMatchIndex::PhraseMatchQuery(const std::string& query, uint32_t slop) {
    tracer::AutoSpan span("TextMatchIndex::PhraseMatchQuery",
                          tracer::GetRootSpan());
    return MatchAll(query, true, slop);
}

TargetBitmap
TextMatchIndex::FuzzyMatchQuery(const std::string& query,
                                uint32_t max_edit_distance) {
    tracer::AutoSpan span("TextMatchIndex::FuzzyMatchQuery",
                          tracer::GetRootSpan());
    RefreshReader();
    TargetBitmap bitset(static_cast<size_t>(Count()));
    TruncateToSearcherCoverage(
        bitset, wrapper_->fuzzy_match_query(query, max_edit_distance, &bitset));
    return bitset;
}

// Evaluate wanted rows only until they are this fraction of all rows.
constexpr int64_t kLookupShare = 8;
// Bound the cost of rewinding posting lists for out-of-order batches.
constexpr int kMaxOffsetBatches = 64;

struct TextMatchQuery::State {
    std::shared_ptr<TantivyIndexWrapper> reader;
    std::shared_ptr<const TargetBitmap> valid;
    int64_t covered = 0;
    std::optional<milvus::tantivy::TextMatch> match;
    int64_t lookups{0};
    int offset_batches{0};

    ~State() {
        if (lookups > 0) {
            milvus::monitor::internal_text_match_lookup_docs_total.Increment(
                static_cast<double>(lookups));
        }
    }
};

TextMatchQuery::TextMatchQuery(TextQueryKind kind,
                               std::string_view text,
                               uint32_t parameter)
    : kind(kind), text(text), parameter(parameter) {
}

TextMatchQuery::~TextMatchQuery() = default;

std::optional<TextMatchResult>
TextMatchIndex::Match(TextMatchQuery& query, const TextMatchInput& input) {
    const auto& [requested, visible, start, offsets, mask, length] = input;
    AssertInfo(requested >= 0 && requested <= visible,
               "invalid text match range");
    const bool full = !length && offsets.empty() && mask.empty();
    if (!full && query.kind == TextQueryKind::Fuzzy) {
        return std::nullopt;
    }

    // A concurrent reload can move Count() and the query searcher independently.
    // Only the pinned searcher determines the size of the direct-write buffer.
    if (!query.state_) {
        RefreshReader();
        auto state = std::make_unique<TextMatchQuery::State>();
        state->reader = wrapper_;
        state->covered = Count();
        if (query.kind != TextQueryKind::Fuzzy || query.parameter == 0) {
            state->match = wrapper_->text_match(
                query.text,
                query.kind == TextQueryKind::Phrase,
                query.kind == TextQueryKind::Fuzzy ? 1 : query.parameter);
            state->covered =
                std::min<int64_t>(state->covered, state->match->coverage());
        }
        // Sealed indexes share the immutable bitmap. Growing writes record
        // nulls before indexing, so the published prefix can be copied once.
        if (valid_bitmap_) {
            if (!valid_bitmap_->empty()) {
                state->valid = valid_bitmap_;
                state->covered =
                    std::min<int64_t>(state->covered, valid_bitmap_->size());
            }
        } else if (!is_nested_index_) {
            std::shared_lock<folly::SharedMutex> lock(mutex_);
            if (!null_offset_.empty()) {
                auto valid =
                    std::make_shared<TargetBitmap>(state->covered, true);
                for (auto offset : null_offset_) {
                    if (offset < valid->size()) {
                        valid->reset(offset);
                    }
                }
                state->valid = std::move(valid);
            }
        }
        query.state_ = std::move(state);
    }
    auto& state = *query.state_;
    AssertInfo(state.reader == wrapper_, "text query belongs to another index");
    auto covered = std::min(requested, state.covered);
    if (full) {
        AssertInfo(start == 0, "a full text match must start at row zero");
        TargetBitmap hits(state.match ? state.match->coverage()
                                      : state.covered);
        if (state.match) {
            state.match->match_into(hits);
        } else {
            const auto published =
                wrapper_->fuzzy_match_query(query.text, query.parameter, &hits);
            covered = std::min<int64_t>(covered, published);
        }
        auto valid =
            state.valid ? state.valid->clone() : TargetBitmap(covered, true);
        hits.resize(covered);
        valid.resize(covered);
        if (covered < visible) {
            hits.resize(visible, false);
            valid.resize(visible, false);
        }
        return TextMatchResult{std::move(hits), std::move(valid), covered};
    }

    AssertInfo(!length || (mask.empty() && offsets.empty()),
               "explicit text chunk cannot also select rows");
    const auto size =
        length.value_or(offsets.empty() ? mask.size() : offsets.size());
    AssertInfo(offsets.empty()
                   ? start >= 0 && start <= visible &&
                         size <= static_cast<size_t>(visible - start)
                   : mask.empty() || mask.size() == size,
               "invalid text match selection");
    if (size == 0) {
        return TextMatchResult{TargetBitmap{}, TargetBitmap{}, covered};
    }
    const auto candidates =
        static_cast<int64_t>(mask.empty() ? size : mask.count());
    // A requested chunk has a fixed output range. Only opportunistic
    // selections may switch to the full-result cache based on their size.
    if (!length && (state.lookups + candidates > visible / kLookupShare ||
                    state.offset_batches == kMaxOffsetBatches)) {
        return std::nullopt;
    }

    TextMatchResult result{
        TargetBitmap(size, false), TargetBitmap(size, true), covered};
    // Documents from `covered` on are NULL, even if the index holds them.

    const auto is_valid = [&](int64_t doc) {
        return doc < covered && (!state.valid || (*state.valid)[doc]);
    };
    if (offsets.empty()) {
        const auto indexed =
            static_cast<size_t>(std::clamp<int64_t>(covered - start, 0, size));
        // Borrow aligned masks directly. Only shifted or clipped masks
        // need to be copied before Tantivy reads them.
        auto wanted = mask;
        TargetBitmap copy;
        if (length) {
            result.valid.reset(indexed, size - indexed);
            wanted = result.valid.view();
        } else if (indexed < size || mask.offset() != 0) {
            copy = TargetBitmap(mask);
            copy.reset(indexed, size - indexed);
            wanted = copy.view();
        }
        if (!state.match->match_into(result.hits, start, wanted)) {
            return std::nullopt;
        }
        if (length && state.valid) {
            result.valid.reset();
        } else if (!length && (indexed < size || state.valid)) {
            // Masked slots remain valid, including slots beyond the published prefix.
            result.valid = TargetBitmap(mask);
            result.valid.flip();
        }
        if (indexed > 0 && state.valid) {
            result.valid.view(0, indexed) |= state.valid->view(start, indexed);
        } else if (indexed > 0 && indexed < size) {
            result.valid.set(0, indexed);
        }
    } else {
        // Offsets can repeat and arrive in any order. Go through them by
        // document, one block of documents at a time.
        std::vector<uint32_t> slots;
        slots.reserve(candidates);
        for (size_t i = 0; i < size; ++i) {
            if (!mask.empty() && !mask[i]) {
                continue;
            }
            AssertInfo(offsets[i] >= 0 && offsets[i] < visible,
                       "offset {} is outside {} documents",
                       offsets[i],
                       visible);
            result.valid[i] = is_valid(offsets[i]);
            if (offsets[i] < covered) {
                slots.push_back(i);
            }
        }
        std::sort(slots.begin(), slots.end(), [&](uint32_t a, uint32_t b) {
            return offsets[a] < offsets[b];
        });
        constexpr int32_t kMaxSpan = 8192;
        TargetBitmap wanted;
        TargetBitmap found;
        for (size_t i = 0; i < slots.size();) {
            // Keep both ends tight so consecutive batches can advance the
            // Tantivy cursor without rewinding over a padded range.
            const auto first = offsets[slots[i]];
            auto end = i + 1;
            while (end < slots.size() &&
                   offsets[slots[end]] - first < kMaxSpan) {
                ++end;
            }
            const auto span = offsets[slots[end - 1]] - first + 1;
            wanted.resize(span);
            found.resize(span);
            for (auto j = i; j < end; ++j) {
                wanted.set(offsets[slots[j]] - first);
            }
            if (!state.match->match_into(found, first, wanted.view())) {
                return std::nullopt;
            }
            for (; i < end; ++i) {
                result.hits[slots[i]] = found[offsets[slots[i]] - first];
            }
            wanted.reset();
            found.reset();
        }
    }
    state.lookups += candidates;
    state.offset_batches += !offsets.empty();
    return result;
}

}  // namespace milvus::index
