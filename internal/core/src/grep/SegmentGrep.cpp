// Copyright (C) 2026 Zilliz. All rights reserved.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy at http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.

#include "grep/segment_grep_c.h"
#include <arrow/api.h>
#include <algorithm>
#include <chrono>
#include <arrow/c/bridge.h>
#include <folly/ScopeGuard.h>
#include <fmt/format.h>
#include <limits>
#include <cmath>
#include <unordered_map>
#include <utility>
#include <nlohmann/json.hpp>
#include "common/CGoCatch.h"
#include "common/Json.h"
#include "grep/Grep.h"
#include "grep/GrepBatchReader.h"
#include "grep/GrepJson.h"
#include "grep/GrepResult.h"
#include "grep/IndexCondition.h"
#include "grep/SegmentGrepTestHooks.h"
#include "index/contracts/query/INgramReader.h"
#include "index/contracts/query/ITextMatchReader.h"
#include "log/Log.h"
#include "segcore/ChunkedSegmentSealedImpl.h"
#include "segcore/SegmentInterface.h"
#include "segcore/arrow_field_utils.h"
#include "common/TypesArrow.h"

namespace milvus::grep {
using namespace milvus::segcore;
namespace {
#ifdef MILVUS_GREP_TEST_HOOKS
thread_local std::function<void()> batch_observer_for_testing;
#endif

void
CheckArrow(const arrow::Status& status) {
    if (!status.ok()) {
        auto error = ArrowExportFailure(status);
        auto cleanup =
            folly::makeGuard([&] { free(const_cast<char*>(error.error_msg)); });
        throw SegcoreError(static_cast<ErrorCode>(error.error_code),
                           error.error_msg);
    }
}
void
CheckResultBudget(uint64_t total_bytes, uint64_t limit) {
    if (total_bytes > limit) {
        ThrowInfo(InvalidParameter,
                  fmt::format("grep result budget exceeded "
                              "(quotaAndLimits.limits.maxOutputSize={} bytes): "
                              "actual={} bytes",
                              limit,
                              total_bytes));
    }
}

// Builds the Arrow output and counts its bytes across all input batches.
class GrepResultBuilder {
 public:
    explicit GrepResultBuilder(ResultMode result_mode = ResultMode::Details,
                               const arrow::ListArray* elements = nullptr)
        : result_mode_(result_mode), elements_(elements) {
    }

    int64_t
    Contribution(int64_t position) const {
        if (!elements_)
            return 1;
        const auto count = elements_->value_length(position);
        AssertInfo(!elements_->IsNull(position) && count > 0,
                   "grep candidate must have selected elements");
        return count;
    }

    int64_t
    MatchedUnits() const {
        return matched_units_;
    }

    uint64_t
    TotalBytes() const {
        return total_bytes_;
    }

    void
    Append(const Result& result,
           const std::vector<int64_t>& input_positions,
           uint64_t max_result_bytes) {
        for (size_t i = 0; i < input_positions.size(); ++i) {
            if (!result.Selected(i))
                continue;
            const auto document = [&]() -> GrepResult {
                switch (result_mode_) {
                    case ResultMode::Count:
                        return {GrepCount{result.MatchingLineCount(i)}};
                    case ResultMode::Exists:
                        return {GrepExists{}};
                    default:
                        return {GrepDetailsView{result, i}};
                }
            }();
            const auto encoded = document.Serialize([&](uint64_t size) {
                // Include the envelope and per-row Arrow allowance on every
                // item, before extending the serialized document.
                CheckResultBudget(total_bytes_ + 16 + size, max_result_bytes);
            });
            CheckArrow(positions_.Append(input_positions[i]));
            CheckArrow(details_.Append(encoded));
            total_bytes_ += 16 + encoded.size();
            const auto count = Contribution(input_positions[i]);
            matched_units_ += std::min(
                count, std::numeric_limits<int64_t>::max() - matched_units_);
        }
    }

    std::shared_ptr<arrow::RecordBatch>
    Finish() {
        std::shared_ptr<arrow::Array> positions_array, details_array;
        CheckArrow(positions_.Finish(&positions_array));
        CheckArrow(details_.Finish(&details_array));
        return arrow::RecordBatch::Make(
            arrow::schema(
                {arrow::field("positions", arrow::int64(), false),
                 arrow::field("details",
                              arrow::binary(),
                              false,
                              arrow::key_value_metadata(
                                  {kMilvusDataTypeMetadataKey},
                                  {std::to_string(static_cast<int32_t>(
                                      DataType::JSON))}))}),
            positions_array->length(),
            {positions_array, details_array});
    }

 private:
    ResultMode result_mode_;
    const arrow::ListArray* elements_;
    int64_t matched_units_ = 0;
    uint64_t total_bytes_ = 0;
    arrow::BinaryBuilder details_;
    arrow::Int64Builder positions_;
};

// Retains taken column views, owned strings or LOB Arrow buffers until
// matching and result copying for this read batch have finished.
struct GrepInputBatch {
    int64_t count = 0;
    int64_t input_begin = 0;
    TakeResultPtr taken;
    const std::string_view* values = nullptr;
    const Json* json_values = nullptr;
    bool is_json = false;
    ValidityView validity;
    std::unique_ptr<DataArray> owned;
    std::optional<TextReadBatch> text_views;
    std::vector<int64_t> owned_positions;

    void
    NextTakeBatch(int64_t first_offset, int64_t remaining, int64_t rows) {
        AssertInfo(first_offset >= 0 && first_offset < rows,
                   "grep offset out of range");
        TakeBatch data;
        AssertInfo(taken && taken->NextBatch(&data) && data.size > 0 &&
                       data.size <= remaining,
                   "incomplete grep take batch");
        count = data.size;
        AssertInfo(!data.data_skipped,
                   "grep take batch unexpectedly skipped values");
        if (is_json)
            json_values = data.values.data_as<Json>();
        else
            values = data.values.data_as<std::string_view>();
        validity = data.validity;
    }

    bool
    IsTaken() const {
        return taken != nullptr;
    }

    std::optional<std::string_view>
    RawText(int64_t index) const {
        if (taken) {
            if (validity && !validity[index])
                return std::nullopt;
            return is_json ? json_values[index].data() : values[index];
        }
        if (!owned_positions.empty()) {
            index = owned_positions[index];
        }
        if (text_views) {
            if (!text_views->validity.empty() && !text_views->validity[index])
                return std::nullopt;
            return text_views->payload.values[index];
        }
        const auto& validity = GetFieldDataRowValidData(*owned);
        if (!validity.empty() && !validity[index]) {
            return std::nullopt;
        }
        const auto& scalars = owned->scalars();
        return is_json ? scalars.json_data().data(index)
                       : scalars.string_data().data(index);
    }
};

// Keep one owned value per distinct TEXT offset and preserve input positions.
std::vector<int64_t>
UniqueTextOffsets(const FieldMeta& meta,
                  const int64_t* offsets,
                  GrepInputBatch& batch) {
    const auto end = offsets + batch.count;
    const bool unique_sorted =
        std::adjacent_find(
            offsets, end, [](int64_t a, int64_t b) { return a >= b; }) == end;
    if (meta.get_data_type() != DataType::TEXT || unique_sorted)
        return {};
    std::unordered_map<int64_t, int64_t> positions;
    std::vector<int64_t> unique_offsets;
    positions.reserve(batch.count);
    unique_offsets.reserve(batch.count);
    batch.owned_positions.reserve(batch.count);
    for (int64_t i = 0; i < batch.count; ++i) {
        auto [entry, inserted] =
            positions.try_emplace(offsets[i], unique_offsets.size());
        if (inserted)
            unique_offsets.push_back(offsets[i]);
        batch.owned_positions.push_back(entry->second);
    }
    if (unique_offsets.size() == static_cast<size_t>(batch.count)) {
        batch.owned_positions.clear();
        return {};
    }
    return unique_offsets;
}

void
ReadOwnedGrepBatch(const SegmentInternalInterface* segment,
                   const std::shared_ptr<const SegmentReadSnapshot>& snapshot,
                   milvus::OpContext* op_ctx,
                   const FieldMeta& meta,
                   const int64_t* offsets,
                   GrepInputBatch& batch) {
    auto unique = UniqueTextOffsets(meta, offsets, batch);
    batch.owned =
        BulkSubscriptWithSnapshot(segment,
                                  snapshot,
                                  op_ctx,
                                  meta.get_id(),
                                  meta,
                                  unique.empty() ? offsets : unique.data(),
                                  unique.empty() ? batch.count : unique.size());
}

folly::SemiFuture<GrepInputBatch>
ReadOwnedGrepBatchAsync(
    const ChunkedSegmentSealedImpl* segment,
    const std::shared_ptr<
        const ChunkedSegmentSealedImpl::PublishedSegmentState>& snapshot,
    milvus::OpContext* op_ctx,
    const FieldMeta& meta,
    const int64_t* offsets,
    int64_t count,
    int64_t input_begin,
    ChunkedSegmentSealedImpl::TextReadWindow* window = nullptr,
    int64_t* next_input = nullptr,
    bool* has_async_io = nullptr) {
    GrepInputBatch batch;
    batch.count = count;
    batch.input_begin = input_begin;
    auto unique = UniqueTextOffsets(meta, offsets, batch);
    if (window && !unique.empty()) {
        // A prefix in deduplicated space need not be a prefix of logical rows.
        // Keep the original read size and position mapping for this window.
        batch.count = std::min(count, window->max_lob_rows);
        batch.owned_positions.clear();
        unique = UniqueTextOffsets(meta, offsets, batch);
        window->rows_read = batch.count;
        window->lob_rows_read = 0;
        window = nullptr;
        if (has_async_io)
            *has_async_io = true;
    }
    auto future = segment->bulk_subscript_text_views_async_from_state(
        snapshot,
        op_ctx,
        meta.get_id(),
        unique.empty() ? offsets : unique.data(),
        unique.empty() ? batch.count : unique.size(),
        window);
    if (window) {
        batch.count = window->rows_read;
        if (has_async_io)
            *has_async_io = window->lob_rows_read > 0;
    } else if (has_async_io && unique.empty()) {
        *has_async_io = true;
    }
    if (next_input)
        *next_input = input_begin + batch.count;
    return std::move(future).deferValue(
        [batch = std::move(batch)](TextReadBatch&& data) mutable {
            batch.text_views = std::move(data);
            return std::move(batch);
        });
}

// Retain a request reader while deciding whether to query it. Preparation does not
// enumerate postings; a successful probe can finish without candidate lookup.
struct GrepIndex {
    index::IIndexReaderBasePtr owner;
    const index::INgramReader* ngram_reader = nullptr;
    const index::ITextMatchReader* text_reader = nullptr;
    RegexLiteralCondition condition;
};

enum class GrepMode { Scan, Probe, Index };

constexpr int64_t kProbeMinRows = 32;
constexpr int64_t kProbeMaxRows = 256;
constexpr size_t kProbeMaxBytes = 256 * 1024;

struct GrepProbeBudget {
    int64_t row_limit;
    int64_t rows = 0;
    size_t bytes = 0;
    int64_t largest_batch = 0;
    bool exhausted = false;

    int64_t
    NextReadCount(int64_t available, int64_t remaining_matches) const {
        const auto growth = rows == 0 ? kProbeMinRows : largest_batch * 2;
        return std::min(
            {available, row_limit - rows, remaining_matches, growth});
    }

    void
    TrimAndCharge(GrepInputBatch& batch) {
        // Probe only borrows VARCHAR views. Inspect lengths before passing any
        // value to the matcher; an oversized value stays in the index suffix.
        const auto available = batch.count;
        int64_t accepted = 0;
        while (accepted < available && rows < row_limit) {
            const auto value = batch.RawText(accepted);
            const auto length = value ? value->size() : 0;
            if (length > kProbeMaxBytes - bytes) {
                exhausted = true;
                break;
            }
            bytes += length;
            ++rows;  // NULLs, empty values, and repeated positions also count.
            ++accepted;
        }
        batch.count = accepted;
        largest_batch = std::max(largest_batch, accepted);
        exhausted = exhausted || rows == row_limit || bytes == kProbeMaxBytes;
    }
};

// Creates sealed, whole-field readers with complete row coverage.
// Loading errors propagate; they are not index ineligibility.
std::optional<GrepIndex>
PrepareGrepIndex(const SegmentInternalInterface* segment,
                 milvus::OpContext* op_ctx,
                 const FieldMeta& meta,
                 const Plan& plan,
                 int64_t size,
                 int64_t rows,
                 bool use_inverted_index) {
    if (segment->type() != SegmentType::Sealed || size == 0) {
        return std::nullopt;
    }
    const auto registrations = segment->IndexRegistrations(meta.get_id());
    if (std::none_of(registrations.begin(),
                     registrations.end(),
                     [use_inverted_index](const auto& r) {
                         return r.kind == (use_inverted_index
                                               ? IndexKind::Text
                                               : IndexKind::Ngram) &&
                                r.json_path.empty();
                     })) {
        return std::nullopt;
    }
    auto condition = DecodeLiteralConditionTree(plan.ConditionPayload());
    if (use_inverted_index)
        condition = PlanTextMatchCondition(condition);
    if (condition.IsTrue()) {
        return std::nullopt;
    }
    const auto capabilities =
        segment->ResolveIndexCapability(op_ctx, meta.get_id());
    for (const auto& entry : capabilities.entries()) {
        if (!(use_inverted_index ? entry.caps.text_match
                                 : entry.caps.ngram_candidates) ||
            entry.caps.nested || !entry.json_path.empty() ||
            entry.value_type != meta.get_data_type()) {
            continue;
        }
        auto owner = segment->CreateIndexReader(op_ctx, entry.key);
        if (!owner || owner->CoordDomain() != index::Domain::Row ||
            owner->Count() != rows ||
            owner->ValueType() != meta.get_data_type()) {
            continue;
        }
        if (use_inverted_index) {
            const auto* reader =
                dynamic_cast<const index::ITextMatchReader*>(owner.get());
            if (!reader)
                continue;
            return GrepIndex{
                std::move(owner), nullptr, reader, std::move(condition)};
        }
        const auto* reader =
            dynamic_cast<const index::INgramReader*>(owner.get());
        if (!reader || !reader->CanHandleConditionTree(condition)) {
            continue;
        }
        return GrepIndex{
            std::move(owner), reader, nullptr, std::move(condition)};
    }
    return std::nullopt;
}

TargetBitmap
BuildGrepCandidates(const GrepIndex& index,
                    const int64_t* offsets,
                    int64_t size,
                    int64_t rows) {
    TargetBitmap candidates(static_cast<size_t>(rows), false);
    for (int64_t i = 0; i < size; ++i) {
        // Only valid row IDs can address the bitmap. Selection retains invalid
        // offsets for read-time validation and preserves repeated input rows.
        if (offsets[i] >= 0 && offsets[i] < rows) {
            candidates.set(offsets[i]);
        }
    }
    if (index.ngram_reader) {
        index.ngram_reader->ConditionTreeCandidates(index.condition,
                                                    candidates);
    } else {
        const auto evaluate = [&](const auto& self,
                                  const RegexLiteralCondition& node,
                                  TargetBitmap& result) -> void {
            using Op = RegexLiteralCondition::Op;
            switch (node.op) {
                case Op::True:
                    return;
                case Op::Literal:
                    result &=
                        index.text_reader->PhraseMatchQuery(node.literal, 0);
                    return;
                case Op::And:
                    for (const auto& child : node.children) {
                        self(self, child, result);
                        if (result.none())
                            break;
                    }
                    return;
                case Op::Or: {
                    TargetBitmap combined(result.size(), false);
                    for (const auto& child : node.children) {
                        auto branch = result.clone();
                        self(self, child, branch);
                        combined |= branch;
                    }
                    result = std::move(combined);
                    return;
                }
            }
        };
        evaluate(evaluate, index.condition, candidates);
    }
    return candidates;
}

struct GrepMatchProgress {
    int64_t scanned = 0;
    int64_t consumed = 0;
};

template <typename Check>
GrepMatchProgress
MatchGrepBatch(const GrepInputBatch& batch,
               int64_t begin,
               const int64_t* original_positions,
               Session& session,
               const CGrepScanOptions& opt,
               int64_t scanned_rows,
               GrepResultBuilder& output,
               JsonPathProjector* projector,
               const Check& check) {
    std::vector<std::string_view> texts;
    std::vector<int64_t> input_positions;
    int64_t consumed = 0;
    int64_t scanned = 0;
    while (consumed < batch.count && output.MatchedUnits() < opt.limit &&
           (opt.max_scan_rows == 0 ||
            scanned_rows + scanned < opt.max_scan_rows)) {
        check();
        texts.clear();
        input_positions.clear();
        const auto quota = opt.limit - output.MatchedUnits();
        int64_t potential_units = 0;
        // Bound the group by possible contributions, so a document with many
        // elements can satisfy the quota without matching the rest of the batch.
        // Only selected documents are charged by Append; misses consume no quota.
        // Matching groups are bounded by the read batch and remaining quota.
        // Prefetched rows stay owned/pinned until this read batch ends.
        const auto group_size =
            std::min<int64_t>(opt.batch_size, batch.count - consumed);
        const auto group_end = consumed + group_size;
        while (consumed < group_end && potential_units < quota) {
            if ((consumed % 64) == 0)
                check();
            if (projector && projector->Full())
                break;
            const auto index = consumed++;
            auto raw = batch.RawText(index);
            if (!raw)
                continue;
            if (projector) {
                if (!projector->Append(*raw, batch.IsTaken()))
                    continue;
            } else {
                texts.push_back(*raw);
            }
            input_positions.push_back(
                original_positions ? original_positions[index] : begin + index);
            potential_units +=
                std::min(output.Contribution(input_positions.back()),
                         quota - potential_units);
        }
        if (projector)
            projector->Finish(texts);
        if (texts.empty()) {
            if (projector)
                projector->Reset();
            continue;
        }

        const auto remaining = opt.max_result_bytes - output.TotalBytes();
        if (remaining == 0)
            ThrowInfo(
                InvalidParameter,
                fmt::format("grep result budget exceeded "
                            "(quotaAndLimits.limits.maxOutputSize={} bytes): "
                            "remaining=0 bytes",
                            opt.max_result_bytes));
        // The request cancellation token is the only execution deadline.
        auto result = session.ExecuteBatch(texts, remaining);
        scanned += texts.size();
        output.Append(result, input_positions, opt.max_result_bytes);
        CheckResultBudget(output.TotalBytes(), opt.max_result_bytes);
        if (projector)
            projector->Reset();
    }
    return {scanned, consumed};
}

std::shared_ptr<arrow::RecordBatch>
ExecuteGrepScan(const SegmentInternalInterface* segment,
                const int64_t* offsets,
                int64_t size,
                const arrow::ListArray* elements,
                const CGrepScanOptions& opt,
                std::string_view json_pointer,
                const std::vector<std::string_view>& patterns,
                const folly::CancellationToken& cancel_token) {
    const bool debug_enabled = VLOG_IS_ON(GLOG_DEBUG);
    const auto started = debug_enabled
                             ? std::chrono::steady_clock::now()
                             : std::chrono::steady_clock::time_point{};
    AssertInfo(size >= 0 && (size == 0 || offsets), "invalid grep offsets");
    AssertInfo(opt.batch_size > 0 && opt.limit > 0 && opt.max_regex_bytes > 0 &&
                   opt.max_dfa_cache_bytes > 0 && opt.max_result_bytes > 0 &&
                   opt.max_scan_rows >= 0,
               "invalid grep service budgets or limit");
    AssertInfo(opt.pattern_kind <= 1 && opt.case_mode <= 1 &&
                   opt.boundary <= 2 && opt.has_max_count <= 1 &&
                   opt.result_mode <= 2 && opt.only_matching <= 1 &&
                   opt.use_inverted_index <= 1,
               "invalid normalized grep options");
    auto check = [&] {
        if (cancel_token.isCancellationRequested()) {
            ThrowInfo(FollyCancel, "grep cancelled");
        }
    };
    check();
    // A lease prevents sealed publication/reopen while batch views are read.
    std::shared_ptr<SegmentReadLease> lease;
    if (segment->type() == SegmentType::Sealed) {
        auto sealed = dynamic_cast<const ChunkedSegmentSealedImpl*>(segment);
        AssertInfo(sealed, "grep requires a sealed read lease");
        lease = sealed->AcquireReadLease(cancel_token);
    }
    const auto schema = segment->get_schema_snapshot();
    const FieldId field(opt.field_id);
    const auto& meta = (*schema)[field];
    const auto type = meta.get_data_type();
    const bool is_json = type == DataType::JSON;
    AssertInfo(is_json || type == DataType::VARCHAR || type == DataType::TEXT,
               "grep requires a VarChar, Text or JSON field");
    AssertInfo(is_json || json_pointer.empty(),
               "grep json_pointer is only allowed on JSON fields");
    std::optional<JsonPathProjector> projector;
    if (!json_pointer.empty())
        projector.emplace(json_pointer);
    if (opt.has_max_count && opt.max_count == 0) {
        // Like rg, a zero matching-line cap skips regex compilation. Keep
        // request validation and cancellation checks, but do not read text
        // or query the index when no matching lines can be returned.
        return GrepResultBuilder{}.Finish();
    }
    auto plan = grep::Plan::Compile(
        patterns,
        {static_cast<grep::PatternKind>(opt.pattern_kind),
         static_cast<grep::CaseMode>(opt.case_mode),
         static_cast<grep::Boundary>(opt.boundary),
         opt.has_max_count ? std::optional<uint64_t>(opt.max_count)
                           : std::nullopt,
         opt.before_context,
         opt.after_context,
         static_cast<grep::ResultMode>(opt.result_mode),
         opt.only_matching != 0,
         opt.max_columns},
        {opt.max_regex_bytes, opt.max_dfa_cache_bytes});
    auto session = plan.CreateSession();
    folly::CancellationCallback cancel(
        cancel_token,
        [token = session.GetCancellationToken()] { token.Cancel(); });
    milvus::OpContext op_ctx(cancel_token);
    const auto snapshot = segment->CaptureReadSnapshot();
    const auto rows = segment->get_row_count();
    const bool can_take =
        is_json || (type == DataType::VARCHAR && segment->HasFieldData(field));
    const auto growing_column =
        can_take && !snapshot ? segment->GetColumn(field) : nullptr;
    const auto* view_column = snapshot && can_take ? snapshot->GetColumn(field)
                                                   : growing_column.get();
    const bool use_views = view_column != nullptr;
    const auto target = is_json ? TargetType::Json : TargetType::StringView;
    auto index = is_json ? std::nullopt
                         : PrepareGrepIndex(segment,
                                            &op_ctx,
                                            meta,
                                            plan,
                                            size,
                                            rows,
                                            opt.use_inverted_index != 0);
    // A borrowed view lets Probe check byte lengths without materializing an
    // unbounded batch. Text inverted indexes always filter before reading.
    auto mode = !index ? GrepMode::Scan
                : index->ngram_reader && type == DataType::VARCHAR && use_views
                    ? GrepMode::Probe
                    : GrepMode::Index;
    // Saturate before multiplying: unlike the former policy, all positive
    // limits may use Probe, including values larger than INT64_MAX / 2.
    const auto probe_row_budget =
        std::min(size,
                 opt.limit >= kProbeMaxRows / 2
                     ? kProbeMaxRows
                     : std::max(kProbeMinRows, 2 * opt.limit));
    GrepProbeBudget probe{probe_row_budget};
    const bool probe_started = mode == GrepMode::Probe;
    const auto original_size = size;
    std::vector<int64_t> selected_offsets, original_positions;
    bool using_index = false;
    const auto select_candidates = [&](int64_t start) {
        auto candidates =
            BuildGrepCandidates(*index, offsets + start, size - start, rows);
        index.reset();
        check();
        const auto capacity =
            std::min<int64_t>(size - start, candidates.count());
        selected_offsets.reserve(capacity);
        original_positions.reserve(capacity);
        for (int64_t i = start; i < size; ++i) {
            const auto offset = offsets[i];
            // Do not prune invalid offsets: leave validation to the consuming
            // read path, which may stop before an unused suffix.
            if (offset < 0 || offset >= rows || candidates[offset]) {
                selected_offsets.push_back(offset);
                original_positions.push_back(i);
            }
        }
        offsets = selected_offsets.data();
        size = static_cast<int64_t>(selected_offsets.size());
        using_index = true;
    };
    if (mode == GrepMode::Index) {
        select_candidates(0);
    }
    const auto* read_column = use_views ? view_column : nullptr;
    GrepResultBuilder output(static_cast<ResultMode>(opt.result_mode),
                             elements);
    int64_t begin = 0;
    int64_t window_end = 0;
    int64_t scanned_rows = 0;
    const auto scan_limit_reached = [&] {
        return opt.max_scan_rows > 0 && scanned_rows >= opt.max_scan_rows;
    };
    auto* chunked = dynamic_cast<const ChunkedSegmentSealedImpl*>(segment);
    auto published = chunked
                         ? ChunkedSegmentSealedImpl::ToPublishedState(snapshot)
                         : nullptr;
    std::unique_ptr<GrepBatchReader<GrepInputBatch>> prefetched;
    bool zero_hit = false;
    constexpr int64_t kTextWindowFactor = 8;
    constexpr int64_t kMaxTextWindowRowsCap = 8192;
    if (type == DataType::TEXT && !meta.is_external_field() && published &&
        published->fields->has_field(field) &&
        snapshot->GetColumn(field) != nullptr) {
        const int64_t max_window_rows =
            opt.batch_size >= kMaxTextWindowRowsCap / kTextWindowFactor
                ? kMaxTextWindowRowsCap
                : opt.batch_size * kTextWindowFactor;
        const bool widen_text_reads =
            max_window_rows > opt.batch_size && size > opt.batch_size;
        prefetched = std::make_unique<GrepBatchReader<GrepInputBatch>>(
            [&,
             next = int64_t{0},
             window_rows = opt.batch_size,
             max_window_rows,
             widen_text_reads]() mutable
            -> std::optional<GrepBatchReader<GrepInputBatch>::SubmittedBatch> {
                if (next >= size)
                    return std::nullopt;
                check();
                const auto start = next;
                const auto target = std::min<int64_t>(
                    widen_text_reads ? window_rows : opt.batch_size,
                    size - start);
                for (int64_t i = start; i < start + target; ++i) {
                    AssertInfo(offsets[i] >= 0 && offsets[i] < rows,
                               "grep offset out of range");
                }
                ChunkedSegmentSealedImpl::TextReadWindow window{opt.batch_size};
                bool has_async_io = false;
                auto batch = ReadOwnedGrepBatchAsync(chunked,
                                                     published,
                                                     &op_ctx,
                                                     meta,
                                                     offsets + start,
                                                     target,
                                                     start,
                                                     &window,
                                                     &next,
                                                     &has_async_io);
                if (widen_text_reads)
                    window_rows = window.NextReadSize(max_window_rows);
                return GrepBatchReader<GrepInputBatch>::SubmittedBatch{
                    std::move(batch), has_async_io};
            });
    }
    while (begin < size && output.MatchedUnits() < opt.limit) {
#ifdef MILVUS_GREP_TEST_HOOKS
        if (batch_observer_for_testing) {
            batch_observer_for_testing();
        }
#endif
        check();
        // Preserve complete input positions. NGRAM-rejected rows and NULLs
        // do not consume the threshold; Probe scans share the same counter.
        if (scan_limit_reached()) {
            LOG_WARN(
                "Grep scan reached row threshold; results may be incomplete: "
                "segmentID={}, maxScanRows={}, scannedRows={}, begin={}, "
                "size={}",
                segment->get_segment_id(),
                opt.max_scan_rows,
                scanned_rows,
                begin,
                size);
            break;
        }
        if (prefetched) {
            const int64_t remaining_quota = opt.limit - output.MatchedUnits();
            size_t max_prefetch =
                GrepBatchReader<GrepInputBatch>::kPrefetchBatches;
            if (remaining_quota <= opt.batch_size && !zero_hit) {
                max_prefetch = 1;
            }
            if (opt.max_scan_rows > 0) {
                const int64_t remaining_scan = opt.max_scan_rows - scanned_rows;
                max_prefetch = std::min<size_t>(
                    max_prefetch,
                    static_cast<size_t>((remaining_scan - 1) / opt.batch_size));
            }
            auto next_batch = prefetched->Next(max_prefetch);
            if (!next_batch) {
                begin = size;
                break;
            }
            auto batch = std::move(*next_batch);
            check();
            const auto* batch_positions =
                using_index ? original_positions.data() + batch.input_begin
                            : nullptr;
            const auto matched_before = output.MatchedUnits();
            const auto progress =
                MatchGrepBatch(batch,
                               batch.input_begin,
                               batch_positions,
                               session,
                               opt,
                               scanned_rows,
                               output,
                               projector ? &*projector : nullptr,
                               check);
            zero_hit = output.MatchedUnits() == matched_before;
            scanned_rows += progress.scanned;
            begin = batch.input_begin + progress.consumed;
            continue;
        }
        if (mode == GrepMode::Index && !using_index) {
            // A VARCHAR probe only materializes the unread suffix after its
            // budget is exhausted. All mapped positions remain input-relative.
            select_candidates(begin);
            begin = window_end = 0;
            if (size == 0)
                break;
        }
        if (begin == window_end) {
            window_end =
                begin + std::min<int64_t>(opt.batch_size, size - begin);
        }
        auto input_count =
            mode == GrepMode::Probe
                ? probe.NextReadCount(window_end - begin,
                                      opt.limit - output.MatchedUnits())
                : window_end - begin;
        const int64_t* read_offsets = offsets + begin;
        int64_t read_count = input_count;
        if (!use_views) {
            // Owned/TEXT readers consume the complete logical read batch.
            for (int64_t i = 0; i < input_count; ++i) {
                AssertInfo(read_offsets[i] >= 0 && read_offsets[i] < rows,
                           "grep offset out of range");
            }
        }
        if (read_count != 0) {
            GrepInputBatch batch;
            batch.is_json = is_json;
            batch.count = read_count;
            if (read_column != nullptr) {
                batch.taken = read_column->Take(
                    &op_ctx,
                    {OffsetView::From(read_offsets, read_count),
                     target,
                     nullptr,
                     TakePinPolicy::CurrentCell});
                AssertInfo(batch.taken != nullptr,
                           "grep column does not support Take");
                batch.NextTakeBatch(read_offsets[0], read_count, rows);
                if (growing_column) {
                    // Growing historically validates one block run (including
                    // its lookahead) against the row count captured at entry.
                    const auto checked =
                        batch.count + (batch.count < read_count);
                    for (int64_t i = 1; i < checked; ++i) {
                        AssertInfo(
                            read_offsets[i] >= 0 && read_offsets[i] < rows,
                            "grep offset out of range");
                    }
                    // The next configured window starts at the first unread
                    // offset, as before. No caller needs the physical block id.
                    read_count = input_count = batch.count;
                    window_end = begin + input_count;
                }
            } else {
                ReadOwnedGrepBatch(
                    segment, snapshot, &op_ctx, meta, read_offsets, batch);
            }
            int64_t consumed = 0;
            while (true) {
                if (mode == GrepMode::Probe) {
                    probe.TrimAndCharge(batch);
                }
                const auto progress = MatchGrepBatch(
                    batch,
                    begin + consumed,
                    using_index ? original_positions.data() + begin + consumed
                                : nullptr,
                    session,
                    opt,
                    scanned_rows,
                    output,
                    projector ? &*projector : nullptr,
                    check);
                scanned_rows += progress.scanned;
                consumed += progress.consumed;
                if (consumed == read_count ||
                    output.MatchedUnits() >= opt.limit ||
                    (mode == GrepMode::Probe && probe.exhausted) ||
                    scan_limit_reached()) {
                    break;
                }
                batch.NextTakeBatch(
                    read_offsets[consumed], read_count - consumed, rows);
            }
            if (consumed < read_count) {
                input_count = consumed;
            }
        }
        begin += input_count;
        if (mode == GrepMode::Probe && probe.exhausted) {
            // The next iteration queries only the unread suffix. If input is
            // exhausted or the limit is satisfied, no lookup is needed.
            mode = GrepMode::Index;
        }
    }
    if (prefetched)
        prefetched->Close();
    check();
    auto result = output.Finish();
    if (debug_enabled) {
        const auto elapsed = std::chrono::duration<double>(
                                 std::chrono::steady_clock::now() - started)
                                 .count();
        LOG_DEBUG(
            "grep execution finished: segmentID={}, fieldID={}, path={}, "
            "inputRows={}, selectedRows={}, elapsedMs={}",
            segment->get_segment_id(),
            opt.field_id,
            using_index ? (probe_started ? "probe_then_index" : "index_only")
                        : (probe_started ? "probe_only" : "scan"),
            original_size,
            result->num_rows(),
            elapsed * 1000);
    }
    return result;
}
}  // namespace

#ifdef MILVUS_GREP_TEST_HOOKS
std::function<void()>
SetSegmentGrepBatchObserverForTesting(std::function<void()> observer) {
    return std::exchange(batch_observer_for_testing, std::move(observer));
}
#endif
}  // namespace milvus::grep

CStatus
ScanGrep(void* segment,
         struct ArrowSchema* input_schema,
         struct ArrowArray* input_array,
         const CGrepScanRequest* request,
         ArrowSchema* out_schema,
         ArrowArray* out_array,
         void* cancellation_source) {
    try {
        AssertInfo(segment && request && out_schema && out_array,
                   "null grep argument");
        AssertInfo(request->json_pointer_bytes == 0 ||
                       request->json_pointer != nullptr,
                   "grep json_pointer_bytes requires non-null json_pointer");
        const std::string_view json_pointer =
            request->json_pointer_bytes == 0
                ? std::string_view{}
                : std::string_view(
                      reinterpret_cast<const char*>(request->json_pointer),
                      request->json_pointer_bytes);
        const auto* options = &request->options;
        const auto* patterns = request->patterns;
        const auto pattern_bytes = request->pattern_bytes;
        const auto* lengths = request->lengths;
        const auto pattern_count = request->pattern_count;
        AssertInfo(!out_schema->release && !out_array->release,
                   "grep outputs must be empty");
        auto cleanup = folly::makeGuard([&] {
            if (out_array->release)
                out_array->release(out_array);
            if (out_schema->release)
                out_schema->release(out_schema);
        });
        AssertInfo(
            pattern_count > 0 && lengths && (pattern_bytes == 0 || patterns),
            "invalid grep patterns");
        std::vector<std::string_view> views;
        uint64_t consumed = 0;
        for (uint32_t i = 0; i < pattern_count; ++i) {
            AssertInfo(lengths[i] <= pattern_bytes - consumed,
                       "invalid grep pattern lengths");
            views.emplace_back(
                pattern_bytes == 0
                    ? ""
                    : reinterpret_cast<const char*>(patterns + consumed),
                lengths[i]);
            consumed += lengths[i];
        }
        AssertInfo(consumed == pattern_bytes, "grep pattern bytes mismatch");
        AssertInfo(input_schema && input_array, "null grep input record");
        auto imported = arrow::ImportRecordBatch(input_array, input_schema);
        if (!imported.ok()) {
            ThrowInfo(milvus::segcore::ArrowExportErrorCode(imported.status()),
                      "import grep input record: {}",
                      imported.status().ToString());
        }
        auto input = std::move(imported).ValueOrDie();
        const auto columns = input->schema()->GetAllFieldIndices(
            milvus::segcore::kSegOffsetFieldName);
        AssertInfo(columns.size() == 1,
                   "grep input requires one {} column",
                   milvus::segcore::kSegOffsetFieldName);
        auto offsets = std::dynamic_pointer_cast<arrow::Int64Array>(
            input->column(columns[0]));
        AssertInfo(
            offsets && offsets->null_count() == 0 &&
                offsets->length() == input->num_rows(),
            "grep offsets must be non-null Int64 aligned with input rows");
        const auto element_columns = input->schema()->GetAllFieldIndices(
            milvus::segcore::kQueryElementIndicesFieldName);
        AssertInfo(element_columns.size() <= 1,
                   "duplicate grep element column");
        std::shared_ptr<arrow::ListArray> elements;
        if (!element_columns.empty()) {
            elements = std::dynamic_pointer_cast<arrow::ListArray>(
                input->column(element_columns[0]));
            AssertInfo(elements &&
                           elements->value_type()->id() == arrow::Type::INT32 &&
                           elements->length() == input->num_rows(),
                       "grep element column must be List<Int32> aligned with "
                       "input rows");
        }
        auto token =
            cancellation_source
                ? static_cast<folly::CancellationSource*>(cancellation_source)
                      ->getToken()
                : folly::CancellationToken{};
        std::shared_ptr<arrow::RecordBatch> scan_result;
        try {
            scan_result = milvus::grep::ExecuteGrepScan(
                static_cast<milvus::segcore::SegmentInternalInterface*>(
                    segment),
                offsets->raw_values(),
                input->num_rows(),
                elements.get(),
                *options,
                json_pointer,
                views,
                token);
        } catch (const milvus::grep::GrepError& error) {
            using namespace milvus;
            using grep::Status;
            std::string reason = error.what();
            if (error.operation() == grep::Operation::Compile &&
                error.status() == Status::EngineBuildError) {
                reason = fmt::format(
                    "grep regex compilation failed "
                    "(function.grep.maxRegexBytes={} bytes, "
                    "function.grep.maxDFACacheBytes={} bytes): {}",
                    options->max_regex_bytes,
                    options->max_dfa_cache_bytes,
                    error.what());
            } else if (error.operation() == grep::Operation::Execute &&
                       error.status() == Status::ResourceLimit) {
                reason = fmt::format(
                    "grep result generation failed "
                    "(quotaAndLimits.limits.maxOutputSize={} bytes): {}",
                    options->max_result_bytes,
                    error.what());
            }
            // Keep the code assigned at construction without truncating the
            // added configuration context through Grep's bounded diagnostic.
            throw SegcoreError(error.get_error_code(), reason);
        }
        auto status =
            arrow::ExportRecordBatch(*scan_result, out_array, out_schema);
        if (!status.ok())
            return milvus::segcore::ArrowExportFailure(status);
        cleanup.dismiss();
        return milvus::SuccessCStatus();
    } catch (const folly::FutureCancellation& error) {
        return milvus::FailureCStatus(milvus::FollyCancel, error.what());
    } catch (const folly::FutureTimeout& error) {
        return milvus::FailureCStatus(milvus::FollyOtherException,
                                      error.what());
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}
