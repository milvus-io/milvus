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

#include "index/growing/TantivyGrowingTextIndex.h"

#include <algorithm>
#include <cstdint>
#include <exception>
#include <limits>
#include <utility>

#include "common/EasyAssert.h"
#include "index/Families.h"
#include "index/Meta.h"
#include "index/Utils.h"
#include "index/scalar/text/TextIndexArtifact.h"
#include "index/scalar/text/TextIndexReader.h"

namespace milvus::index {
namespace {

constexpr int64_t kMaxTantivyDocuments =
    static_cast<int64_t>(std::numeric_limits<uint32_t>::max());

const char*
RequireCString(const char* value, const char* label) {
    AssertInfo(value != nullptr, "growing Tantivy {} must not be null", label);
    return value;
}

int64_t
CheckedBatchEnd(int64_t row_begin, size_t row_count) {
    if (row_begin < 0 || row_begin > kMaxTantivyDocuments ||
        row_count > static_cast<size_t>(kMaxTantivyDocuments - row_begin)) {
        ThrowInfo(UnexpectedError,
                  "growing Tantivy text row range [{}, {} rows) is outside "
                  "the uint32 document domain",
                  row_begin,
                  row_count);
    }
    return row_begin + static_cast<int64_t>(row_count);
}

// A growing text writer commits on a periodic cadence, so its arena is flushed
// again every interval and a large budget buys nothing: it only holds more dirty
// memory per growing segment. Keep the small growing budget for a real cadence
// and the large build budget for the INT64_MAX sentinel ("never commit on a
// timer"), which is how a sealed/interim build is expressed — that build wants
// as few memory-budget flushes as possible because each one is a segment it
// would otherwise have to rewrite.
uintptr_t
WriterMemoryBudget(int64_t commit_interval_in_ms) {
    return commit_interval_in_ms == std::numeric_limits<int64_t>::max()
               ? milvus::tantivy::DEFAULT_OVERALL_MEMORY_BUDGET_IN_BYTES
               : milvus::tantivy::GROWING_TEXT_MEMORY_BUDGET_IN_BYTES;
}

}  // namespace

TantivyGrowingTextIndex::TantivyGrowingTextIndex(const char* unique_id,
                                                 const char* analyzer_name,
                                                 const char* analyzer_params,
                                                 DataType value_type,
                                                 int64_t commit_interval_in_ms,
                                                 Domain domain,
                                                 const void* prepared_analyzer)
    : writer_(std::make_shared<milvus::tantivy::TantivyIndexWrapper>(
          RequireCString(unique_id, "field name"),
          /*in_ram=*/true,
          "",
          TANTIVY_INDEX_LATEST_VERSION,
          RequireCString(analyzer_name, "analyzer name"),
          RequireCString(analyzer_params, "analyzer parameters"),
          /*analyzer_extra_info=*/"",
          milvus::tantivy::DEFAULT_NUM_THREADS,
          WriterMemoryBudget(commit_interval_in_ms),
          /*enable_background_merge=*/true,
          prepared_analyzer)),
      commit_policy_(commit_interval_in_ms),
      value_type_(value_type),
      domain_(domain) {
    AssertInfo(IsStringDataType(value_type_),
               "growing Tantivy text requires a string value type, got {}",
               static_cast<int>(value_type_));
}

TantivyGrowingTextIndex::OwnedBatch
TantivyGrowingTextIndex::OwnBatch(int64_t document_begin,
                                  const TextBatch& batch) {
    AssertInfo(batch.value_count == 0 || batch.values != nullptr,
               "growing Tantivy text batch has null values for {} rows",
               batch.value_count);

    OwnedBatch owned;
    owned.document_begin = document_begin;
    owned.values.reserve(batch.value_count);
    if (batch.valid != nullptr) {
        owned.valid.reserve(batch.value_count);
    }
    for (size_t i = 0; i < batch.value_count; ++i) {
        const bool valid = batch.valid == nullptr || batch.valid[i];
        const auto value = batch.values[i];
        if (!valid || value.empty()) {
            owned.values.emplace_back();
        } else {
            owned.values.emplace_back(value.data(), value.size());
        }
        if (batch.valid != nullptr) {
            owned.valid.push_back(valid ? 1 : 0);
        }
    }
    return owned;
}

void
TantivyGrowingTextIndex::AddOwnedBatch(const OwnedBatch& batch) {
    static const std::string empty;
    for (size_t i = 0; i < batch.values.size(); ++i) {
        const auto offset = batch.document_begin + static_cast<int64_t>(i);
        if (!batch.valid.empty() && batch.valid[i] == 0) {
            writer_->add_array_data(&empty, 0, offset);
        } else {
            writer_->add_data(&batch.values[i], 1, offset);
        }
    }
}

void
TantivyGrowingTextIndex::RecoverUncommitted() {
    needs_recovery_ = true;
    writer_->rollback();
    for (const auto& batch : uncommitted_) {
        AddOwnedBatch(batch);
    }
    needs_recovery_ = false;
}

void
TantivyGrowingTextIndex::PublishCommitted() {
    AssertInfo(committed_end_ > published_end_,
               "growing Tantivy text has no committed generation to publish");
    // Append drains a pending committed publication before accepting new rows.
    // Therefore accepted validity belongs to exactly this committed prefix.
    AssertInfo(
        accepted_end_ == committed_end_,
        "growing Tantivy text cannot publish beyond its committed prefix");
    auto snapshot = writer_->create_snapshot_reader(SetBitsetGrowing);
    const auto count = static_cast<int64_t>(snapshot->count());
    AssertInfo(count == document_count_,
               "growing Tantivy text snapshot count {} disagrees with "
               "committed document count {}",
               count,
               document_count_);
    const auto payload_bytes = TextIndexRamPayloadBytes(*snapshot);
    auto storage = std::make_shared<TextIndexStorage>(nullptr,
                                                      std::move(snapshot),
                                                      validity_.Freeze(),
                                                      count,
                                                      value_type_,
                                                      /*file_backed=*/false,
                                                      payload_bytes);
    auto index = std::make_shared<TextIndex>(std::move(storage), domain_);
    PublishSnapshot(std::move(index), committed_end_);
    published_end_ = committed_end_;
    commit_policy_.NoteCommitted();
}

void
TantivyGrowingTextIndex::CommitAndPublish() {
    if (committed_end_ > published_end_) {
        PublishCommitted();
    }
    if (accepted_end_ == committed_end_) {
        return;
    }

    try {
        writer_->commit();
    } catch (...) {
        auto failure = std::current_exception();
        needs_recovery_ = true;
        RecoverUncommitted();
        std::rethrow_exception(failure);
    }

    committed_end_ = accepted_end_;
    uncommitted_.clear();
    PublishCommitted();
}

void
TantivyGrowingTextIndex::CommitIfNeeded(int64_t required_row_end) {
    std::lock_guard lock(writer_mutex_);
    if (needs_recovery_) {
        RecoverUncommitted();
    }
    if (committed_end_ > published_end_) {
        PublishCommitted();
    }
    // The check is under the lock, so of several readers that wait for the same
    // rows only the first one commits.
    if (accepted_end_ > committed_end_ &&
        (published_end_ == 0 || published_end_ < required_row_end ||
         commit_policy_.ShouldCommit())) {
        CommitAndPublish();
    }
}

void
TantivyGrowingTextIndex::Flush() {
    std::lock_guard lock(writer_mutex_);
    if (needs_recovery_) {
        RecoverUncommitted();
    }
    CommitAndPublish();
}

void
TantivyGrowingTextIndex::Append(int64_t row_begin, const TextBatch& batch) {
    const auto batch_end = CheckedBatchEnd(row_begin, batch.row_count);
    std::lock_guard lock(writer_mutex_);

    if (needs_recovery_) {
        RecoverUncommitted();
    }
    if (committed_end_ > published_end_) {
        PublishCommitted();
    }
    // Segment storage is immutable. Retrying a range already accepted by the
    // writer only completes its pending commit/publication; it must not add the
    // same document IDs again.
    if (batch_end <= accepted_end_) {
        if (accepted_end_ > committed_end_ && commit_policy_.ShouldCommit()) {
            CommitAndPublish();
        }
        return;
    }
    if (row_begin != accepted_end_) {
        ThrowInfo(UnexpectedError,
                  "growing Tantivy text expected row {}, got range [{}, {})",
                  accepted_end_,
                  row_begin,
                  batch_end);
    }
    const auto document_end =
        CheckedBatchEnd(document_count_, batch.value_count);
    auto owned = OwnBatch(document_count_, batch);
    const auto new_null_count = static_cast<size_t>(std::count(
        owned.valid.begin(), owned.valid.end(), static_cast<uint8_t>(0)));
    uncommitted_.reserve(uncommitted_.size() + 1);
    validity_.PrepareAppend(static_cast<size_t>(document_end),
                            new_null_count != 0);
    try {
        AddOwnedBatch(owned);
    } catch (...) {
        auto failure = std::current_exception();
        needs_recovery_ = true;
        RecoverUncommitted();
        std::rethrow_exception(failure);
    }

    // A failed engine write never clears NULL bits. Recovery replays only
    // accepted batches; their already recorded validity remains unchanged.
    for (size_t i = 0; i < owned.valid.size(); ++i) {
        if (owned.valid[i] == 0) {
            validity_.AppendNull(static_cast<size_t>(document_count_) + i);
        }
    }
    validity_.FinishAppend(static_cast<size_t>(document_end));
    document_count_ = document_end;
    uncommitted_.push_back(std::move(owned));
    accepted_end_ = batch_end;
    if (commit_policy_.ShouldCommit()) {
        CommitAndPublish();
    }
}

DataType
TantivyGrowingTextIndex::ValueType() const {
    return value_type_;
}

std::string
TantivyGrowingTextIndex::Family() const {
    return families::kText;
}

}  // namespace milvus::index
