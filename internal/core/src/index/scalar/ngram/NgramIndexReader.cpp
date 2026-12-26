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

#include "index/scalar/ngram/NgramIndexReader.h"

#include <algorithm>
#include <limits>
#include <string>
#include <utility>
#include <vector>

#include "common/EasyAssert.h"
#include "common/RegexQuery.h"
#include "storage/artifact/LocalDirectory.h"
#include "index/scalar/ngram/NgramRegex.h"
#include "tantivy-wrapper.h"

namespace milvus::index {
namespace {

constexpr size_t kLargeRowThreshold = 5000;
constexpr size_t kMediumRowThreshold = 1000;
constexpr size_t kSmallRowThreshold = 100;
constexpr double kPreFilterHitRateThreshold = 0.20;
constexpr size_t kMaxIterations = 5;
constexpr double kBreakThreshold = 0.002;
constexpr size_t kMaxIterationsForMediumRow = 3;
constexpr double kBreakThresholdForSmallRow = 0.01;
constexpr size_t kMaxIterationsForSmallRow = 2;

size_t
Utf8LiteralLength(const std::string& literal) {
    return Utf8CharCount(literal.data(), literal.size());
}

std::vector<std::string>
split_by_wildcard(const std::string& literal) {
    std::vector<std::string> result;
    std::string r;
    r.reserve(literal.size());
    bool escape_mode = false;
    for (char c : literal) {
        if (escape_mode) {
            r += c;
            escape_mode = false;
        } else {
            if (c == '\\') {
                // consider case "\\%", we should reserve %
                escape_mode = true;
            } else if (c == '%' || c == '_') {
                if (r.length() > 0) {
                    result.push_back(std::move(r));
                    r.clear();
                }
            } else {
                r += c;
            }
        }
    }
    if (r.length() > 0) {
        result.push_back(std::move(r));
    }
    return result;
}

int64_t
ToUsageBytes(size_t bytes) {
    if (bytes > static_cast<size_t>(std::numeric_limits<int64_t>::max())) {
        ThrowInfo(DataFormatBroken,
                  "NGRAM reader resource size exceeds int64 domain");
    }
    return static_cast<int64_t>(bytes);
}

std::string
OwnString(std::string_view value) {
    return value.empty() ? std::string{}
                         : std::string(value.data(), value.size());
}

}  // namespace

NgramIndexStorage::NgramIndexStorage(
    std::shared_ptr<storage::LocalDirectory> directory,
    std::shared_ptr<milvus::tantivy::TantivyIndexWrapper> engine,
    std::shared_ptr<const std::vector<size_t>> null_offsets,
    DataType value_type,
    uintptr_t min_gram,
    uintptr_t max_gram,
    size_t avg_row_size,
    bool mmap,
    size_t engine_bytes)
    : directory_(std::move(directory)),
      engine_(std::move(engine)),
      value_type_(value_type),
      min_gram_(min_gram),
      max_gram_(max_gram),
      avg_row_size_(avg_row_size),
      mmap_(mmap),
      engine_bytes_(engine_bytes) {
    AssertInfo(engine_ != nullptr, "NGRAM reader requires an engine");
    AssertInfo(null_offsets != nullptr,
               "NGRAM reader requires immutable null offsets");
    AssertInfo(IsStringDataType(value_type_),
               "NGRAM reader requires a string value type, got {}",
               static_cast<int>(value_type_));
    AssertInfo(min_gram_ > 0 && min_gram_ <= max_gram_,
               "NGRAM reader has invalid gram range {}..{}",
               min_gram_,
               max_gram_);
    AssertInfo(!mmap_ || directory_ != nullptr,
               "mmap NGRAM reader requires a directory owner");
    count_ = engine_->count();

    size_t previous = 0;
    bool first = true;
    for (const auto offset : *null_offsets) {
        if ((!first && offset <= previous) || offset >= count_) {
            ThrowInfo(DataFormatBroken,
                      "invalid NGRAM null offset {} for count {}",
                      offset,
                      count_);
        }
        previous = offset;
        first = false;
    }

    // See the valid_bitmap_ declaration: materialize validity once here so no
    // query replays the offsets, and keep the all-valid case allocation-free.
    if (null_offsets->empty()) {
        all_valid_ = true;
    } else {
        valid_bitmap_ = TargetBitmap(count_, true);
        for (const auto offset : *null_offsets) {
            valid_bitmap_.reset(offset);
        }
    }
}

NgramIndex::NgramIndex(
    std::shared_ptr<storage::LocalDirectory> directory,
    std::shared_ptr<milvus::tantivy::TantivyIndexWrapper> engine,
    std::shared_ptr<const std::vector<size_t>> null_offsets,
    DataType value_type,
    uintptr_t min_gram,
    uintptr_t max_gram,
    size_t avg_row_size,
    bool mmap,
    size_t engine_bytes)
    : NgramIndex(std::make_shared<NgramIndexStorage>(std::move(directory),
                                                     std::move(engine),
                                                     std::move(null_offsets),
                                                     value_type,
                                                     min_gram,
                                                     max_gram,
                                                     avg_row_size,
                                                     mmap,
                                                     engine_bytes)) {
}

NgramIndex::NgramIndex(std::shared_ptr<const NgramIndexStorage> storage)
    : storage_(std::move(storage)) {
    AssertInfo(
        std::get<std::shared_ptr<const NgramIndexStorage>>(storage_) != nullptr,
        "ngram index requires storage");
}

NgramIndex::NgramIndex(
    std::shared_ptr<cachinglayer::CacheSlot<NgramIndexStorage>> slot,
    IndexMetadata metadata,
    uintptr_t min_gram,
    uintptr_t max_gram)
    : storage_(CachedStorage{std::move(slot), metadata, min_gram, max_gram}) {
    AssertInfo(std::get<CachedStorage>(storage_).slot != nullptr,
               "ngram index requires a cache slot");
    AssertInfo(min_gram > 0 && min_gram <= max_gram, "invalid ngram bounds");
    AssertInfo(!metadata.count || *metadata.count >= 0,
               "ngram count must not be negative");
}

std::shared_ptr<const NgramIndexStorage>
NgramIndex::PinStorage(milvus::OpContext* op_ctx) const {
    if (const auto* resident =
            std::get_if<std::shared_ptr<const NgramIndexStorage>>(&storage_))
        return *resident;
    const auto& cached = std::get<CachedStorage>(storage_);
    std::shared_ptr<const NgramIndexStorage> storage;
    if (const auto* resident = cached.slot->TryBorrowCell(0)) {
        storage = {cached.slot, resident};
    } else {
        auto pin =
            cachinglayer::SemiInlineGet(cached.slot->PinCells(op_ctx, {0}));
        const auto* cell = pin->get_ith_cell(0);
        storage = {std::move(pin), cell};
    }
    AssertInfo(storage != nullptr &&
                   (!cached.metadata.count ||
                    storage->count_ == *cached.metadata.count) &&
                   storage->value_type_ == cached.metadata.value_type,
               "ngram storage disagrees with index metadata");
    return storage;
}

std::pair<uintptr_t, uintptr_t>
NgramIndex::GramBounds() const {
    if (const auto* cached = std::get_if<CachedStorage>(&storage_)) {
        return {cached->min_gram, cached->max_gram};
    }
    const auto& storage =
        *std::get<std::shared_ptr<const NgramIndexStorage>>(storage_);
    return {storage.min_gram_, storage.max_gram_};
}

void
NgramIndex::CancelWarmup() const {
    if (const auto* cached = std::get_if<CachedStorage>(&storage_))
        cached->slot->CancelWarmup();
}

bool
NgramIndex::IsCached() const {
    if (const auto* cached = std::get_if<CachedStorage>(&storage_)) {
        return cached->slot->IsCached(0);
    }
    return true;
}

IndexMetadata
NgramIndex::Metadata() const {
    if (const auto* cached = std::get_if<CachedStorage>(&storage_))
        return cached->metadata;
    const auto& storage =
        *std::get<std::shared_ptr<const NgramIndexStorage>>(storage_);
    return {ReaderCaps{.ngram_candidates = true, .exact = false},
            Domain::Row,
            storage.value_type_,
            static_cast<int64_t>(storage.count_)};
}

IIndexReaderBasePtr
NgramIndex::CreateReader(milvus::OpContext* op_ctx) const {
    return IIndexReaderBasePtr(
        new NgramIndexReader(this->shared_from_this(), op_ctx));
}

NgramIndexReader::NgramIndexReader(
    std::shared_ptr<storage::LocalDirectory> directory,
    std::shared_ptr<milvus::tantivy::TantivyIndexWrapper> engine,
    std::shared_ptr<const std::vector<size_t>> null_offsets,
    DataType value_type,
    uintptr_t min_gram,
    uintptr_t max_gram,
    size_t avg_row_size,
    bool mmap,
    size_t engine_bytes)
    : NgramIndexReader(std::make_shared<NgramIndex>(std::move(directory),
                                                    std::move(engine),
                                                    std::move(null_offsets),
                                                    value_type,
                                                    min_gram,
                                                    max_gram,
                                                    avg_row_size,
                                                    mmap,
                                                    engine_bytes),
                       nullptr) {
}

NgramIndexReader::NgramIndexReader(std::shared_ptr<const NgramIndex> index,
                                   milvus::OpContext* op_ctx)
    : index_(std::move(index)), op_ctx_(op_ctx) {
}

int64_t
NgramIndexStorage::MemoryUsage() const {
    constexpr size_t kKnownMetadataBytes =
        sizeof(NgramIndexStorage) +
        sizeof(milvus::tantivy::TantivyIndexWrapper);
    const auto validity_bytes = valid_bitmap_.size_in_bytes();
    if (validity_bytes >
        std::numeric_limits<size_t>::max() - kKnownMetadataBytes) {
        ThrowInfo(DataFormatBroken, "NGRAM reader memory size overflows");
    }
    auto total = kKnownMetadataBytes + validity_bytes;
    if (json_exists) {
        const auto bytes = sizeof(TargetBitmap) + json_exists->size_in_bytes();
        if (bytes > std::numeric_limits<size_t>::max() - total) {
            ThrowInfo(DataFormatBroken, "NGRAM reader memory size overflows");
        }
        total += bytes;
    }
    if (directory_ != nullptr) {
        const auto directory_bytes = directory_->HeapBytes();
        if (directory_bytes > std::numeric_limits<size_t>::max() - total) {
            ThrowInfo(DataFormatBroken, "NGRAM reader memory size overflows");
        }
        total += directory_bytes;
    }
    if (!mmap_) {
        if (engine_bytes_ > std::numeric_limits<size_t>::max() - total) {
            ThrowInfo(DataFormatBroken, "NGRAM reader memory size overflows");
        }
        total += engine_bytes_;
    }
    return ToUsageBytes(total);
}

cachinglayer::ResourceUsage
NgramIndexStorage::CellByteSize() const {
    return {MemoryUsage(), mmap_ ? ToUsageBytes(engine_bytes_) : 0};
}

const std::shared_ptr<const NgramIndexStorage>&
NgramIndexReader::GetStorage(milvus::OpContext* ctx) const {
    std::call_once(storage_once_, [this, ctx] {
        storage_ = index_->PinStorage(ctx ? ctx : op_ctx_);
    });
    return storage_;
}

NgramIndexReader::~NgramIndexReader() = default;

ReaderCaps
NgramIndexReader::Caps() const {
    return index_->Metadata().caps;
}

Domain
NgramIndexReader::CoordDomain() const {
    return Domain::Row;
}

int64_t
NgramIndexReader::Count() const {
    if (const auto count = index_->Metadata().count)
        return *count;
    return GetStorage()->count_;
}

DataType
NgramIndexReader::ValueType() const {
    return index_->Metadata().value_type;
}

bool
NgramIndexReader::CanHandleConditionTree(
    const RegexLiteralCondition& condition) const {
    return !PlanNgramRegexCondition(condition, index_->GramBounds().first)
                .IsTrue();
}

void
NgramIndexReader::ConditionTreeCandidates(
    const RegexLiteralCondition& condition, TargetBitmap& candidates) const {
    const auto& pin = GetStorage();
    const auto& storage = *pin;
    AssertInfo(candidates.size() == storage.count_,
               "NGRAM candidates size {} disagrees with count {}",
               candidates.size(),
               storage.count_);
    const auto plan = PlanNgramRegexCondition(condition, storage.min_gram_);
    AssertInfo(!plan.IsTrue(),
               "NGRAM cannot handle the requested condition tree");
    ApplyNgramRegexPlan(
        plan,
        candidates,
        [this, &storage](const std::vector<std::string>& literals,
                         TargetBitmap& bitmap) {
            ApplyLiterals(storage, literals, bitmap);
        });
}

bool
AcceptsNgramLiteral(std::string_view literal, PatternOp op, size_t min_gram) {
    const auto owned = OwnString(literal);
    switch (op) {
        case PatternOp::Match: {
            const auto literals = split_by_wildcard(owned);
            if (literals.empty()) {
                return false;
            }
            return std::all_of(
                literals.begin(), literals.end(), [min_gram](const auto& part) {
                    return Utf8LiteralLength(part) >= min_gram;
                });
        }
        case PatternOp::RegexMatch:
            // The plan is TRUE when the pattern, or any OR branch of it, has
            // no literal of min_gram characters (including empty-match and
            // over-budget patterns); the executor then scans instead.
            return !PlanNgramRegex(owned, min_gram).IsTrue();
        case PatternOp::InnerMatch:
        case PatternOp::PrefixMatch:
        case PatternOp::PostfixMatch:
            return Utf8LiteralLength(owned) >= min_gram;
    }
    return false;
}

bool
IsExactNgramLiteral(std::string_view literal,
                    PatternOp op,
                    size_t min_gram,
                    size_t max_gram) {
    if (op != PatternOp::InnerMatch || min_gram == 0 || max_gram < min_gram) {
        return false;
    }
    // Both Rust candidate strategies query the complete, case-sensitive gram
    // in this range. Count UTF-8 characters, matching the indexed tokenizer.
    const auto length = Utf8CharCount(literal.data(), literal.size());
    return length >= min_gram && length <= max_gram;
}

bool
NgramIndexReader::CanHandle(std::string_view literal, PatternOp op) const {
    const auto [min_gram, max_gram] = index_->GramBounds();
    return AcceptsNgramLiteral(literal, op, min_gram);
}

bool
NgramIndexReader::CandidatesAreExact(std::string_view literal,
                                     PatternOp op) const {
    const auto [min_gram, max_gram] = index_->GramBounds();
    return IsExactNgramLiteral(literal, op, min_gram, max_gram);
}

void
NgramIndexReader::Candidates(std::string_view literal,
                             PatternOp op,
                             TargetBitmap& candidates) const {
    const auto& pin = GetStorage();
    const auto& storage = *pin;
    AssertInfo(candidates.size() == storage.count_,
               "NGRAM candidates size {} disagrees with count {}",
               candidates.size(),
               storage.count_);
    if (storage.count_ == 0 || candidates.none()) {
        return;
    }

    const auto owned = OwnString(literal);
    if (op == PatternOp::RegexMatch) {
        // AND the literals inside each branch, union the OR branches. Every
        // candidate is rechecked with the canonical RE2 matcher in phase 2.
        const auto plan = PlanNgramRegex(owned, storage.min_gram_);
        AssertInfo(!plan.IsTrue(),
                   "NGRAM cannot handle the requested literal and operation");
        ApplyNgramRegexPlan(
            plan,
            candidates,
            [this, &storage](const std::vector<std::string>& literals,
                             TargetBitmap& bitmap) {
                ApplyLiterals(storage, literals, bitmap);
            });
        return;
    }

    std::vector<std::string> literals;
    switch (op) {
        case PatternOp::Match:
            literals = split_by_wildcard(owned);
            if (std::any_of(literals.begin(),
                            literals.end(),
                            [&storage](const auto& part) {
                                return Utf8LiteralLength(part) <
                                       storage.min_gram_;
                            })) {
                literals.clear();
            }
            break;
        case PatternOp::RegexMatch:
            break;
        case PatternOp::InnerMatch:
        case PatternOp::PrefixMatch:
        case PatternOp::PostfixMatch:
            if (Utf8LiteralLength(owned) >= storage.min_gram_) {
                literals.push_back(owned);
            }
            break;
    }
    AssertInfo(!literals.empty(),
               "NGRAM cannot handle the requested literal and operation");
    ApplyLiterals(storage, literals, candidates);
}

void
NgramIndexReader::ApplyLiterals(const NgramIndexStorage& storage,
                                const std::vector<std::string>& literals,
                                TargetBitmap& candidates) const {
    if (candidates.none()) {
        return;
    }
    const auto pre_count = candidates.count();
    const auto pre_filter_hit_rate =
        static_cast<double>(pre_count) / static_cast<double>(storage.count_);
    if (ShouldUseBatchStrategy(storage, pre_filter_hit_rate)) {
        for (const auto& part : literals) {
            TargetBitmap hits(storage.count_);
            storage.engine_->ngram_match_query(
                part, storage.min_gram_, storage.max_gram_, &hits);
            candidates &= hits;
            if (candidates.none()) {
                return;
            }
        }
        return;
    }

    const auto terms = storage.engine_->ngram_tokenize(
        literals, storage.min_gram_, storage.max_gram_);
    AssertInfo(!terms.empty(),
               "NGRAM tokenizer returned no terms for a usable literal");
    ApplyIterativeNgramFilter(storage, terms, storage.count_, candidates);
}

TargetBitmap
NgramIndexReader::IsNull() const {
    const auto& pin = GetStorage();
    const auto& storage = *pin;
    if (storage.all_valid_) {
        return TargetBitmap(storage.count_);
    }
    auto result = storage.valid_bitmap_.clone();
    result.flip();
    return result;
}

TargetBitmap
NgramIndexReader::IsNotNull() const {
    const auto& pin = GetStorage();
    const auto& storage = *pin;
    if (storage.all_valid_) {
        return TargetBitmap(storage.count_, true);
    }
    return storage.valid_bitmap_.clone();
}

bool
NgramIndexReader::ShouldUseBatchStrategy(const NgramIndexStorage& storage,
                                         double pre_filter_hit_rate) const {
    return storage.avg_row_size_ >= kLargeRowThreshold ||
           (storage.avg_row_size_ >= kMediumRowThreshold &&
            pre_filter_hit_rate > kPreFilterHitRateThreshold);
}

void
NgramIndexReader::ApplyIterativeNgramFilter(
    const NgramIndexStorage& storage,
    const std::vector<std::string>& sorted_terms,
    size_t total_count,
    TargetBitmap& bitset) const {
    auto max_iterations = kMaxIterations;
    if (storage.avg_row_size_ < kSmallRowThreshold) {
        max_iterations = kMaxIterationsForSmallRow;
    } else if (storage.avg_row_size_ < kMediumRowThreshold) {
        max_iterations = kMaxIterationsForMediumRow;
    }

    const auto iterations = std::min(sorted_terms.size(), max_iterations);
    for (size_t i = 0; i < iterations; ++i) {
        TargetBitmap term_bitset(total_count);
        storage.engine_->ngram_term_posting_list(sorted_terms[i], &term_bitset);
        bitset &= term_bitset;

        const auto current_hit_rate = static_cast<double>(bitset.count()) /
                                      static_cast<double>(total_count);
        if (current_hit_rate < kBreakThreshold ||
            (storage.avg_row_size_ < kSmallRowThreshold &&
             current_hit_rate < kBreakThresholdForSmallRow)) {
            break;
        }
    }
}

}  // namespace milvus::index
