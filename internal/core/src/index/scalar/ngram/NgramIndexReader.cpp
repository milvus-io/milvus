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
#include <type_traits>
#include <vector>

#include "common/EasyAssert.h"
#include "index/scalar/AvocetOptions.h"
#include "common/OpContext.h"
#include "common/RegexQuery.h"
#include "storage/artifact/LocalDirectory.h"
#include "index/scalar/ngram/NgramRegex.h"
#include "index/scalar/ngram/NgramTokenStream.h"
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

NgramIndexData::NgramIndexData(uint32_t count,
                               const std::vector<size_t>& null_offsets,
                               DataType value_type,
                               uintptr_t min_gram,
                               uintptr_t max_gram,
                               size_t avg_row_size)
    : value_type_(value_type),
      min_gram_(min_gram),
      max_gram_(max_gram),
      avg_row_size_(avg_row_size),
      count_(count) {
    AssertInfo(IsStringDataType(value_type_),
               "NGRAM reader requires a string value type, got {}",
               static_cast<int>(value_type_));
    AssertInfo(min_gram_ > 0 && min_gram_ <= max_gram_,
               "NGRAM reader has invalid gram range {}..{}",
               min_gram_,
               max_gram_);
    size_t previous = 0;
    bool first = true;
    for (const auto offset : null_offsets) {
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
    if (null_offsets.empty()) {
        all_valid_ = true;
    } else {
        valid_bitmap_ = TargetBitmap(count_, true);
        for (const auto offset : null_offsets) {
            valid_bitmap_.reset(offset);
        }
    }
}

NgramIndexStorage::NgramIndexStorage(
    std::shared_ptr<storage::LocalDirectory> directory,
    NgramIndexStorage::Engine engine,
    std::shared_ptr<const std::vector<size_t>> null_offsets,
    DataType value_type,
    uintptr_t min_gram,
    uintptr_t max_gram,
    size_t avg_row_size,
    bool mmap,
    size_t engine_bytes)
    : directory_(std::move(directory)),
      engine_(std::move(engine)),
      data_(
          std::visit(
              [](const auto& engine) -> uint32_t {
                  AssertInfo(engine != nullptr,
                             "NGRAM reader requires an engine");
                  if constexpr (std::is_same_v<
                                    typename std::decay_t<
                                        decltype(engine)>::element_type,
                                    tantivy::TantivyIndexWrapper>) {
                      return engine->count();
                  } else {
                      const auto count = engine->Count();
                      AssertInfo(
                          count >= 0 &&
                              count <= std::numeric_limits<uint32_t>::max(),
                          "NGRAM count exceeds uint32 domain");
                      return static_cast<uint32_t>(count);
                  }
              },
              engine_),
          [&]() -> const std::vector<size_t>& {
              AssertInfo(null_offsets != nullptr,
                         "NGRAM reader requires immutable null offsets");
              return *null_offsets;
          }(),
          value_type,
          min_gram,
          max_gram,
          avg_row_size),
      mmap_(mmap),
      engine_bytes_(engine_bytes) {
    AssertInfo(!mmap_ || directory_ != nullptr,
               "mmap NGRAM reader requires a directory owner");
}

NgramIndex::NgramIndex(std::shared_ptr<storage::LocalDirectory> directory,
                       NgramIndexStorage::Engine engine,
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
    uintptr_t max_gram,
    std::shared_ptr<cachinglayer::CacheSlot<NgramIndexData>> data_slot)
    : storage_(CachedStorage{std::move(slot),
                             metadata,
                             min_gram,
                             max_gram,
                             std::move(data_slot)}) {
    AssertInfo(std::get<CachedStorage>(storage_).slot != nullptr,
               "ngram index requires a cache slot");
    AssertInfo(min_gram > 0 && min_gram <= max_gram, "invalid ngram bounds");
    AssertInfo(!metadata.count || *metadata.count >= 0,
               "ngram count must not be negative");
}

NgramIndex::NgramIndex(
    std::shared_ptr<tantivy::TantivyIndexWrapper> reader,
    std::shared_ptr<cachinglayer::CacheSlot<NgramIndexData>> data_slot,
    IndexMetadata metadata,
    uintptr_t min_gram,
    uintptr_t max_gram)
    : storage_(CachedTantivy{std::move(reader),
                             std::move(data_slot),
                             metadata,
                             min_gram,
                             max_gram}) {
    const auto& cached = std::get<CachedTantivy>(storage_);
    AssertInfo(cached.reader && cached.data_slot,
               "ngram index requires reader and host caches");
    AssertInfo(min_gram > 0 && min_gram <= max_gram, "invalid ngram bounds");
    AssertInfo(metadata.domain == Domain::Row &&
                   (!metadata.count || *metadata.count >= 0),
               "ngram index requires row metadata");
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
                    storage->data_.count_ == *cached.metadata.count) &&
                   storage->data_.value_type_ == cached.metadata.value_type,
               "ngram storage disagrees with index metadata");
    return storage;
}

std::shared_ptr<const NgramIndexData>
NgramIndex::PinData(
    milvus::OpContext* op_ctx,
    const std::shared_ptr<const NgramIndexStorage>& initialized) const {
    std::shared_ptr<cachinglayer::CacheSlot<NgramIndexData>> slot;
    if (const auto* cached = std::get_if<CachedTantivy>(&storage_))
        slot = cached->data_slot;
    else if (const auto* cached = std::get_if<CachedStorage>(&storage_))
        slot = cached->data_slot;
    if (!slot)
        return {initialized, &initialized->data_};
    std::shared_ptr<const NgramIndexData> data;
    if (const auto* resident = slot->TryBorrowCell(0)) {
        data = {slot, resident};
    } else {
        auto pin = cachinglayer::SemiInlineGet(slot->PinCells(op_ctx, {0}));
        const auto* cell = pin->get_ith_cell(0);
        data = {std::move(pin), cell};
    }
    const auto metadata = Metadata();
    const auto [min_gram, max_gram] = GramBounds();
    const auto count = initialized
                           ? std::optional<int64_t>{initialized->data_.count_}
                           : metadata.count;
    AssertInfo(data && (!count || data->count_ == *count) &&
                   data->value_type_ == metadata.value_type &&
                   data->min_gram_ == min_gram && data->max_gram_ == max_gram &&
                   (!initialized ||
                    data->avg_row_size_ == initialized->data_.avg_row_size_),
               "NGRAM host data disagrees with index metadata");
    return data;
}

std::pair<uintptr_t, uintptr_t>
NgramIndex::GramBounds() const {
    if (const auto* cached = std::get_if<CachedTantivy>(&storage_))
        return {cached->min_gram, cached->max_gram};
    if (const auto* cached = std::get_if<CachedStorage>(&storage_)) {
        return {cached->min_gram, cached->max_gram};
    }
    const auto& storage =
        *std::get<std::shared_ptr<const NgramIndexStorage>>(storage_);
    return {storage.data_.min_gram_, storage.data_.max_gram_};
}

void
NgramIndex::CancelWarmup() const {
    if (const auto* cached = std::get_if<CachedStorage>(&storage_)) {
        cached->slot->CancelWarmup();
        if (cached->data_slot)
            cached->data_slot->CancelWarmup();
    } else if (const auto* cached = std::get_if<CachedTantivy>(&storage_)) {
        cached->reader->CancelWarmup();
        cached->data_slot->CancelWarmup();
    }
}

IndexMetadata
NgramIndex::Metadata() const {
    if (const auto* cached = std::get_if<CachedTantivy>(&storage_))
        return cached->metadata;
    if (const auto* cached = std::get_if<CachedStorage>(&storage_))
        return cached->metadata;
    const auto& storage =
        *std::get<std::shared_ptr<const NgramIndexStorage>>(storage_);
    return {ReaderCaps{.ngram_candidates = true, .exact = false},
            Domain::Row,
            storage.data_.value_type_,
            static_cast<int64_t>(storage.data_.count_)};
}

IIndexReaderBasePtr
NgramIndex::CreateReader(milvus::OpContext* op_ctx) const {
    return IIndexReaderBasePtr(
        new NgramIndexReader(this->shared_from_this(), op_ctx));
}

NgramIndexReader::NgramIndexReader(
    std::shared_ptr<storage::LocalDirectory> directory,
    NgramIndexStorage::Engine engine,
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

cachinglayer::ResourceUsage
NgramIndexData::CellByteSize() const {
    const size_t kKnownMetadataBytes = sizeof(NgramIndexData);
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
    return {ToUsageBytes(total), 0};
}

int64_t
NgramIndexStorage::MemoryUsage() const {
    const size_t kKnownMetadataBytes =
        sizeof(NgramIndexStorage) +
        std::visit([](const auto& engine) { return sizeof(*engine); }, engine_);
    const auto host_bytes =
        static_cast<size_t>(data_.CellByteSize().memory_bytes) -
        sizeof(NgramIndexData);
    if (host_bytes > std::numeric_limits<size_t>::max() - kKnownMetadataBytes)
        ThrowInfo(DataFormatBroken, "NGRAM reader memory size overflows");
    auto total = kKnownMetadataBytes + host_bytes;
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

const std::shared_ptr<const NgramIndexData>&
NgramIndexReader::GetData() const {
    std::call_once(data_once_, [this] {
        if (const auto* cached =
                std::get_if<NgramIndex::CachedTantivy>(&index_->storage_)) {
            auto view = cached->reader->CreateView(op_ctx_);
            auto data = index_->PinData(op_ctx_, {});
            tantivy_view_ = std::move(view);
            data_ = std::move(data);
            return;
        }
        auto storage = index_->PinStorage(op_ctx_);
        std::unique_ptr<avocet::InvertedIndexView<avocet::Utf8>> view;
        std::optional<tantivy::TantivyIndexView> tantivy_view;
        if (const auto* engine = std::get_if<
                std::shared_ptr<avocet::InvertedIndex<avocet::Utf8>>>(
                &storage->engine_))
            view = (*engine)->CreateView(op_ctx_, AvocetSearchOptions(op_ctx_));
        else
            tantivy_view =
                std::get<std::shared_ptr<tantivy::TantivyIndexWrapper>>(
                    storage->engine_)
                    ->CreateView(op_ctx_);
        data_ = index_->PinData(op_ctx_, storage);
        tantivy_view_ = std::move(tantivy_view);
        native_view_ = std::move(view);
    });
    return data_;
}

tantivy::TantivyIndexView&
NgramIndexReader::GetTantivyView() const {
    const auto& data = GetData();
    if (std::holds_alternative<NgramIndex::CachedTantivy>(index_->storage_)) {
        std::call_once(reader_once_, [this, &data] {
            AssertInfo(tantivy_view_->count() == data->count_,
                       "NGRAM reader disagrees with host row count");
        });
    }
    return *tantivy_view_;
}

void
NgramIndexReader::Prefetch() const {
    (void)GetData();
    if (tantivy_view_)
        (void)GetTantivyView();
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
    return GetData()->count_;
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
    const auto& data = *GetData();
    AssertInfo(candidates.size() == data.count_,
               "NGRAM candidates size {} disagrees with count {}",
               candidates.size(),
               data.count_);
    const auto plan = PlanNgramRegexCondition(condition, data.min_gram_);
    AssertInfo(!plan.IsTrue(),
               "NGRAM cannot handle the requested condition tree");
    if (tantivy_view_ && !candidates.none()) {
        (void)GetTantivyView();
    }
    ApplyNgramRegexPlan(
        plan,
        candidates,
        [this, &data](const std::vector<std::string>& literals,
                         TargetBitmap& bitmap) {
            ApplyLiterals(data, literals, bitmap);
        });
}

bool
NgramIndexReader::CanHandle(std::string_view literal, PatternOp op) const {
    const auto [min_gram, max_gram] = index_->GramBounds();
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
NgramIndexReader::CandidatesAreExact(std::string_view literal,
                                     PatternOp op) const {
    if (op != PatternOp::InnerMatch) {
        return false;
    }
    const auto [min_gram, max_gram] = index_->GramBounds();
    // Both Rust candidate strategies query the complete, case-sensitive gram
    // in this range. Count UTF-8 characters, matching the indexed tokenizer.
    const auto length = Utf8CharCount(literal.data(), literal.size());
    return length >= min_gram && length <= max_gram;
}

void
NgramIndexReader::Candidates(std::string_view literal,
                             PatternOp op,
                             TargetBitmap& candidates) const {
    const auto& pin = GetData();
    const auto& data = *pin;
    if (native_view_ && op_ctx_ &&
        op_ctx_->cancellation_token.isCancellationRequested())
        ThrowInfo(FollyCancel, "NGRAM query cancelled");
    AssertInfo(candidates.size() == data.count_,
               "NGRAM candidates size {} disagrees with count {}",
               candidates.size(),
               data.count_);
    if (data.count_ == 0 || candidates.none()) {
        return;
    }

    if (tantivy_view_)
        (void)GetTantivyView();
    const auto owned = OwnString(literal);
    if (op == PatternOp::RegexMatch) {
        // AND the literals inside each branch, union the OR branches. Every
        // candidate is rechecked with the canonical RE2 matcher in phase 2.
        const auto plan = PlanNgramRegex(owned, data.min_gram_);
        AssertInfo(!plan.IsTrue(),
                   "NGRAM cannot handle the requested literal and operation");
        ApplyNgramRegexPlan(
            plan,
            candidates,
            [this, &data](const std::vector<std::string>& literals,
                          TargetBitmap& bitmap) {
                ApplyLiterals(data, literals, bitmap);
            });
        return;
    }

    std::vector<std::string> literals;
    switch (op) {
        case PatternOp::Match:
            literals = split_by_wildcard(owned);
            if (std::any_of(literals.begin(),
                            literals.end(),
                            [&data](const auto& part) {
                                return Utf8LiteralLength(part) < data.min_gram_;
                            })) {
                literals.clear();
            }
            break;
        case PatternOp::RegexMatch:
            break;
        case PatternOp::InnerMatch:
        case PatternOp::PrefixMatch:
        case PatternOp::PostfixMatch:
            if (Utf8LiteralLength(owned) >= data.min_gram_) {
                literals.push_back(owned);
            }
            break;
    }
    AssertInfo(!literals.empty(),
               "NGRAM cannot handle the requested literal and operation");
    ApplyLiterals(data, literals, candidates);
}

void
NgramIndexReader::ApplyLiterals(const NgramIndexData& data,
                                const std::vector<std::string>& literals,
                                TargetBitmap& candidates) const {
    if (candidates.none()) {
        return;
    }
    if (native_view_) {
        // shortcut: intersect all necessary grams; add rarest-first early stopping
        // only after native document-frequency lookup and I/O costs are measured.
        const auto apply = [&](std::string_view term) {
            native_view_->Execute(
                avocet::In<avocet::Utf8>{{&term, 1}},
                {{candidates.data(), candidates.size_in_elements()},
                 candidates.size()},
                avocet::ResultMode::Intersect);
        };
        for (const auto& part : literals) {
            NgramTokenStream stream(
                part, data.max_gram_, data.max_gram_, op_ctx_);
            AssertInfo(stream.CharCount() >= data.min_gram_,
                       "NGRAM literal is shorter than min_gram");
            if (stream.CharCount() <= data.max_gram_) {
                apply(part);
            } else {
                std::string_view previous;
                while (const auto term = stream.Next()) {
                    if (*term == previous)
                        continue;
                    apply(*term);
                    previous = *term;
                    if (candidates.none())
                        return;
                }
            }
            if (candidates.none())
                return;
        }
        return;
    }
    const auto pre_count = candidates.count();
    const auto pre_filter_hit_rate =
        static_cast<double>(pre_count) / static_cast<double>(data.count_);
    if (ShouldUseBatchStrategy(data, pre_filter_hit_rate)) {
        for (const auto& part : literals) {
            TargetBitmap hits(data.count_);
            tantivy_view_->ngram_match_query(
                part, data.min_gram_, data.max_gram_, &hits);
            candidates &= hits;
            if (candidates.none()) {
                return;
            }
        }
        return;
    }

    const auto terms =
        tantivy_view_->ngram_tokenize(literals, data.min_gram_, data.max_gram_);
    AssertInfo(!terms.empty(),
               "NGRAM tokenizer returned no terms for a usable literal");
    ApplyIterativeNgramFilter(data, terms, data.count_, candidates);
}

TargetBitmap
NgramIndexReader::IsNull() const {
    const auto& pin = GetData();
    const auto& data = *pin;
    if (data.all_valid_) {
        return TargetBitmap(data.count_);
    }
    auto result = data.valid_bitmap_.clone();
    result.flip();
    return result;
}

TargetBitmap
NgramIndexReader::IsNotNull() const {
    const auto& pin = GetData();
    const auto& data = *pin;
    if (data.all_valid_) {
        return TargetBitmap(data.count_, true);
    }
    return data.valid_bitmap_.clone();
}

bool
NgramIndexReader::ShouldUseBatchStrategy(const NgramIndexData& data,
                                         double pre_filter_hit_rate) const {
    return data.avg_row_size_ >= kLargeRowThreshold ||
           (data.avg_row_size_ >= kMediumRowThreshold &&
            pre_filter_hit_rate > kPreFilterHitRateThreshold);
}

void
NgramIndexReader::ApplyIterativeNgramFilter(
    const NgramIndexData& data,
    const std::vector<std::string>& sorted_terms,
    size_t total_count,
    TargetBitmap& bitset) const {
    auto max_iterations = kMaxIterations;
    if (data.avg_row_size_ < kSmallRowThreshold) {
        max_iterations = kMaxIterationsForSmallRow;
    } else if (data.avg_row_size_ < kMediumRowThreshold) {
        max_iterations = kMaxIterationsForMediumRow;
    }

    const auto iterations = std::min(sorted_terms.size(), max_iterations);
    for (size_t i = 0; i < iterations; ++i) {
        TargetBitmap term_bitset(total_count);
        tantivy_view_->ngram_term_posting_list(sorted_terms[i], &term_bitset);
        bitset &= term_bitset;

        const auto current_hit_rate = static_cast<double>(bitset.count()) /
                                      static_cast<double>(total_count);
        if (current_hit_rate < kBreakThreshold ||
            (data.avg_row_size_ < kSmallRowThreshold &&
             current_hit_rate < kBreakThresholdForSmallRow)) {
            break;
        }
    }
}

}  // namespace milvus::index
