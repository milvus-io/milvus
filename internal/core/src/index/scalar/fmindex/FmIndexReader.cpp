// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "index/scalar/fmindex/FmIndexReader.h"

#include <algorithm>
#include <cmath>
#include <filesystem>
#include <limits>
#include <mutex>
#include <sys/mman.h>
#include <utility>

#include "common/EasyAssert.h"
#include "common/RegexQuery.h"
#include "index/fmindex/FMIndex.h"

namespace milvus::index {
namespace {

int64_t
SaturatingSize(size_t value) {
    return value > static_cast<size_t>(std::numeric_limits<int64_t>::max())
               ? std::numeric_limits<int64_t>::max()
               : static_cast<int64_t>(value);
}

void
SaturatingAdd(size_t& total, size_t value) {
    if (value > std::numeric_limits<size_t>::max() - total) {
        total = std::numeric_limits<size_t>::max();
    } else {
        total += value;
    }
}

const uint8_t*
Bytes(std::string_view value) {
    return reinterpret_cast<const uint8_t*>(value.data());
}

// Every other family answers PatternOp::Match by translating the LIKE pattern
// (TranslatePatternMatchToRegex / LikePatternMatcher), which rejects a
// dangling escape with ExprInvalid. FM's phase-1 candidate path only splits on
// unescaped wildcards, and split_by_wildcard() drops a trailing backslash
// silently -- so validate here or a malformed pattern would answer "no rows"
// whenever the recheck is skipped for an empty candidate set.
void
RejectDanglingEscape(std::string_view pattern) {
    bool escape_mode = false;
    for (const char c : pattern) {
        escape_mode = !escape_mode && c == '\\';
    }
    if (escape_mode) {
        ThrowInfo(ExprInvalid,
                  "Invalid LIKE pattern: trailing backslash with nothing "
                  "to escape");
    }
}

TargetBitmap
NonNullBitmap(const FmIndexStorage& storage) {
    auto result = storage.NullBitmap().clone();
    result.flip();
    return result;
}

bool
HasUsableCondition(const RegexLiteralCondition& condition) {
    using Op = RegexLiteralCondition::Op;
    switch (condition.op) {
        case Op::True:
            return false;
        case Op::Literal:
            return !condition.literal.empty();
        case Op::And:
            return std::any_of(condition.children.begin(),
                               condition.children.end(),
                               HasUsableCondition);
        case Op::Or:
            return !condition.children.empty() &&
                   std::all_of(condition.children.begin(),
                               condition.children.end(),
                               HasUsableCondition);
    }
    return false;
}

}  // namespace

FmIndexMappedFile::FmIndexMappedFile(void* data,
                                     size_t mapped_bytes,
                                     std::string staging_directory)
    : data_(data),
      mapped_bytes_(mapped_bytes),
      staging_directory_(std::move(staging_directory)) {
    AssertInfo(data_ != nullptr && data_ != MAP_FAILED,
               "FM-index mapping must have a valid address");
    AssertInfo(mapped_bytes_ != 0, "FM-index mapping must not be empty");
    AssertInfo(!staging_directory_.empty(),
               "FM-index mapping must own a staging directory");
}

FmIndexMappedFile::~FmIndexMappedFile() {
    if (data_ != nullptr && data_ != MAP_FAILED && mapped_bytes_ != 0) {
        ::munmap(data_, mapped_bytes_);
    }
    if (!staging_directory_.empty()) {
        std::error_code ignored;
        std::filesystem::remove_all(staging_directory_, ignored);
    }
}

const uint8_t*
FmIndexMappedFile::Data() const {
    return static_cast<const uint8_t*>(data_);
}

size_t
FmIndexMappedFile::MappedBytes() const {
    return mapped_bytes_;
}

size_t
FmIndexMappedFile::HeapBytes() const {
    size_t total = sizeof(FmIndexMappedFile);
    const auto inline_capacity = std::string{}.capacity();
    if (staging_directory_.capacity() > inline_capacity) {
        const auto path_bytes =
            staging_directory_.capacity() == std::numeric_limits<size_t>::max()
                ? std::numeric_limits<size_t>::max()
                : staging_directory_.capacity() + 1;
        SaturatingAdd(total, path_bytes);
    }
    return total;
}

FmIndexStorage::FmIndexStorage(
    std::shared_ptr<const FmIndexMappedFile> mapped_file,
    std::shared_ptr<const fmindex::FMIndex> engine,
    TargetBitmap null_bitmap,
    int64_t total_rows,
    int64_t total_tokens,
    DataType value_type,
    bool nullable,
    int64_t memory_usage,
    int64_t file_bytes)
    : mapped_file_(std::move(mapped_file)),
      engine_(std::move(engine)),
      null_bitmap_(std::move(null_bitmap)),
      total_rows_(total_rows),
      total_tokens_(total_tokens),
      value_type_(value_type),
      nullable_(nullable),
      memory_usage_(memory_usage),
      file_bytes_(file_bytes) {
}

std::unique_ptr<FmIndexStorage>
FmIndexStorage::Create(std::shared_ptr<const FmIndexMappedFile> mapped_file,
                       std::shared_ptr<const fmindex::FMIndex> engine,
                       TargetBitmap null_bitmap,
                       int64_t total_rows,
                       DataType value_type,
                       bool nullable,
                       FmIndexStateOrigin origin) {
    const auto persisted = origin == FmIndexStateOrigin::Persisted;
    if (engine == nullptr || !engine->valid()) {
        if (persisted) {
            ThrowInfo(DataFormatBroken,
                      "FM-index blob failed structural validation");
        }
        AssertInfo(false, "FM-index state requires a valid engine");
    }
    if (total_rows < 0) {
        if (persisted) {
            ThrowInfo(DataFormatBroken,
                      "FM-index row count must not be negative");
        }
        AssertInfo(false, "FM-index state row count must not be negative");
    }
    if (engine->document_count() != static_cast<size_t>(total_rows)) {
        if (persisted) {
            ThrowInfo(DataFormatBroken,
                      "FM-index metadata rows {} disagree with blob documents "
                      "{}",
                      total_rows,
                      engine->document_count());
        }
        AssertInfo(false,
                   "FM-index state row/document counts disagree: {} vs {}",
                   total_rows,
                   engine->document_count());
    }
    if (null_bitmap.size() != static_cast<size_t>(total_rows)) {
        if (persisted) {
            ThrowInfo(DataFormatBroken,
                      "FM-index null bitmap has {} rows; expected {}",
                      null_bitmap.size(),
                      total_rows);
        }
        AssertInfo(false,
                   "FM-index state null bitmap size disagrees with row count");
    }
    // The loader rejects a non-nullable bitmap sidecar and creates an all-zero
    // bitmap itself. Only builder state needs this content invariant checked.
    if (!persisted && !nullable && !null_bitmap.none()) {
        AssertInfo(false, "non-nullable FM-index state contains null rows");
    }
    AssertInfo(IsStringDataType(value_type),
               "FM-index state requires a string value type");
    if (engine->bwt_size() == 0 ||
        engine->bwt_size() - 1 < static_cast<size_t>(total_rows)) {
        if (persisted) {
            ThrowInfo(DataFormatBroken,
                      "FM-index internal text is shorter than its document "
                      "count");
        }
        AssertInfo(false,
                   "FM-index internal text is shorter than its document count");
    }

    const auto tokens =
        engine->bwt_size() - 1 - static_cast<size_t>(total_rows);
    size_t heap_bytes = sizeof(FmIndexStorage);
    SaturatingAdd(heap_bytes, sizeof(fmindex::FMIndex));
    SaturatingAdd(heap_bytes, sizeof(std::once_flag));
    SaturatingAdd(heap_bytes, engine->resident_heap_bytes());
    SaturatingAdd(heap_bytes, null_bitmap.size_in_bytes());
    int64_t file_bytes = 0;
    if (mapped_file != nullptr) {
        SaturatingAdd(heap_bytes, mapped_file->HeapBytes());
        file_bytes = SaturatingSize(mapped_file->MappedBytes());
    }
    return std::unique_ptr<FmIndexStorage>(
        new FmIndexStorage(std::move(mapped_file),
                           std::move(engine),
                           std::move(null_bitmap),
                           total_rows,
                           SaturatingSize(tokens),
                           value_type,
                           nullable,
                           SaturatingSize(heap_bytes),
                           file_bytes));
}

const fmindex::FMIndex&
FmIndexStorage::Engine() const {
    return *engine_;
}

const TargetBitmap&
FmIndexStorage::NullBitmap() const {
    return null_bitmap_;
}

int64_t
FmIndexStorage::Count() const {
    return total_rows_;
}

int64_t
FmIndexStorage::TotalTokens() const {
    return total_tokens_;
}

DataType
FmIndexStorage::ValueType() const {
    return value_type_;
}

bool
FmIndexStorage::Nullable() const {
    return nullable_;
}

int64_t
FmIndexStorage::MemoryUsage() const {
    return memory_usage_;
}

int64_t
FmIndexStorage::FileBytes() const {
    return file_bytes_;
}

cachinglayer::ResourceUsage
FmIndexStorage::CellByteSize() const {
    return {MemoryUsage(), FileBytes()};
}

FmIndex::FmIndex(std::shared_ptr<const FmIndexStorage> storage,
                 double cost_ratio)
    : storage_(storage), cost_ratio_(cost_ratio) {
    AssertInfo(storage != nullptr, "FM-index reader requires shared storage");
    AssertInfo(std::isfinite(cost_ratio_) && cost_ratio_ >= 0,
               "FM-index cost ratio must be finite and non-negative");
}

FmIndex::FmIndex(std::shared_ptr<cachinglayer::CacheSlot<FmIndexStorage>> slot,
                 DataType value_type,
                 int64_t count,
                 double cost_ratio)
    : storage_(CachedStorage{std::move(slot), value_type, count}),
      cost_ratio_(cost_ratio) {
    AssertInfo(std::get<CachedStorage>(storage_).slot != nullptr,
               "FM-index requires a cache slot");
    AssertInfo(count >= 0, "FM-index count must not be negative");
    AssertInfo(IsStringDataType(value_type),
               "FM-index requires a string value type");
    AssertInfo(std::isfinite(cost_ratio_) && cost_ratio_ >= 0,
               "FM-index cost ratio must be finite and non-negative");
}

IndexMetadata
FmIndex::Metadata() const {
    const ReaderCaps caps{.pattern_match = true,
                          .condition_tree_candidates = true};
    if (const auto* storage =
            std::get_if<std::shared_ptr<const FmIndexStorage>>(&storage_)) {
        return {caps, Domain::Row, (*storage)->ValueType(), (*storage)->Count()};
    }
    const auto& cached = std::get<CachedStorage>(storage_);
    return {caps, Domain::Row, cached.value_type, cached.count};
}

std::shared_ptr<const FmIndexStorage>
FmIndex::PinStorage(milvus::OpContext* op_ctx) const {
    if (const auto* storage =
            std::get_if<std::shared_ptr<const FmIndexStorage>>(&storage_)) {
        return *storage;
    }
    const auto& cached = std::get<CachedStorage>(storage_);
    std::shared_ptr<const FmIndexStorage> storage;
    if (const auto* resident = cached.slot->TryBorrowCell(0)) {
        storage = {cached.slot, resident};
    } else {
        auto pin =
            cachinglayer::SemiInlineGet(cached.slot->PinCells(op_ctx, {0}));
        const auto* cell = pin->get_ith_cell(0);
        storage = {std::move(pin), cell};
    }
    AssertInfo(storage != nullptr && storage->Count() == cached.count &&
                   storage->ValueType() == cached.value_type,
               "FM-index storage disagrees with index metadata");
    return storage;
}

void
FmIndex::CancelWarmup() const {
    if (const auto* cached = std::get_if<CachedStorage>(&storage_)) {
        cached->slot->CancelWarmup();
    }
}

IIndexReaderBasePtr
FmIndex::CreateReader(milvus::OpContext* op_ctx) const {
    return IIndexReaderBasePtr(new FmIndexReader(shared_from_this(), op_ctx));
}

FmIndexReader::FmIndexReader(std::shared_ptr<const FmIndexStorage> storage,
                             double cost_ratio)
    : FmIndexReader(std::make_shared<FmIndex>(std::move(storage), cost_ratio),
                    nullptr) {
}

FmIndexReader::FmIndexReader(std::shared_ptr<const FmIndex> index,
                             milvus::OpContext* op_ctx)
    : index_(std::move(index)), op_ctx_(op_ctx) {
}

const std::shared_ptr<const FmIndexStorage>&
FmIndexReader::GetStorage() const {
    std::call_once(storage_once_,
                   [this] { storage_ = index_->PinStorage(op_ctx_); });
    return storage_;
}

FmIndexReader::~FmIndexReader() = default;

ReaderCaps
FmIndexReader::Caps() const {
    return index_->Metadata().caps;
}

Domain
FmIndexReader::CoordDomain() const {
    return Domain::Row;
}

int64_t
FmIndexReader::Count() const {
    return *index_->Metadata().count;
}

DataType
FmIndexReader::ValueType() const {
    return index_->Metadata().value_type;
}

TargetBitmap
FmIndexReader::PatternMatch(std::string_view pattern, PatternOp op) const {
    const auto& pin = GetStorage();
    const auto& storage = *pin;
    if (pattern.empty()) {
        switch (op) {
            case PatternOp::PrefixMatch:
            case PatternOp::PostfixMatch:
            case PatternOp::InnerMatch:
                return NonNullBitmap(storage);
            default:
                break;
        }
    }

    switch (op) {
        case PatternOp::PrefixMatch:
            return DocsToBitmap(storage,
                                storage.Engine().LocatePrefixDocs(
                                    Bytes(pattern), pattern.size()));
        case PatternOp::PostfixMatch:
            return DocsToBitmap(storage,
                                storage.Engine().LocateSuffixDocs(
                                    Bytes(pattern), pattern.size()));
        case PatternOp::InnerMatch: {
            TargetBitmap result(static_cast<size_t>(storage.Count()), false);
            const auto rows = static_cast<uint64_t>(storage.Count());
            storage.Engine().VisitMatchingDocs(
                Bytes(pattern), pattern.size(), [&](uint64_t document) {
                    if (document < rows) {
                        result.set(static_cast<size_t>(document));
                    }
                });
            return result;
        }
        case PatternOp::Match: {
            // Phase 1 ONLY: candidate rows taken from the pattern's rarest
            // literal fragment. This is a SUPERSET of the exact answer -- the
            // consumer must recheck each candidate against the raw column
            // (PhyUnaryRangeFilterExpr::ExecFMPatternCandidates). Null rows
            // are excluded up front: a NULL never matches a LIKE under either
            // polarity.
            RejectDanglingEscape(pattern);
            auto not_null = NonNullBitmap(storage);
            const auto rarest = RarestMatchFragment(
                storage, milvus::split_by_wildcard(std::string(pattern)));
            if (!rarest.has_value()) {
                // No literal fragment ("%", "%_%", or an empty pattern):
                // every non-null row is a candidate. ShouldUseForOp declines
                // this case, so a planner-driven query never lands here; a
                // direct API caller still gets a safe candidate superset.
                return not_null;
            }
            TargetBitmap candidates(static_cast<size_t>(storage.Count()),
                                    false);
            const auto rows = static_cast<uint64_t>(storage.Count());
            storage.Engine().VisitMatchingDocs(
                Bytes(rarest->literal),
                rarest->literal.size(),
                [&](uint64_t document) {
                    if (document < rows) {
                        candidates.set(static_cast<size_t>(document));
                    }
                });
            candidates &= not_null;
            return candidates;
        }
        case PatternOp::RegexMatch: {
            auto condition = PartialRegexMatcher::PrepareIndexCondition(
                std::string(pattern));
            double cost;
            auto selected = condition.Select(
                [&](const std::string& literal) {
                    return storage.Engine().Count(Bytes(literal),
                                                  literal.size());
                },
                cost);
            // Selected AND children may be omitted; every OR branch remains.
            // These contains lookups are candidates for canonical RE2 recheck.
            return selected.Evaluate(
                [&](const std::string& literal) {
                    TargetBitmap hits(static_cast<size_t>(storage.Count()),
                                      false);
                    storage.Engine().VisitMatchingDocs(
                        Bytes(literal), literal.size(), [&](uint64_t row) {
                            if (row < static_cast<uint64_t>(storage.Count()) &&
                                !storage.NullBitmap()[row]) {
                                hits.set(static_cast<size_t>(row));
                            }
                        });
                    return hits;
                },
                [&] { return NonNullBitmap(storage); });
        }
        default:
            ThrowInfo(UnexpectedError,
                      "invalid FM-index pattern operation {}",
                      static_cast<int>(op));
    }
}

bool
FmIndexReader::PatternMatchIsExact(PatternOp op) const {
    // LIKE and regex return necessary conditions, requiring raw-column recheck.
    return op != PatternOp::Match && op != PatternOp::RegexMatch;
}

bool
FmIndexReader::ShouldUseForOp(PatternOp op, std::string_view pattern) const {
    switch (op) {
        case PatternOp::PrefixMatch:
        case PatternOp::PostfixMatch:
        case PatternOp::InnerMatch:
            break;
        // General LIKE uses the same locate-only bound, but does NOT inherit
        // the anchored ops' empty-pattern acceptance below: with no literal
        // fragment there is nothing to seed phase 1 with, so the raw scan is
        // strictly cheaper.
        case PatternOp::Match:
            return MatchGuardAccepts(pattern);
        case PatternOp::RegexMatch:
            return RegexGuardAccepts(pattern);
        default:
            return false;
    }
    if (pattern.empty()) {
        return true;
    }
    const auto& pin = GetStorage();
    const auto& storage = *pin;
    const auto occurrences = PatternCount(storage, pattern, op);
    if (occurrences < 0) {
        return true;
    }
    if (occurrences == 0) {
        return true;
    }
    return static_cast<double>(occurrences) *
               static_cast<double>(storage.Engine().sa_sample_rate()) <
           index_->cost_ratio_ * static_cast<double>(storage.TotalTokens());
}

bool
FmIndexReader::CanHandleConditionTree(
    const RegexLiteralCondition& condition) const {
    if (condition.IsTrue() ||
        condition.NodeCount() > RegexLiteralCondition::kMaxNodes ||
        !HasUsableCondition(condition)) {
        return false;
    }
    const auto& pin = GetStorage();
    const auto& storage = *pin;
    double occurrences = 0;
    const auto selected = condition.Select(
        [&](const std::string& literal) {
            return storage.Engine().Count(Bytes(literal), literal.size());
        },
        occurrences);
    if (selected.IsTrue()) {
        return false;
    }
    if (occurrences == 0) {
        return true;
    }
    return occurrences * static_cast<double>(storage.Engine().sa_sample_rate()) <
           index_->cost_ratio_ * static_cast<double>(storage.TotalTokens());
}

void
FmIndexReader::ConditionTreeCandidates(const RegexLiteralCondition& condition,
                                       TargetBitmap& candidates) const {
    AssertInfo(condition.NodeCount() <= RegexLiteralCondition::kMaxNodes &&
                   HasUsableCondition(condition),
               "FM-index cannot handle the requested condition tree");
    const auto& pin = GetStorage();
    const auto& storage = *pin;
    AssertInfo(static_cast<int64_t>(candidates.size()) == storage.Count(),
               "FM-index candidates size {} disagrees with count {}",
               candidates.size(),
               storage.Count());
    if (storage.Count() == 0 || candidates.none()) {
        return;
    }
    double occurrences = 0;
    const auto selected = condition.Select(
        [&](const std::string& literal) {
            return storage.Engine().Count(Bytes(literal), literal.size());
        },
        occurrences);
    AssertInfo(!selected.IsTrue(),
               "FM-index selected condition tree must not be True");
    if (occurrences == 0) {
        candidates.reset();
        return;
    }
    const auto rows = static_cast<uint64_t>(storage.Count());
    const auto& nulls = storage.NullBitmap();
    TargetBitmap hits(static_cast<size_t>(rows), false);
    auto collect_literal = [&](const std::string& literal) {
        AssertInfo(!literal.empty(),
                   "FM-index condition literal must not be empty");
        storage.Engine().VisitMatchingDocs(
            Bytes(literal), literal.size(), [&](uint64_t row) {
                if (row < rows && candidates[row] && !nulls[row]) {
                    hits.set(static_cast<size_t>(row));
                }
            });
    };
    if (selected.op == RegexLiteralCondition::Op::Literal) {
        collect_literal(selected.literal);
    } else {
        AssertInfo(selected.op == RegexLiteralCondition::Op::Or,
                   "FM-index selected condition must be Literal or Or");
        for (const auto& child : selected.children) {
            AssertInfo(child.op == RegexLiteralCondition::Op::Literal,
                       "FM-index selected Or child must be Literal");
            collect_literal(child.literal);
        }
    }
    candidates = std::move(hits);
}

TargetBitmap
FmIndexReader::IsNull() const {
    return GetStorage()->NullBitmap().clone();
}

TargetBitmap
FmIndexReader::IsNotNull() const {
    return NonNullBitmap(*GetStorage());
}

std::optional<FmIndexReader::RarestFragment>
FmIndexReader::RarestMatchFragment(
    const FmIndexStorage& storage,
    const std::vector<std::string>& parts) const {
    // Maximal literal runs between unescaped LIKE wildcards. Shared with the
    // NGRAM candidate generator (common/RegexQuery.h), so the two families
    // split a pattern the same way.
    if (parts.empty()) {
        return std::nullopt;
    }
    RarestFragment rarest;
    rarest.literal = parts[0];
    rarest.occurrences = SaturatingSize(
        storage.Engine().Count(Bytes(parts[0]), parts[0].size()));
    for (size_t i = 1; i < parts.size(); ++i) {
        const auto occurrences = SaturatingSize(
            storage.Engine().Count(Bytes(parts[i]), parts[i].size()));
        if (occurrences < rarest.occurrences) {
            rarest.occurrences = occurrences;
            rarest.literal = parts[i];
        }
    }
    return rarest;
}

bool
FmIndexReader::MatchGuardAccepts(std::string_view pattern) const {
    const auto parts = milvus::split_by_wildcard(std::string(pattern));
    if (parts.empty()) {
        return false;
    }
    const auto& pin = GetStorage();
    const auto& storage = *pin;
    const auto rarest = RarestMatchFragment(storage, parts);
    if (rarest->occurrences == 0) {
        return true;
    }
    // Locate is occ * sa_sample_rate LF steps. Phase 2 reads those candidates
    // back from the raw column (ascending offsets, views fetched per
    // same-chunk run). Its candidate-byte cost is NOT priced by this
    // locate-only bound -- a known approximation whose worst case is long
    // average rows * unselective fragments, where phase 2 approaches a full
    // column read on top of the locate. Revisit with end-to-end measurements
    // across row length and selectivity before recalibrating.
    return static_cast<double>(rarest->occurrences) *
               static_cast<double>(storage.Engine().sa_sample_rate()) <
           index_->cost_ratio_ * static_cast<double>(storage.TotalTokens());
}

bool
FmIndexReader::RegexGuardAccepts(std::string_view pattern) const {
    return CanHandleConditionTree(
        PartialRegexMatcher::PrepareIndexCondition(std::string(pattern)));
}

int64_t
FmIndexReader::PatternCount(const FmIndexStorage& storage,
                            std::string_view pattern,
                            PatternOp op) const {
    size_t count = 0;
    switch (op) {
        case PatternOp::PrefixMatch:
            count = storage.Engine().CountPrefixDocs(Bytes(pattern),
                                                     pattern.size());
            break;
        case PatternOp::PostfixMatch:
            count = storage.Engine().CountSuffixDocs(Bytes(pattern),
                                                     pattern.size());
            break;
        case PatternOp::InnerMatch:
            count = storage.Engine().Count(Bytes(pattern), pattern.size());
            break;
        case PatternOp::Match:
        case PatternOp::RegexMatch:
            return -1;
        default:
            return -1;
    }
    return SaturatingSize(count);
}

TargetBitmap
FmIndexReader::DocsToBitmap(const FmIndexStorage& storage,
                            const std::vector<uint64_t>& docs) const {
    TargetBitmap result(static_cast<size_t>(storage.Count()), false);
    const auto rows = static_cast<uint64_t>(storage.Count());
    for (const auto document : docs) {
        if (document < rows) {
            result.set(static_cast<size_t>(document));
        }
    }
    return result;
}

}  // namespace milvus::index
