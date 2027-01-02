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

#include "index/scalar/text/TextIndexReader.h"

#include <algorithm>
#include <limits>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/EasyAssert.h"
#include "storage/artifact/LocalDirectory.h"
#include "tantivy-wrapper.h"

namespace milvus::index {
namespace {

int64_t
ToUsageBytes(size_t bytes) {
    if (bytes > static_cast<size_t>(std::numeric_limits<int64_t>::max())) {
        ThrowInfo(DataFormatBroken,
                  "text reader resource size exceeds int64 domain");
    }
    return static_cast<int64_t>(bytes);
}

SharedValidityBitmap::Snapshot
SealedValidity(const std::shared_ptr<const std::vector<size_t>>& null_offsets,
               int64_t count) {
    AssertInfo(null_offsets != nullptr,
               "text reader requires frozen null offsets");
    AssertInfo(count >= 0, "text reader count must be non-negative");
    AssertInfo(std::is_sorted(null_offsets->begin(), null_offsets->end()),
               "text reader null offsets must be sorted");
    AssertInfo(std::adjacent_find(null_offsets->begin(), null_offsets->end()) ==
                   null_offsets->end(),
               "text reader null offsets must be unique");
    AssertInfo(null_offsets->empty() ||
                   null_offsets->back() < static_cast<size_t>(count),
               "text reader null offset exceeds row count {}",
               count);
    return SharedValidityBitmap::FromValidatedNullOffsets(
        static_cast<size_t>(count), *null_offsets);
}

}  // namespace

TextIndexStorage::TextIndexStorage(
    std::shared_ptr<storage::LocalDirectory> directory,
    std::shared_ptr<milvus::tantivy::TantivyIndexWrapper> engine,
    std::shared_ptr<const std::vector<size_t>> null_offsets,
    int64_t count,
    DataType value_type,
    bool file_backed,
    size_t payload_bytes)
    : TextIndexStorage(std::move(directory),
                       std::move(engine),
                       SealedValidity(null_offsets, count),
                       count,
                       value_type,
                       file_backed,
                       payload_bytes) {
}

TextIndexStorage::TextIndexStorage(
    std::shared_ptr<storage::LocalDirectory> directory,
    std::shared_ptr<milvus::tantivy::TantivyIndexWrapper> engine,
    SharedValidityBitmap::Snapshot validity,
    int64_t count,
    DataType value_type,
    bool file_backed,
    size_t payload_bytes)
    : directory_(std::move(directory)),
      engine_(std::move(engine)),
      validity_(std::move(validity)),
      count_(count),
      value_type_(value_type),
      file_backed_(file_backed),
      payload_bytes_(payload_bytes) {
    AssertInfo(engine_ != nullptr, "text reader requires an engine");
    AssertInfo(count_ >= 0, "text reader count must be non-negative");
    AssertInfo(IsStringDataType(value_type_),
               "text reader requires a string value type, got {}",
               static_cast<int>(value_type_));
    AssertInfo(!file_backed_ || directory_ != nullptr,
               "file-backed text reader requires a directory owner");
    const auto engine_count = static_cast<int64_t>(engine_->count());
    AssertInfo(engine_count == count_,
               "text reader count {} disagrees with Tantivy count {}",
               count_,
               engine_count);
    AssertInfo(validity_.Count() == static_cast<size_t>(count_),
               "text reader validity count disagrees with its reader");
}

TextIndex::TextIndex(
    std::shared_ptr<storage::LocalDirectory> directory,
    std::shared_ptr<milvus::tantivy::TantivyIndexWrapper> engine,
    std::shared_ptr<const std::vector<size_t>> null_offsets,
    int64_t count,
    DataType value_type,
    bool file_backed,
    size_t payload_bytes)
    : TextIndex(std::make_shared<TextIndexStorage>(std::move(directory),
                                                   std::move(engine),
                                                   std::move(null_offsets),
                                                   count,
                                                   value_type,
                                                   file_backed,
                                                   payload_bytes)) {
}

TextIndexReader::TextIndexReader(
    std::shared_ptr<storage::LocalDirectory> directory,
    std::shared_ptr<milvus::tantivy::TantivyIndexWrapper> engine,
    std::shared_ptr<const std::vector<size_t>> null_offsets,
    int64_t count,
    DataType value_type,
    bool file_backed,
    size_t payload_bytes)
    : TextIndexReader(std::make_shared<TextIndex>(std::move(directory),
                                                  std::move(engine),
                                                  std::move(null_offsets),
                                                  count,
                                                  value_type,
                                                  file_backed,
                                                  payload_bytes),
                      nullptr) {
}

TextIndex::TextIndex(
    std::shared_ptr<storage::LocalDirectory> directory,
    std::shared_ptr<milvus::tantivy::TantivyIndexWrapper> engine,
    SharedValidityBitmap::Snapshot validity,
    int64_t count,
    DataType value_type,
    bool file_backed,
    size_t payload_bytes)
    : TextIndex(std::make_shared<TextIndexStorage>(std::move(directory),
                                                   std::move(engine),
                                                   std::move(validity),
                                                   count,
                                                   value_type,
                                                   file_backed,
                                                   payload_bytes)) {
}

TextIndexReader::TextIndexReader(
    std::shared_ptr<storage::LocalDirectory> directory,
    std::shared_ptr<milvus::tantivy::TantivyIndexWrapper> engine,
    SharedValidityBitmap::Snapshot validity,
    int64_t count,
    DataType value_type,
    bool file_backed,
    size_t payload_bytes)
    : TextIndexReader(std::make_shared<TextIndex>(std::move(directory),
                                                  std::move(engine),
                                                  std::move(validity),
                                                  count,
                                                  value_type,
                                                  file_backed,
                                                  payload_bytes),
                      nullptr) {
}

TextIndex::TextIndex(std::shared_ptr<const TextIndexStorage> storage,
                     Domain domain)
    : storage_(std::move(storage)), domain_(domain) {
    AssertInfo(
        std::get<std::shared_ptr<const TextIndexStorage>>(storage_) != nullptr,
        "text index requires storage");
}

TextIndex::TextIndex(
    std::shared_ptr<cachinglayer::CacheSlot<TextIndexStorage>> slot,
    IndexMetadata metadata)
    : storage_(CachedStorage{std::move(slot), metadata}),
      domain_(metadata.domain) {
    AssertInfo(std::get<CachedStorage>(storage_).slot != nullptr,
               "text index requires a cache slot");
    AssertInfo(!metadata.count || *metadata.count >= 0,
               "text count must not be negative");
}

std::shared_ptr<const TextIndexStorage>
TextIndex::PinStorage(milvus::OpContext* op_ctx) const {
    if (const auto* resident =
            std::get_if<std::shared_ptr<const TextIndexStorage>>(&storage_))
        return *resident;
    const auto& cached = std::get<CachedStorage>(storage_);
    std::shared_ptr<const TextIndexStorage> storage;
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
               "text storage disagrees with index metadata");
    return storage;
}

void
TextIndex::CancelWarmup() const {
    if (const auto* cached = std::get_if<CachedStorage>(&storage_))
        cached->slot->CancelWarmup();
}

IndexMetadata
TextIndex::Metadata() const {
    if (const auto* cached = std::get_if<CachedStorage>(&storage_))
        return cached->metadata;
    const auto& storage =
        *std::get<std::shared_ptr<const TextIndexStorage>>(storage_);
    return {
        ReaderCaps{.text_match = true, .nested = domain_ == Domain::Element},
        domain_,
        storage.value_type_,
        storage.count_};
}

IIndexReaderBasePtr
TextIndex::CreateReader(milvus::OpContext* op_ctx) const {
    return IIndexReaderBasePtr(new TextIndexReader(shared_from_this(), op_ctx));
}

TextIndexReader::TextIndexReader(std::shared_ptr<const TextIndex> index,
                                 milvus::OpContext* op_ctx)
    : index_(std::move(index)), op_ctx_(op_ctx) {
}

int64_t
TextIndexStorage::MemoryUsage() const {
    // Tantivy exposes managed-directory payload bytes but not an exact Rust
    // reader/analyzer heap census. Count the known C++ ownership explicitly;
    // for RAM indexes, also count the RAM-backed managed payload.
    constexpr size_t kKnownMetadataBytes =
        sizeof(TextIndexStorage) + sizeof(milvus::tantivy::TantivyIndexWrapper);
    size_t total = kKnownMetadataBytes;
    const auto add_bytes = [&](size_t bytes) {
        if (bytes > std::numeric_limits<size_t>::max() - total) {
            ThrowInfo(DataFormatBroken, "text reader memory size overflows");
        }
        total += bytes;
    };
    // sizeof(TextIndexStorage) already includes the snapshot itself. Shared
    // buffers are counted once per storage version, as the prior shared offsets were.
    add_bytes(validity_.BufferBytes());
    if (directory_ != nullptr) {
        const auto directory_bytes = directory_->HeapBytes();
        if (directory_bytes > std::numeric_limits<size_t>::max() - total) {
            ThrowInfo(DataFormatBroken, "text reader memory size overflows");
        }
        total += directory_bytes;
    }
    if (!file_backed_) {
        if (payload_bytes_ > std::numeric_limits<size_t>::max() - total) {
            ThrowInfo(DataFormatBroken, "text reader memory size overflows");
        }
        total += payload_bytes_;
    }
    return ToUsageBytes(total);
}

cachinglayer::ResourceUsage
TextIndexStorage::CellByteSize() const {
    return {MemoryUsage(), file_backed_ ? ToUsageBytes(payload_bytes_) : 0};
}

const std::shared_ptr<const TextIndexStorage>&
TextIndexReader::GetStorage() const {
    std::call_once(storage_once_,
                   [this] { storage_ = index_->PinStorage(op_ctx_); });
    return storage_;
}

TextIndexReader::~TextIndexReader() = default;

ReaderCaps
TextIndexReader::Caps() const {
    return index_->Metadata().caps;
}

Domain
TextIndexReader::CoordDomain() const {
    return index_->Metadata().domain;
}

int64_t
TextIndexReader::Count() const {
    if (const auto count = index_->Metadata().count)
        return *count;
    return GetStorage()->count_;
}

DataType
TextIndexReader::ValueType() const {
    return index_->Metadata().value_type;
}

namespace {

class TextIndexQuery final : public ITextMatchQuery {
 public:
    TextIndexQuery(std::shared_ptr<const TextIndexStorage> storage,
                   TextQueryKind kind,
                   std::string_view text,
                   uint32_t parameter)
        : storage_(std::move(storage)),
          kind_(kind),
          text_(text),
          parameter_(parameter) {
        // Only a positive edit distance needs the automaton.
        if (kind != TextQueryKind::Fuzzy || parameter == 0) {
            match_ = storage_->engine_->text_match(
                text,
                kind == TextQueryKind::Phrase,
                kind == TextQueryKind::Fuzzy ? 1 : parameter);
        }
    }

    std::optional<TextMatchResult>
    Match(const TextMatchInput& input) override;

 private:
    TextMatchResult
    FullResult(int64_t covered, int64_t visible);

    const std::shared_ptr<const TextIndexStorage> storage_;
    const TextQueryKind kind_;
    const std::string text_;
    const uint32_t parameter_;
    std::optional<milvus::tantivy::TextMatch> match_;
};

TextMatchResult
TextIndexQuery::FullResult(int64_t covered, int64_t visible) {
    // Tantivy writes the entire pinned snapshot, which may be newer than the
    // visible prefix. Validity belongs to that same snapshot.
    TargetBitmap hits(static_cast<size_t>(storage_->count_));
    if (match_) {
        match_->match_into(hits);
    } else {
        storage_->engine_->fuzzy_match_query(text_, parameter_, &hits);
    }
    auto valid = storage_->validity_.ToBitmap();
    if (covered != storage_->count_) {
        hits.resize(covered);
        valid.resize(covered);
    }
    if (covered < visible) {
        hits.resize(visible, false);
        valid.resize(visible, false);
    }
    return {std::move(hits), std::move(valid)};
}

std::optional<TextMatchResult>
TextIndexQuery::Match(const TextMatchInput& input) {
    const auto& [covered, visible, start, offsets, mask] = input;
    AssertInfo(
        covered >= 0 && covered <= visible && covered <= storage_->count_,
        "invalid text match range: covered {}, visible {}, indexed {}",
        covered,
        visible,
        storage_->count_);
    if (offsets.empty() && mask.empty()) {
        return FullResult(covered, visible);
    }
    const auto size = offsets.empty() ? mask.size() : offsets.size();
    AssertInfo(offsets.empty()
                   ? start >= 0 && start <= visible &&
                         size <= static_cast<size_t>(visible - start)
                   : mask.empty() || mask.size() == size,
               "invalid text match selection");
    if (kind_ == TextQueryKind::Fuzzy) {
        return std::nullopt;
    }

    TextMatchResult result{TargetBitmap(size, false), TargetBitmap(size, true)};
    // Documents from `covered` on are NULL, even if the index holds them.
    const auto& validity = storage_->validity_;
    if (offsets.empty()) {
        const auto indexed =
            static_cast<size_t>(std::clamp<int64_t>(covered - start, 0, size));
        // Borrow aligned masks directly. Only shifted or clipped masks
        // need to be copied before Tantivy reads them.
        auto wanted = mask;
        TargetBitmap copy;
        if (indexed < size || mask.offset() != 0) {
            copy = TargetBitmap(mask);
            copy.reset(indexed, size - indexed);
            wanted = copy.view();
        }
        if (!match_->match_into(result.hits, start, wanted)) {
            return std::nullopt;
        }
        if (indexed < size || !validity.AllValid()) {
            // Slots that are not wanted stay valid.
            result.valid = TargetBitmap(mask);
            result.valid.flip();
            validity.AddTo(result.valid.view(0, indexed), start);
        }
    } else {
        // Offsets can repeat and arrive in any order. Go through them by
        // document, one block of documents at a time.
        std::vector<uint32_t> slots;
        slots.reserve(size);
        for (size_t i = 0; i < size; ++i) {
            if (!mask.empty() && !mask[i]) {
                continue;
            }
            AssertInfo(offsets[i] >= 0 && offsets[i] < visible,
                       "offset {} is outside {} documents",
                       offsets[i],
                       visible);
            const bool indexed = offsets[i] < covered;
            result.valid[i] = indexed && validity.IsValid(offsets[i]);
            if (indexed) {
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
            // Keep both ends tight, so that the next span goes on in the
            // posting lists instead of going back.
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
            if (!match_->match_into(found, first, wanted.view())) {
                return std::nullopt;
            }
            for (; i < end; ++i) {
                result.hits[slots[i]] = found[offsets[slots[i]] - first];
            }
            wanted.reset();
            found.reset();
        }
    }
    return result;
}

}  // namespace

std::unique_ptr<ITextMatchQuery>
TextIndexReader::Prepare(TextQueryKind kind,
                         std::string_view text,
                         uint32_t parameter) const {
    return std::make_unique<TextIndexQuery>(
        GetStorage(), kind, text, parameter);
}

std::shared_ptr<const SharedValidityBitmap::Snapshot>
TextIndexReader::Validity() const {
    const auto& storage = GetStorage();
    const auto* validity = &storage->validity_;
    return {storage, validity};
}

TargetBitmap
TextIndexReader::IsNull() const {
    auto result = IsNotNull();
    result.flip();
    return result;
}

TargetBitmap
TextIndexReader::IsNotNull() const {
    return GetStorage()->validity_.ToBitmap();
}

}  // namespace milvus::index
