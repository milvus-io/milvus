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
#include <type_traits>
#include <utility>

#include "common/EasyAssert.h"
#include "index/scalar/AvocetOptions.h"
#include "common/OpContext.h"
#include "storage/artifact/LocalDirectory.h"
#include "tantivy-wrapper.h"
#include "tokenizer.h"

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

std::string
OwnString(std::string_view value) {
    return value.empty() ? std::string{}
                         : std::string(value.data(), value.size());
}

// Own terms before taking views, preserving analyzer positions and duplicate clauses.
struct AnalyzedQuery {
    std::vector<std::string> words;
    std::vector<std::string_view> terms;
    std::vector<uint32_t> positions;
};

AnalyzedQuery
AnalyzeQuery(tantivy::Tokenizer& analyzer,
             std::string_view query,
             const milvus::OpContext* context) {
    const auto check_cancelled = [context] {
        if (context && context->cancellation_token.isCancellationRequested())
            ThrowInfo(FollyCancel, "text query analysis cancelled");
    };
    check_cancelled();
    auto stream = analyzer.CreateTokenStream(OwnString(query));
    AnalyzedQuery result;
    while (stream->advance()) {
        check_cancelled();
        const auto token = stream->get_token_view();
        AssertInfo(token.position <= UINT32_MAX,
                   "text analyzer position exceeds uint32 domain");
        result.words.emplace_back(token.token, token.token_len);
        result.positions.push_back(static_cast<uint32_t>(token.position));
    }
    result.terms.reserve(result.words.size());
    for (const auto& word : result.words) result.terms.emplace_back(word);
    check_cancelled();
    return result;
}

}  // namespace

TextIndexStorage::TextIndexStorage(
    std::shared_ptr<storage::LocalDirectory> directory,
    Engine engine,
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
    Engine engine,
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
    AssertInfo(count_ >= 0, "text reader count must be non-negative");
    AssertInfo(IsStringDataType(value_type_),
               "text reader requires a string value type, got {}",
               static_cast<int>(value_type_));
    AssertInfo(!file_backed_ || directory_ != nullptr,
               "file-backed text reader requires a directory owner");
    const auto engine_count = std::visit(
        [](const auto& engine) -> int64_t {
            if constexpr (std::is_same_v<std::decay_t<decltype(engine)>,
                                         Native>) {
                AssertInfo(
                    engine.engine != nullptr && engine.analyzer != nullptr,
                    "native text reader requires an engine and analyzer");
                return engine.engine->Count();
            } else {
                AssertInfo(engine != nullptr, "text reader requires an engine");
                return engine->count();
            }
        },
        engine_);
    AssertInfo(engine_count == count_,
               "text reader count {} disagrees with engine count {}",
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
    IndexMetadata metadata,
    std::shared_ptr<cachinglayer::CacheSlot<TextIndexData>> data_slot)
    : storage_(CachedStorage{std::move(slot), metadata, std::move(data_slot)}),
      domain_(metadata.domain) {
    AssertInfo(std::get<CachedStorage>(storage_).slot != nullptr,
               "text index requires a cache slot");
    AssertInfo(!metadata.count || *metadata.count >= 0,
               "text count must not be negative");
}

TextIndex::TextIndex(
    std::shared_ptr<tantivy::TantivyIndexWrapper> reader,
    std::shared_ptr<cachinglayer::CacheSlot<TextIndexData>> data_slot,
    IndexMetadata metadata)
    : storage_(
          CachedTantivy{std::move(reader), std::move(data_slot), metadata}),
      domain_(metadata.domain) {
    const auto& cached = std::get<CachedTantivy>(storage_);
    AssertInfo(cached.reader && cached.data_slot,
               "text index requires reader and validity caches");
    AssertInfo(IsStringDataType(metadata.value_type) &&
                   (!metadata.count || *metadata.count >= 0),
               "text index requires string metadata");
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

std::shared_ptr<const SharedValidityBitmap::Snapshot>
TextIndex::PinValidity(
    milvus::OpContext* op_ctx,
    const std::shared_ptr<const TextIndexStorage>& initialized) const {
    std::shared_ptr<cachinglayer::CacheSlot<TextIndexData>> slot;
    if (const auto* cached = std::get_if<CachedTantivy>(&storage_)) {
        slot = cached->data_slot;
    } else if (const auto* cached = std::get_if<CachedStorage>(&storage_)) {
        slot = cached->data_slot;
    }
    if (!slot)
        return {initialized, &initialized->validity_};
    std::shared_ptr<const TextIndexData> data;
    if (const auto* resident = slot->TryBorrowCell(0)) {
        data = {slot, resident};
    } else {
        auto pin = cachinglayer::SemiInlineGet(slot->PinCells(op_ctx, {0}));
        const auto* cell = pin->get_ith_cell(0);
        data = {std::move(pin), cell};
    }
    const auto expected = initialized
                              ? std::optional<int64_t>{initialized->count_}
                              : Metadata().count;
    AssertInfo(data && (!expected || data->validity.Count() ==
                                         static_cast<size_t>(*expected)),
               "text validity disagrees with index count");
    return {data, &data->validity};
}

void
TextIndex::CancelWarmup() const {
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
TextIndex::Metadata() const {
    if (const auto* cached = std::get_if<CachedTantivy>(&storage_))
        return cached->metadata;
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
    size_t total =
        sizeof(TextIndexStorage) +
        std::visit(
            [](const auto& engine) {
                if constexpr (std::is_same_v<std::decay_t<decltype(engine)>,
                                             Native>) {
                    return sizeof(*engine.engine) + sizeof(*engine.analyzer);
                } else {
                    return sizeof(*engine);
                }
            },
            engine_);
    // shortcut: Rust analyzer heaps and shared control blocks are not measured;
    // include them when the binding exposes retained allocation sizes.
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
TextIndexData::CellByteSize() const {
    return {ToUsageBytes(sizeof(TextIndexData)) +
                ToUsageBytes(validity.BufferBytes()),
            0};
}

cachinglayer::ResourceUsage
TextIndexStorage::CellByteSize() const {
    return {MemoryUsage(), file_backed_ ? ToUsageBytes(payload_bytes_) : 0};
}

const SharedValidityBitmap::Snapshot&
TextIndexReader::GetValidity() const {
    std::call_once(view_once_, [this] {
        if (const auto* cached =
                std::get_if<TextIndex::CachedTantivy>(&index_->storage_)) {
            auto view = cached->reader->CreateView(op_ctx_);
            auto validity = index_->PinValidity(op_ctx_, {});
            tantivy_view_ = std::move(view);
            validity_ = std::move(validity);
            return;
        }
        auto storage = index_->PinStorage(op_ctx_);
        std::unique_ptr<avocet::InvertedIndexView<avocet::Utf8>> view;
        std::unique_ptr<tantivy::Tokenizer> analyzer;
        std::optional<tantivy::TantivyIndexView> tantivy_view;
        if (const auto* native =
                std::get_if<TextIndexStorage::Native>(&storage->engine_)) {
            view = native->engine->CreateView(op_ctx_,
                                              AvocetSearchOptions(op_ctx_));
            analyzer = native->analyzer->Clone();
        } else {
            tantivy_view =
                std::get<std::shared_ptr<tantivy::TantivyIndexWrapper>>(
                    storage->engine_)
                    ->CreateView(op_ctx_);
        }
        // Keep the host validity charged and pinned for this exact snapshot.
        validity_ = index_->PinValidity(op_ctx_, storage);
        tantivy_view_ = std::move(tantivy_view);
        native_view_ = std::move(view);
        native_analyzer_ = std::move(analyzer);
    });
    return *validity_;
}

tantivy::TantivyIndexView&
TextIndexReader::GetTantivyView() const {
    const auto& validity = GetValidity();
    if (std::holds_alternative<TextIndex::CachedTantivy>(index_->storage_)) {
        std::call_once(tantivy_count_once_, [&] {
            AssertInfo(
                tantivy_view_ && tantivy_view_->count() == validity.Count(),
                "text reader count disagrees with validity count");
        });
    }
    return *tantivy_view_;
}

void
TextIndexReader::Prefetch() const {
    (void)GetValidity();
    if (tantivy_view_)
        (void)GetTantivyView();
}

TargetBitmap
TextIndexReader::ExecuteNative(const avocet::Query<avocet::Utf8>& query,
                               size_t count,
                               avocet::ResultMode mode) const {
    TargetBitmap result(count);
    // The new bitmap is zero-filled; Union avoids clearing it again for IN.
    native_view_->Execute(
        query,
        {{result.data(), result.size_in_elements()}, result.size()},
        mode);
    return result;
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
    return GetValidity().Count();
}

DataType
TextIndexReader::ValueType() const {
    return index_->Metadata().value_type;
}

TargetBitmap
TextIndexReader::MatchQuery(std::string_view query,
                            uint32_t min_should_match) const {
    const auto& validity = GetValidity();
    if (native_view_) {
        const auto tokens = AnalyzeQuery(*native_analyzer_, query, op_ctx_);
        return ExecuteNative(avocet::Match{tokens.terms, min_should_match},
                             validity.Count());
    }
    auto& view = GetTantivyView();
    TargetBitmap bitset(static_cast<size_t>(validity.Count()));
    view.match_query(OwnString(query), min_should_match, &bitset);
    return bitset;
}

TargetBitmap
TextIndexReader::PhraseMatchQuery(std::string_view query, uint32_t slop) const {
    const auto& validity = GetValidity();
    if (native_view_) {
        const auto tokens = AnalyzeQuery(*native_analyzer_, query, op_ctx_);
        return ExecuteNative(
            avocet::Phrase{tokens.terms, tokens.positions, slop},
            validity.Count(),
            // Multi-term phrases copy scratch into this fresh result bitmap.
            tokens.terms.size() > 1 ? avocet::ResultMode::Overwrite
                                    : avocet::ResultMode::Union);
    }
    auto& view = GetTantivyView();
    TargetBitmap bitset(static_cast<size_t>(validity.Count()));
    view.phrase_match_query(OwnString(query), slop, &bitset);
    return bitset;
}

TargetBitmap
TextIndexReader::FuzzyMatchQuery(std::string_view query,
                                 uint32_t max_edit_distance) const {
    const auto& validity = GetValidity();
    if (native_view_) {
        if (max_edit_distance > 2)
            ThrowInfo(InvalidParameter,
                      "fuzzy edit distance must be at most 2");
        const auto tokens = AnalyzeQuery(*native_analyzer_, query, op_ctx_);
        return ExecuteNative(avocet::Fuzzy{tokens.terms, max_edit_distance},
                             validity.Count());
    }
    auto& view = GetTantivyView();
    TargetBitmap bitset(static_cast<size_t>(validity.Count()));
    view.fuzzy_match_query(OwnString(query), max_edit_distance, &bitset);
    return bitset;
}

std::shared_ptr<const SharedValidityBitmap::Snapshot>
TextIndexReader::Validity() const {
    (void)GetValidity();
    return validity_;
}

TargetBitmap
TextIndexReader::IsNull() const {
    auto result = IsNotNull();
    result.flip();
    return result;
}

TargetBitmap
TextIndexReader::IsNotNull() const {
    return GetValidity().ToBitmap();
}

}  // namespace milvus::index
