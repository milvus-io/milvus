// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "composed_backend.h"
#include "posting_codecs.h"
#include "dictionary_codecs.h"
#include "avocet/extension/bitmap_ops.h"
#include "avocet/extension/byte_build_sort.h"
#include "avocet/extension/byte_query.h"
#include "avocet/extension/cached_storage.h"
#include "avocet/extension/component_writer.h"
#include "avocet/extension/conjunction_bitmap.h"
#include "avocet/extension/fst_dictionary_builder.h"
#include "avocet/extension/index_header.h"
#include "avocet/extension/match_counter.h"
#include "avocet/extension/phrase_matcher.h"
#include "avocet/extension/query_dispatch.h"
#include "avocet/extension/query_memory.h"
#include "avocet/extension/term_payload_builder.h"
#include "common/OpContext.h"
#include "folly/coro/BlockingWait.h"
#include <array>

namespace avocet::examples {
namespace {
using namespace extension;
using milvus::OpContext;

void
Require(bool condition, milvus::ErrorCode code, const char* message) {
    if (!condition)
        throw milvus::SegcoreError(code, message);
}
void
Check(OpContext* context) {
    Require(!context || !context->cancellation_token.isCancellationRequested(),
            milvus::FollyCancel,
            "composed example operation cancelled");
}
bool
SupportsFormat(const InvertedIndexInfo& info) noexcept {
    return info.envelope_version == 1 &&
           info.read_policy == ReadPolicy::Pinned &&
           (info.dictionary_format.id == FstDictionary::id ||
            info.dictionary_format.id == SortedDictionary::id) &&
           info.dictionary_format.version == 1 &&
           (info.posting_format.id == CompressedPostings::id ||
            info.posting_format.id == RawPostings::id) &&
           info.posting_format.version == 1 && !info.position_format;
}
void
Append64(std::vector<uint8_t>& output, uint64_t value) {
    for (size_t i = 0; i < 8; ++i) output.push_back(value >> (8 * i));
}
uint64_t
Read64(std::span<const uint8_t> input) {
    Require(input.size() >= 8,
            milvus::DataFormatBroken,
            "short composed example metadata");
    uint64_t value = 0;
    for (size_t i = 0; i < 8; ++i) value |= uint64_t(input[i]) << (8 * i);
    return value;
}

// The erased owner is either sealed build payloads or a full Resident read lease.
// Views retain this Index through the public facade; no borrowed bytes escape it.
template <class Dictionary, class Posting>
class ComposedIndex final : public Index<Bytes> {
 public:
    ComposedIndex(std::shared_ptr<const void> owner,
                  std::span<const uint8_t> directory,
                  std::span<const uint8_t> dictionary,
                  std::span<const uint8_t> postings,
                  size_t open_scratch,
                  OpContext* context)
        : owner_(std::move(owner)), directory_(directory), postings_(postings) {
        const auto length = IndexHeaderSize(directory);
        Require(length <= directory.size(),
                milvus::DataFormatBroken,
                "short composed example header");
        const auto header = DecodeIndexHeader(directory.first(length));
        Require(SupportsFormat(header.index) &&
                    header.index.posting_format.id == Posting::id &&
                    header.index.dictionary_format.id == Dictionary::id &&
                    header.backend_metadata_bytes == 16 &&
                    directory.size() - length == 16 &&
                    header.dictionary_bytes == dictionary.size() &&
                    header.posting_bytes == postings.size() &&
                    !header.position_bytes &&
                    header.index.document_count <= UINT32_MAX,
                milvus::DataFormatBroken,
                "invalid composed example component layout");
        count_ = header.index.document_count;
        const auto metadata = Read64(directory.subspan(length, 8));
        terms_ = Read64(directory.subspan(length + 8, 8));
        QueryMemoryResource scratch(open_scratch);
        dictionary_.emplace(
            dictionary,
            metadata,
            terms_,
            DictionaryDomain{count_, postings.size(), std::nullopt},
            context,
            &scratch);
        dictionary_bytes_ = dictionary;
        // Validate every list directory before serving queries; bodies are checked on access.
        auto cursor = dictionary_->Select({}, context, &scratch);
        uint64_t next = 0;
        while (const auto term = cursor.Next()) {
            if (term->metadata.singleton_docid)
                continue;
            Require(term->metadata.doc_file_pointer == next,
                    milvus::DataFormatBroken,
                    "overlapping composed example postings");
            const auto info =
                Posting::Inspect(postings.subspan(next),
                                 term->metadata.document_frequency,
                                 context);
            Require(info.max_docid < count_,
                    milvus::DataFormatBroken,
                    "composed example posting exceeds document domain");
            next += info.bytes;
        }
        Require(next == postings.size(),
                milvus::DataFormatBroken,
                "unreferenced composed example posting bytes");
    }
    int64_t
    Count() const noexcept override {
        return count_;
    }
    uint64_t
    TermCount() const noexcept override {
        return terms_;
    }
    uint64_t
    DocumentCount() const noexcept {
        return count_;
    }
    ByteKeyType
    KeyType() const noexcept {
        return ByteKeyType::Bytes;
    }
    bool
    HasPositions() const noexcept {
        return false;
    }

    template <class Collect>
    void
    Visit(const DictionaryTermMetadata& term,
          OpContext* context,
          Collect collect) const {
        Check(context);
        if (term.singleton_docid) {
            collect(std::span(&*term.singleton_docid, 1));
            return;
        }
        const auto remaining = postings_.subspan(term.doc_file_pointer);
        const auto info =
            Posting::Inspect(remaining, term.document_frequency, context);
        Require(info.max_docid < count_,
                milvus::DataFormatBroken,
                "composed example posting exceeds document domain");
        auto cursor = Posting::Cursor(remaining.first(info.bytes),
                                      term.document_frequency,
                                      info.max_docid,
                                      context);
        for (;;) {
            Check(context);
            const auto docs = cursor.NextBatch();
            if (docs.empty())
                break;
            Require(docs.back() < count_,
                    milvus::DataFormatBroken,
                    "composed example decoded document exceeds domain");
            collect(docs);
        }
    }
    void
    Union(std::span<const std::string_view> keys,
          std::span<uint64_t> bits,
          OpContext* ctx,
          std::pmr::memory_resource*) const {
        for (auto key : keys)
            if (auto term = dictionary_->Find(key, ctx))
                Visit(
                    *term, ctx, [&](auto docs) { UnionDocuments(docs, bits); });
    }
    void
    All(std::span<const std::string_view> keys,
        std::span<uint64_t> bits,
        OpContext* ctx,
        std::pmr::memory_resource*) const {
        // Missing clauses make the conjunction empty before collecting any result.
        for (auto key : keys)
            if (!dictionary_->Find(key, ctx))
                return;
        ConjunctionBitmap collector(bits, ctx);
        for (size_t i = 0; i < keys.size(); ++i)
            Visit(*dictionary_->Find(keys[i], ctx), ctx, [&](auto docs) {
                collector.Collect(i, docs);
            });
        collector.Finish();
    }
    void
    Match(std::span<const std::string_view> keys,
          std::span<uint64_t> bits,
          MatchCounter& counter,
          OpContext* ctx,
          std::pmr::memory_resource*) const {
        for (auto key : keys)
            if (auto term = dictionary_->Find(key, ctx))
                Visit(*term, ctx, [&](auto docs) {
                    counter.Collect(docs, 1, bits);
                });
    }
    void
    UnionRange(const Range<std::string_view>& range,
               std::span<uint64_t> bits,
               OpContext* ctx,
               const KeyFilter& filter,
               std::pmr::memory_resource* memory) const {
        auto cursor = dictionary_->Select(range, ctx, memory);
        while (auto term = cursor.Next(filter))
            Visit(term->metadata, ctx, [&](auto docs) {
                UnionDocuments(docs, bits);
            });
    }
    void
    Phrase(std::span<const std::string_view>,
           PhraseMatcher&,
           std::span<uint64_t>,
           std::optional<BitmapView>,
           OpContext*) const {
        throw milvus::SegcoreError(milvus::Unsupported,
                                   "FST Bytes example has no positions");
    }
    std::unique_ptr<IndexView<Bytes>>
    CreateView(OpContext* ctx,
               const Properties&,
               const QueryConfig& config) const override {
        class View final : public IndexView<Bytes> {
         public:
            View(const ComposedIndex& index, OpContext* ctx, size_t limit)
                : memory_(limit),
                  executor_(ByteQuerySource::Bind(index), ctx, &memory_) {
            }
            void
            Execute(const Query<Bytes>& query,
                    BitmapView bits,
                    ResultMode mode) override {
                ExecuteInvertedQuery<Bytes>(executor_, query, bits, mode);
            }

         private:
            QueryMemoryResource memory_;
            ByteQueryExecutor executor_;
        };
        return std::make_unique<View>(*this, ctx, config.max_scratch_bytes);
    }
    void
    Write(const ComponentWriter& writer, OpContext* ctx) const {
        const auto write = [&](ComponentKind kind, auto bytes) {
            WriteComponent(
                writer,
                kind,
                [&](auto& output) { WriteBytes(output, bytes, ctx); },
                ctx);
        };
        write(ComponentKind::Postings, postings_);
        write(ComponentKind::Dictionary, dictionary_bytes_);
        write(ComponentKind::IndexDirectory, directory_);
    }

 private:
    std::shared_ptr<const void> owner_;
    std::span<const uint8_t> directory_, postings_, dictionary_bytes_;
    uint64_t count_ = 0, terms_ = 0;
    std::optional<typename Dictionary::View> dictionary_;
};

struct Payloads {
    explicit Payloads(const std::string& path, OpContext* ctx)
        : dictionary(path, ctx), postings(path, ctx) {
    }
    std::vector<uint8_t> directory;
    BuildPayload dictionary, postings;
};
template <class Dictionary, class Posting>
class Built final : public BuiltIndex<Bytes> {
 public:
    Built(std::shared_ptr<ComposedIndex<Dictionary, Posting>> index,
          size_t bytes)
        : index_(std::move(index)), bytes_(bytes) {
    }
    size_t
    MemoryUsage() const noexcept override {
        return index_ ? bytes_ : 0;
    }
    void
    WriteComponents(ComponentSink& sink, OpContext* ctx) const override {
        ValidateComponentSink(sink, false);
        WriteComponents(ComponentSinkWriter(sink), ctx);
    }
    void
    WriteComponents(const ComponentWriter& writer,
                    OpContext* ctx) const override {
        Require(bool(index_),
                milvus::UnexpectedError,
                "consumed composed example result");
        index_->Write(writer, ctx);
    }
    std::shared_ptr<Index<Bytes>>
        IntoIndex(OpContext* ctx) && override {
        Check(ctx);
        Require(bool(index_),
                milvus::UnexpectedError,
                "consumed composed example result");
        return std::move(index_);
    }

 private:
    std::shared_ptr<ComposedIndex<Dictionary, Posting>> index_;
    size_t bytes_;
};

// Input staging is bounded by max_input_bytes. Finish scratch and dictionary
// metadata are separate; this example does not implement spill or positioned text.
template <class Dictionary, class Posting>
class ComposedBuilder final : public Builder<Bytes> {
    using Record = ByteKeyOffsetDocument;

 public:
    explicit ComposedBuilder(BuildSpec spec)
        : spec_(std::move(spec)),
          staging_memory_(spec_.max_input_bytes),
          records_(&staging_memory_),
          keys_(&staging_memory_) {
        Require(spec_.read_policy == ReadPolicy::Pinned &&
                    !spec_.with_positions && !spec_.spill_input,
                milvus::Unsupported,
                "composed example requires Resident unpositioned input without "
                "spill");
        Require(spec_.document_count <= UINT32_MAX,
                milvus::UnexpectedError,
                "composed example document count exceeds domain");
    }
    void
    AddDocuments(const DocumentBatch<Bytes>& batch, OpContext* ctx) override {
        Require(!failed_,
                milvus::UnexpectedError,
                "failed composed example builder");
        try {
            Check(ctx);
            Require(!batch.offsets.empty() && batch.offsets.front() == 0 &&
                        batch.offsets.back() == batch.keys.size() &&
                        std::is_sorted(batch.offsets.begin(),
                                       batch.offsets.end()) &&
                        batch.offsets.size() - 1 <=
                            spec_.document_count - documents_,
                    milvus::UnexpectedError,
                    "invalid composed example batch offsets");
            size_t key_bytes = keys_.size();
            for (auto key : batch.keys) {
                Require(key.size() <= UINT32_MAX &&
                            key.size() <= SIZE_MAX - key_bytes,
                        milvus::UnexpectedError,
                        "composed example key length exceeds domain");
                key_bytes += key.size();
            }
            Require(
                batch.keys.size() <= records_.max_size() - records_.size() &&
                    key_bytes <= keys_.max_size(),
                milvus::InsufficientResource,
                "composed example input exceeds container capacity");
            const auto reserve = [](auto& buffer, size_t required) {
                if (required <= buffer.capacity())
                    return;
                const auto growth =
                    std::min(buffer.max_size() - buffer.capacity(),
                             buffer.capacity() / 2 + 1);
                buffer.reserve(std::max(required, buffer.capacity() + growth));
            };
            reserve(records_, records_.size() + batch.keys.size());
            reserve(keys_, key_bytes);
            for (size_t row = 0; row + 1 < batch.offsets.size(); ++row) {
                Check(ctx);
                for (size_t i = batch.offsets[row]; i < batch.offsets[row + 1];
                     ++i) {
                    const auto key = batch.keys[i];
                    records_.push_back({keys_.size(),
                                        uint32_t(key.size()),
                                        0,
                                        uint32_t(documents_ + row),
                                        0});
                    if (!key.empty())
                        keys_.insert(keys_.end(), key.begin(), key.end());
                }
            }
            documents_ += batch.offsets.size() - 1;
        } catch (...) {
            failed_ = true;
            throw;
        }
    }
    std::unique_ptr<BuiltIndex<Bytes>>
        Finish(OpContext* ctx) && override {
        Require(!failed_ && documents_ == spec_.document_count,
                milvus::UnexpectedError,
                "incomplete composed example input");
        failed_ = true;
        const auto key_of = [&](const Record& r) {
            return r.length
                       ? std::string_view(keys_.data() + r.offset, r.length)
                       : std::string_view{};
        };
        SortByteBuildRecords(
            std::span(records_), key_of, ctx, nullptr, 1, documents_);
        MemoryByteBuildInput input(std::span<const Record>(records_), key_of);
        auto payload = std::make_shared<Payloads>(spec_.payload_directory, ctx);
        BuildPayload unused_positions;
        std::vector<DictionaryTerm> terms;
        size_t term_count = 0;
        input.ForEachTerm(
            false, ctx, [&](auto, const auto&, auto) { ++term_count; });
        terms.reserve(term_count);
        TermPayloadBuilder<decltype(input), typename Posting::Encoder> encoder;
        input.ForEachTerm(
            true, ctx, [&](auto key, const auto& stats, auto visit) {
                const auto ranges = encoder.Append(input,
                                                   key,
                                                   stats,
                                                   visit,
                                                   payload->postings,
                                                   unused_positions,
                                                   false,
                                                   ctx);
                terms.push_back(
                    {key,
                     {stats.documents,
                      ranges.posting.offset,
                      stats.documents == 1 ? std::optional(stats.first_document)
                                           : std::nullopt,
                      std::nullopt}});
            });
        const auto dictionary = Dictionary::Build(
            payload->dictionary,
            terms,
            {documents_, payload->postings.Size(), std::nullopt},
            ctx);
        IndexHeader header{{ReadPolicy::Pinned,
                            documents_,
                            {std::string(Dictionary::id), 1},
                            {std::string(Posting::id), 1},
                            std::nullopt,
                            1},
                           payload->dictionary.Size(),
                           payload->postings.Size(),
                           std::nullopt,
                           16};
        payload->directory = EncodeIndexHeader(header);
        Append64(payload->directory, dictionary.metadata_bytes);
        Append64(payload->directory, terms.size());
        payload->dictionary.Seal(ctx);
        payload->postings.Seal(ctx);
        const auto bytes = payload->directory.capacity() +
                           payload->dictionary.MemoryUsage() +
                           payload->postings.MemoryUsage();
        auto index = std::make_shared<ComposedIndex<Dictionary, Posting>>(
            payload,
            payload->directory,
            payload->dictionary.Bytes(),
            payload->postings.Bytes(),
            SIZE_MAX,
            ctx);
        return std::make_unique<Built<Dictionary, Posting>>(std::move(index),
                                                            bytes);
    }

 private:
    BuildSpec spec_;
    QueryMemoryResource staging_memory_;
    std::pmr::vector<Record> records_;
    std::pmr::vector<char> keys_;
    uint64_t documents_ = 0;
    bool failed_ = false;
};

class Backend final : public InvertedBackend<Bytes> {
 public:
    std::unique_ptr<Builder<Bytes>>
    CreateBuilder(const BuildSpec& spec,
                  const Properties& options) const override {
        const auto dict = options.find("dictionary_format");
        const auto post = options.find("posting_format");
        const auto dictionary =
            dict == options.end() ? "fst" : std::string_view(dict->second);
        const auto posting = post == options.end()
                                 ? "compressed"
                                 : std::string_view(post->second);
        Require(dictionary == "fst" || dictionary == "sorted",
                milvus::InvalidParameter,
                "example dictionary_format must be fst or sorted");
        Require(posting == "compressed" || posting == "raw32",
                milvus::InvalidParameter,
                "example posting_format must be compressed or raw32");
        const auto make =
            [&]<class Dictionary>() -> std::unique_ptr<Builder<Bytes>> {
            if (posting == "raw32")
                return std::make_unique<
                    ComposedBuilder<Dictionary, RawPostings>>(spec);
            return std::make_unique<
                ComposedBuilder<Dictionary, CompressedPostings>>(spec);
        };
        return dictionary == "sorted"
                   ? make.template operator()<SortedDictionary>()
                   : make.template operator()<FstDictionary>();
    }
    bool
    Supports(const InvertedIndexInfo& info) const noexcept override {
        return SupportsFormat(info);
    }
    std::shared_ptr<Index<Bytes>>
    Open(ComponentSource source,
         const LoadConfig& config,
         OpContext* ctx) const override {
        return folly::coro::blockingWait(
            OpenAsync(std::move(source), config, ctx));
    }
    folly::coro::Task<std::shared_ptr<Index<Bytes>>>
    OpenAsync(ComponentSource source,
              LoadConfig config,
              OpContext* ctx) const override {
        Require(!source.positions,
                milvus::DataFormatBroken,
                "unexpected composed example positions");
        const std::array<uint64_t, 3> lengths{source.index_directory.length,
                                              source.dictionary.length,
                                              source.postings.length};
        CachedStorage storage({{source.index_directory, false},
                               {source.dictionary, false},
                               {source.postings, false}},
                              config.backing,
                              config.local_directory,
                              1024 * 1024,
                              config.read_executor,
                              config.local_file_io);
        auto lease = std::make_shared<ReadLease>(
            co_await storage.PrepareAllAsync(config.max_resident_bytes, ctx));
        const auto bytes = [&](size_t entry) {
            return lengths[entry] ? lease->Bytes({entry, 0, lengths[entry]})
                                  : std::span<const uint8_t>{};
        };
        const auto directory = bytes(0);
        const auto length = IndexHeaderSize(directory);
        Require(length <= directory.size(),
                milvus::DataFormatBroken,
                "short composed example header");
        const auto header = DecodeIndexHeader(directory.first(length));
        Require(SupportsFormat(header.index),
                milvus::DataFormatBroken,
                "unsupported composed example component combination");
        const auto make =
            [&]<class Dictionary>() -> std::shared_ptr<Index<Bytes>> {
            if (header.index.posting_format.id == RawPostings::id)
                return std::make_shared<ComposedIndex<Dictionary, RawPostings>>(
                    lease,
                    directory,
                    bytes(1),
                    bytes(2),
                    config.max_open_scratch_bytes,
                    ctx);
            return std::make_shared<
                ComposedIndex<Dictionary, CompressedPostings>>(
                lease,
                directory,
                bytes(1),
                bytes(2),
                config.max_open_scratch_bytes,
                ctx);
        };
        co_return header.index.dictionary_format.id == SortedDictionary::id
            ? make.template operator()<SortedDictionary>()
            : make.template operator()<FstDictionary>();
    }
};
}  // namespace
std::shared_ptr<const extension::InvertedBackend<Bytes>>
MakeComposedBackend() {
    return std::make_shared<Backend>();
}
}  // namespace avocet::examples
