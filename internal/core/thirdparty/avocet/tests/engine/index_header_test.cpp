// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>
#include <array>
#include <algorithm>
#include <tuple>
#include "avocet/extension/index_header.h"
#include "avocet/extension/posting.h"
#include "avocet/extension/fst_map.h"
#include "avocet/extension/inverted_backend.h"
#include "avocet/extension/query_dispatch.h"
#include "avocet/extension/query_memory.h"
#include "common/OpContext.h"
#include "common/EasyAssert.h"
#include "filemanager/impl/MemoryInputStream.h"
#include "folly/hash/Checksum.h"
#include "folly/coro/BlockingWait.h"

namespace {
using namespace avocet;
using namespace avocet::extension;

IndexHeader
Header(bool positions = false) {
    return {{ReadPolicy::Pinned,
             3,
             {"private.dictionary", 7},
             {"private.posting", 9},
             positions ? std::optional(ComponentFormat{"private.positions", 2})
                       : std::nullopt,
             1},
            2,
            4,
            positions ? std::optional<uint64_t>(0) : std::nullopt,
            1};
}

void
Set(std::vector<uint8_t>& bytes, size_t offset, uint64_t value, size_t count) {
    for (size_t i = 0; i < count; ++i) bytes[offset + i] = value >> (8 * i);
}
void
Checksum(std::vector<uint8_t>& bytes) {
    Set(bytes,
        bytes.size() - 4,
        ~folly::crc32c(bytes.data(), bytes.size() - 4),
        4);
}
template <class F>
void
Fails(F&& operation, milvus::ErrorCode code) {
    try {
        operation();
        FAIL() << "operation succeeded";
    } catch (const milvus::SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), code);
    }
}

class Input final : public milvus::MemoryInputStream {
 public:
    explicit Input(std::vector<uint8_t> value)
        : MemoryInputStream(value.data(), value.size()),
          bytes(std::move(value)) {
    }
    size_t
    ReadAt(void* out, size_t offset, size_t count) override {
        if (async_only)
            throw milvus::SegcoreError(milvus::UnexpectedError,
                                       "synchronous read");
        ++sync_reads;
        return Read(out, offset, count);
    }
    folly::SemiFuture<size_t>
    ReadAtAsync(void* out, size_t offset, size_t count) override {
        ++async_reads;
        return folly::makeSemiFuture(Read(out, offset, count));
    }
    size_t
    Read(void* out, size_t offset, size_t count) {
        if (offset >= fail_at)
            throw milvus::SegcoreError(milvus::FileReadFailed,
                                       "injected envelope read failure");
        const auto read =
            MemoryInputStream::ReadAt(out, offset, std::min(count, max_read));
        read_bytes += read;
        if (cancel && read_bytes >= cancel_after)
            cancel->requestCancellation();
        return read;
    }
    std::vector<uint8_t> bytes;
    size_t sync_reads = 0, async_reads = 0, read_bytes = 0, max_read = SIZE_MAX;
    size_t fail_at = SIZE_MAX, cancel_after = 0;
    bool async_only = false;
    folly::CancellationSource* cancel = nullptr;
};

struct Files {
    std::array<std::shared_ptr<Input>, 4> inputs;
    bool positions;
    explicit Files(IndexHeader header)
        : positions(header.position_bytes.has_value()) {
        std::vector<uint8_t> postings{1, 0, 0, 0};
        if (header.index.posting_format.id == "avocet.postings") {
            const std::array<uint32_t, 1> documents{1};
            postings = EncodePostingList(documents);
            header.posting_bytes = postings.size();
        }
        std::vector<uint8_t> dictionary{42, 0};
        if (header.index.dictionary_format.id == "private.fst.dictionary") {
            const std::array<FstMapEntry, 1> entries{
                {{std::string_view("*\0", 2), 0}}};
            dictionary = BuildFstMap(entries);
            header.dictionary_bytes = dictionary.size();
        }
        auto directory = EncodeIndexHeader(header);
        directory.resize(directory.size() + header.backend_metadata_bytes,
                         16);  // int16 key marker
        inputs[0] = std::make_shared<Input>(std::move(directory));
        inputs[1] = std::make_shared<Input>(std::move(dictionary));
        inputs[2] = std::make_shared<Input>(std::move(postings));
        inputs[3] = std::make_shared<Input>(std::vector<uint8_t>{});
    }
    ComponentSource
    Source() const {
        const auto entry = [&](size_t i) {
            return EntrySource{inputs[i],
                               0,
                               inputs[i]->bytes.size(),
                               ~folly::crc32c(inputs[i]->bytes.data(),
                                              inputs[i]->bytes.size())};
        };
        return {entry(0),
                entry(1),
                entry(2),
                positions ? std::optional(entry(3)) : std::nullopt};
    }
};

// A deliberately tiny independently encoded index, using only published headers.
class PrivateIndex final : public Index<int16_t> {
 public:
    explicit PrivateIndex(uint64_t count,
                          int16_t key,
                          uint32_t row,
                          std::vector<uint8_t> postings,
                          std::vector<uint8_t> dictionary)
        : count_(count),
          key_(key),
          row_(row),
          postings_(std::move(postings)),
          dictionary_(std::move(dictionary)) {
        if (!dictionary_.empty()) {
            map_.emplace(dictionary_);
            if (map_->TermCount() != 1 ||
                map_->Find(std::string_view("*\0", 2)) != 0)
                throw milvus::SegcoreError(milvus::DataFormatBroken,
                                           "invalid fixture FST dictionary");
        }
    }
    int64_t
    Count() const noexcept override {
        return count_;
    }
    uint64_t
    TermCount() const noexcept override {
        return 1;
    }
    uint64_t
    DocumentCount() const noexcept {
        return count_;
    }
    template <NumericKey Key>
    void
    Union(std::span<const Key> keys,
          std::span<uint64_t> bitmap,
          milvus::OpContext* context,
          std::pmr::memory_resource*) const {
        for (auto key : keys) {
            if (static_cast<long double>(key) != key_)
                continue;
            if (map_) {
                const auto bits = static_cast<uint16_t>(key_);
                const std::array<char, 2> bytes{static_cast<char>(bits),
                                                static_cast<char>(bits >> 8)};
                if (!map_->Find(std::string_view(bytes.data(), bytes.size()),
                                context))
                    continue;
            }
            Collect(bitmap, context);
        }
    }
    void
    UnionRange(const Range<int64_t>& range,
               std::span<uint64_t> bitmap,
               milvus::OpContext* context,
               std::pmr::memory_resource* memory) const {
        if ((!range.lower || key_ > range.lower->value ||
             (key_ == range.lower->value && range.lower->inclusive)) &&
            (!range.upper || key_ < range.upper->value ||
             (key_ == range.upper->value && range.upper->inclusive))) {
            const std::array<int16_t, 1> key{key_};
            Union<int16_t>(key, bitmap, context, memory);
        }
    }
    std::unique_ptr<IndexView<int16_t>>
    CreateView(milvus::OpContext* context,
               const Properties&,
               const QueryConfig& config) const override {
        class View final : public IndexView<int16_t> {
         public:
            View(const PrivateIndex& index,
                 milvus::OpContext* context,
                 const QueryConfig& config)
                : memory_(config.max_scratch_bytes),
                  executor_(
                      NumericQuerySource::Bind(index), context, &memory_) {
            }
            void
            Execute(const Query<int16_t>& query,
                    BitmapView output,
                    ResultMode mode) override {
                ExecuteInvertedQuery<int16_t>(executor_, query, output, mode);
            }

         private:
            QueryMemoryResource memory_;
            NumericQueryExecutor executor_;
        };
        return std::make_unique<View>(*this, context, config);
    }

 private:
    void
    Collect(std::span<uint64_t> bitmap, milvus::OpContext* context) const {
        std::optional<PostingCursor> cursor;
        if (postings_.empty())
            cursor.emplace(row_);
        else
            cursor.emplace(postings_, 1, row_, std::nullopt, context);
        while (const auto document = cursor->Next())
            bitmap[*document / 64] |= uint64_t{1} << (*document % 64);
    }

    uint64_t count_;
    int16_t key_;
    uint32_t row_;
    std::vector<uint8_t> postings_;
    std::vector<uint8_t> dictionary_;
    std::optional<FstMapView> map_;
};

template <bool Async>
folly::coro::Task<std::vector<uint8_t>>
ReadEntry(EntrySource entry) {
    if (entry.length > 1024)
        throw milvus::SegcoreError(milvus::Unsupported,
                                   "fixture entry too large");
    std::vector<uint8_t> bytes(entry.length);
    size_t offset = 0;
    while (offset < bytes.size()) {
        size_t read;
        if constexpr (Async)
            read = co_await entry.input->ReadAtAsync(bytes.data() + offset,
                                                     entry.offset + offset,
                                                     bytes.size() - offset);
        else
            read = entry.input->ReadAt(bytes.data() + offset,
                                       entry.offset + offset,
                                       bytes.size() - offset);
        if (!read || read > bytes.size() - offset)
            throw milvus::SegcoreError(milvus::FileReadFailed,
                                       "fixture read made invalid progress");
        offset += read;
    }
    if (~folly::crc32c(bytes.data(), bytes.size()) != entry.crc32c)
        throw milvus::SegcoreError(milvus::DataFormatBroken,
                                   "fixture entry checksum failed");
    co_return bytes;
}

class PrivateBackend final : public InvertedBackend<int16_t> {
 public:
    std::unique_ptr<Builder<int16_t>>
    CreateBuilder(const BuildSpec&, const Properties&) const override {
        throw milvus::SegcoreError(milvus::Unsupported,
                                   "fixture uses explicit component writing");
    }
    bool
    Supports(const InvertedIndexInfo& info) const noexcept override {
        return info.envelope_version == 1 &&
               info.read_policy == ReadPolicy::Pinned &&
               ((info.dictionary_format.id == "private.dictionary" &&
                 info.dictionary_format.version == 7) ||
                (info.dictionary_format.id == "private.fst.dictionary" &&
                 info.dictionary_format.version == 1)) &&
               ((info.posting_format.id == "private.posting" &&
                 info.posting_format.version == 9) ||
                (info.posting_format.id == "avocet.postings" &&
                 info.posting_format.version == 1)) &&
               !info.position_format;
    }
    std::shared_ptr<Index<int16_t>>
    Open(ComponentSource source,
         const LoadConfig&,
         milvus::OpContext*) const override {
        return folly::coro::blockingWait(OpenImpl<false>(std::move(source)));
    }
    folly::coro::Task<std::shared_ptr<Index<int16_t>>>
    OpenAsync(ComponentSource source,
              LoadConfig,
              milvus::OpContext*) const override {
        return OpenImpl<true>(std::move(source));
    }

 private:
    template <bool Async>
    folly::coro::Task<std::shared_ptr<Index<int16_t>>>
    OpenImpl(ComponentSource source) const {
        const auto directory =
            co_await ReadEntry<Async>(source.index_directory);
        const auto size = IndexHeaderSize(directory);
        const auto header = DecodeIndexHeader(std::span(directory).first(size));
        auto dictionary = co_await ReadEntry<Async>(source.dictionary);
        const bool fst =
            header.index.dictionary_format.id == "private.fst.dictionary";
        auto postings = co_await ReadEntry<Async>(source.postings);
        if (directory.size() != size + 1 || directory.back() != 16 ||
            (fst ? dictionary.empty() : dictionary.size() != 2))
            throw milvus::SegcoreError(milvus::DataFormatBroken,
                                       "invalid fixture dictionary");
        uint32_t row;
        if (header.index.posting_format.id == "avocet.postings") {
            const auto posting = InspectPostingList(postings, 1);
            if (posting.bytes != postings.size() ||
                posting.min_docid != posting.max_docid)
                throw milvus::SegcoreError(milvus::DataFormatBroken,
                                           "invalid fixture posting");
            row = posting.max_docid;
        } else {
            if (postings.size() != 4 || postings[1] || postings[2] ||
                postings[3])
                throw milvus::SegcoreError(milvus::DataFormatBroken,
                                           "invalid fixture posting");
            row = postings[0];
            postings.clear();
        }
        if (row >= header.index.document_count)
            throw milvus::SegcoreError(
                milvus::DataFormatBroken,
                "fixture posting exceeds document count");
        const auto key =
            fst ? int16_t{42}
                : static_cast<int16_t>(dictionary[0] | uint16_t(dictionary[1])
                                                           << 8);
        if (!fst)
            dictionary.clear();
        co_return std::make_shared<PrivateIndex>(header.index.document_count,
                                                 key,
                                                 row,
                                                 std::move(postings),
                                                 std::move(dictionary));
    }
};

class RegisterBackend final : public ::testing::Environment {
    void
    SetUp() override {
        RegisterInvertedBackend<int16_t>("private",
                                         std::make_shared<PrivateBackend>());
    }
};
const auto* environment =
    ::testing::AddGlobalTestEnvironment(new RegisterBackend);

TEST(AvocetIndexHeader, IndependentWireFixture) {
    const std::vector<uint8_t> expected{
        0x41, 0x56, 0x4f, 0x43, 0x45, 0x54, 0x4d, 0x44, 0x01, 0x00, 0x00, 0x00,
        0x75, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x03, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x04, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x07, 0x00, 0x00, 0x00, 0x09, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x12, 0x00, 0x0f, 0x00, 0x00, 0x00, 0x00, 0x00, 0x70, 0x72, 0x69, 0x76,
        0x61, 0x74, 0x65, 0x2e, 0x64, 0x69, 0x63, 0x74, 0x69, 0x6f, 0x6e, 0x61,
        0x72, 0x79, 0x70, 0x72, 0x69, 0x76, 0x61, 0x74, 0x65, 0x2e, 0x70, 0x6f,
        0x73, 0x74, 0x69, 0x6e, 0x67, 0xb1, 0xc6, 0x48, 0xa0};
    EXPECT_EQ(EncodeIndexHeader(Header()), expected);
    const auto decoded = DecodeIndexHeader(expected);
    EXPECT_EQ(decoded.index.document_count, 3);
    EXPECT_EQ(decoded.dictionary_bytes, 2);
    EXPECT_EQ(decoded.posting_bytes, 4);
    EXPECT_EQ(decoded.backend_metadata_bytes, 1);
    auto invalid = Header();
    invalid.backend_metadata_bytes = UINT64_MAX;
    Fails([&] { EncodeIndexHeader(invalid); }, milvus::UnexpectedError);
    auto corrupt = expected;
    Set(corrupt, 52, UINT64_MAX, 8);
    Checksum(corrupt);
    Fails([&] { DecodeIndexHeader(corrupt); }, milvus::DataFormatBroken);
}

TEST(AvocetIndexHeader, CodecBoundsAndCorruption) {
    for (const bool positions : {false, true}) {
        auto header = Header(positions);
        for (const size_t length : {size_t{1}, size_t{255}}) {
            header.index.dictionary_format.id.assign(length, 'd');
            header.index.posting_format.id.assign(length, 'p');
            if (positions)
                header.index.position_format->id.assign(length, 'z');
            const auto bytes = EncodeIndexHeader(header);
            const auto decoded = DecodeIndexHeader(bytes);
            EXPECT_EQ(decoded.index.dictionary_format,
                      header.index.dictionary_format);
            EXPECT_EQ(decoded.index.posting_format,
                      header.index.posting_format);
            EXPECT_EQ(decoded.index.position_format,
                      header.index.position_format);
            EXPECT_EQ(decoded.position_bytes, header.position_bytes);
            EXPECT_EQ(decoded.backend_metadata_bytes, 1);
            EXPECT_LE(bytes.size(), kMaxIndexHeaderBytes);
            for (size_t size = 0; size < bytes.size(); ++size)
                Fails([&] { DecodeIndexHeader(std::span(bytes).first(size)); },
                      milvus::DataFormatBroken);
            auto changed = bytes;
            changed.back() ^= 1;
            Fails([&] { DecodeIndexHeader(changed); },
                  milvus::DataFormatBroken);
            changed = bytes;
            Set(changed, 12, UINT32_MAX, 4);
            Fails([&] { IndexHeaderSize(changed); }, milvus::DataFormatBroken);
            changed = bytes;
            Set(changed, 8, 2, 4);
            Fails([&] { IndexHeaderSize(changed); }, milvus::Unsupported);
            for (const auto [offset, value, width, code] :
                 {std::tuple{
                      size_t{16}, uint64_t{2}, size_t{1}, milvus::Unsupported},
                  {18, 1, 2, milvus::Unsupported},
                  {20, (uint64_t{1} << 32) + 1, 8, milvus::DataFormatBroken},
                  {60, 0, 4, milvus::DataFormatBroken},
                  {72, 256, 2, milvus::DataFormatBroken}}) {
                changed = bytes;
                Set(changed, offset, value, width);
                Checksum(changed);
                Fails([&] { DecodeIndexHeader(changed); }, code);
            }
        }
        header.index.dictionary_format.id.assign(256, 'x');
        Fails([&] { EncodeIndexHeader(header); }, milvus::UnexpectedError);
    }
}

TEST(AvocetIndexHeader, BoundedInspectionAndExtentValidation) {
    for (const bool async : {false, true}) {
        for (const bool positions : {false, true}) {
            auto header = Header(positions);
            header.backend_metadata_bytes = 1024 * 1024;
            Files files(header);
            files.inputs[0]->async_only = async;
            files.inputs[0]->max_read = 7;
            const auto inspect = [&](ComponentSource source,
                                     milvus::OpContext* context = nullptr) {
                if (async)
                    return folly::coro::blockingWait(
                        InspectInvertedIndexAsync(std::move(source), context));
                return InspectInvertedIndex(source, context);
            };
            const auto info = inspect(files.Source());
            EXPECT_EQ(info.dictionary_format, header.index.dictionary_format);
            EXPECT_EQ(info.position_format, header.index.position_format);
            EXPECT_EQ(info.envelope_version, 1);
            EXPECT_EQ(files.inputs[0]->read_bytes,
                      EncodeIndexHeader(header).size());
            EXPECT_EQ(files.inputs[0]->sync_reads == 0, async);
            for (size_t i = 1; i < 4; ++i)
                EXPECT_EQ(files.inputs[i]->read_bytes, 0);
            for (size_t i = 0; i < 3; ++i) {
                auto source = files.Source();
                if (i == 0)
                    --source.index_directory.length;
                if (i == 1)
                    --source.dictionary.length;
                if (i == 2)
                    --source.postings.length;
                Fails([&] { inspect(source); }, milvus::DataFormatBroken);
            }
            auto source = files.Source();
            if (positions)
                source.positions.reset();
            else
                source.positions = source.postings;
            Fails([&] { inspect(source); }, milvus::DataFormatBroken);
            files.inputs[0]->fail_at = 68;
            Fails([&] { inspect(files.Source()); }, milvus::FileReadFailed);
            files.inputs[0]->fail_at = SIZE_MAX;
            files.inputs[0]->read_bytes = 0;
            files.inputs[0]->cancel_after = 69;
            folly::CancellationSource cancellation;
            milvus::OpContext context(cancellation.getToken());
            files.inputs[0]->cancel = &cancellation;
            Fails([&] { inspect(files.Source(), &context); },
                  milvus::FollyCancel);
            files.inputs[0]->cancel = nullptr;
            EXPECT_EQ(inspect(files.Source()).document_count, 3);
        }
    }
}

TEST(AvocetIndexHeader, IndependentBackendReopensAndQueries) {
    for (const bool fst : {false, true})
        for (const bool shared_posting : {false, true}) {
            for (const bool async : {false, true}) {
                auto header = Header();
                if (fst)
                    header.index.dictionary_format = {"private.fst.dictionary",
                                                      1};
                if (shared_posting)
                    header.index.posting_format = {"avocet.postings", 1};
                Files files(header);
                for (auto& input : files.inputs) input->async_only = async;
                std::shared_ptr<InvertedIndex<int16_t>> index;
                if (async)
                    index = folly::coro::blockingWait(
                        OpenInvertedIndexAsync<int16_t>(
                            files.Source(), {}, nullptr));
                else
                    index =
                        OpenInvertedIndex<int16_t>(files.Source(), {}, nullptr);
                EXPECT_EQ(index->Count(), 3);
                auto view = index->CreateView(nullptr);
                auto bounded = index->CreateView(nullptr, {}, QueryConfig{0});
                folly::CancellationSource cancellation;
                milvus::OpContext context(cancellation.getToken());
                auto cancelled = index->CreateView(&context);
                index.reset();
                const std::array<int16_t, 1> key{42};
                std::array<uint64_t, 1> result{0};
                view->Execute(In<int16_t>{key}, {result, 3});
                EXPECT_EQ(result[0], 2);
                const std::array<int16_t, 2> missing{-1, 43};
                view->Execute(In<int16_t>{missing}, {result, 3});
                EXPECT_EQ(result[0], 0);
                const Query<int16_t> range =
                    Range<int16_t>{{{41, false}}, {{42, true}}};
                for (size_t offset : {size_t{0}, size_t{13}})
                    for (auto mode : {ResultMode::Overwrite,
                                      ResultMode::Union,
                                      ResultMode::Intersect}) {
                        result[0] = 0xaaaaaaaaaaaaaaaa;
                        const auto before = result[0];
                        view->Execute(range, {result, 3, offset}, mode);
                        for (size_t bit = 0; bit < 64; ++bit) {
                            bool expected = (before >> bit) & 1;
                            if (bit >= offset && bit < offset + 3) {
                                const bool match = bit == offset + 1;
                                expected = mode == ResultMode::Overwrite ? match
                                           : mode == ResultMode::Union
                                               ? expected || match
                                               : expected && match;
                            }
                            EXPECT_EQ(bool((result[0] >> bit) & 1), expected);
                        }
                    }
                const Query<int16_t> fractional =
                    NumericRange{{{NumericValue{41.5}, true}},
                                 {{NumericValue{42.5}, false}}};
                view->Execute(fractional, {result, 3});
                EXPECT_EQ(result[0] & 7, 2);
                Fails([&] { bounded->Execute(range, {result, 3}); },
                      milvus::InsufficientResource);
                // Aligned IN borrows output and can still run after scratch rejection.
                bounded->Execute(In<int16_t>{key}, {result, 3});
                EXPECT_EQ(result[0] & 7, 2);
                cancellation.requestCancellation();
                Fails([&] { cancelled->Execute(range, {result, 3}); },
                      milvus::FollyCancel);
                auto unknown = Header();
                unknown.index.posting_format.id = "private.unknown";
                Files unavailable(unknown);
                Fails(
                    [&] {
                        OpenInvertedIndex<int16_t>(
                            unavailable.Source(), {}, nullptr);
                    },
                    milvus::Unsupported);
                EXPECT_EQ(unavailable.inputs[1]->read_bytes, 0);
                EXPECT_EQ(unavailable.inputs[2]->read_bytes, 0);
                auto legacy_ids = Header();
                legacy_ids.index.dictionary_format = {"avocet.numeric.inline",
                                                      1};
                legacy_ids.index.posting_format = {"avocet.postings", 1};
                Files incompatible(legacy_ids);
                Fails(
                    [&] {
                        OpenInvertedIndex<int16_t>(
                            incompatible.Source(), {}, nullptr);
                    },
                    milvus::Unsupported);
                EXPECT_EQ(incompatible.inputs[1]->read_bytes, 0);
                EXPECT_EQ(incompatible.inputs[2]->read_bytes, 0);
                auto bad_crc = files.Source();
                ++bad_crc.dictionary.crc32c;
                if (async)
                    Fails(
                        [&] {
                            folly::coro::blockingWait(
                                OpenInvertedIndexAsync<int16_t>(
                                    bad_crc, {}, nullptr));
                        },
                        milvus::DataFormatBroken);
                else
                    Fails(
                        [&] {
                            OpenInvertedIndex<int16_t>(bad_crc, {}, nullptr);
                        },
                        milvus::DataFormatBroken);
            }
        }
}
TEST(AvocetIndexHeader, PublicQueryBudgetRetainsOnlySuccessfulAllocations) {
    QueryMemoryResource memory(8);
    auto* bytes = memory.allocate(8, alignof(uint64_t));
    EXPECT_EQ(memory.Used(), 8);
    Fails([&] { (void)memory.allocate(1); }, milvus::InsufficientResource);
    EXPECT_EQ(memory.Used(), 8);
    memory.deallocate(bytes, 8, alignof(uint64_t));
    EXPECT_EQ(memory.Used(), 0);
    bytes = memory.allocate(8, alignof(uint64_t));
    memory.deallocate(bytes, 8, alignof(uint64_t));
    QueryMemoryResource rejected(8, std::pmr::null_memory_resource());
    Fails([&] { (void)rejected.allocate(8); }, milvus::InsufficientResource);
    EXPECT_EQ(rejected.Used(), 0);
}
}  // namespace
