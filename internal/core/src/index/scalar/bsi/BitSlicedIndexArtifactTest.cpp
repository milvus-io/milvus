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

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <optional>
#include <random>
#include <set>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include <arrow/io/memory.h>

#include "common/EasyAssert.h"
#include "common/ValidityView.h"
#include "folly/coro/BlockingWait.h"
#include "index/IndexLoadInput.h"
#include "index/contracts/build/ScalarBuildInput.h"
#include "index/scalar/bsi/BitSlicedIndex.h"
#include "index/scalar/bsi/BitSlicedIndexArtifact.h"
#include "index/test_utils/ArtifactTestUtils.h"
#include "index/test_utils/AssertHelpers.h"
#include "index/test_utils/TestArtifactIO.h"
#include "storage/AsyncIndexEntryReader.h"
#include "storage/LoadScheduling.h"
#include "storage/IndexEntryDirectStreamWriter.h"
#include "storage/IndexEntryReader.h"
#include "storage/RemoteInputStream.h"
#include "storage/RemoteOutputStream.h"

namespace milvus::index {
namespace {

using test::ExpectSegcoreError;
using test::TestArtifactData;

constexpr int32_t kMin = std::numeric_limits<int32_t>::min();
constexpr int32_t kMax = std::numeric_limits<int32_t>::max();

using Rows = std::vector<std::optional<int32_t>>;

// ---------------------------------------------------------------------------
// Building, serializing and loading. Everything goes through the real packed
// V3 format: IndexEntryDirectStreamWriter on the way out (directory, CRCs,
// metadata entry), IndexEntryReader or AsyncIndexEntryReader and
// RunPackedIndexLoad on the way back.
// ---------------------------------------------------------------------------

BitSlicedIndexInt32
Build(const Rows& rows) {
    std::vector<int32_t> values(rows.size());
    auto validity = std::make_unique<bool[]>(rows.size());
    bool has_null = false;
    for (size_t i = 0; i < rows.size(); ++i) {
        // NULL rows carry a garbage value that must not be persisted.
        values[i] = rows[i].value_or(static_cast<int32_t>(0x5a5a5a5a));
        validity[i] = rows[i].has_value();
        has_null |= !rows[i].has_value();
    }
    const ScalarBuildBatch<int32_t> batch{
        std::span<const int32_t>(values),
        has_null ? ValidityView::FromExpanded(validity.get()) : ValidityView()};
    return BitSlicedIndexInt32(ScalarBuildInput<int32_t>{
        std::span<const ScalarBuildBatch<int32_t>>(&batch, 1)});
}

// The artifact written straight through the packed writer: what a build
// produces.
std::shared_ptr<arrow::Buffer>
WritePacked(const BitSlicedIndexArtifactInt32& artifact) {
    auto buffer = arrow::io::BufferOutputStream::Create().ValueOrDie();
    auto output = std::make_shared<storage::RemoteOutputStream>(buffer);
    storage::IndexEntryDirectStreamWriter writer(output, 4096);
    artifact.Serialize(writer);
    writer.Finish();
    return buffer->Finish().ValueOrDie();
}

// The artifact's entries and metadata, captured so that a test can corrupt
// them before they are written through the packed writer.
TestArtifactData
Capture(const Rows& rows) {
    return test::SerializeV3(BitSlicedIndexArtifactInt32(Build(rows)));
}

enum class Reader { Sync, Async };

std::shared_ptr<storage::RemoteInputStream>
OpenInput(std::shared_ptr<arrow::Buffer> bytes) {
    return std::make_shared<storage::RemoteInputStream>(
        std::make_shared<arrow::io::BufferReader>(std::move(bytes)));
}

BitSlicedIndexInt32
Load(std::shared_ptr<arrow::Buffer> bytes, Reader kind) {
    auto input = OpenInput(std::move(bytes));
    storage::LoadOptions options;
    if (kind == Reader::Sync) {
        PackedIndexSource source{std::shared_ptr<storage::IndexEntryReader>(
            storage::IndexEntryReader::Open(input, input->Size()))};
        auto index = folly::coro::blockingWait(
            LoadBitSlicedIndex<int32_t>(source, options, nullptr));
        return std::move(*index);
    }
    const auto priority = proto::common::LoadPriority::HIGH;
    auto executor = storage::ResolveLoadExecutor({}, priority);
    PackedIndexSource source{std::shared_ptr<storage::AsyncIndexEntryReader>(
        folly::coro::blockingWait(folly::coro::co_withExecutor(
            executor,
            storage::AsyncIndexEntryReader::Open(input, 0, priority))))};
    auto index = folly::coro::blockingWait(folly::coro::co_withExecutor(
        executor, LoadBitSlicedIndex<int32_t>(source, options, nullptr)));
    return std::move(*index);
}

BitSlicedIndexInt32
LoadCaptured(const TestArtifactData& data, Reader kind = Reader::Sync) {
    return Load(test::MakePackedArtifactBuffer(data), kind);
}

nlohmann::json&
Meta(TestArtifactData& data, std::string_view key) {
    return data.metadata.at(std::string(key));
}

// Sets bit `bit` of the `word_index`-th word of an entry.
void
SetBit(TestArtifactData& data,
       std::string_view entry,
       size_t word_index,
       size_t bit) {
    auto& bytes = data.entries.at(std::string(entry));
    uint64_t word = 0;
    std::memcpy(&word, bytes.data() + word_index * sizeof(word), sizeof(word));
    word |= uint64_t{1} << bit;
    std::memcpy(bytes.data() + word_index * sizeof(word), &word, sizeof(word));
}

// ---------------------------------------------------------------------------
// Query equivalence
// ---------------------------------------------------------------------------

::testing::AssertionResult
SameBits(const TargetBitmap& actual, const TargetBitmap& expected) {
    if (actual.size() != expected.size()) {
        return ::testing::AssertionFailure()
               << "bitmap size " << actual.size() << " != " << expected.size();
    }
    for (size_t i = 0; i < expected.size(); ++i) {
        if (actual[i] != expected[i]) {
            return ::testing::AssertionFailure()
                   << "first mismatch at row " << i;
        }
    }
    if (actual.count() != expected.count()) {
        return ::testing::AssertionFailure()
               << "count() " << actual.count() << " != " << expected.count();
    }
    return ::testing::AssertionSuccess();
}

// Constants that probe every boundary of the index: its bounds and their
// neighbours, the type extremes, zero, and a few stored values.
std::vector<int32_t>
Constants(const Rows& rows) {
    std::vector<int32_t> constants{kMin, -1, 0, 1, kMax};
    std::vector<int32_t> values;
    for (const auto& row : rows) {
        if (row) {
            values.push_back(*row);
        }
    }
    if (!values.empty()) {
        const auto [lo, hi] = std::minmax_element(values.begin(), values.end());
        for (const int64_t c : {int64_t{*lo} - 1,
                                int64_t{*lo},
                                int64_t{*lo} + 1,
                                int64_t{*hi} - 1,
                                int64_t{*hi},
                                int64_t{*hi} + 1,
                                int64_t{values[values.size() / 2]}}) {
            if (c >= kMin && c <= kMax) {
                constants.push_back(static_cast<int32_t>(c));
            }
        }
    }
    std::sort(constants.begin(), constants.end());
    constants.erase(std::unique(constants.begin(), constants.end()),
                    constants.end());
    return constants;
}

constexpr CompareOp kAllOps[] = {CompareOp::Equal,
                                 CompareOp::NotEqual,
                                 CompareOp::GreaterThan,
                                 CompareOp::GreaterEqual,
                                 CompareOp::LessThan,
                                 CompareOp::LessEqual};

::testing::AssertionResult
SameWords(std::span<const uint64_t> actual,
          std::span<const uint64_t> expected) {
    if (actual.size() != expected.size()) {
        return ::testing::AssertionFailure()
               << "word count " << actual.size() << " != " << expected.size();
    }
    for (size_t i = 0; i < expected.size(); ++i) {
        if (actual[i] != expected[i]) {
            return ::testing::AssertionFailure()
                   << "first mismatch at word " << i;
        }
    }
    return ::testing::AssertionSuccess();
}

// Every other distinct stored value, in order: a key set whose runs are all
// disjoint, so that In() takes the decode path once there are more runs than
// the slice walk budget allows.
std::vector<int32_t>
AlternateValues(const Rows& rows) {
    std::set<int32_t> distinct;
    for (const auto& row : rows) {
        if (row) {
            distinct.insert(*row);
        }
    }
    std::vector<int32_t> keys;
    bool take = true;
    for (const int32_t v : distinct) {
        if (take) {
            keys.push_back(v);
        }
        take = !take;
    }
    return keys;
}

// The loaded index must hold the same words and answer every query like the
// original.
void
ExpectSameIndex(const BitSlicedIndexInt32& loaded,
                const BitSlicedIndexInt32& original,
                const Rows& rows) {
    EXPECT_EQ(loaded.Count(), original.Count());
    EXPECT_EQ(loaded.ValidCount(), original.ValidCount());
    ASSERT_EQ(loaded.SliceCount(), original.SliceCount());
    EXPECT_EQ(loaded.Min(), original.Min());
    EXPECT_EQ(loaded.Max(), original.Max());
    EXPECT_EQ(loaded.MemoryUsage(), original.MemoryUsage());
    EXPECT_TRUE(SameWords(loaded.ExistenceWords(), original.ExistenceWords()));
    for (size_t s = 0; s < original.SliceCount(); ++s) {
        EXPECT_TRUE(SameWords(loaded.SliceWords(s), original.SliceWords(s)))
            << "slice " << s;
    }
    EXPECT_TRUE(SameBits(loaded.IsNull(), original.IsNull()));
    EXPECT_TRUE(SameBits(loaded.IsNotNull(), original.IsNotNull()));

    const auto constants = Constants(rows);
    for (const int32_t c : constants) {
        for (const auto op : kAllOps) {
            EXPECT_TRUE(SameBits(loaded.Range(c, op), original.Range(c, op)))
                << "op " << static_cast<int>(op) << " constant " << c;
        }
    }
    for (const int32_t lo : constants) {
        for (const int32_t hi : constants) {
            EXPECT_TRUE(SameBits(loaded.Range(lo, true, hi, false),
                                 original.Range(lo, true, hi, false)))
                << "[" << lo << ", " << hi << ")";
        }
    }
    EXPECT_TRUE(SameBits(loaded.In(constants.size(), constants.data()),
                         original.In(constants.size(), constants.data())));
    EXPECT_TRUE(SameBits(loaded.NotIn(constants.size(), constants.data()),
                         original.NotIn(constants.size(), constants.data())));
    // Many disjoint runs: on the larger datasets this exceeds the slice walk
    // budget and exercises the decode path on the loaded words.
    const auto alternate = AlternateValues(rows);
    EXPECT_TRUE(SameBits(loaded.In(alternate.size(), alternate.data()),
                         original.In(alternate.size(), alternate.data())));
    EXPECT_TRUE(SameBits(loaded.NotIn(alternate.size(), alternate.data()),
                         original.NotIn(alternate.size(), alternate.data())));
}

// The rows that hold one of `keys`, computed without the index.
TargetBitmap
ExpectedIn(const Rows& rows, const std::vector<int32_t>& keys) {
    TargetBitmap expected(rows.size(), false);
    for (size_t i = 0; i < rows.size(); ++i) {
        if (rows[i] && std::binary_search(keys.begin(), keys.end(), *rows[i])) {
            expected.set(i);
        }
    }
    return expected;
}

// ---------------------------------------------------------------------------
// Datasets
// ---------------------------------------------------------------------------

struct Dataset {
    std::string name;
    Rows rows;
};

Rows
RandomRows(
    size_t count, int32_t lo, int32_t hi, double null_rate, uint32_t seed) {
    std::mt19937 rng(seed);
    std::uniform_int_distribution<int32_t> value(lo, hi);
    std::bernoulli_distribution is_null(null_rate);
    Rows rows(count);
    for (auto& row : rows) {
        if (!is_null(rng)) {
            row = value(rng);
        }
    }
    return rows;
}

std::vector<Dataset>
Datasets() {
    Rows narrow;
    for (int32_t v = -50; v <= 50; ++v) {
        narrow.emplace_back(v);
        narrow.emplace_back(std::nullopt);
    }
    return {
        {"empty", {}},
        {"all_null", {std::nullopt, std::nullopt, std::nullopt}},
        {"single_value", {7, std::nullopt, 7, 7}},
        {"extremes", {kMin, kMax, 0, std::nullopt, -1, 1, kMin + 1, kMax - 1}},
        {"narrow_with_nulls", std::move(narrow)},
        {"exactly_one_word", RandomRows(64, 0, 1000, 0.0, 1)},
        {"one_word_and_a_bit", RandomRows(65, -1000, 1000, 0.2, 2)},
        {"random_narrow", RandomRows(1000, -5000, 5000, 0.1, 3)},
        {"random_full_range", RandomRows(300, kMin, kMax, 0.1, 4)},
    };
}

// ---------------------------------------------------------------------------
// Round trips
// ---------------------------------------------------------------------------

TEST(BitSlicedIndexArtifactTest, RoundTripPreservesResults) {
    for (const auto& dataset : Datasets()) {
        const BitSlicedIndexArtifactInt32 artifact(Build(dataset.rows));
        const auto bytes = WritePacked(artifact);
        for (const auto kind : {Reader::Sync, Reader::Async}) {
            SCOPED_TRACE(dataset.name +
                         (kind == Reader::Sync ? "/sync" : "/async"));
            ExpectSameIndex(Load(bytes, kind), artifact.Index(), dataset.rows);
        }
    }
}

// In() with more disjoint runs than the slice walk budget decodes every row's
// offset from the slice words; after a reload those are the loaded words. One
// dataset per key container: a dense bitmap over a narrow span, a hash set
// over the full range.
TEST(BitSlicedIndexArtifactTest, ReloadedInDecodesManyKeys) {
    for (const auto& dataset : Datasets()) {
        if (dataset.name != "random_narrow" &&
            dataset.name != "random_full_range") {
            continue;
        }
        SCOPED_TRACE(dataset.name);
        const auto keys = AlternateValues(dataset.rows);
        const auto loaded =
            Load(WritePacked(BitSlicedIndexArtifactInt32(Build(dataset.rows))),
                 Reader::Sync);
        ASSERT_GT(keys.size(),
                  BitSlicedIndexInt32::MaxInRunWalks(loaded.SliceCount()));
        const auto expected = ExpectedIn(dataset.rows, keys);
        EXPECT_GT(expected.count(), 0U);
        EXPECT_TRUE(SameBits(loaded.In(keys.size(), keys.data()), expected));
        auto not_in = loaded.IsNotNull();
        not_in -= expected;
        EXPECT_TRUE(SameBits(loaded.NotIn(keys.size(), keys.data()), not_in));
    }
}

TEST(BitSlicedIndexArtifactTest, ArtifactKeepsTheIndexQueryable) {
    const Rows rows{3, std::nullopt, 5};
    const BitSlicedIndexArtifactInt32 artifact(Build(rows));
    EXPECT_EQ(artifact.Index().Count(), rows.size());
    EXPECT_TRUE(SameBits(artifact.Index().Range(5, CompareOp::Equal),
                         Build(rows).Range(5, CompareOp::Equal)));
}

// There is no V1/V2 representation, whatever generation the sink reports.
TEST(BitSlicedIndexArtifactTest, LegacySerializationIsRejectedExactly) {
    const BitSlicedIndexArtifactInt32 artifact(Build({1, 2, 3}));
    ExpectSegcoreError(ErrorCode::UnexpectedError,
                       [&] { (void)test::SerializeV1V2(artifact); });

    TestArtifactData untouched;
    test::TestArtifactSink v3_sink(untouched, storage::Generation::V3);
    ExpectSegcoreError(ErrorCode::UnexpectedError,
                       [&] { artifact.Serialize(v3_sink); });
    EXPECT_TRUE(untouched.entries.empty());
}

// The layout is a contract with every artifact already written; pin it, on
// the captured entries and on the real packed file.
TEST(BitSlicedIndexArtifactTest, LayoutIsStable) {
    // 65 rows: two words, the second with one row. Values 0..64 need 7 slices.
    Rows rows;
    for (int32_t v = 0; v < 65; ++v) {
        rows.emplace_back(v);
    }
    rows[1] = std::nullopt;
    auto data = Capture(rows);

    // Literal keys, names and tags: a renamed constant or a changed tag value
    // must fail here, because every artifact already written uses these.
    ASSERT_EQ(data.entries.size(), 1U + 7U);
    ASSERT_EQ(data.metadata.size(), 7U);
    EXPECT_EQ(Meta(data, "bsi_version"), 1U);
    EXPECT_EQ(Meta(data, "bsi_value_kind"), 1U);
    EXPECT_EQ(Meta(data, "bsi_value_bits"), 32U);
    EXPECT_EQ(Meta(data, "bsi_slice_count"), 7U);
    EXPECT_EQ(Meta(data, "bsi_num_rows"), 65U);
    EXPECT_EQ(Meta(data, "bsi_min"), 0);
    EXPECT_EQ(Meta(data, "bsi_max"), 64);
    ASSERT_TRUE(data.entries.contains("bsi_existence"));
    for (int s = 0; s < 7; ++s) {
        ASSERT_TRUE(data.entries.contains("bsi_slice_0" + std::to_string(s)))
            << s;
    }
    EXPECT_EQ(bsi_format::SliceEntryName(0), "bsi_slice_00");
    EXPECT_EQ(bsi_format::SliceEntryName(31), "bsi_slice_31");

    const auto& existence = data.entries.at("bsi_existence");
    ASSERT_EQ(existence.size(), 2 * sizeof(uint64_t));
    uint64_t words[2];
    std::memcpy(words, existence.data(), sizeof(words));
    EXPECT_EQ(words[0], ~uint64_t{2});  // every row but row 1
    EXPECT_EQ(words[1], uint64_t{1});   // row 64

    // Slice 6 (bit 6 of the offset) is set only for row 64 = 0b1000000.
    const auto& slice6 = data.entries.at("bsi_slice_06");
    ASSERT_EQ(slice6.size(), 2 * sizeof(uint64_t));
    std::memcpy(words, slice6.data(), sizeof(words));
    EXPECT_EQ(words[0], uint64_t{0});
    EXPECT_EQ(words[1], uint64_t{1});
    // Slice 0 holds the odd rows, except NULL row 1.
    const auto& slice0 = data.entries.at("bsi_slice_00");
    ASSERT_EQ(slice0.size(), 2 * sizeof(uint64_t));
    std::memcpy(words, slice0.data(), sizeof(words));
    EXPECT_EQ(words[0], 0xAAAAAAAAAAAAAAAAULL & ~uint64_t{2});
    EXPECT_EQ(words[1], uint64_t{0});

    // The packed writer records the same metadata and entries, so the
    // directory and the metadata entry describe the index without payload
    // I/O, and the loaded index holds exactly the written words.
    const BitSlicedIndexArtifactInt32 artifact(Build(rows));
    auto input = OpenInput(WritePacked(artifact));
    const auto reader = storage::IndexEntryReader::Open(input, input->Size());
    for (const auto& [key, value] : data.metadata) {
        EXPECT_EQ(reader->IndexMeta().at(key), value) << key;
    }
    for (const auto& [name, bytes] : data.entries) {
        ASSERT_TRUE(reader->Directory().HasEntry(name)) << name;
        EXPECT_EQ(reader->Directory().At(name).plaintext_size, bytes.size())
            << name;
    }
    const auto loaded = Load(WritePacked(artifact), Reader::Sync);
    const uint64_t existence_words[] = {~uint64_t{2}, uint64_t{1}};
    const uint64_t slice6_words[] = {uint64_t{0}, uint64_t{1}};
    const uint64_t slice0_words[] = {0xAAAAAAAAAAAAAAAAULL & ~uint64_t{2},
                                     uint64_t{0}};
    EXPECT_TRUE(SameWords(loaded.ExistenceWords(), existence_words));
    EXPECT_TRUE(SameWords(loaded.SliceWords(6), slice6_words));
    EXPECT_TRUE(SameWords(loaded.SliceWords(0), slice0_words));
}

// ---------------------------------------------------------------------------
// Rejected artifacts. Each corruption is applied to the captured entries or
// metadata and then written through the packed writer, so the rejection is
// the loader's, not the envelope's.
// ---------------------------------------------------------------------------

const Rows&
SampleRows() {
    static const Rows rows{0, 5, std::nullopt, 3, 1};  // span 5, 3 slices
    return rows;
}

// Every payload entry of the sample artifact, by name.
std::vector<std::string>
SampleEntries() {
    return {std::string(bsi_format::kExistenceEntry),
            bsi_format::SliceEntryName(0),
            bsi_format::SliceEntryName(1),
            bsi_format::SliceEntryName(2)};
}

std::vector<std::string_view>
MetadataKeys() {
    return {bsi_format::kVersionMeta,
            bsi_format::kValueKindMeta,
            bsi_format::kValueBitsMeta,
            bsi_format::kSliceCountMeta,
            bsi_format::kNumRowsMeta,
            bsi_format::kMinMeta,
            bsi_format::kMaxMeta};
}

// Rejected by the plan step, before any payload is read, through both
// readers.
TEST(BitSlicedIndexArtifactTest, MissingEntryIsRejected) {
    for (const auto kind : {Reader::Sync, Reader::Async}) {
        for (const auto& entry : SampleEntries()) {
            SCOPED_TRACE(entry + (kind == Reader::Sync ? "/sync" : "/async"));
            auto data = Capture(SampleRows());
            data.entries.erase(entry);
            ExpectSegcoreError(ErrorCode::DataFormatBroken,
                               [&] { (void)LoadCaptured(data, kind); });
        }
    }
}

TEST(BitSlicedIndexArtifactTest, MissingMetadataIsRejected) {
    for (const auto key : MetadataKeys()) {
        SCOPED_TRACE(key);
        auto data = Capture(SampleRows());
        data.metadata.erase(std::string(key));
        ExpectSegcoreError(ErrorCode::DataFormatBroken,
                           [&] { (void)LoadCaptured(data); });
    }
}

TEST(BitSlicedIndexArtifactTest, TruncatedOrInflatedEntryIsRejected) {
    for (const auto& entry : SampleEntries()) {
        SCOPED_TRACE(entry);
        auto truncated = Capture(SampleRows());
        truncated.entries.at(entry).pop_back();
        ExpectSegcoreError(ErrorCode::DataFormatBroken,
                           [&] { (void)LoadCaptured(truncated); });

        auto inflated = Capture(SampleRows());
        inflated.entries.at(entry).push_back(0);
        ExpectSegcoreError(ErrorCode::DataFormatBroken,
                           [&] { (void)LoadCaptured(inflated); });
    }
}

TEST(BitSlicedIndexArtifactTest, UnsupportedVersionIsRejected) {
    auto data = Capture(SampleRows());
    Meta(data, bsi_format::kVersionMeta) = bsi_format::kVersion + 1;
    for (const auto kind : {Reader::Sync, Reader::Async}) {
        SCOPED_TRACE(kind == Reader::Sync ? "sync" : "async");
        ExpectSegcoreError(ErrorCode::Unsupported,
                           [&] { (void)LoadCaptured(data, kind); });
    }

    // The version is checked before anything else: another version with
    // otherwise unreadable metadata is still reported as another version.
    for (const auto key : MetadataKeys()) {
        if (key != bsi_format::kVersionMeta) {
            data.metadata.erase(std::string(key));
        }
    }
    ExpectSegcoreError(ErrorCode::Unsupported,
                       [&] { (void)LoadCaptured(data); });

    // A version that is not a non-negative integer is corruption.
    auto text = Capture(SampleRows());
    Meta(text, bsi_format::kVersionMeta) = "1";
    ExpectSegcoreError(ErrorCode::DataFormatBroken,
                       [&] { (void)LoadCaptured(text); });
    auto negative = Capture(SampleRows());
    Meta(negative, bsi_format::kVersionMeta) = -1;
    ExpectSegcoreError(ErrorCode::DataFormatBroken,
                       [&] { (void)LoadCaptured(negative); });
}

TEST(BitSlicedIndexArtifactTest, OtherValueKindOrWidthIsRejected) {
    // A width no bit-sliced index has.
    for (const int bits : {0, 24, 128}) {
        SCOPED_TRACE(bits);
        auto width = Capture(SampleRows());
        Meta(width, bsi_format::kValueBitsMeta) = bits;
        ExpectSegcoreError(ErrorCode::Unsupported,
                           [&] { (void)LoadCaptured(width); });
    }
    // A width of another field type: the file does not belong to this field.
    for (const int bits : {8, 16, 64}) {
        SCOPED_TRACE(bits);
        auto width = Capture(SampleRows());
        Meta(width, bsi_format::kValueBitsMeta) = bits;
        ExpectSegcoreError(ErrorCode::DataFormatBroken,
                           [&] { (void)LoadCaptured(width); });
    }

    auto kind = Capture(SampleRows());
    Meta(kind, bsi_format::kValueKindMeta) = bsi_format::kSignedInteger + 1;
    ExpectSegcoreError(ErrorCode::Unsupported,
                       [&] { (void)LoadCaptured(kind); });
}

TEST(BitSlicedIndexArtifactTest, InconsistentMetadataIsRejected) {
    const auto reject = [](auto mutate) {
        auto data = Capture(SampleRows());
        mutate(data);
        ExpectSegcoreError(ErrorCode::DataFormatBroken,
                           [&] { (void)LoadCaptured(data); });
    };
    // Slice counts the bounds do not produce: too many for any index, or
    // off by one for these bounds.
    reject([](TestArtifactData& d) {
        Meta(d, bsi_format::kSliceCountMeta) =
            BitSlicedIndexInt32::kMaxSlices + 1;
    });
    reject(
        [](TestArtifactData& d) { Meta(d, bsi_format::kSliceCountMeta) = 4; });
    reject(
        [](TestArtifactData& d) { Meta(d, bsi_format::kSliceCountMeta) = 2; });
    // Bounds outside int32 in either direction. The second pair wraps back
    // to the original bound under static_cast<int32_t>, so the payload stays
    // self-consistent and only the range check can reject the metadata.
    reject([](TestArtifactData& d) {
        Meta(d, bsi_format::kMinMeta) = int64_t{kMin} - 1;
    });
    reject([](TestArtifactData& d) {
        Meta(d, bsi_format::kMaxMeta) = int64_t{kMax} + 1;
    });
    reject([](TestArtifactData& d) {
        Meta(d, bsi_format::kMinMeta) =
            Meta(d, bsi_format::kMinMeta).get<int64_t>() + (int64_t{1} << 32);
    });
    reject([](TestArtifactData& d) {
        Meta(d, bsi_format::kMaxMeta) =
            Meta(d, bsi_format::kMaxMeta).get<int64_t>() - (int64_t{1} << 32);
    });
    // An unsigned value past int64, and values that are not integers.
    reject([](TestArtifactData& d) {
        Meta(d, bsi_format::kMinMeta) =
            static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) + 5;
    });
    reject([](TestArtifactData& d) { Meta(d, bsi_format::kMinMeta) = "0"; });
    reject([](TestArtifactData& d) { Meta(d, bsi_format::kMaxMeta) = 5.5; });
    reject([](TestArtifactData& d) {
        Meta(d, bsi_format::kSliceCountMeta) = 2.5;
    });
    reject([](TestArtifactData& d) { Meta(d, bsi_format::kNumRowsMeta) = -1; });
    reject([](TestArtifactData& d) {
        std::swap(Meta(d, bsi_format::kMinMeta), Meta(d, bsi_format::kMaxMeta));
    });
    // More rows than any bitmap can be sized for; rejected before the entry
    // sizes are compared, so the allocator's rounding cannot wrap.
    reject([](TestArtifactData& d) {
        Meta(d, bsi_format::kNumRowsMeta) =
            std::numeric_limits<uint64_t>::max() - 10;
    });
    // One slice too many with a payload to match: the slice count no longer
    // matches the bounds.
    reject([](TestArtifactData& d) {
        d.entries[bsi_format::SliceEntryName(3)].assign(sizeof(uint64_t), 0);
        Meta(d, bsi_format::kSliceCountMeta) = 4;
    });
    // A slice entry the metadata does not declare, even a well-formed one,
    // and any other bsi_ entry.
    reject([](TestArtifactData& d) {
        d.entries[bsi_format::SliceEntryName(3)] =
            d.entries.at(bsi_format::SliceEntryName(0));
    });
    reject([](TestArtifactData& d) { d.entries["bsi_header"].assign(40, 0); });
    // Looser bounds than the rows reach. bit_width(7) is still 3, so only
    // FromState's "max is reached" check can catch it.
    reject([](TestArtifactData& d) { Meta(d, bsi_format::kMaxMeta) = 7; });
    // A row count that needs more words than the payload holds.
    reject([](TestArtifactData& d) {
        Meta(d, bsi_format::kNumRowsMeta) =
            Meta(d, bsi_format::kNumRowsMeta).get<uint64_t>() + 64;
    });

    // Bounds the row count alone rules out, with the rest of the metadata
    // and the payload made to agree with them, so only the row-count check
    // can reject them before FromState.
    auto no_rows = Capture({});
    Meta(no_rows, bsi_format::kMinMeta) = 1;
    Meta(no_rows, bsi_format::kMaxMeta) = 1;
    ExpectSegcoreError(ErrorCode::DataFormatBroken,
                       [&] { (void)LoadCaptured(no_rows); });
    auto one_row = Capture({5});
    Meta(one_row, bsi_format::kMaxMeta) = 6;
    Meta(one_row, bsi_format::kSliceCountMeta) = 1;
    one_row.entries[bsi_format::SliceEntryName(0)].assign(sizeof(uint64_t), 0);
    ExpectSegcoreError(ErrorCode::DataFormatBroken,
                       [&] { (void)LoadCaptured(one_row); });

    // Entries of other names belong to the envelope and are ignored.
    auto data = Capture(SampleRows());
    data.entries["some_other_family_entry"].assign(3, 7);
    const auto loaded = LoadCaptured(data);
    ExpectSameIndex(loaded, Build(SampleRows()), SampleRows());
}

// With no valid rows the state must be exactly what the constructor
// produces: min = max = 0 and no slices.
TEST(BitSlicedIndexArtifactTest, NoValidRowsAcceptsOnlyTheEmptyState) {
    auto data = Capture(SampleRows());
    auto& existence = data.entries.at(std::string(bsi_format::kExistenceEntry));
    std::fill(existence.begin(), existence.end(), 0);

    // Slices (with bounds to match them) but no valid rows.
    ExpectSegcoreError(ErrorCode::DataFormatBroken,
                       [&] { (void)LoadCaptured(data); });

    // Bounds but no valid rows: equal bounds declare no slice.
    for (size_t s = 0; s < 3; ++s) {
        data.entries.erase(bsi_format::SliceEntryName(s));
    }
    Meta(data, bsi_format::kSliceCountMeta) = 0;
    Meta(data, bsi_format::kMinMeta) = 5;
    Meta(data, bsi_format::kMaxMeta) = 5;
    ExpectSegcoreError(ErrorCode::DataFormatBroken,
                       [&] { (void)LoadCaptured(data); });

    // The empty state itself loads.
    Meta(data, bsi_format::kMinMeta) = 0;
    Meta(data, bsi_format::kMaxMeta) = 0;
    const auto loaded = LoadCaptured(data);
    EXPECT_EQ(loaded.Count(), SampleRows().size());
    EXPECT_EQ(loaded.ValidCount(), 0U);
    EXPECT_EQ(loaded.Min(), std::nullopt);
}

TEST(BitSlicedIndexArtifactTest, SliceBitOnNullRowIsRejected) {
    auto data = Capture(SampleRows());
    SetBit(data, bsi_format::SliceEntryName(0), 0, 2);  // NULL row 2
    ExpectSegcoreError(ErrorCode::DataFormatBroken,
                       [&] { (void)LoadCaptured(data); });
}

TEST(BitSlicedIndexArtifactTest, OffsetAboveMaxIsRejected) {
    auto data = Capture(SampleRows());
    // Row 3 holds offset 3 (011); setting slice 2 makes it 7 > span 5. Row 3
    // is neither the min nor the max row, so only this check can fire.
    SetBit(data, bsi_format::SliceEntryName(2), 0, 3);
    ExpectSegcoreError(ErrorCode::DataFormatBroken,
                       [&] { (void)LoadCaptured(data); });
}

// Rejected by FromState after the payload has been read, through both
// readers.
TEST(BitSlicedIndexArtifactTest, BitsPastTheLastRowAreRejected) {
    for (const auto kind : {Reader::Sync, Reader::Async}) {
        SCOPED_TRACE(kind == Reader::Sync ? "sync" : "async");
        auto existence = Capture(SampleRows());
        SetBit(existence, bsi_format::kExistenceEntry, 0, 63);
        ExpectSegcoreError(ErrorCode::DataFormatBroken,
                           [&] { (void)LoadCaptured(existence, kind); });

        auto slice = Capture(SampleRows());
        SetBit(slice, bsi_format::SliceEntryName(1), 0, 63);
        ExpectSegcoreError(ErrorCode::DataFormatBroken,
                           [&] { (void)LoadCaptured(slice, kind); });
    }
}

// An all-valid existence bitmap with a clean tail. TargetBitmap(n, true)
// would set the whole last word, which FromState rejects.
TargetBitmap
AllValid(size_t rows) {
    TargetBitmap bitmap(rows, false);
    for (size_t i = 0; i < rows; ++i) {
        bitmap.set(i);
    }
    return bitmap;
}

// FromState is the last line of defence and is reachable without an
// envelope; check the size invariants it owns directly.
TEST(BitSlicedIndexArtifactTest, FromStateRejectsMismatchedBitmapSizes) {
    BitSlicedIndexInt32::State short_existence{
        .num_rows = 3, .min = 0, .max = 0, .existence = AllValid(2)};
    ExpectSegcoreError(ErrorCode::DataFormatBroken, [&] {
        (void)BitSlicedIndexInt32::FromState(std::move(short_existence));
    });

    BitSlicedIndexInt32::State short_slice{
        .num_rows = 3, .min = 0, .max = 1, .existence = AllValid(3)};
    short_slice.slices.emplace_back(2, false);
    ExpectSegcoreError(ErrorCode::DataFormatBroken, [&] {
        (void)BitSlicedIndexInt32::FromState(std::move(short_slice));
    });
}

// Bits past the last row are a defect of the state, not something to mask:
// the kernel reads whole words, so they would be phantom rows, and Serialize
// would write them for the loader to reject. TargetBitmap(n, true) produces
// exactly this state.
TEST(BitSlicedIndexArtifactTest, FromStateRejectsBitsPastTheLastRow) {
    BitSlicedIndexInt32::State existence_tail{
        .num_rows = 3, .min = 7, .max = 7, .existence = TargetBitmap(3, true)};
    ExpectSegcoreError(ErrorCode::DataFormatBroken, [&] {
        (void)BitSlicedIndexInt32::FromState(std::move(existence_tail));
    });

    // Rows 0 and 1 valid with values 4 and 5; slice 0 has a bit at row 3.
    BitSlicedIndexInt32::State slice_tail{
        .num_rows = 2, .min = 4, .max = 5, .existence = AllValid(2)};
    slice_tail.slices.emplace_back(2, false);
    slice_tail.slices[0].set(1);
    slice_tail.slices[0].data()[0] |= uint64_t{1} << 3;
    ExpectSegcoreError(ErrorCode::DataFormatBroken, [&] {
        (void)BitSlicedIndexInt32::FromState(std::move(slice_tail));
    });

    // The same states with clean tails load.
    BitSlicedIndexInt32::State constant{
        .num_rows = 3, .min = 7, .max = 7, .existence = AllValid(3)};
    EXPECT_EQ(BitSlicedIndexInt32::FromState(std::move(constant)).ValidCount(),
              3U);
}

// A row count no TargetBitmap can be sized for is rejected before any word
// is read: the bitmap's word count would have wrapped while size() still
// reports the row count, so the size checks alone would not catch it.
TEST(BitSlicedIndexArtifactTest, FromStateRejectsRowsNoBitmapCanHold) {
    BitSlicedIndexInt32::State state{
        .num_rows = BitSlicedIndexInt32::kMaxRows + 1, .min = 0, .max = 0};
    ExpectSegcoreError(ErrorCode::DataFormatBroken, [&] {
        (void)BitSlicedIndexInt32::FromState(std::move(state));
    });
}

// Both bounds must be held by some row; a looser header is corruption even
// when the slice count still fits.
TEST(BitSlicedIndexArtifactTest, FromStateRejectsUnreachedBounds) {
    // Rows 0 and 1 valid, offsets 1 and 2: min 10 is held by no row.
    BitSlicedIndexInt32::State no_min{
        .num_rows = 2, .min = 10, .max = 12, .existence = AllValid(2)};
    no_min.slices.emplace_back(2, false);
    no_min.slices.emplace_back(2, false);
    no_min.slices[0].set(0);  // row 0: offset 1
    no_min.slices[1].set(1);  // row 1: offset 2
    ExpectSegcoreError(ErrorCode::DataFormatBroken, [&] {
        (void)BitSlicedIndexInt32::FromState(std::move(no_min));
    });

    // Offsets 0 and 1: max 12 (offset 2) is held by no row.
    BitSlicedIndexInt32::State no_max{
        .num_rows = 2, .min = 10, .max = 12, .existence = AllValid(2)};
    no_max.slices.emplace_back(2, false);
    no_max.slices.emplace_back(2, false);
    no_max.slices[0].set(1);  // row 1: offset 1
    ExpectSegcoreError(ErrorCode::DataFormatBroken, [&] {
        (void)BitSlicedIndexInt32::FromState(std::move(no_max));
    });
}

TEST(BitSlicedIndexArtifactTest, FromStateAcceptsAValidState) {
    // Rows 0 and 2 valid with values 4 and 6 (min 4, offsets 0 and 2).
    BitSlicedIndexInt32::State state{
        .num_rows = 3, .min = 4, .max = 6, .existence = TargetBitmap(3, false)};
    state.existence.set(0);
    state.existence.set(2);
    state.slices.emplace_back(3, false);
    state.slices.emplace_back(3, false);
    state.slices[1].set(2);
    const auto index = BitSlicedIndexInt32::FromState(std::move(state));
    EXPECT_EQ(index.ValidCount(), 2U);
    EXPECT_EQ(index.Min(), 4);
    EXPECT_EQ(index.Max(), 6);
    EXPECT_TRUE(
        SameBits(index.Range(6, CompareOp::Equal),
                 Build({4, std::nullopt, 6}).Range(6, CompareOp::Equal)));
}

}  // namespace
}  // namespace milvus::index
