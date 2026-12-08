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

#include "index/test_utils/AvocetTestBackends.h"
#include <boost/locale/encoding_utf.hpp>
#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iostream>
#include <iterator>
#include <mutex>
#include <random>
#include <span>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include "avocet/inverted_index.h"
#include "common/OpContext.h"
#include "filemanager/impl/LocalInputStream.h"
#include "filemanager/impl/LocalOutputStream.h"
#include "folly/coro/BlockingWait.h"
#include "folly/ScopeGuard.h"
#include "index/Families.h"
#include "index/Meta.h"
#include "index/PackedIndexLoad.h"
#include "index/contracts/Registry.h"
#include "index/scalar/text/TextIndexBuilder.h"
#include "index/scalar/text/TextIndexArtifact.h"
#include "index/scalar/text/TextIndexReader.h"
#include "index/test_utils/IndexCacheTestUtils.h"
#include "index/test_utils/ScalarTestData.h"
#include "storage/IndexEntryDirectStreamWriter.h"
#include "storage/PackedIndexFile.h"
#include "storage/RemoteInputStream.h"
#include "storage/artifact/LocalDirectory.h"
#include "milvus-storage/filesystem/fs.h"
#include "tokenizer.h"

namespace milvus::index::test {
namespace {

constexpr auto kWhitespace = R"({"tokenizer":"whitespace"})";

// Exclude fixture setup, loading and correctness checks from external perf capture.
class PerfControl {
 public:
    explicit PerfControl(const char* path) : configured_(path != nullptr) {
        if (configured_) {
            control_.open(path);
            ack_.open(std::string(path) + ".ack");
        }
    }

    void
    SetEnabled(bool enabled) {
        if (!configured_)
            return;
        control_ << (enabled ? "enable" : "disable") << std::endl;
        std::array<char, 5> response{};
        if (!ack_.read(response.data(), 5) ||
            std::string_view(response.data(), 5) !=
                std::string_view("ack\n", 5))
            throw std::runtime_error("perf control failed");
    }

 private:
    const bool configured_;
    std::ofstream control_;
    std::ifstream ack_;
};

// Counts source I/O, including LocalInputStream's async adapter.
class CountingTextInput : public LocalInputStream {
 public:
    using LocalInputStream::LocalInputStream;
    size_t
    ReadAt(void* output, size_t offset, size_t size) override {
        const auto read = LocalInputStream::ReadAt(output, offset, size);
        calls.fetch_add(1, std::memory_order_relaxed);
        bytes.fetch_add(read, std::memory_order_relaxed);
        return read;
    }
    std::atomic<uint64_t> calls{0}, bytes{0};
};

// The same host builder/writer is used for every mode; own no custom format.
void
BuildPackedText(const ScalarTestData<std::string_view>& data,
                const std::string& mode,
                const std::filesystem::path& root,
                const std::string& analyzer) {
    ASSERT_FALSE(std::filesystem::exists(root / "index.v3"));
    TextIndexBuildParams params;
    params.field_name = "text";
    params.analyzer_params = analyzer;
    params.scalar_version = mode == "tantivy" ? 5 : 6;
    params.local_dir = root.string();
    const bool resident = mode == "resident" || mode == "resident_fst";
    if (mode != "tantivy")
        params.avocet_options["avocet_backend"] =
            resident ? "resident" : AVOCET_TEST_BACKEND_ID;
    if (mode == "resident_fst")
        params.avocet_options["avocet_resident_dictionary"] = "fst";
    if (mode != "tantivy") {
        Config budgets = Config::object();
        if (const auto* input_bytes = std::getenv("AVOCET_BUILD_INPUT_BYTES"))
            budgets[AVOCET_BUILD_INPUT_BYTES] = input_bytes;
        if (const auto* spill_bytes = std::getenv("AVOCET_BUILD_SPILL_BYTES"))
            budgets[AVOCET_BUILD_SPILL_BYTES] = spill_bytes;
        params.avocet_input_spill = AvocetInputSpill::Read(budgets);
    }
    const ScalarTestInput<std::string_view> input(data);
    const auto view = input.View();
    const bool with_context = std::getenv("AVOCET_BUILD_CONTEXT") != nullptr;
    folly::CancellationSource cancellation;
    OpContext context(cancellation.getToken());
    PerfControl perf(std::getenv("AVOCET_PERF_CONTROL"));
    perf.SetEnabled(true);
    const auto build_start = std::chrono::steady_clock::now();
    TextIndexBuilder builder(params);
    storage::ArtifactPtr artifact;
    if (with_context) {
        artifact = std::move(builder).Build(
            TextIndexBuildSource{.row_count = data.values.size(),
                                 .produce =
                                     [&](const auto& consume) {
                                         for (const auto& batch : view.batches)
                                             consume(batch);
                                     },
                                 .op_context = &context});
    } else {
        artifact = std::move(builder).Build(view);
    }
    const auto build_end = std::chrono::steady_clock::now();
    perf.SetEnabled(false);
    storage::IndexEntryDirectStreamWriter writer(
        std::make_shared<LocalOutputStream>((root / "index.v3").string()));
    artifact->Serialize(writer);
    writer.Finish();
    const auto write_end = std::chrono::steady_clock::now();
    std::cout << "TEXT_BUILD_RESULT "
              << nlohmann::json{{"mode", mode},
                                {"with_context", with_context},
                                {"rows", data.values.size()},
                                {"build_ms",
                                 std::chrono::duration<double, std::milli>(
                                     build_end - build_start)
                                     .count()},
                                {"serialize_ms",
                                 std::chrono::duration<double, std::milli>(
                                     write_end - build_end)
                                     .count()}}
                     .dump()
              << std::endl;
}

// Keep identical scalar ordinals/postings across the five UTF-8 encodings.
std::u32string
Word(uint32_t ordinal, std::string_view charset) {
    uint32_t value = ordinal * 2654435761U + 1013904223U;
    std::u32string word(8, U'a');
    for (auto& ch : word) {
        const auto digit = value % 26;
        const char32_t base = charset == "greek"   ? U'α'
                              : charset == "han"   ? U'一'
                              : charset == "emoji" ? U'😀'
                              : charset == "mixed" ? (digit % 3 == 0   ? U'a'
                                                      : digit % 3 == 1 ? U'一'
                                                                       : U'😀')
                                                   : U'a';
        ch = base + digit;
        value /= 26;
    }
    return word;
}

// Encode only at the Reader boundary; the oracle keeps original scalar values.
std::string
Encode(std::u32string_view value) {
    return boost::locale::conv::utf_to_utf<char>(value.data(),
                                                 value.data() + value.size());
}

// Full, unbanded optimal-string-alignment matrix, independent of engine code.
size_t
EditDistance(std::u32string_view left, std::u32string_view right) {
    std::vector<std::vector<size_t>> d(left.size() + 1,
                                       std::vector<size_t>(right.size() + 1));
    for (size_t i = 0; i <= left.size(); ++i) d[i][0] = i;
    for (size_t j = 0; j <= right.size(); ++j) d[0][j] = j;
    for (size_t i = 1; i <= left.size(); ++i)
        for (size_t j = 1; j <= right.size(); ++j) {
            d[i][j] =
                std::min({d[i - 1][j] + 1,
                          d[i][j - 1] + 1,
                          d[i - 1][j - 1] + (left[i - 1] != right[j - 1])});
            if (i > 1 && j > 1 && left[i - 1] == right[j - 2] &&
                left[i - 2] == right[j - 1])
                d[i][j] = std::min(d[i][j], d[i - 2][j - 2] + 1);
        }
    return d.back().back();
}

// Build-only shapes exercise small batches, skew and shared prefixes against the same host path.
TEST(TextVocabularyBenchmark, DISABLED_BuildShapes) {
    ASSERT_NE(std::getenv("AVOCET_BUILD_SHAPE"), nullptr);
    ASSERT_NE(std::getenv("AVOCET_PHRASE_MODE"), nullptr);
    ASSERT_NE(std::getenv("AVOCET_PHRASE_ROOT"), nullptr);
    const std::string shape = std::getenv("AVOCET_BUILD_SHAPE");
    ASSERT_TRUE(shape == "tiny" || shape == "one" || shape == "few" ||
                shape == "prefix");
    const size_t rows = shape == "tiny" ? 4 : 131073;
    const size_t vocabulary = shape == "one" ? 1 : shape == "few" ? 8 : 65536;
    const std::string prefix(shape == "prefix" ? 64 : 0, 'p');
    std::vector<std::string> words;
    words.reserve(vocabulary);
    for (size_t i = 0; i < vocabulary; ++i)
        words.push_back(prefix + Encode(Word(i, "ascii")));
    std::vector<std::string> text;
    text.reserve(rows);
    for (size_t row = 0; row < rows; ++row) {
        std::string value;
        for (size_t slot = 0; slot < 9; ++slot) {
            if (slot)
                value += ' ';
            value += words[(row * 17 + slot * 8191) % vocabulary];
        }
        text.push_back(std::move(value));
    }
    ScalarTestData<std::string_view> data(std::move(text));
    for (size_t row = 0; row < rows; row += 17) data.validity.reset(row);
    ASSERT_NO_FATAL_FAILURE(BuildPackedText(data,
                                            std::getenv("AVOCET_PHRASE_MODE"),
                                            std::getenv("AVOCET_PHRASE_ROOT"),
                                            kWhitespace));
}

TEST(TextVocabularyBenchmark, DISABLED_PackedQueries) {
    ASSERT_EQ(EditDistance(U"ab", U"ba"), 1);
    ASSERT_EQ(EditDistance(U"abc", U"ac"), 1);
    ASSERT_EQ(EditDistance(U"abc", U"zabcd"), 2);
    ASSERT_EQ(EditDistance(U"😀一α", U"一😀α"), 1);
    ASSERT_EQ(EditDistance(U"😀一α", U"😀Ωα"), 1);
    const auto* size = std::getenv("AVOCET_VOCABULARY");
    const size_t vocabulary = size ? std::stoul(size) : 4096;
    const auto* alphabet = std::getenv("AVOCET_VOCABULARY_CHARSET");
    const std::string charset = alphabet ? alphabet : "ascii";
    ASSERT_TRUE(charset == "ascii" || charset == "greek" || charset == "han" ||
                charset == "emoji" || charset == "mixed");
    ASSERT_NE(std::getenv("AVOCET_PHRASE_MODE"), nullptr);
    ASSERT_NE(std::getenv("AVOCET_PHRASE_ROOT"), nullptr);
    ASSERT_TRUE(vocabulary == 4096 || vocabulary == 65536);
    const size_t rows = 2 * vocabulary + 1;
    std::vector<std::u32string> words;
    words.reserve(vocabulary);
    std::vector<std::string> encoded;
    encoded.reserve(vocabulary);
    tantivy::Tokenizer analyzer{std::string(kWhitespace)};
    for (size_t i = 0; i < vocabulary; ++i) {
        words.push_back(Word(i, charset));
        encoded.push_back(Encode(words.back()));
        auto tokens = analyzer.CreateTokenStreamCopyText(encoded.back());
        ASSERT_TRUE(tokens->advance());
        const auto token = tokens->get_token_view();
        ASSERT_EQ(std::string_view(token.token, token.token_len),
                  encoded.back());
        ASSERT_FALSE(tokens->advance());
    }
    auto unique = words;
    std::sort(unique.begin(), unique.end());
    ASSERT_EQ(std::unique(unique.begin(), unique.end()), unique.end());
    std::vector<std::string> text;
    text.reserve(rows);
    for (size_t row = 0; row < rows; ++row) {
        std::string value = "common";
        for (size_t column = 0; column < 8; ++column)
            value += ' ' + encoded[(row * 17 + column * 8191) % vocabulary];
        text.push_back(std::move(value));
    }
    ScalarTestData<std::string_view> data(std::move(text));
    for (size_t row = 0; row < rows; row += 17) data.validity.reset(row);
    const std::string mode = std::getenv("AVOCET_PHRASE_MODE");
    ASSERT_TRUE(
        mode == "tantivy" || mode == "resident" ||
        (kHasAdditionalAvocetBackend && mode == AVOCET_TEST_BACKEND_ID));
    const std::filesystem::path root(std::getenv("AVOCET_PHRASE_ROOT"));
    if (std::getenv("AVOCET_PHRASE_BUILD")) {
        ASSERT_NO_FATAL_FAILURE(BuildPackedText(data, mode, root, kWhitespace));
        return;
    }
    const bool mmap = std::getenv("AVOCET_PHRASE_MMAP") != nullptr;
    const bool async = std::getenv("AVOCET_PHRASE_ASYNC") != nullptr;
    const auto begin_load = std::chrono::steady_clock::now();
    auto input =
        std::make_shared<CountingTextInput>((root / "index.v3").string());
    auto source = folly::coro::blockingWait(
        OpenPackedIndexStream(input,
                              0,
                              mode == "tantivy" ? 5 : 6,
                              async,
                              proto::common::LoadPriority::HIGH));
    if (mode != "tantivy") {
        ASSERT_EQ(source.Metadata().at(SCALAR_INDEX_ENGINE_VERSION), 6);
        ASSERT_EQ(source.Metadata().at("inverted_engine"), "avocet");
    }
    storage::LoadOptions options;
    options.params =
        Config{{"field_type", DataType::VARCHAR},
               {"nested", false},
               {"field_name", "text"},
               {SCALAR_INDEX_ENGINE_VERSION, mode == "tantivy" ? 5 : 6},
               {"analyzer_params", kWhitespace},
               {INDEX_NUM_ROWS_KEY, rows}};
    options.enable_mmap = mmap;
    options.mmap_dir_path = (root / "mmap").string();
    auto index = LoaderRegistry::Instance()
                     .Lookup(families::kText)
                     .Load({OpenedIndexSource{std::move(source)},
                            options,
                            TestIndexCacheConfig()});
    auto owner = index->CreateReader(nullptr);
    ASSERT_EQ(owner->Count(), rows);
    std::cout << "VOCAB_LOAD "
              << nlohmann::json{{"mode", mode},
                                {"vocabulary", vocabulary},
                                {"charset", charset},
                                {"rows", rows},
                                {"mmap", mmap},
                                {"async", async},
                                {"ms",
                                 std::chrono::duration<double, std::milli>(
                                     std::chrono::steady_clock::now() -
                                     begin_load)
                                     .count()},
                                {"calls", input->calls.load()},
                                {"bytes", input->bytes.load()},
                                {"artifact_bytes",
                                 std::filesystem::file_size(root / "index.v3")}}
                     .dump()
              << std::endl;
    auto& reader = dynamic_cast<ITextMatchReader&>(*owner);
    const char32_t replacement = charset == "ascii"   ? U'~'
                                 : charset == "greek" ? U'Ω'
                                 : charset == "han"   ? U'耀'
                                 : charset == "emoji" ? U'🚀'
                                                      : U'Ω';
    auto substitution = words[0];
    substitution[0] = replacement;
    auto double_edit = substitution;
    double_edit[4] = replacement;
    auto transposition = words[0];
    std::swap(transposition[0], transposition[1]);
    struct Query {
        std::string label;
        std::u32string scalars;
        bool fuzzy;
        uint32_t distance;
        std::string text;
        bool phrase = false;
    };
    std::vector<Query> queries{
        {"common", U"common", false, 0},
        {"rare", words[0], false, 0},
        {"middle", words[vocabulary / 2], false, 0},
        {"missing", U"zzzzzzzzzzzz", false, 0},
        {"fuzzy-zero", words[0], true, 0},
        {"substitution", substitution, true, 1},
        {"insertion",
         words[0].substr(0, 4) + std::u32string(1, replacement) +
             words[0].substr(4),
         true,
         1},
        {"deletion", words[0].substr(1), true, 1},
        {"transposition", transposition, true, 1},
        {"two-edits", double_edit, true, 2},
        {"fuzzy-missing", U"zzzzzzzzzzzz", true, 2},
        {"fuzzy-union", U"common " + substitution, true, 1},
        {"phrase-common", U"common " + words[0], false, 0, {}, true},
        {"phrase-adjacent",
         words[0] + U" " + words[8191 % vocabulary],
         false,
         0,
         {},
         true}};
    if (const auto* selected = std::getenv("AVOCET_QUERY"))
        queries = {queries.at(std::stoul(selected))};
    for (auto& q : queries) {
        q.text = Encode(q.scalars);
        auto tokens = analyzer.CreateTokenStreamCopyText(q.text);
        std::string restored;
        while (tokens->advance()) {
            const auto token = tokens->get_token_view();
            if (!restored.empty())
                restored += ' ';
            restored.append(token.token, token.token_len);
        }
        ASSERT_EQ(restored, q.text);
    }
    std::vector<TargetBitmap> expected;
    expected.reserve(queries.size());
    for (const auto& q : queries) {
        std::vector<std::u32string_view> query_terms;
        const std::u32string_view scalars = q.scalars;
        size_t begin = 0;
        while (begin < scalars.size()) {
            const auto space = scalars.find(U' ', begin);
            const auto end = space == scalars.npos ? scalars.size() : space;
            query_terms.push_back(scalars.substr(begin, end - begin));
            begin = end + 1;
        }
        if (q.phrase) {
            ASSERT_EQ(query_terms.size(), 2);
            TargetBitmap bitmap(rows);
            for (size_t row = 0; row < rows; ++row) {
                bool hit = query_terms[0] == U"common" &&
                           words[(row * 17) % vocabulary] == query_terms[1];
                for (size_t column = 0; column < 7; ++column) {
                    hit =
                        hit ||
                        (words[(row * 17 + column * 8191) % vocabulary] ==
                             query_terms[0] &&
                         words[(row * 17 + (column + 1) * 8191) % vocabulary] ==
                             query_terms[1]);
                }
                bitmap[row] = row % 17 != 0 && hit;
            }
            expected.push_back(std::move(bitmap));
            continue;
        }
        const auto matches = [&](std::u32string_view word) {
            return std::any_of(
                query_terms.begin(), query_terms.end(), [&](const auto& query) {
                    return q.fuzzy ? EditDistance(word, query) <= q.distance
                                   : word == query;
                });
        };
        const bool common = matches(U"common");
        std::vector<bool> hits(vocabulary);
        for (size_t i = 0; i < vocabulary; ++i) hits[i] = matches(words[i]);
        TargetBitmap bitmap(rows);
        for (size_t row = 0; row < rows; ++row) {
            bool hit = common;
            for (size_t column = 0; column < 8; ++column)
                hit = hit || hits[(row * 17 + column * 8191) % vocabulary];
            bitmap[row] = row % 17 != 0 && hit;
        }
        expected.push_back(std::move(bitmap));
    }
    const auto execute = [&](const Query& q) {
        if (q.phrase)
            return reader.PhraseMatchQuery(q.text, 0);
        return q.fuzzy ? reader.FuzzyMatchQuery(q.text, q.distance)
                       : reader.MatchQuery(q.text, 1);
    };
    const auto verify = [&](bool first) {
        for (size_t i = 0; i < queries.size(); ++i) {
            const auto calls = input->calls.load(), bytes = input->bytes.load();
            const auto begin = std::chrono::steady_clock::now();
            const auto actual = execute(queries[i]);
            const auto ms = std::chrono::duration<double, std::milli>(
                                std::chrono::steady_clock::now() - begin)
                                .count();
            ASSERT_TRUE(actual == expected[i]) << queries[i].label;
            if (first)
                std::cout
                    << "VOCAB_FIRST "
                    << nlohmann::json{{"label", queries[i].label},
                                      {"ms", ms},
                                      {"calls", input->calls.load() - calls},
                                      {"bytes", input->bytes.load() - bytes},
                                      {"hits", actual.count()}}
                           .dump()
                    << std::endl;
        }
    };
    ASSERT_NO_FATAL_FAILURE(verify(true));
    const auto* count = std::getenv("AVOCET_PHRASE_ITERATIONS");
    const size_t iterations = count ? std::stoul(count) : 10;
    const auto* exact_count = std::getenv("AVOCET_EXACT_ITERATIONS");
    const size_t exact_iterations =
        exact_count ? std::stoul(exact_count) : 10000;
    ASSERT_GT(iterations, 0);
    ASSERT_GT(exact_iterations, 0);
    PerfControl perf(std::getenv("AVOCET_PERF_CONTROL"));
    const auto hot_calls = input->calls.load(), hot_bytes = input->bytes.load();
    perf.SetEnabled(true);
    for (size_t i = 0; i < queries.size(); ++i) {
        const auto& query = queries[i];
        const size_t repeats = (!query.fuzzy || query.distance == 0)
                                   ? exact_iterations
                                   : iterations;
        const auto begin = std::chrono::steady_clock::now();
        size_t bits = 0;
        for (size_t n = 0; n < repeats; ++n) bits += execute(queries[i]).size();
        const auto ms = std::chrono::duration<double, std::milli>(
                            std::chrono::steady_clock::now() - begin)
                            .count();
        ASSERT_EQ(bits, repeats * rows);
        std::cout << "VOCAB_BENCH "
                  << nlohmann::json{{"label", queries[i].label},
                                    {"query", queries[i].text},
                                    {"distance", queries[i].distance},
                                    {"mode", mode},
                                    {"vocabulary", vocabulary},
                                    {"charset", charset},
                                    {"rows", rows},
                                    {"iterations", repeats},
                                    {"ms", ms},
                                    {"hits", expected[i].count()}}
                         .dump()
                  << std::endl;
    }
    perf.SetEnabled(false);
    EXPECT_EQ(input->calls.load(), hot_calls);
    EXPECT_EQ(input->bytes.load(), hot_bytes);
    ASSERT_NO_FATAL_FAILURE(verify(false));
}
// Hold target postings and positions fixed while changing unrelated dictionary keys.
TEST(TextVocabularyBenchmark, DISABLED_QueryCostAttribution) {
    constexpr size_t rows = 131073;
    const auto* vocabulary_env = std::getenv("AVOCET_VOCABULARY");
    const size_t vocabulary =
        vocabulary_env ? std::stoul(vocabulary_env) : 65536;
    ASSERT_TRUE(vocabulary == 8 || vocabulary == 65536);
    ASSERT_NE(std::getenv("AVOCET_PHRASE_MODE"), nullptr);
    ASSERT_NE(std::getenv("AVOCET_PHRASE_ROOT"), nullptr);
    const std::string mode = std::getenv("AVOCET_PHRASE_MODE");
    const bool resident = mode == "resident" || mode == "resident_fst";
    ASSERT_TRUE(
        resident ||
        (kHasAdditionalAvocetBackend && mode == AVOCET_TEST_BACKEND_ID) ||
        mode == "tantivy");
    const std::filesystem::path root(std::getenv("AVOCET_PHRASE_ROOT"));
    std::array<std::string, 5> terms;
    for (size_t i = 0; i < 4; ++i) terms[i] = "v" + Encode(Word(i, "ascii"));
    terms[4] = "v" + Encode(Word(65552, "ascii"));
    std::vector<std::string> fillers;
    fillers.reserve(vocabulary);
    for (size_t i = 0; i < vocabulary; ++i)
        fillers.push_back("v" + Encode(Word(i + 4, "ascii")));
    auto distinct = fillers;
    distinct.insert(distinct.end(), terms.begin(), terms.end());
    std::sort(distinct.begin(), distinct.end());
    ASSERT_EQ(std::unique(distinct.begin(), distinct.end()), distinct.end());
    struct Query {
        std::string label;
        std::vector<size_t> terms;
        uint32_t minimum;
        bool phrase;
    };
    const std::vector<Query> queries{{"missing", {4}, 1, false},
                                     {"hot-single", {0}, 1, false},
                                     {"rare-single", {2}, 1, false},
                                     {"hot-or", {0, 1}, 1, false},
                                     {"hot-and", {0, 1}, 2, false},
                                     {"hot-phrase", {0, 1}, 2, true},
                                     {"rare-or", {2, 3}, 1, false},
                                     {"rare-and", {2, 3}, 2, false},
                                     {"rare-phrase", {2, 3}, 2, true},
                                     {"skew-and", {0, 2}, 2, false},
                                     {"skew-three-and", {0, 1, 2}, 3, false},
                                     {"missing-and", {0, 4}, 2, false}};
    std::vector<TargetBitmap> expected;
    expected.reserve(queries.size());
    for (size_t i = 0; i < queries.size(); ++i) expected.emplace_back(rows);
    const std::array<std::vector<int>, 8> hot{std::vector<int>{},
                                              {0, 1},
                                              {0, -1, 1},
                                              {1, 0},
                                              {0},
                                              {1},
                                              {0, 1, 0, 1},
                                              {0, 1}};
    const std::array<std::vector<int>, 5> rare{
        std::vector<int>{2, 3}, {2, -1, 3}, {3, 2}, {2}, {3}};
    std::vector<std::string> text;
    text.reserve(rows);
    for (size_t row = 0; row < rows; ++row) {
        std::array<int, 16> tokens;
        size_t used = 0;
        std::string value;
        value.reserve(160);
        const auto append = [&](std::string_view word, int code) {
            value.append(word);
            value += ' ';
            tokens[used++] = code;
        };
        for (const auto code : hot[row % hot.size()])
            append(code < 0 ? "gap" : terms[code], code);
        for (size_t slot = 0; slot < 8; ++slot)
            append(fillers[(row * 17 + slot * 8191) % vocabulary], -1);
        if (row % 4096 < rare.size())
            for (const auto code : rare[row % 4096])
                append(code < 0 ? "gap" : terms[code], code);
        text.push_back(std::move(value));
        if (row % 17 == 0)
            continue;
        for (size_t q = 0; q < queries.size(); ++q) {
            const auto& query = queries[q];
            if (query.phrase) {
                for (size_t i = 1; i < used; ++i)
                    if (tokens[i - 1] == int(query.terms[0]) &&
                        tokens[i] == int(query.terms[1]))
                        expected[q][row] = true;
            } else {
                size_t present = 0;
                for (const auto term : query.terms)
                    present += std::find(tokens.begin(),
                                         tokens.begin() + used,
                                         int(term)) != tokens.begin() + used;
                expected[q][row] = present >= query.minimum;
            }
        }
    }
    ASSERT_EQ(expected[0].count(), 0);
    ASSERT_GT(expected[1].count(), rows / 2);
    ASSERT_GT(expected[2].count(), 0);
    ASSERT_LT(expected[2].count(), 256);
    ASSERT_GT(expected[4].count(), expected[5].count());
    ASSERT_GT(expected[7].count(), expected[8].count());
    ScalarTestData<std::string_view> data(std::move(text));
    for (size_t row = 0; row < rows; row += 17) data.validity.reset(row);
    if (std::getenv("AVOCET_PHRASE_BUILD")) {
        ASSERT_NO_FATAL_FAILURE(BuildPackedText(data, mode, root, kWhitespace));
        return;
    }
    // Inspect through a separate stream; these reads are outside query/load counters.
    {
        const auto packed = storage::PackedIndexFile::Open(
            std::make_shared<LocalInputStream>((root / "index.v3").string()));
        nlohmann::json layout;
        for (const auto& entry : packed->Directory().Entries()) {
            const auto* plain =
                std::get_if<storage::PlainEntrySource>(&entry.source);
            ASSERT_NE(plain, nullptr);
            layout[entry.name] = {plain->remote_offset, entry.plaintext_size};
        }
        nlohmann::json kind = nullptr;
        if (mode != "tantivy") {
            std::array<uint8_t, 32> header;
            ASSERT_EQ(packed->OpenEntry("avocet.index_directory")
                          ->ReadAt(header.data(), 0, header.size()),
                      header.size());
            ASSERT_EQ(std::string_view(
                          reinterpret_cast<const char*>(header.data()), 8),
                      "AVOCETIX");
            kind = header[12];
            uint64_t term_count = 0;
            for (size_t i = 0; i < 8; ++i)
                term_count |= uint64_t{header[24 + i]} << (i * 8);
            ASSERT_EQ(term_count, vocabulary + 5);
            // Sorted=1, BlockTree=2, Inline=3, InlineResident=4, Fst=6.
            // Small dictionaries deliberately retain the production inline policy.
            const uint8_t expected_kind = vocabulary == 8 ? (resident ? 4 : 3)
                                          : mode == "resident_fst" ? 6
                                          : resident               ? 2
                                                                   : 1;
            ASSERT_EQ(header[12], expected_kind);
        }
        std::cout << "COST_LAYOUT "
                  << nlohmann::json{{"mode", mode},
                                    {"vocabulary", vocabulary},
                                    {"dictionary_kind", kind},
                                    {"entries", layout}}
                         .dump()
                  << std::endl;
    }
    class QueryInput final : public CountingTextInput {
     public:
        using CountingTextInput::CountingTextInput;
        size_t
        ReadAt(void* output, size_t offset, size_t size) override {
            const auto read = CountingTextInput::ReadAt(output, offset, size);
            const std::lock_guard lock(mutex_);
            reads_.emplace_back(offset, read);
            return read;
        }
        std::vector<std::pair<size_t, size_t>>
        Reads() const {
            const std::lock_guard lock(mutex_);
            return reads_;
        }

     private:
        mutable std::mutex mutex_;
        std::vector<std::pair<size_t, size_t>> reads_;
    };
    const auto load_start = std::chrono::steady_clock::now();
    auto input = std::make_shared<QueryInput>((root / "index.v3").string());
    auto source = folly::coro::blockingWait(
        OpenPackedIndexStream(input,
                              0,
                              mode == "tantivy" ? 5 : 6,
                              true,
                              proto::common::LoadPriority::HIGH));
    if (mode != "tantivy") {
        ASSERT_EQ(source.Metadata().at(SCALAR_INDEX_ENGINE_VERSION), 6);
        ASSERT_EQ(source.Metadata().at("inverted_engine"), "avocet");
    }
    storage::LoadOptions options;
    options.params =
        Config{{"field_type", DataType::VARCHAR},
               {"nested", false},
               {"field_name", "text"},
               {SCALAR_INDEX_ENGINE_VERSION, mode == "tantivy" ? 5 : 6},
               {"analyzer_params", kWhitespace},
               {INDEX_NUM_ROWS_KEY, rows}};
    options.enable_mmap = true;
    options.mmap_dir_path = (root / "mmap").string();
    auto index = LoaderRegistry::Instance()
                     .Lookup(families::kText)
                     .Load({OpenedIndexSource{std::move(source)},
                            options,
                            TestIndexCacheConfig()});
    auto owner = index->CreateReader(nullptr);
    const auto load_ms = std::chrono::duration<double, std::milli>(
                             std::chrono::steady_clock::now() - load_start)
                             .count();
    ASSERT_EQ(owner->Count(), rows);
    auto& reader = dynamic_cast<ITextMatchReader&>(*owner);
    std::cout << "COST_LOAD "
              << nlohmann::json{{"ms", load_ms},
                                {"calls", input->calls.load()},
                                {"bytes", input->bytes.load()},
                                {"mode", mode},
                                {"vocabulary", vocabulary}}
                     .dump()
              << std::endl;
    const auto* selection = std::getenv("AVOCET_QUERY");
    const auto selected = selection ? std::stoul(selection) : queries.size();
    ASSERT_TRUE(!selection || selected < queries.size());
    const auto* frequent_env = std::getenv("AVOCET_PHRASE_ITERATIONS");
    const auto* sparse_env = std::getenv("AVOCET_EXACT_ITERATIONS");
    const size_t frequent = frequent_env ? std::stoul(frequent_env) : 200;
    const size_t sparse = sparse_env ? std::stoul(sparse_env) : 10000;
    ASSERT_GT(frequent, 0);
    ASSERT_GT(sparse, 0);
    PerfControl perf(std::getenv("AVOCET_PERF_CONTROL"));
    for (size_t q = 0; q < queries.size(); ++q) {
        if (selection && q != selected)
            continue;
        const auto& query = queries[q];
        std::string query_text;
        for (const auto term : query.terms) {
            if (!query_text.empty())
                query_text += ' ';
            query_text += terms[term];
        }
        const auto execute = [&] {
            return query.phrase ? reader.PhraseMatchQuery(query_text, 0)
                                : reader.MatchQuery(query_text, query.minimum);
        };
        const auto before = input->Reads().size();
        const auto first = execute();
        ASSERT_TRUE(first == expected[q]) << query.label;
        auto reads = input->Reads();
        reads.erase(reads.begin(), reads.begin() + before);
        if (resident)
            ASSERT_TRUE(reads.empty());
        std::cout << "COST_FIRST "
                  << nlohmann::json{{"query", query.label},
                                    {"reads", reads},
                                    {"fresh_reader",
                                     selection != nullptr || q == 0},
                                    {"hits", first.count()}}
                         .dump()
                  << std::endl;
        const auto calls = input->calls.load(), bytes = input->bytes.load();
        const size_t iterations =
            expected[q].count() > 1024 ? frequent : sparse;
        perf.SetEnabled(true);
        const auto begin = std::chrono::steady_clock::now();
        size_t bits = 0;
        for (size_t i = 0; i < iterations; ++i) bits += execute().size();
        const auto ms = std::chrono::duration<double, std::milli>(
                            std::chrono::steady_clock::now() - begin)
                            .count();
        perf.SetEnabled(false);
        ASSERT_EQ(bits, rows * iterations);
        ASSERT_EQ(input->calls.load(), calls);
        ASSERT_EQ(input->bytes.load(), bytes);
        ASSERT_TRUE(execute() == expected[q]) << query.label;
        uint64_t oracle_hash = 14695981039346656037ULL;
        for (size_t row = 0; row < rows; ++row)
            oracle_hash =
                (oracle_hash ^ uint64_t(expected[q][row])) * 1099511628211ULL;
        std::cout << "COST_BENCH "
                  << nlohmann::json{{"query", query.label},
                                    {"text", query_text},
                                    {"mode", mode},
                                    {"vocabulary", vocabulary},
                                    {"rows", rows},
                                    {"hits", expected[q].count()},
                                    {"oracle_hash", oracle_hash},
                                    {"iterations", iterations},
                                    {"ms", ms}}
                         .dump()
                  << std::endl;
    }
}

// Explicit remote check: snapshots isolate source I/O from fixture upload and load.
TEST(TextVocabularyBenchmark, DISABLED_S3ColdQueries) {
    const auto required = [](const char* name) {
        const auto* value = std::getenv(name);
        if (!value || !*value)
            throw std::runtime_error(std::string(name) + " is required");
        return std::string(value);
    };
    milvus_storage::ArrowFileSystemConfig config;
    config.storage_type = "remote";
    config.address = required("AVOCET_S3_ENDPOINT");
    config.bucket_name = required("AVOCET_S3_BUCKET");
    config.access_key_id = required("MINIO_ACCESS_KEY");
    config.access_key_value = required("MINIO_SECRET_KEY");
    ASSERT_TRUE(config.bucket_name.starts_with("avocet-"));
    const auto filesystem = milvus_storage::CreateArrowFileSystem(config);
    ASSERT_TRUE(filesystem.ok()) << filesystem.status();
    const auto fs = *filesystem;
    auto read_fs = fs;
    if (const auto* endpoint = std::getenv("AVOCET_S3_READ_ENDPOINT")) {
        config.address = endpoint;
        const auto reading = milvus_storage::CreateArrowFileSystem(config);
        ASSERT_TRUE(reading.ok()) << reading.status();
        read_fs = *reading;
    }
    const auto observable =
        std::dynamic_pointer_cast<milvus_storage::Observable>(read_fs);
    ASSERT_NE(observable, nullptr);
    const auto origin =
        observable->GetMetrics(milvus_storage::kOriginMetricsSource);
    ASSERT_TRUE(origin.ok()) << origin.status();
    ASSERT_NE(*origin, nullptr);
    const auto metrics = *origin;
    constexpr size_t vocabulary = 65536, rows = 2 * vocabulary + 1;
    std::vector<std::string> words;
    words.reserve(vocabulary);
    for (size_t i = 0; i < vocabulary; ++i)
        words.push_back(Encode(Word(i, "ascii")));
    std::vector<std::string> text;
    text.reserve(rows);
    for (size_t row = 0; row < rows; ++row) {
        std::string value = "common";
        for (size_t column = 0; column < 8; ++column)
            value += ' ' + words[(row * 17 + column * 8191) % vocabulary];
        text.push_back(std::move(value));
    }
    ScalarTestData<std::string_view> data(std::move(text));
    for (size_t row = 0; row < rows; row += 17) data.validity.reset(row);
    const std::array queries{std::string("common"),
                             "common " + words[0],
                             words[0] + ' ' + words[8191]};
    const std::array labels{"common", "phrase-common", "phrase-adjacent"};
    for (const std::string mode : milvus::index::test::AvocetTestBackendIds()) {
        auto root = storage::LocalDirectory::CreateOwned(
            "/tmp", "avocet-s3-cold-XXXXXX", "S3 cold query check");
        const std::filesystem::path path(root->Path());
        ASSERT_NO_FATAL_FAILURE(BuildPackedText(data, mode, path, kWhitespace));
        std::ifstream file(path / "index.v3", std::ios::binary);
        const std::string bytes{std::istreambuf_iterator<char>(file), {}};
        ASSERT_FALSE(bytes.empty());
        const auto prefix = "files/" + path.filename().string();
        const auto info = fs->GetFileInfo(prefix);
        ASSERT_TRUE(info.ok()) << info.status();
        ASSERT_EQ(info->type(), arrow::fs::FileType::NotFound);
        ASSERT_TRUE(fs->CreateDir(prefix).ok());
        auto cleanup =
            folly::makeGuard([&] { EXPECT_TRUE(fs->DeleteDir(prefix).ok()); });
        const auto key = prefix + "/index.v3";
        auto cleanup_file =
            folly::makeGuard([&] { EXPECT_TRUE(fs->DeleteFile(key).ok()); });
        auto uploaded = fs->OpenOutputStream(key);
        ASSERT_TRUE(uploaded.ok()) << uploaded.status();
        ASSERT_TRUE((*uploaded)->Write(bytes.data(), bytes.size()).ok());
        ASSERT_TRUE((*uploaded)->Close().ok());
        {
            const auto packed = storage::PackedIndexFile::Open(
                std::make_shared<LocalInputStream>(
                    (path / "index.v3").string()));
            nlohmann::json components;
            for (const auto* name :
                 {AVOCET_DICTIONARY, AVOCET_POSTINGS, AVOCET_POSITIONS}) {
                const auto& entry = packed->Directory().At(name);
                const auto* plain =
                    std::get_if<storage::PlainEntrySource>(&entry.source);
                ASSERT_NE(plain, nullptr);
                components[name] = {plain->remote_offset, entry.plaintext_size};
            }
            std::cout << "S3_TEXT_COMPONENTS "
                      << nlohmann::json{{"mode", mode},
                                        {"object_key", key},
                                        {"components", components}}
                             .dump()
                      << std::endl;
        }
        for (const bool mmap : {false, true}) {
            for (size_t query = 0; query < queries.size(); ++query) {
                SCOPED_TRACE(::testing::Message()
                             << mode << " mmap=" << mmap
                             << " query=" << labels[query]);
                TargetBitmap expected(rows);
                for (size_t row = 0; row < rows; ++row) {
                    bool hit = query == 0 ||
                               (query == 1 && row * 17 % vocabulary == 0);
                    if (query == 2)
                        for (size_t column = 0; column < 7; ++column)
                            hit = hit ||
                                  (row * 17 + column * 8191) % vocabulary == 0;
                    expected[row] = row % 17 != 0 && hit;
                }
                const auto report = [&](const char* phase,
                                        const auto& start,
                                        const auto& end,
                                        const auto& before) {
                    // Linux steady_clock and the trace proxy use CLOCK_MONOTONIC.
                    const auto ns = [](const auto& time) {
                        return std::chrono::duration_cast<
                                   std::chrono::nanoseconds>(
                                   time.time_since_epoch())
                            .count();
                    };
                    const auto after = metrics->GetSnapshot();
                    EXPECT_EQ(after.failed_count, before.failed_count);
                    std::cout
                        << "S3_TEXT_PHASE "
                        << nlohmann::
                               json{{"mode", mode},
                                    {"mmap", mmap},
                                    {"query", labels[query]},
                                    {"phase", phase},
                                    {"object_key", key},
                                    {"start_ns", ns(start)},
                                    {"end_ns", ns(end)},
                                    {"ms",
                                     std::chrono::duration<double, std::milli>(
                                         end - start)
                                         .count()},
                                    {"origin_reads",
                                     after.read_count - before.read_count},
                                    {"origin_bytes",
                                     after.read_bytes - before.read_bytes},
                                    {"origin_failures",
                                     after.failed_count - before.failed_count},
                                    {"hits", expected.count()}}
                                   .dump()
                        << std::endl;
                    return after;
                };
                const auto before_load = metrics->GetSnapshot();
                const auto load_start = std::chrono::steady_clock::now();
                auto input = folly::coro::blockingWait(
                    storage::RemoteInputStream::OpenAsync(read_fs, key));
                auto source = folly::coro::blockingWait(
                    OpenPackedIndexStream(std::move(input),
                                          0,
                                          6,
                                          true,
                                          proto::common::LoadPriority::HIGH));
                storage::LoadOptions options;
                options.params = Config{{"field_type", DataType::VARCHAR},
                                        {"nested", false},
                                        {"field_name", "text"},
                                        {SCALAR_INDEX_ENGINE_VERSION, 6},
                                        {"analyzer_params", kWhitespace},
                                        {INDEX_NUM_ROWS_KEY, rows}};
                options.enable_mmap = mmap;
                options.mmap_dir_path = (path / "mmap").string();
                auto index = LoaderRegistry::Instance()
                                 .Lookup(families::kText)
                                 .Load({OpenedIndexSource{std::move(source)},
                                        options,
                                        TestIndexCacheConfig()});
                auto owner = index->CreateReader(nullptr);
                const auto load_end = std::chrono::steady_clock::now();
                ASSERT_EQ(owner->Count(), rows);
                const auto after_load =
                    report("load", load_start, load_end, before_load);
                ASSERT_GT(after_load.read_count, before_load.read_count);
                ASSERT_GT(after_load.read_bytes, before_load.read_bytes);
                auto& reader = dynamic_cast<ITextMatchReader&>(*owner);
                const auto execute = [&] {
                    return query == 0
                               ? reader.MatchQuery(queries[query], 1)
                               : reader.PhraseMatchQuery(queries[query], 0);
                };
                // Negative control proves the cold-read assertion detects a prewarmed cache.
                if ((kHasAdditionalAvocetBackend &&
                     mode == AVOCET_TEST_BACKEND_ID) &&
                    std::getenv("AVOCET_S3_WARM_NEGATIVE_CONTROL"))
                    ASSERT_TRUE(execute() == expected);
                for (const char* phase : {"cold", "warm"}) {
                    const auto before = metrics->GetSnapshot();
                    const auto start = std::chrono::steady_clock::now();
                    const auto actual = execute();
                    const auto end = std::chrono::steady_clock::now();
                    const auto after = report(phase, start, end, before);
                    ASSERT_TRUE(actual == expected);
                    if ((kHasAdditionalAvocetBackend &&
                         mode == AVOCET_TEST_BACKEND_ID) &&
                        std::string_view(phase) == "cold") {
                        ASSERT_GT(after.read_count, before.read_count);
                        ASSERT_GT(after.read_bytes, before.read_bytes);
                    } else {
                        ASSERT_EQ(after.read_count, before.read_count);
                        ASSERT_EQ(after.read_bytes, before.read_bytes);
                    }
                }
            }
        }
    }
}
// Fixed-seed variable-length texts; loading and the independent oracle stay outside timing.
TEST(TextPhraseBenchmark, DISABLED_VariedPackedQueries) {
    constexpr auto kStandard = R"({"tokenizer":"standard"})";
    constexpr size_t rows = 4097;
    constexpr std::array<size_t, 12> lengths{
        0, 1, 7, 31, 32, 33, 127, 255, 256, 257, 511, 1025};
    std::mt19937 random(0x19a70ce7);
    std::vector<std::string> text;
    text.reserve(rows);
    std::vector<std::array<std::vector<uint32_t>, 3>> row_positions(rows);
    uint64_t corpus_hash = 14695981039346656037ULL, tokens = 0;
    for (size_t row = 0; row < rows; ++row) {
        std::string value;
        value.reserve(lengths[row % lengths.size()] * 7);
        for (uint32_t pos = 0; pos < lengths[row % lengths.size()]; ++pos) {
            const auto draw = random() % 128;
            const size_t term = draw < 32   ? 0
                                : draw < 48 ? 1
                                : draw < 56 ? 2
                                            : 3;
            if (term < 3) {
                value += std::array<std::string_view, 3>{
                    "alpha", "beta", "gamma"}[term];
                row_positions[row][term].push_back(pos);
            } else {
                value += "term";
                value += static_cast<char>('a' + (draw - 56) / 26);
                value += static_cast<char>('a' + (draw - 56) % 26);
            }
            value += ' ';
            ++tokens;
        }
        for (const unsigned char ch : value) {
            corpus_hash ^= ch;
            corpus_hash *= 1099511628211ULL;
        }
        corpus_hash *= 1099511628211ULL;
        text.push_back(std::move(value));
    }
    ASSERT_EQ(tokens, 864506);
    ASSERT_EQ(corpus_hash, 14742067417535942187ULL);
    std::cout << "PHRASE_CORPUS "
              << nlohmann::json{{"seed", 0x19a70ce7},
                                {"rows", rows},
                                {"tokens", tokens},
                                {"hash", corpus_hash},
                                {"lengths", lengths}}
                     .dump()
              << std::endl;
    ScalarTestData<std::string_view> data(std::move(text));
    for (size_t row = 0; row < rows; row += 17) data.validity.reset(row);
    const auto* mode_env = std::getenv("AVOCET_PHRASE_MODE");
    const std::string mode = mode_env ? mode_env : "resident";
    ASSERT_TRUE(
        mode == "resident" ||
        (kHasAdditionalAvocetBackend && mode == AVOCET_TEST_BACKEND_ID) ||
        mode == "tantivy");
    const auto* root_env = std::getenv("AVOCET_PHRASE_ROOT");
    ASSERT_NE(root_env, nullptr);
    const std::filesystem::path root(root_env);
    if (std::getenv("AVOCET_PHRASE_BUILD")) {
        ASSERT_NO_FATAL_FAILURE(BuildPackedText(data, mode, root, kStandard));
        return;
    }
    ASSERT_TRUE(std::filesystem::exists(root / "index.v3"));
    const bool mmap = std::getenv("AVOCET_PHRASE_MMAP") != nullptr;
    const bool async = std::getenv("AVOCET_PHRASE_ASYNC") != nullptr;
    const auto begin_load = std::chrono::steady_clock::now();
    auto source_input =
        std::make_shared<CountingTextInput>((root / "index.v3").string());
    auto source = folly::coro::blockingWait(
        OpenPackedIndexStream(source_input,
                              0,
                              mode == "tantivy" ? 5 : 6,
                              async,
                              proto::common::LoadPriority::HIGH));
    if (mode != "tantivy") {
        ASSERT_EQ(source.Metadata().at(SCALAR_INDEX_ENGINE_VERSION), 6);
        ASSERT_EQ(source.Metadata().at("inverted_engine"), "avocet");
    }
    storage::LoadOptions options;
    options.params =
        Config{{"field_type", DataType::VARCHAR},
               {"nested", false},
               {"field_name", "text"},
               {SCALAR_INDEX_ENGINE_VERSION, mode == "tantivy" ? 5 : 6},
               {"analyzer_params", kStandard},
               {INDEX_NUM_ROWS_KEY, rows}};
    options.enable_mmap = mmap;
    options.mmap_dir_path = (root / "mmap").string();
    auto index = LoaderRegistry::Instance()
                     .Lookup(families::kText)
                     .Load({OpenedIndexSource{std::move(source)},
                            options,
                            TestIndexCacheConfig()});
    auto owner = index->CreateReader(nullptr);
    ASSERT_EQ(owner->Count(), rows);
    const auto load_ms = std::chrono::duration<double, std::milli>(
                             std::chrono::steady_clock::now() - begin_load)
                             .count();
    std::cout << "PHRASE_LOAD "
              << nlohmann::json{{"mode", mode},
                                {"mmap", mmap},
                                {"async", async},
                                {"ms", load_ms},
                                {"calls", source_input->calls.load()},
                                {"bytes", source_input->bytes.load()},
                                {"artifact_bytes",
                                 std::filesystem::file_size(root / "index.v3")}}
                     .dump()
              << std::endl;
    auto& reader = dynamic_cast<ITextMatchReader&>(*owner);
    std::vector<std::pair<std::string, uint32_t>> queries{
        {{"alpha beta", 0},
         {"alpha beta", 1},
         {"alpha beta", 2},
         {"alpha alpha", 0},
         {"alpha alpha", 1},
         {"alpha beta gamma", 0},
         {"alpha beta gamma", 1},
         {"gamma alpha", 0},
         {"gamma alpha", 1},
         {"alpha beta alpha", 0},
         {"alpha beta alpha", 1},
         {"beta alpha alpha", 0},
         {"beta alpha alpha", 1},
         {"alpha alpha alpha", 0},
         {"alpha alpha alpha", 1}}};
    if (const auto* selected = std::getenv("AVOCET_PHRASE_QUERY"))
        queries = {queries.at(std::stoul(selected))};
    std::vector<TargetBitmap> expected;
    expected.reserve(queries.size());
    for (const auto& [query, slop] : queries) {
        std::vector<std::string> terms;
        std::istringstream words(query);
        std::string word;
        while (words >> word) terms.push_back(word);
        TargetBitmap bitmap(rows);
        for (size_t row = 0; row < rows; ++row) {
            if (row % 17 == 0)
                continue;
            std::vector<std::span<const uint32_t>> positions;
            positions.reserve(terms.size());
            for (const auto& term : terms) {
                ASSERT_TRUE(term == "alpha" || term == "beta" ||
                            term == "gamma");
                const size_t index = term == "alpha"  ? 0
                                     : term == "beta" ? 1
                                                      : 2;
                positions.emplace_back(row_positions[row][index]);
            }
            std::vector<uint32_t> chosen(terms.size());
            std::function<bool(size_t, int64_t, int64_t)> visit =
                [&](size_t i, int64_t low, int64_t high) {
                    if (i == terms.size())
                        return high - low <= slop;
                    for (auto pos : positions[i]) {
                        bool distinct = true;
                        for (size_t j = 0; j < i; ++j)
                            if (terms[i] == terms[j] && pos == chosen[j])
                                distinct = false;
                        if (!distinct)
                            continue;
                        chosen[i] = pos;
                        const int64_t adjusted = int64_t(pos) - int64_t(i);
                        const auto next_low = std::min(low, adjusted),
                                   next_high = std::max(high, adjusted);
                        if (i && next_high - next_low > slop)
                            continue;
                        if (visit(i + 1, next_low, next_high))
                            return true;
                    }
                    return false;
                };
            bitmap[row] = visit(0, INT64_MAX, INT64_MIN);
        }
        expected.push_back(std::move(bitmap));
    }
    const auto verify = [&](bool first) {
        for (size_t i = 0; i < queries.size(); ++i) {
            const auto calls = source_input->calls.load(),
                       bytes = source_input->bytes.load();
            const auto begin = std::chrono::steady_clock::now();
            const auto actual =
                reader.PhraseMatchQuery(queries[i].first, queries[i].second);
            const auto elapsed = std::chrono::duration<double, std::milli>(
                                     std::chrono::steady_clock::now() - begin)
                                     .count();
            if (first)
                std::cout
                    << "PHRASE_FIRST "
                    << nlohmann::json{{"query", queries[i].first},
                                      {"slop", queries[i].second},
                                      {"ms", elapsed},
                                      {"calls",
                                       source_input->calls.load() - calls},
                                      {"bytes",
                                       source_input->bytes.load() - bytes}}
                           .dump()
                    << std::endl;
            if (mode == "resident") {
                EXPECT_EQ(source_input->calls.load(), calls);
                EXPECT_EQ(source_input->bytes.load(), bytes);
            }
            ASSERT_EQ(actual.size(), rows);
            ASSERT_TRUE(actual == expected[i])
                << queries[i].first << " slop=" << queries[i].second;
        }
    };
    ASSERT_NO_FATAL_FAILURE(verify(true));
    const auto* count = std::getenv("AVOCET_PHRASE_ITERATIONS");
    const size_t iterations = count ? std::stoul(count) : 10;
    ASSERT_GT(iterations, 0);
    PerfControl perf(std::getenv("AVOCET_PERF_CONTROL"));
    const auto hot_calls = source_input->calls.load(),
               hot_bytes = source_input->bytes.load();
    perf.SetEnabled(true);
    for (size_t i = 0; i < queries.size(); ++i) {
        const auto start = std::chrono::steady_clock::now();
        size_t bits = 0;
        for (size_t n = 0; n < iterations; ++n)
            bits += reader.PhraseMatchQuery(queries[i].first, queries[i].second)
                        .size();
        const auto ms = std::chrono::duration<double, std::milli>(
                            std::chrono::steady_clock::now() - start)
                            .count();
        ASSERT_EQ(bits, iterations * rows);
        std::cout << "PHRASE_BENCH "
                  << nlohmann::json{{"mode", mode},
                                    {"query", queries[i].first},
                                    {"slop", queries[i].second},
                                    {"rows", rows},
                                    {"iterations", iterations},
                                    {"ms", ms},
                                    {"hits", expected[i].count()}}
                         .dump()
                  << std::endl;
    }
    perf.SetEnabled(false);
    EXPECT_EQ(source_input->calls.load(), hot_calls);
    EXPECT_EQ(source_input->bytes.load(), hot_bytes);
    ASSERT_NO_FATAL_FAILURE(verify(false));
}
}  // namespace
}  // namespace milvus::index::test
