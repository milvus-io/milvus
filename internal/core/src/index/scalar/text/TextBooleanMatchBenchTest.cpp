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
#include <array>
#include <chrono>
#include <cstdio>
#include <fstream>
#include <functional>
#include <future>
#include <map>
#include <memory>
#include <numeric>
#include <optional>
#include <random>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "index/scalar/text/TextBooleanMatchTestUtil.h"
#include "tantivy-wrapper.h"

// Micro-benchmark for one boolean text match against today's one leaf per word.
// Skipped unless the gtest filter names the suite:
//   --gtest_filter='TextBooleanMatchBench*'
namespace milvus::index {
namespace {

using namespace boolean_text_test;

constexpr size_t kRows = 880000;
constexpr int kWarmup = 5;
constexpr int kIterations = 50;

struct Mix {
    const char* name;
    // Share of rows holding one complete phrase.
    double phrase_ratio;
    // Target share of rows holding each word.
    std::map<std::string, double> density;
};

const std::array<Mix, 3>&
Mixes() {
    static const std::array<Mix, 3> mixes{Mix{"dense",
                                              0.015,
                                              {{"classic", 0.012},
                                               {"mens", 0.03},
                                               {"shirt", 0.019},
                                               {"pocket", 0.02},
                                               {"coat", 0.01},
                                               {"wool", 0.015},
                                               {"linen", 0.02},
                                               {"fleece", 0.04},
                                               {"stretch", 0.025},
                                               {"polo", 0.03},
                                               {"aqua", 0.012},
                                               {"navy", 0.05},
                                               {"denim", 0.01}}},
                                          Mix{"mixed",
                                              0.003,
                                              {{"classic", 0.012},
                                               {"mens", 0.03},
                                               {"shirt", 0.019},
                                               {"pocket", 0.02},
                                               {"coat", 0.0003},
                                               {"wool", 0.0005},
                                               {"linen", 0.02},
                                               {"fleece", 0.04},
                                               {"stretch", 0.0008},
                                               {"polo", 0.001},
                                               {"aqua", 0.0003},
                                               {"navy", 0.05},
                                               {"denim", 0.0004}}},
                                          Mix{"rare",
                                              0.0001,
                                              {{"classic", 0.0002},
                                               {"mens", 0.0004},
                                               {"shirt", 0.0005},
                                               {"pocket", 0.0003},
                                               {"coat", 0.0001},
                                               {"wool", 0.0001},
                                               {"linen", 0.0002},
                                               {"fleece", 0.0003},
                                               {"stretch", 0.0002},
                                               {"polo", 0.0002},
                                               {"aqua", 0.0001},
                                               {"navy", 0.0005},
                                               {"denim", 0.0001}}}};
    return mixes;
}

Rows
Titles(const Mix& mix, double null_ratio) {
    std::mt19937 rng(42);
    std::uniform_real_distribution<double> uniform(0, 1);
    const auto& phrases = TitlePhrases();

    // Zipf(s = 1) filler vocabulary, sampled by inverting its CDF.
    std::vector<double> cdf(20000);
    double total = 0;
    for (size_t i = 0; i < cdf.size(); ++i) {
        cdf[i] = total += 1.0 / static_cast<double>(i + 1);
    }

    // Phrases already contribute to a word's density; add only the remainder.
    std::vector<std::pair<std::string, double>> extra;
    for (const auto& [word, density] : mix.density) {
        const auto holders =
            std::count_if(phrases.begin(), phrases.end(), [&](const auto& p) {
                return std::find(p.begin(), p.end(), word) != p.end();
            });
        const auto from_phrases = mix.phrase_ratio *
                                  static_cast<double>(holders) /
                                  static_cast<double>(phrases.size());
        extra.emplace_back(word, std::max(0.0, density - from_phrases));
    }

    Rows rows;
    rows.texts.reserve(kRows);
    for (size_t row = 0; row < kRows; ++row) {
        if (uniform(rng) < null_ratio) {
            rows.AddNull();
            continue;
        }
        std::string text;
        for (size_t n = 2 + rng() % 5; n > 0; --n) {
            const auto it = std::lower_bound(
                cdf.begin(), cdf.end() - 1, uniform(rng) * total);
            text += "f" + std::to_string(it - cdf.begin()) + " ";
        }
        if (uniform(rng) < mix.phrase_ratio) {
            for (const auto& word : phrases[rng() % phrases.size()]) {
                text += word + " ";
            }
        }
        for (const auto& [word, probability] : extra) {
            if (uniform(rng) < probability) {
                text += word + " ";
            }
        }
        rows.Add(std::move(text));
    }
    return rows;
}

// Today's one leaf per word, with two of its costs made replaceable: how a
// word is fetched, and whether a repeated word is fetched again or copied.
using Fetch = std::function<TargetBitmap(const std::string&)>;
using Fetched = std::map<std::string, TargetBitmap>;

class WordLeaf final : public exec::Expr {
 public:
    WordLeaf(const TextIndexReader& reader,
             std::string word,
             Fetch fetch,
             std::shared_ptr<Fetched> fetched)
        : Expr(DataType::BOOL, {}, "WordLeaf", nullptr),
          reader_(reader),
          word_(std::move(word)),
          fetch_(std::move(fetch)),
          fetched_(std::move(fetched)) {
    }

    void
    Eval(exec::EvalCtx&, VectorPtr& result) override {
        result = std::make_shared<ColumnVector>(Hits(), reader_.IsNotNull());
    }

    void
    MoveCursor() override {
    }

    std::string
    ToString() const override {
        return word_;
    }

    std::optional<milvus::expr::ColumnInfo>
    GetColumnInfo() const override {
        return std::nullopt;
    }

 private:
    TargetBitmap
    Hits() const {
        if (fetched_ == nullptr) {
            return fetch_(word_);
        }
        auto it = fetched_->find(word_);
        if (it == fetched_->end()) {
            it = fetched_->emplace(word_, fetch_(word_)).first;
        }
        return it->second.clone();
    }

    const TextIndexReader& reader_;
    const std::string word_;
    const Fetch fetch_;
    // Null when every leaf fetches for itself.
    const std::shared_ptr<Fetched> fetched_;
};

ColumnVectorPtr
EvalWords(const TextIndexReader& reader, const Fetch& fetch, bool reuse) {
    auto fetched = reuse ? std::make_shared<Fetched>() : nullptr;
    std::vector<exec::ExprPtr> groups;
    for (const auto& phrase : TitlePhrases()) {
        std::vector<exec::ExprPtr> words;
        for (const auto& word : phrase) {
            words.push_back(
                std::make_shared<WordLeaf>(reader, word, fetch, fetched));
        }
        groups.push_back(words.size() == 1
                             ? words[0]
                             : std::make_shared<exec::PhyConjunctFilterExpr>(
                                   std::move(words), true, nullptr));
    }
    exec::ExprPtr root = std::make_shared<exec::PhyConjunctFilterExpr>(
        std::move(groups), false, nullptr);
    root->MarkNullRejecting();
    return Run(root, reader.Count());
}

// One leaf per phrase, minimum_should_match = number of words.
ColumnVectorPtr
EvalMinimumShouldMatch(const TextIndexReader& reader) {
    std::vector<exec::ExprPtr> groups;
    for (const auto& phrase : TitlePhrases()) {
        std::string query;
        for (const auto& word : phrase) {
            query += word + " ";
        }
        groups.push_back(std::make_shared<LeafExpr>(
            reader, query, static_cast<uint32_t>(phrase.size()), true));
    }
    exec::ExprPtr root = std::make_shared<exec::PhyConjunctFilterExpr>(
        std::move(groups), false, nullptr);
    root->MarkNullRejecting();
    return Run(root, reader.Count());
}

size_t
CountTrue(const ColumnVector& column) {
    size_t count = 0;
    const auto rows = static_cast<size_t>(column.size());
    for (size_t i = 0; i < (rows + 63) / 64; ++i) {
        auto word = column.BitmapWords()[i] & column.ValidityWord(i);
        if (i == rows / 64) {
            word &= (uint64_t{1} << (rows % 64)) - 1;
        }
        count += static_cast<size_t>(__builtin_popcountll(word));
    }
    return count;
}

struct Variant {
    std::string name;
    double ratio;
    std::function<ColumnVectorPtr()> run;
    std::vector<double> micros{};
};

std::vector<Variant>
Variants(const OpenedText& text) {
    const auto* reader = text.reader;
    static const auto filter = TitleFilter();
    static const auto query = ToQuery(filter);
    const Fetch match = [=](const std::string& word) {
        return reader->MatchQuery(word, 1);
    };
    // A one-word boolean query is a plain fetch that decodes whole blocks.
    const Fetch block_decode = [storage =
                                    text.storage](const std::string& word) {
        TargetBitmap hits(static_cast<size_t>(storage->count_));
        storage->engine_->boolean_match_query(
            word, 0, false, hits.data(), hits.size());
        return hits;
    };
    std::vector<Variant> variants{
        {"a_today", 0, [=] { return EvalMultiLeaf(*reader, filter, true); }},
        {"a_no_null",
         0,
         [=] { return EvalMultiLeaf(*reader, filter, true, false); }},
        {"a2_dedup", 0, [=] { return EvalWords(*reader, match, true); }},
        {"a3_block",
         0,
         [=] { return EvalWords(*reader, block_decode, false); }},
        {"a4_both", 0, [=] { return EvalWords(*reader, block_decode, true); }},
        {"msm", 0, [=] { return EvalMinimumShouldMatch(*reader); }},
        {"b_tantivy", 0, [=] {
             return std::make_shared<ColumnVector>(
                 reader->BooleanMatchQueryNaive(query), reader->IsNotNull());
         }}};
    const auto boolean = [&](std::string name, double ratio, bool reuse) {
        variants.push_back(
            {std::move(name), ratio, [=] {
                 return std::make_shared<ColumnVector>(
                     reader->BooleanMatchQuery(query, ratio, reuse),
                     reader->IsNotNull());
             }});
    };
    constexpr double kRatio = TextIndexReader::kDefaultSparseRatio;
    boolean("c_bitmap", 0, false);
    boolean("c_reuse", 0, true);
    boolean("c_density", kRatio, false);
    boolean("c_full", kRatio, true);
    variants.push_back(
        {"c_no_null", kRatio, [reader, storage = text.storage] {
             TargetBitmap hits(static_cast<size_t>(reader->Count()));
             storage->engine_->boolean_match_query(
                 query, kRatio, true, hits.data(), hits.size());
             return std::make_shared<ColumnVector>(
                 std::move(hits), BitmapValidity{ValidityKind::AllValid});
         }});
    for (const int divisor : {1024, 512, 256, 64, 32}) {
        boolean("c_sweep", 1.0 / divisor, true);
    }
    return variants;
}

void
PrintEnvironment() {
    std::string line;
    std::string model = "unknown";
    std::ifstream cpuinfo("/proc/cpuinfo");
    while (std::getline(cpuinfo, line)) {
        if (line.rfind("model name", 0) == 0) {
            model = line.substr(line.find(':') + 2);
            break;
        }
    }
#ifdef NDEBUG
    constexpr int ndebug = 1;
#else
    constexpr int ndebug = 0;
#endif
    std::printf("ENV,cpu=%s,cores=%u,ndebug=%d\n",
                model.c_str(),
                std::thread::hardware_concurrency(),
                ndebug);
}

TEST(TextBooleanMatchBench, Run) {
    if (::testing::FLAGS_gtest_filter.find("TextBooleanMatchBench") ==
        std::string::npos) {
        GTEST_SKIP() << "benchmark; name the suite in --gtest_filter to run it";
    }
    PrintEnvironment();
    for (const auto& mix : Mixes()) {
        // Building dominates the run time, so build in parallel. Nothing else
        // runs once timing starts.
        constexpr std::array kNullRatios{0.0, 0.1, 0.5};
        std::vector<std::future<OpenedText>> building;
        for (const double null_ratio : kNullRatios) {
            building.push_back(
                std::async(std::launch::async, [&mix, null_ratio] {
                    return BuildSealed(Titles(mix, null_ratio));
                }));
        }
        std::vector<OpenedText> built;
        for (auto& future : building) {
            built.push_back(future.get());
        }
        for (size_t n = 0; n < built.size(); ++n) {
            const auto& text = built[n];
            const double null_ratio = kNullRatios[n];
            const auto rows = static_cast<double>(text.reader->Count());
            for (const auto& [word, target] : mix.density) {
                std::printf("DENSITY,%s,%.1f,%s,%.6f\n",
                            mix.name,
                            null_ratio,
                            word.c_str(),
                            text.reader->MatchQuery(word, 1).count() / rows);
            }
            auto variants = Variants(text);
            const auto hits = CountTrue(*variants[0].run());
            EXPECT_GT(hits, 0);
            for (const auto& variant : variants) {
                ASSERT_EQ(CountTrue(*variant.run()), hits) << variant.name;
            }
            // Interleaving spreads machine noise evenly. A fresh order each
            // round keeps a variant from always following the same neighbour.
            std::mt19937 order_rng(42);
            std::vector<size_t> order(variants.size());
            std::iota(order.begin(), order.end(), 0);
            for (int i = 0; i < kWarmup + kIterations; ++i) {
                std::shuffle(order.begin(), order.end(), order_rng);
                for (const auto index : order) {
                    auto& variant = variants[index];
                    const auto start = std::chrono::steady_clock::now();
                    const auto result = variant.run();
                    const std::chrono::duration<double, std::micro> elapsed =
                        std::chrono::steady_clock::now() - start;
                    ASSERT_NE(result, nullptr);
                    if (i >= kWarmup) {
                        variant.micros.push_back(elapsed.count());
                    }
                }
            }
            for (auto& variant : variants) {
                auto& micros = variant.micros;
                std::sort(micros.begin(), micros.end());
                std::printf("BENCH,%s,%.1f,%s,%.6f,%.1f,%.1f,%.1f,%zu\n",
                            mix.name,
                            null_ratio,
                            variant.name.c_str(),
                            variant.ratio,
                            micros[micros.size() / 2],
                            micros[micros.size() * 95 / 100],
                            micros.front(),
                            hits);
            }
            std::fflush(stdout);
        }
    }
}

}  // namespace
}  // namespace milvus::index
