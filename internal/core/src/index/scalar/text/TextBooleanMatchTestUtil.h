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

#pragma once

#include <algorithm>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <gtest/gtest.h>
#include <utility>
#include <vector>

#include "common/Types.h"
#include "common/Vector.h"
#include "exec/QueryContext.h"
#include "exec/expression/ConjunctExpr.h"
#include "exec/expression/EvalCtx.h"
#include "exec/expression/LogicalUnaryExpr.h"
#include "expr/ITypeExpr.h"
#include "index/Meta.h"
#include "index/growing/TantivyGrowingTextIndex.h"
#include "index/scalar/text/TextIndexArtifact.h"
#include "index/scalar/text/TextIndexBuilder.h"
#include "index/scalar/text/TextIndexReader.h"

// Shared by the boolean text-match correctness test and micro-benchmark.
namespace milvus::index::boolean_text_test {

struct Node {
    enum class Kind { Term, And, Or, Not };
    Kind kind;
    std::string term;
    std::vector<Node> children;
};

inline Node
T(std::string term) {
    return {Node::Kind::Term, std::move(term), {}};
}
inline Node
And(std::vector<Node> children) {
    return {Node::Kind::And, {}, std::move(children)};
}
inline Node
Or(std::vector<Node> children) {
    return {Node::Kind::Or, {}, std::move(children)};
}
inline Node
Not(Node child) {
    return {Node::Kind::Not, {}, {std::move(child)}};
}

inline std::string
ToQuery(const Node& node) {
    switch (node.kind) {
        case Node::Kind::Term:
            return node.term;
        case Node::Kind::Not:
            return "(NOT " + ToQuery(node.children[0]) + ")";
        default:
            break;
    }
    const std::string op = node.kind == Node::Kind::And ? " AND " : " OR ";
    std::string out = "(";
    for (size_t i = 0; i < node.children.size(); ++i) {
        out += (i == 0 ? "" : op) + ToQuery(node.children[i]);
    }
    return out + ")";
}

struct Rows {
    std::vector<std::string> texts;
    std::vector<bool> valid;

    void
    Add(std::string text) {
        texts.push_back(std::move(text));
        valid.push_back(true);
    }
    void
    AddNull() {
        texts.emplace_back();
        valid.push_back(false);
    }
};

// Keeps whatever owns the reader alive.
struct OpenedText {
    std::shared_ptr<const TextIndexStorage> storage;
    std::shared_ptr<const TextIndex> index;
    IIndexReaderBasePtr owned;
    std::unique_ptr<TantivyGrowingTextIndex> growing;
    GrowingIndexSnapshotPin pin;
    const TextIndexReader* reader{nullptr};
};

inline OpenedText
BuildSealed(const Rows& rows,
            const std::string& analyzer_params = R"({"tokenizer":"standard"})",
            uint32_t version = TANTIVY_INDEX_LATEST_VERSION) {
    TextIndexBuildParams params;
    params.field_name = "text";
    params.unique_id = "boolean_text_test";
    params.analyzer_params = analyzer_params;
    params.tantivy_index_version = version;
    if (version == TANTIVY_INDEX_MINIMUM_VERSION) {
        params.local_dir = ::testing::TempDir();  // V5 is disk-only.
    }
    TextIndexBuilder builder(std::move(params));
    for (size_t i = 0; i < rows.texts.size(); ++i) {
        if (rows.valid[i]) {
            const std::string_view value = rows.texts[i];
            builder.AddBatch({std::span(&value, 1), {}});
        } else {
            builder.AddNullDocuments(1);
        }
    }
    auto artifact = std::move(builder).Finish(rows.texts.size());
    OpenedText opened;
    opened.storage = std::move(*artifact).IntoStorage();
    opened.index = std::make_shared<TextIndex>(opened.storage);
    opened.owned = opened.index->CreateReader(nullptr);
    opened.reader = dynamic_cast<const TextIndexReader*>(opened.owned.get());
    return opened;
}

// Every batch is committed on its own, which leaves several tantivy segments.
inline OpenedText
BuildGrowing(const Rows& rows, size_t batch_size) {
    OpenedText opened;
    opened.growing = std::make_unique<TantivyGrowingTextIndex>(
        "boolean_text_test",
        "milvus_tokenizer",
        R"({"tokenizer":"standard"})",
        DataType::VARCHAR,
        /*commit_interval_in_ms=*/1000000);
    for (size_t begin = 0; begin < rows.texts.size(); begin += batch_size) {
        const auto n = std::min(batch_size, rows.texts.size() - begin);
        std::vector<std::string_view> values(n);
        auto valid = std::make_unique<bool[]>(n);
        for (size_t i = 0; i < n; ++i) {
            values[i] = rows.texts[begin + i];
            valid[i] = rows.valid[begin + i];
        }
        opened.growing->Append(static_cast<int64_t>(begin),
                               TextBatch{n, values.data(), valid.get()});
        opened.growing->Flush();
    }
    opened.pin = opened.growing->PinSnapshot();
    opened.reader = dynamic_cast<const TextIndexReader*>(&opened.pin.Reader());
    return opened;
}

// A text_match leaf as PhyUnaryRangeFilterExpr::ExecTextMatch computes it with
// the expression cache off: one MatchQuery, one IsNotNull, no candidate mask.
class LeafExpr final : public exec::Expr {
 public:
    LeafExpr(const TextIndexReader& reader,
             std::string query,
             uint32_t min_should_match,
             bool with_validity)
        : Expr(DataType::BOOL, {}, "BooleanTextLeaf", nullptr),
          reader_(reader),
          query_(std::move(query)),
          min_should_match_(min_should_match),
          with_validity_(with_validity) {
    }

    void
    Eval(exec::EvalCtx&, VectorPtr& result) override {
        auto hits = reader_.MatchQuery(query_, min_should_match_);
        if (with_validity_) {
            result = std::make_shared<ColumnVector>(std::move(hits),
                                                    reader_.IsNotNull());
        } else {
            result = std::make_shared<ColumnVector>(
                std::move(hits), BitmapValidity{ValidityKind::AllValid});
        }
    }

    void
    MoveCursor() override {
    }

    std::string
    ToString() const override {
        return query_;
    }

    std::optional<milvus::expr::ColumnInfo>
    GetColumnInfo() const override {
        return std::nullopt;
    }

 private:
    const TextIndexReader& reader_;
    const std::string query_;
    const uint32_t min_should_match_;
    const bool with_validity_;
};

inline exec::ExprPtr
MakeNot(exec::ExprPtr input) {
    return std::make_shared<exec::PhyLogicalUnaryExpr>(
        std::vector<exec::ExprPtr>{std::move(input)},
        std::make_shared<expr::LogicalUnaryExpr>(
            expr::LogicalUnaryExpr::OpType::LogicalNot,
            std::make_shared<expr::AlwaysTrueExpr>()),
        "NOT",
        nullptr);
}

inline exec::ExprPtr
Compile(const TextIndexReader& reader, const Node& node, bool with_validity) {
    if (node.kind == Node::Kind::Term) {
        return std::make_shared<LeafExpr>(reader, node.term, 1, with_validity);
    }
    std::vector<exec::ExprPtr> inputs;
    for (const auto& child : node.children) {
        inputs.push_back(Compile(reader, child, with_validity));
    }
    if (node.kind == Node::Kind::Not) {
        return MakeNot(std::move(inputs[0]));
    }
    return std::make_shared<exec::PhyConjunctFilterExpr>(
        std::move(inputs), node.kind == Node::Kind::And, nullptr);
}

inline ColumnVectorPtr
Run(const exec::ExprPtr& root, int64_t rows) {
    exec::QueryContext query_context("boolean_text_test", nullptr, rows, 0);
    exec::ExecContext exec_context(&query_context);
    exec::EvalCtx eval_context(&exec_context);
    VectorPtr result;
    root->Eval(eval_context, result);
    return std::dynamic_pointer_cast<ColumnVector>(result);
}

// Today's plan: one text_match leaf per word under the engine's own AND, OR
// and NOT. A filter root marks the tree null-rejecting; a projection does not.
inline ColumnVectorPtr
EvalMultiLeaf(const TextIndexReader& reader,
              const Node& node,
              bool null_rejecting = false,
              bool with_validity = true) {
    auto root = Compile(reader, node, with_validity);
    if (null_rejecting) {
        root->MarkNullRejecting();
    }
    return Run(root, reader.Count());
}

// 12 product title phrases: 31 words, 13 distinct.
inline const std::vector<std::vector<std::string>>&
TitlePhrases() {
    static const std::vector<std::vector<std::string>> phrases{
        {"classic", "mens", "shirt", "pocket"},
        {"coat"},
        {"wool", "mens", "shirt"},
        {"linen", "mens", "shirt"},
        {"fleece", "mens", "shirt"},
        {"classic", "mens", "pocket"},
        {"classic", "stretch", "pocket"},
        {"shirt", "polo"},
        {"shirt", "aqua"},
        {"mens", "shirt", "navy"},
        {"linen", "shirt"},
        {"denim", "shirt"}};
    return phrases;
}

inline Node
TitleFilter() {
    std::vector<Node> groups;
    for (const auto& phrase : TitlePhrases()) {
        std::vector<Node> words;
        for (const auto& word : phrase) {
            words.push_back(T(word));
        }
        groups.push_back(words.size() == 1 ? words[0] : And(words));
    }
    return Or(std::move(groups));
}

}  // namespace milvus::index::boolean_text_test
