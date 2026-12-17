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
#include <arrow/api.h>

#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "common/RegexQuery.h"
#include "index/contracts/query/IConditionTreeReader.h"
#include "index/contracts/query/INullReader.h"
#include "index/contracts/query/IPatternMatchReader.h"
#include "indexbuilder/test_utils/SourceBuildTestUtils.h"
#include "milvus-storage/column_groups.h"
#include "milvus-storage/common/config.h"
#include "milvus-storage/common/constants.h"
#include "milvus-storage/lob_column/lob_column_manager.h"
#include "milvus-storage/lob_column/lob_column_writer.h"
#include "milvus-storage/lob_column/lob_reference.h"
#include "milvus-storage/properties.h"
#include "milvus-storage/transaction/transaction.h"
#include "milvus-storage/writer.h"
#include "storage/loon_ffi/util.h"

namespace milvus::indexbuilder::test {
namespace {

using TextRows = std::vector<std::optional<std::string>>;

class FmIndexTextBuildSessionTest : public SourceBuildTest {
 protected:
    PreparedBuild
    PrepareText(size_t rows) const {
        return Prepare(
            DataType::TEXT,
            DataType::NONE,
            true,
            index::FMINDEX_INDEX_TYPE,
            rows,
            1,
            {{index::FM_SA_SAMPLE_RATE, 8}, {index::FM_BLOCK_BYTES, 64}},
            3);
    }

    void
    EncodeText(const PreparedBuild& prepared,
               const TextRows& rows,
               std::shared_ptr<arrow::Array>& values) const {
        namespace lob = milvus_storage::lob_column;
        const auto& fs = prepared.file_manager_context.fs;
        lob::LobColumnConfig config;
        config.field_id = 100;
        config.data_type = lob::LobDataType::kText;
        config.lob_base_path = directory_->Path() + "/source/1/2/lobs/100";
        config.inline_threshold = 64 * 1024;
        config.flush_threshold_bytes = 64 * 1024;
        config.max_lob_file_bytes = 256 * 1024;
        config.properties = prepared.file_manager_context.loon_ffi_properties;
        auto manager_result = lob::LobColumnManager::Create(fs, config);
        ASSERT_TRUE(manager_result.ok()) << manager_result.status();
        auto manager = std::move(manager_result).ValueOrDie();
        auto writer_result = manager->CreateWriter();
        ASSERT_TRUE(writer_result.ok()) << writer_result.status();
        auto lob_writer = std::move(writer_result).ValueOrDie();

        arrow::BinaryBuilder cells;
        size_t external_rows = 0;
        for (const auto& text : rows) {
            if (!text) {
                ASSERT_TRUE(cells.AppendNull().ok());
                continue;
            }
            auto encoded = lob_writer->WriteText(*text);
            ASSERT_TRUE(encoded.ok()) << encoded.status();
            const auto& ref = encoded.ValueOrDie();
            ASSERT_FALSE(ref.empty());
            if (text->size() >= config.inline_threshold) {
                ASSERT_TRUE(lob::IsLOBReference(ref.data()));
                ASSERT_EQ(ref.size(), lob::LOB_REFERENCE_SIZE);
                ++external_rows;
            } else {
                ASSERT_TRUE(lob::IsInlineData(ref.data()));
            }
            ASSERT_TRUE(cells.Append(ref.data(), ref.size()).ok());
        }
        auto closed_lobs = lob_writer->Close();
        ASSERT_TRUE(closed_lobs.ok()) << closed_lobs.status();
        if (external_rows != 0) {
            ASSERT_FALSE(closed_lobs.ValueOrDie().empty());
        }
        auto array_result = cells.Finish();
        ASSERT_TRUE(array_result.ok()) << array_result.status();
        values = std::move(array_result).ValueOrDie();
    }

    void
    WriteManifest(PreparedBuild& prepared,
                  const TextRows& rows,
                  bool missing_text = false) const {
        const auto base = directory_->Path() + "/source/1/2/3";
        const auto& fs = prepared.file_manager_context.fs;
        // Prepare() starts with a V1 binlog source, so it has no manifest
        // properties. Supply the local manifest transport explicitly here.
        milvus_storage::api::Properties properties;
        milvus_storage::api::SetValue(
            properties, PROPERTY_FS_STORAGE_TYPE, LOON_FS_TYPE_LOCAL);
        milvus_storage::api::SetValue(
            properties, PROPERTY_FS_ROOT_PATH, kLoonLocalFSRootPath);
        ASSERT_FALSE(
            milvus_storage::api::SetValue(
                properties, PROPERTY_READER_RECORD_BATCH_MAX_ROWS, "1024")
                .has_value());
        prepared.file_manager_context.loon_ffi_properties =
            std::make_shared<milvus_storage::api::Properties>(properties);
        std::shared_ptr<arrow::Array> values;
        const std::string field = missing_text ? "101" : "100";
        if (missing_text) {
            arrow::Int64Builder other;
            for (size_t i = 0; i < rows.size(); ++i) {
                ASSERT_TRUE(other.Append(i).ok());
            }
            ASSERT_TRUE(other.Finish(&values).ok());
        } else {
            ASSERT_NO_FATAL_FAILURE(EncodeText(prepared, rows, values));
        }
        auto schema = arrow::schema(
            {arrow::field(field,
                          values->type(),
                          true,
                          arrow::key_value_metadata(
                              {milvus_storage::ARROW_FIELD_ID_KEY}, {field}))});
        milvus_storage::api::SetValue(properties,
                                      PROPERTY_WRITER_POLICY,
                                      LOON_COLUMN_GROUP_POLICY_SCHEMA_BASED);
        milvus_storage::api::SetValue(
            properties, PROPERTY_WRITER_SCHEMA_BASE_PATTERNS, field.c_str());
        auto writer_properties =
            std::make_shared<const milvus_storage::api::Properties>(properties);
        auto policy =
            milvus_storage::api::ColumnGroupPolicy::create_column_group_policy(
                writer_properties, schema);
        ASSERT_TRUE(policy.ok()) << policy.status();
        auto writer = milvus_storage::api::Writer::create(
            base, schema, std::move(policy).ValueOrDie(), writer_properties);
        for (int64_t start = 0; start < values->length(); start += 513) {
            auto slice = values->Slice(start, 513);
            auto status = writer->write(
                arrow::RecordBatch::Make(schema, slice->length(), {slice}));
            ASSERT_TRUE(status.ok()) << status;
        }
        auto groups = writer->close();
        ASSERT_TRUE(groups.ok()) << groups.status();
        auto transaction =
            milvus_storage::api::transaction::Transaction::Open(fs, base);
        ASSERT_TRUE(transaction.ok()) << transaction.status();
        auto txn = std::move(transaction).ValueOrDie();
        txn->AppendFiles(*groups.ValueOrDie());
        auto committed = txn->Commit();
        ASSERT_TRUE(committed.ok()) << committed.status();
        prepared.request.source = ManifestBuildSource{Config{
            {"base_path", base},
            {"ver", committed.ValueOrDie()}}.dump()};
    }

    void
    CheckPublished(const PreparedBuild& prepared,
                   const TextRows& rows,
                   const std::vector<std::string>& literals) const {
        using index::PatternOp;
        ASSERT_EQ(prepared.request.family, index::families::kFmIndex);
        ASSERT_EQ(prepared.request.value_type, DataType::TEXT);
        ASSERT_EQ(prepared.request.output.generation, storage::Generation::V3);
        const auto stats = Publish(prepared);
        ASSERT_FALSE(stats.Files().empty());
        for (bool mmap : {false, true}) {
            SCOPED_TRACE(mmap);
            auto reader = Open(prepared, stats, mmap);
            ASSERT_NE(reader, nullptr);
            ASSERT_EQ(reader->ValueType(), DataType::TEXT);
            ASSERT_EQ(reader->CoordDomain(), index::Domain::Row);
            ASSERT_EQ(reader->Count(), rows.size());
            EXPECT_TRUE(reader->Caps().pattern_match);
            EXPECT_TRUE(reader->Caps().condition_tree_candidates);
            EXPECT_FALSE(reader->Caps().value_lookup);
            auto* nulls = dynamic_cast<const index::INullReader*>(reader.get());
            ASSERT_NE(nulls, nullptr);
            const auto is_null = nulls->IsNull();
            const auto is_not_null = nulls->IsNotNull();
            ASSERT_EQ(is_null.size(), rows.size());
            ASSERT_EQ(is_not_null.size(), rows.size());
            for (size_t i = 0; i < rows.size(); ++i) {
                EXPECT_EQ(is_null[i], !rows[i].has_value()) << i;
                EXPECT_EQ(is_not_null[i], rows[i].has_value()) << i;
            }
            auto* patterns =
                dynamic_cast<const index::IPatternMatchReader*>(reader.get());
            ASSERT_NE(patterns, nullptr);
            for (auto op : {PatternOp::PrefixMatch,
                            PatternOp::PostfixMatch,
                            PatternOp::InnerMatch}) {
                SCOPED_TRACE(static_cast<int>(op));
                for (const auto& literal : literals) {
                    SCOPED_TRACE(::testing::PrintToString(literal));
                    const auto hits = patterns->PatternMatch(literal, op);
                    ASSERT_EQ(hits.size(), rows.size());
                    for (size_t i = 0; i < rows.size(); ++i) {
                        bool expected = false;
                        if (rows[i]) {
                            const std::string_view value = *rows[i];
                            if (op == PatternOp::PrefixMatch) {
                                expected = value.starts_with(literal);
                            } else if (op == PatternOp::PostfixMatch) {
                                expected = value.ends_with(literal);
                            } else {
                                expected = value.find(literal) != value.npos;
                            }
                        }
                        EXPECT_EQ(hits[i], expected) << i;
                    }
                }
            }
            for (auto op : {PatternOp::Match, PatternOp::RegexMatch}) {
                SCOPED_TRACE(static_cast<int>(op));
                const auto hits = patterns->PatternMatch(
                    op == PatternOp::Match ? "%middle80%" : "middle80|tail300",
                    op);
                ASSERT_EQ(hits.size(), rows.size());
                for (size_t i = 0; i < rows.size(); ++i) {
                    if (!rows[i]) {
                        EXPECT_FALSE(hits[i]) << i;
                    } else if (rows[i]->find("middle80") != std::string::npos ||
                               (op == PatternOp::RegexMatch &&
                                rows[i]->find("tail300") !=
                                    std::string::npos)) {
                        EXPECT_TRUE(hits[i]) << i;
                    }
                }
            }
            auto* cond_reader =
                dynamic_cast<const index::IConditionTreeReader*>(reader.get());
            ASSERT_NE(cond_reader, nullptr);
            const RegexLiteralCondition absent_cond{
                RegexLiteralCondition::Op::Literal, "absent", {}};
            EXPECT_TRUE(cond_reader->CanHandleConditionTree(absent_cond));
            TargetBitmap absent_hits(rows.size(), true);
            cond_reader->ConditionTreeCandidates(absent_cond, absent_hits);
            EXPECT_TRUE(absent_hits.none());
            const auto lob_or =
                RegexLiteralCondition::Combine(RegexLiteralCondition::Op::Or,
                                               RegexLiteralCondition::Literal("middle80"),
                                               RegexLiteralCondition::Literal("tail300"));
            EXPECT_TRUE(cond_reader->CanHandleConditionTree(lob_or));
            TargetBitmap cond_hits(rows.size(), true);
            cond_reader->ConditionTreeCandidates(lob_or, cond_hits);
            ASSERT_EQ(cond_hits.size(), rows.size());
            for (size_t i = 0; i < rows.size(); ++i) {
                const bool expected =
                    rows[i].has_value() &&
                    (rows[i]->find("middle80") != std::string::npos ||
                     rows[i]->find("tail300") != std::string::npos);
                EXPECT_EQ(cond_hits[i], expected) << i;
            }
        }
    }
};

TEST_F(FmIndexTextBuildSessionTest, PackedManifestLobRoundTrip) {
    TextRows rows(1030, "repeated ordinary text");
    rows[0] = std::nullopt;
    rows[1] = "";
    rows[2] = std::string(64 * 1024 - 7, 'i') + "inline";
    rows[3] = std::string(80 * 1024, 'x');
    rows[3]->replace(0, 6, "head80");
    rows[3]->replace(40 * 1024, 8, "middle80");
    rows[3]->replace(rows[3]->size() - 6, 6, "tail80");
    rows[4] = "MixedCase 中文字符\nnextline";
    rows[5] = std::string("before\0after", 12);
    rows[6] = rows[4];
    rows[1023] = std::nullopt;
    rows[1024] = "secondbatchmarker";
    rows[1025] = std::string(300 * 1024, 'y');
    rows[1025]->replace(0, 7, "head300");
    rows[1025]->replace(150 * 1024, 9, "middle300");
    rows[1025]->replace(rows[1025]->size() - 7, 7, "tail300");
    rows.back() = std::nullopt;
    auto prepared = PrepareText(rows.size());
    ASSERT_NO_FATAL_FAILURE(WriteManifest(prepared, rows));
    size_t batches = 0;
    size_t count = 0;
    const auto outcome = storage::VisitTextFieldDataFromManifest(
        std::get<ManifestBuildSource>(prepared.request.source).manifest_path,
        prepared.file_manager_context.loon_ffi_properties,
        prepared.file_manager_context.fieldDataMeta,
        [&](FieldDataPtr batch) {
            ++batches;
            count += batch->get_num_rows();
            return storage::VisitControl::Continue;
        });
    ASSERT_EQ(outcome, storage::VisitOutcome::Exhausted);
    ASSERT_EQ(count, rows.size());
    ASSERT_GT(batches, 1);
    CheckPublished(prepared,
                   rows,
                   {"",
                    "head80",
                    "middle80",
                    "tail80",
                    "head300",
                    "middle300",
                    "tail300",
                    "inline",
                    "MixedCase",
                    "mixedcase",
                    "中文字符",
                    "符\nne",
                    std::string("re\0af", 5),
                    "secondbatchmarker",
                    "repeated",
                    "absent"});
}

TEST_F(FmIndexTextBuildSessionTest, AllNullManifestRetainsRowDomain) {
    const TextRows rows(1030, std::nullopt);
    auto prepared = PrepareText(rows.size());
    ASSERT_NO_FATAL_FAILURE(WriteManifest(prepared, rows));
    CheckPublished(prepared, rows, {"", "absent"});
}

TEST_F(FmIndexTextBuildSessionTest, EmptyTextSourceRoundTrip) {
    auto prepared = PrepareText(0);
    prepared.request.source = V1BinlogBuildSource{};
    CheckPublished(prepared, {}, {"", "absent"});
}

TEST_F(FmIndexTextBuildSessionTest, MissingNullableColumnPadsNulls) {
    const TextRows rows(1030, std::nullopt);
    auto prepared = PrepareText(rows.size());
    ASSERT_NO_FATAL_FAILURE(
        WriteManifest(prepared, rows, /*missing_text=*/true));
    const auto outcome = storage::VisitTextFieldDataFromManifest(
        std::get<ManifestBuildSource>(prepared.request.source).manifest_path,
        prepared.file_manager_context.loon_ffi_properties,
        prepared.file_manager_context.fieldDataMeta,
        [](FieldDataPtr) {
            ADD_FAILURE() << "unexpected TEXT batch for missing column";
            return storage::VisitControl::Stop;
        });
    ASSERT_EQ(outcome, storage::VisitOutcome::FieldMissing);
    CheckPublished(prepared, rows, {"", "absent"});
}

}  // namespace
}  // namespace milvus::indexbuilder::test
