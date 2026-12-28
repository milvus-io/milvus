// Copyright (C) 2019-2020 Zilliz. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied. See the License for the specific language governing permissions and limitations under the License

#include <gtest/gtest.h>
#include <algorithm>
#include <map>
#include <memory>
#include <numeric>
#include <optional>
#include <string>
#include <vector>

#include "common/Geometry.h"
#include "common/IndexMeta.h"
#include "common/Schema.h"
#include "common/Utils.h"
#include "index/Meta.h"
#include "index/RTreeIndex.h"
#include "knowhere/comp/index_param.h"
#include "segcore/SegmentGrowingImpl.h"
#include "test_utils/DataGen.h"
#include "test_utils/SegcoreConfigUtils.h"
#include "test_utils/storage_test_utils.h"

using namespace milvus;
using namespace milvus::segcore;

class SchemaReopenTest : public testing::Test {
 protected:
    void
    SetUp() override {
        // Schema V1: the pre-AddField schema that the loaded binlogs were
        // written with (vector + primary key).
        schema_v1_ = std::make_shared<Schema>();
        schema_v1_->AddDebugField(
            "vec", DataType::VECTOR_FLOAT, 128, knowhere::metric::L2);
        auto pk_fid = schema_v1_->AddDebugField("pk", DataType::INT64);
        schema_v1_->set_primary_field_id(pk_fid);
        schema_v1_->set_schema_version(1);
    }

    SchemaPtr schema_v1_;
};

/**
 * Test for Issue #50366: StreamingNode crashes in segcore retrieve when a
 * growing segment is loaded from binlogs that predate an AddField of a
 * nullable vector field.
 *
 * Scenario:
 * - A growing segment is recovered via LoadGrowing after a node restart.
 * - Its binlogs were written before `AddField(new_vec)` so they carry no data
 *   for the new column, while the segment is constructed with the new schema.
 * - Before the fix, the post-load backfill skipped all vector fields, so the
 *   column's validity bitmap stayed empty; FilterVectorValidOffsets then
 *   returned valid_count == count with an EMPTY valid_offsets vector and
 *   bulk_subscript dereferenced the empty vector's data() (nullptr) as the
 *   offsets array -> SIGSEGV.
 *
 * After the fix, FillAbsentFields (called from Load) backfills the validity
 * bitmap of absent nullable vector fields, so the column reads as all-null.
 */
TEST_F(SchemaReopenTest, LoadWithAbsentNullableVectorFieldShouldReadAllNull) {
    // Schema V2 shares the first two fields with V1 (same field ids) and has
    // an extra nullable FLOAT_VECTOR field added by AddField. Added fields must
    // be nullable (enforced by the proxy on AddCollectionField).
    auto schema_v2 = std::make_shared<Schema>();
    schema_v2->AddDebugField(
        "vec", DataType::VECTOR_FLOAT, 128, knowhere::metric::L2);
    auto pk_fid = schema_v2->AddDebugField("pk", DataType::INT64);
    auto added_fid = schema_v2->AddDebugField("new_vec",
                                              DataType::VECTOR_FLOAT,
                                              128,
                                              knowhere::metric::L2,
                                              /*nullable=*/true);
    schema_v2->set_primary_field_id(pk_fid);
    schema_v2->set_schema_version(2);

    auto segment = CreateGrowingSegment(schema_v2, milvus::empty_index_meta);
    auto seg_impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(seg_impl, nullptr);

    // The binlogs only contain the V1 columns: no data for new_vec.
    int N = 100;
    auto dataset = DataGen(schema_v1_, N, /*seed=*/42);
    LoadGeneratedDataIntoSegment(dataset, seg_impl);
    ASSERT_EQ(segment->get_row_count(), N);

    std::vector<int64_t> offsets(N);
    std::iota(offsets.begin(), offsets.end(), 0);
    milvus::OpContext op_ctx;

    // Load() runs FillAbsentFields to backfill the validity bitmap of the
    // absent nullable vector column; reading it must not crash and every
    // row must read as null.
    seg_impl->FillAbsentFields();
    auto col = seg_impl->bulk_subscript(&op_ctx, added_fid, offsets.data(), N);
    const auto& loaded_valid_data = GetFieldDataRowValidData(*col);
    ASSERT_EQ(loaded_valid_data.size(), N);
    for (int i = 0; i < N; ++i) {
        ASSERT_FALSE(loaded_valid_data[i]) << "row " << i << " should be null";
    }
    ASSERT_EQ(col->vectors().float_vector().data_size(), 0);

    // WAL replay after recovery delivers inserts written with the old
    // schema; Insert patches the missing column with nulls. The bitmap must
    // stay aligned across the loaded prefix and the replayed tail.
    auto data_v1 = DataGen(schema_v1_, N, /*seed=*/100);
    segment->PreInsert(N);
    segment->Insert(N,
                    N,
                    data_v1.row_ids_.data(),
                    data_v1.timestamps_.data(),
                    data_v1.raw_);
    ASSERT_EQ(segment->get_row_count(), 2 * N);

    std::vector<int64_t> all_offsets(2 * N);
    std::iota(all_offsets.begin(), all_offsets.end(), 0);
    col =
        seg_impl->bulk_subscript(&op_ctx, added_fid, all_offsets.data(), 2 * N);
    const auto& replayed_valid_data = GetFieldDataRowValidData(*col);
    ASSERT_EQ(replayed_valid_data.size(), 2 * N);
    for (int i = 0; i < 2 * N; ++i) {
        ASSERT_FALSE(replayed_valid_data[i])
            << "row " << i << " should be null";
    }
}

// #50484: Reopen must build the text index for an enable_match field added
// by schema evolution and index the pre-existing rows (nulls here);
// otherwise text_match throws TextIndexNotFound.
TEST_F(SchemaReopenTest, ReopenBuildsTextIndexForNewEnableMatchField) {
    // V1 has no text field, so the constructor builds no text index.
    auto segment = CreateGrowingSegment(schema_v1_, milvus::empty_index_meta);
    auto* seg_impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(seg_impl, nullptr);

    int N = 20;
    auto dataset = DataGen(schema_v1_, N, /*seed=*/7);
    auto reserved = segment->PreInsert(N);
    segment->Insert(reserved,
                    N,
                    dataset.row_ids_.data(),
                    dataset.timestamps_.data(),
                    dataset.raw_);
    ASSERT_EQ(segment->get_row_count(), N);

    // V2 shares V1's field ids and adds a nullable enable_match VARCHAR.
    auto schema_v2 = std::make_shared<Schema>();
    schema_v2->AddDebugField(
        "vec", DataType::VECTOR_FLOAT, 128, knowhere::metric::L2);
    auto pk_fid = schema_v2->AddDebugField("pk", DataType::INT64);
    std::map<std::string, std::string> analyzer_params;
    auto text_fid = schema_v2->AddDebugVarcharField(FieldName("text_content"),
                                                    DataType::VARCHAR,
                                                    /*max_length=*/65535,
                                                    /*nullable=*/true,
                                                    /*enable_match=*/true,
                                                    /*enable_analyzer=*/true,
                                                    analyzer_params,
                                                    std::nullopt);
    schema_v2->set_primary_field_id(pk_fid);
    schema_v2->set_schema_version(2);

    milvus::OpContext op_ctx;
    EXPECT_ANY_THROW(seg_impl->GetTextIndex(&op_ctx, text_fid));

    seg_impl->Reopen(schema_v2);

    ASSERT_NO_THROW(seg_impl->GetTextIndex(&op_ctx, text_fid));
    auto pw = seg_impl->GetTextIndex(&op_ctx, text_fid);
    auto* index = pw.get();
    ASSERT_NE(index, nullptr);

    // No explicit Commit/Reload: Reopen already made the backfill visible.
    // No default value -> all rows null, nothing matches.
    EXPECT_EQ(index->MatchQuery("anything", 1).count(), 0);
    auto not_null = index->IsNotNull();
    ASSERT_EQ(not_null.size(), static_cast<size_t>(N));
    EXPECT_EQ(not_null.count(), 0);
}

// #50484: when the added enable_match field has a default value, Reopen's
// backfill must index the default text for pre-existing rows, matching
// sealed's create-from-raw results.
TEST_F(SchemaReopenTest, ReopenTextIndexIndexesDefaultValueForOldRows) {
    auto segment = CreateGrowingSegment(schema_v1_, milvus::empty_index_meta);
    auto* seg_impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(seg_impl, nullptr);

    int N = 20;
    auto dataset = DataGen(schema_v1_, N, /*seed=*/11);
    auto reserved = segment->PreInsert(N);
    segment->Insert(reserved,
                    N,
                    dataset.row_ids_.data(),
                    dataset.timestamps_.data(),
                    dataset.raw_);
    ASSERT_EQ(segment->get_row_count(), N);

    auto schema_v2 = std::make_shared<Schema>();
    schema_v2->AddDebugField(
        "vec", DataType::VECTOR_FLOAT, 128, knowhere::metric::L2);
    auto pk_fid = schema_v2->AddDebugField("pk", DataType::INT64);
    std::map<std::string, std::string> analyzer_params;
    DefaultValueType default_value;
    default_value.set_string_data("sample default text");
    auto text_fid =
        schema_v2->AddDebugVarcharField(FieldName("text_content"),
                                        DataType::VARCHAR,
                                        /*max_length=*/65535,
                                        /*nullable=*/true,
                                        /*enable_match=*/true,
                                        /*enable_analyzer=*/true,
                                        analyzer_params,
                                        std::make_optional(default_value));
    schema_v2->set_primary_field_id(pk_fid);
    schema_v2->set_schema_version(2);

    seg_impl->Reopen(schema_v2);

    milvus::OpContext op_ctx;
    auto pw = seg_impl->GetTextIndex(&op_ctx, text_fid);
    auto* index = pw.get();
    ASSERT_NE(index, nullptr);

    // No explicit Commit/Reload: every old row carries the default text.
    EXPECT_EQ(index->MatchQuery("default", 1).count(), static_cast<size_t>(N));
    EXPECT_EQ(index->MatchQuery("absent-token", 1).count(), 0);
    auto not_null = index->IsNotNull();
    ASSERT_EQ(not_null.size(), static_cast<size_t>(N));
    EXPECT_EQ(not_null.count(), static_cast<size_t>(N));
}

// #50484: one Reopen may add several enable_match fields; the staged indexes
// are published together, so every field must come out complete.
TEST_F(SchemaReopenTest, ReopenBuildsTextIndexesForMultipleNewFields) {
    auto segment = CreateGrowingSegment(schema_v1_, milvus::empty_index_meta);
    auto* seg_impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(seg_impl, nullptr);

    int N = 20;
    auto dataset = DataGen(schema_v1_, N, /*seed=*/13);
    auto reserved = segment->PreInsert(N);
    segment->Insert(reserved,
                    N,
                    dataset.row_ids_.data(),
                    dataset.timestamps_.data(),
                    dataset.raw_);
    ASSERT_EQ(segment->get_row_count(), N);

    auto schema_v2 = std::make_shared<Schema>();
    schema_v2->AddDebugField(
        "vec", DataType::VECTOR_FLOAT, 128, knowhere::metric::L2);
    auto pk_fid = schema_v2->AddDebugField("pk", DataType::INT64);
    std::map<std::string, std::string> analyzer_params;
    auto null_fid = schema_v2->AddDebugVarcharField(FieldName("text_null"),
                                                    DataType::VARCHAR,
                                                    /*max_length=*/65535,
                                                    /*nullable=*/true,
                                                    /*enable_match=*/true,
                                                    /*enable_analyzer=*/true,
                                                    analyzer_params,
                                                    std::nullopt);
    DefaultValueType default_value;
    default_value.set_string_data("sample default text");
    auto default_fid =
        schema_v2->AddDebugVarcharField(FieldName("text_default"),
                                        DataType::VARCHAR,
                                        /*max_length=*/65535,
                                        /*nullable=*/true,
                                        /*enable_match=*/true,
                                        /*enable_analyzer=*/true,
                                        analyzer_params,
                                        std::make_optional(default_value));
    schema_v2->set_primary_field_id(pk_fid);
    schema_v2->set_schema_version(2);

    seg_impl->Reopen(schema_v2);

    milvus::OpContext op_ctx;
    auto null_pw = seg_impl->GetTextIndex(&op_ctx, null_fid);
    ASSERT_NE(null_pw.get(), nullptr);
    EXPECT_EQ(null_pw.get()->MatchQuery("anything", 1).count(), 0);
    EXPECT_EQ(null_pw.get()->IsNotNull().count(), 0);

    auto default_pw = seg_impl->GetTextIndex(&op_ctx, default_fid);
    ASSERT_NE(default_pw.get(), nullptr);
    EXPECT_EQ(default_pw.get()->MatchQuery("default", 1).count(),
              static_cast<size_t>(N));
    EXPECT_EQ(default_pw.get()->IsNotNull().count(), static_cast<size_t>(N));
}

namespace {

void
AppendStringFieldData(InsertRecordProto* insert_record,
                      FieldId field_id,
                      const std::string& field_name,
                      DataType data_type,
                      const std::vector<std::string>& values,
                      const std::vector<bool>& valid_data) {
    auto* fd = insert_record->add_fields_data();
    fd->set_field_id(field_id.get());
    fd->set_field_name(field_name);
    fd->set_type(static_cast<proto::schema::DataType>(data_type));
    auto* strings = fd->mutable_scalars()->mutable_string_data();
    for (const auto& val : values) {
        strings->add_data(val);
    }
    for (bool v : valid_data) {
        fd->add_valid_data(v);
    }
}

void
AppendGeometryFieldData(InsertRecordProto* insert_record,
                        FieldId field_id,
                        const std::string& field_name,
                        const std::vector<std::string>& wkb_values,
                        const std::vector<bool>& valid_data) {
    auto* fd = insert_record->add_fields_data();
    fd->set_field_id(field_id.get());
    fd->set_field_name(field_name);
    fd->set_type(proto::schema::DataType::Geometry);
    auto* geoms = fd->mutable_scalars()->mutable_geometry_data();
    for (const auto& wkb : wkb_values) {
        geoms->add_data(wkb);
    }
    for (bool v : valid_data) {
        fd->add_valid_data(v);
    }
}

}  // namespace

// #56915: Growing segment reload from binlogs written before AddField adds a
// nullable enable_match VARCHAR with default_value must backfill TextMatchIndex
// for historical rows (and make them immediately queryable via Commit+Reload)
// and preserve doc-offset alignment for subsequent inserts.
TEST_F(SchemaReopenTest, LoadGrowingBackfillsTextIndexWithDefaultValue) {
    auto schema_v2 = std::make_shared<Schema>();
    schema_v2->AddDebugField(
        "vec", DataType::VECTOR_FLOAT, 128, knowhere::metric::L2);
    auto pk_fid = schema_v2->AddDebugField("pk", DataType::INT64);
    std::map<std::string, std::string> analyzer_params;
    DefaultValueType default_value;
    default_value.set_string_data("sample default text");
    auto text_fid =
        schema_v2->AddDebugVarcharField(FieldName("text_content"),
                                        DataType::VARCHAR,
                                        /*max_length=*/65535,
                                        /*nullable=*/true,
                                        /*enable_match=*/true,
                                        /*enable_analyzer=*/true,
                                        analyzer_params,
                                        std::make_optional(default_value));
    schema_v2->set_primary_field_id(pk_fid);
    schema_v2->set_schema_version(2);

    auto segment = CreateGrowingSegment(schema_v2, milvus::empty_index_meta);
    auto* seg_impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(seg_impl, nullptr);

    // Use N = 1025 (> kTextLobIndexBuildBatchSize = 1024) to exercise the
    // multi-batch backfill loop in BackfillAbsentTextIndex across batch
    // boundaries.
    constexpr int64_t N = 1025;
    auto dataset = DataGen(schema_v1_, N, /*seed=*/21);
    LoadGeneratedDataIntoSegment(dataset, seg_impl);
    ASSERT_EQ(segment->get_row_count(), N);

    seg_impl->FillAbsentFields();

    milvus::OpContext op_ctx;
    auto pw = seg_impl->GetTextIndex(&op_ctx, text_fid);
    auto* index = pw.get();
    ASSERT_NE(index, nullptr);

    // No explicit Commit/Reload: FillAbsentFields already made backfill visible.
    EXPECT_EQ(index->Count(), N);
    auto match_default = index->MatchQuery("default", 1);
    ASSERT_EQ(match_default.size(), static_cast<size_t>(N));
    EXPECT_EQ(match_default.count(), static_cast<size_t>(N));
    EXPECT_EQ(index->MatchQuery("absent-token", 1).count(), 0);
    auto not_null = index->IsNotNull();
    ASSERT_EQ(not_null.size(), static_cast<size_t>(N));
    EXPECT_EQ(not_null.count(), static_cast<size_t>(N));

    // Calling FillAbsentFields again must be a no-op (no double-indexing).
    seg_impl->FillAbsentFields();
    EXPECT_EQ(index->Count(), N);

    // Post-reload insert verifies doc-offset alignment across loaded + inserted.
    constexpr int64_t M = 3;
    auto post_data = DataGen(schema_v1_, M, /*seed=*/22, /*ts_offset=*/N);
    AppendStringFieldData(post_data.raw_,
                          text_fid,
                          "text_content",
                          DataType::VARCHAR,
                          {"fresh alpha token", "", "another default entry"},
                          {true, false, true});
    auto reserved = segment->PreInsert(M);
    ASSERT_EQ(reserved, N);
    segment->Insert(reserved,
                    M,
                    post_data.row_ids_.data(),
                    post_data.timestamps_.data(),
                    post_data.raw_);
    index->Commit();
    index->Reload();

    EXPECT_EQ(index->Count(), N + M);
    auto match_alpha = index->MatchQuery("alpha", 1);
    ASSERT_EQ(match_alpha.size(), static_cast<size_t>(N + M));
    EXPECT_EQ(match_alpha.count(), 1);
    EXPECT_TRUE(match_alpha[N]);

    auto match_default_after = index->MatchQuery("default", 1);
    ASSERT_EQ(match_default_after.size(), static_cast<size_t>(N + M));
    EXPECT_EQ(match_default_after.count(), static_cast<size_t>(N + 1));
    for (int64_t i = 0; i < N; ++i) {
        EXPECT_TRUE(match_default_after[i]);
    }
    EXPECT_FALSE(match_default_after[N]);
    EXPECT_FALSE(match_default_after[N + 1]);
    EXPECT_TRUE(match_default_after[N + 2]);

    auto not_null_after = index->IsNotNull();
    ASSERT_EQ(not_null_after.size(), static_cast<size_t>(N + M));
    EXPECT_EQ(not_null_after.count(), static_cast<size_t>(N + 2));
    EXPECT_TRUE(not_null_after[N]);
    EXPECT_FALSE(not_null_after[N + 1]);
    EXPECT_TRUE(not_null_after[N + 2]);
}

// #56915: Growing reload with an absent nullable enable_match VARCHAR WITHOUT
// default_value must register [0, N) null docs so historical rows stay null and
// post-reload inserts land at exact offsets [N, N + M) instead of being clipped
// by SetBitsetGrowing due to undersized wrapper_->count().
TEST_F(SchemaReopenTest, LoadGrowingBackfillsTextIndexNullableWithoutDefault) {
    auto schema_v2 = std::make_shared<Schema>();
    schema_v2->AddDebugField(
        "vec", DataType::VECTOR_FLOAT, 128, knowhere::metric::L2);
    auto pk_fid = schema_v2->AddDebugField("pk", DataType::INT64);
    std::map<std::string, std::string> analyzer_params;
    auto text_fid = schema_v2->AddDebugVarcharField(FieldName("text_content"),
                                                    DataType::VARCHAR,
                                                    /*max_length=*/65535,
                                                    /*nullable=*/true,
                                                    /*enable_match=*/true,
                                                    /*enable_analyzer=*/true,
                                                    analyzer_params,
                                                    std::nullopt);
    schema_v2->set_primary_field_id(pk_fid);
    schema_v2->set_schema_version(2);

    auto segment = CreateGrowingSegment(schema_v2, milvus::empty_index_meta);
    auto* seg_impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(seg_impl, nullptr);

    constexpr int64_t N = 20;
    auto dataset = DataGen(schema_v1_, N, /*seed=*/31);
    LoadGeneratedDataIntoSegment(dataset, seg_impl);
    ASSERT_EQ(segment->get_row_count(), N);

    seg_impl->FillAbsentFields();

    milvus::OpContext op_ctx;
    auto pw = seg_impl->GetTextIndex(&op_ctx, text_fid);
    auto* index = pw.get();
    ASSERT_NE(index, nullptr);

    EXPECT_EQ(index->Count(), N);
    EXPECT_EQ(index->MatchQuery("anything", 1).count(), 0);
    auto not_null = index->IsNotNull();
    ASSERT_EQ(not_null.size(), static_cast<size_t>(N));
    EXPECT_EQ(not_null.count(), 0);

    // Post-reload inserts at offsets N, N+1, N+2.
    constexpr int64_t M = 3;
    auto post_data = DataGen(schema_v1_, M, /*seed=*/32, /*ts_offset=*/N);
    AppendStringFieldData(post_data.raw_,
                          text_fid,
                          "text_content",
                          DataType::VARCHAR,
                          {"post reload match", "", "unique needle"},
                          {true, false, true});
    auto reserved = segment->PreInsert(M);
    ASSERT_EQ(reserved, N);
    segment->Insert(reserved,
                    M,
                    post_data.row_ids_.data(),
                    post_data.timestamps_.data(),
                    post_data.raw_);
    index->Commit();
    index->Reload();

    EXPECT_EQ(index->Count(), N + M);
    auto match_reload = index->MatchQuery("reload", 1);
    ASSERT_EQ(match_reload.size(), static_cast<size_t>(N + M));
    EXPECT_EQ(match_reload.count(), 1);
    EXPECT_TRUE(match_reload[N]);

    auto match_needle = index->MatchQuery("needle", 1);
    ASSERT_EQ(match_needle.size(), static_cast<size_t>(N + M));
    EXPECT_EQ(match_needle.count(), 1);
    EXPECT_TRUE(match_needle[N + 2]);

    auto not_null_after = index->IsNotNull();
    ASSERT_EQ(not_null_after.size(), static_cast<size_t>(N + M));
    EXPECT_EQ(not_null_after.count(), 2);
    for (int64_t i = 0; i < N; ++i) {
        EXPECT_FALSE(not_null_after[i]);
    }
    EXPECT_TRUE(not_null_after[N]);
    EXPECT_FALSE(not_null_after[N + 1]);
    EXPECT_TRUE(not_null_after[N + 2]);
}

// Control test: a physically present enable_match VARCHAR field loaded via
// load_field_data_common must NOT be double-indexed by FillAbsentFields, while
// a sibling absent enable_match field IS backfilled.
TEST_F(SchemaReopenTest, LoadGrowingPhysicallyPresentTextFieldNoDoubleIndex) {
    auto schema_v1_with_text = std::make_shared<Schema>();
    schema_v1_with_text->AddDebugField(
        "vec", DataType::VECTOR_FLOAT, 128, knowhere::metric::L2);
    auto pk_fid_v1 = schema_v1_with_text->AddDebugField("pk", DataType::INT64);
    std::map<std::string, std::string> analyzer_params_v1;
    DefaultValueType unused_default;
    unused_default.set_string_data("unused fallback token");
    auto existing_fid_v1 = schema_v1_with_text->AddDebugVarcharField(
        FieldName("existing_text"),
        DataType::VARCHAR,
        /*max_length=*/65535,
        /*nullable=*/true,
        /*enable_match=*/true,
        /*enable_analyzer=*/true,
        analyzer_params_v1,
        std::make_optional(unused_default));
    schema_v1_with_text->set_primary_field_id(pk_fid_v1);
    schema_v1_with_text->set_schema_version(1);

    auto schema_v2 = std::make_shared<Schema>();
    schema_v2->AddDebugField(
        "vec", DataType::VECTOR_FLOAT, 128, knowhere::metric::L2);
    auto pk_fid = schema_v2->AddDebugField("pk", DataType::INT64);
    std::map<std::string, std::string> analyzer_params_existing;
    auto existing_fid =
        schema_v2->AddDebugVarcharField(FieldName("existing_text"),
                                        DataType::VARCHAR,
                                        /*max_length=*/65535,
                                        /*nullable=*/true,
                                        /*enable_match=*/true,
                                        /*enable_analyzer=*/true,
                                        analyzer_params_existing,
                                        std::make_optional(unused_default));
    ASSERT_EQ(existing_fid, existing_fid_v1);
    std::map<std::string, std::string> analyzer_params_added;
    DefaultValueType added_default;
    added_default.set_string_data("backfilled added text");
    auto added_fid =
        schema_v2->AddDebugVarcharField(FieldName("added_text"),
                                        DataType::VARCHAR,
                                        /*max_length=*/65535,
                                        /*nullable=*/true,
                                        /*enable_match=*/true,
                                        /*enable_analyzer=*/true,
                                        analyzer_params_added,
                                        std::make_optional(added_default));
    schema_v2->set_primary_field_id(pk_fid);
    schema_v2->set_schema_version(2);

    auto segment = CreateGrowingSegment(schema_v2, milvus::empty_index_meta);
    auto* seg_impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(seg_impl, nullptr);

    constexpr int64_t N = 10;
    auto dataset = DataGen(schema_v1_, N, /*seed=*/41);
    std::vector<std::string> present_values;
    std::vector<bool> present_valids;
    present_values.reserve(N);
    present_valids.reserve(N);
    for (int64_t i = 0; i < N; ++i) {
        if (i % 2 == 0) {
            present_values.push_back("present common token");
            present_valids.push_back(true);
        } else {
            present_values.push_back("");
            present_valids.push_back(false);
        }
    }
    AppendStringFieldData(dataset.raw_,
                          existing_fid,
                          "existing_text",
                          DataType::VARCHAR,
                          present_values,
                          present_valids);
    // Replace dataset schema with V1+existing_text so LoadGeneratedDataIntoSegment
    // writes binlogs for vec, pk, and existing_text (not added_text).
    dataset.schema_ = schema_v1_with_text;
    LoadGeneratedDataIntoSegment(dataset, seg_impl);
    ASSERT_EQ(segment->get_row_count(), N);

    seg_impl->FillAbsentFields();

    milvus::OpContext op_ctx;
    auto existing_pw = seg_impl->GetTextIndex(&op_ctx, existing_fid);
    ASSERT_NE(existing_pw.get(), nullptr);
    EXPECT_EQ(existing_pw.get()->Count(), N);
    EXPECT_EQ(existing_pw.get()->MatchQuery("present", 1).count(),
              static_cast<size_t>(N / 2));
    EXPECT_EQ(existing_pw.get()->MatchQuery("unused", 1).count(), 0);
    auto existing_valid = existing_pw.get()->IsNotNull();
    ASSERT_EQ(existing_valid.size(), static_cast<size_t>(N));
    EXPECT_EQ(existing_valid.count(), static_cast<size_t>(N / 2));

    auto added_pw = seg_impl->GetTextIndex(&op_ctx, added_fid);
    ASSERT_NE(added_pw.get(), nullptr);
    EXPECT_EQ(added_pw.get()->Count(), N);
    EXPECT_EQ(added_pw.get()->MatchQuery("backfilled", 1).count(),
              static_cast<size_t>(N));
}

// #56915: Newly added nullable DataType::TEXT field with enable_match=true must
// get its TextMatchIndex backfilled with null docs on growing reload AND read
// back cleanly via bulk_subscript without hitting TextLobRef::Decode on empty
// NULL placeholders. (On 3.0, Proxy prohibits AddField with a TEXT default
// value, so added TEXT fields are always nullable without default.)
TEST_F(SchemaReopenTest, LoadGrowingBackfillsTextTypeFieldEnableMatch) {
    auto schema_v2 = std::make_shared<Schema>();
    schema_v2->AddDebugField(
        "vec", DataType::VECTOR_FLOAT, 128, knowhere::metric::L2);
    auto pk_fid = schema_v2->AddDebugField("pk", DataType::INT64);
    std::map<std::string, std::string> analyzer_params;
    auto text_fid = schema_v2->AddDebugVarcharField(FieldName("doc_text"),
                                                    DataType::TEXT,
                                                    /*max_length=*/65535,
                                                    /*nullable=*/true,
                                                    /*enable_match=*/true,
                                                    /*enable_analyzer=*/true,
                                                    analyzer_params,
                                                    std::nullopt);
    schema_v2->set_primary_field_id(pk_fid);
    schema_v2->set_schema_version(2);

    auto segment = CreateGrowingSegment(schema_v2, milvus::empty_index_meta);
    auto* seg_impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(seg_impl, nullptr);

    constexpr int64_t N = 15;
    auto dataset = DataGen(schema_v1_, N, /*seed=*/51);
    LoadGeneratedDataIntoSegment(dataset, seg_impl);
    ASSERT_EQ(segment->get_row_count(), N);

    seg_impl->FillAbsentFields();

    milvus::OpContext op_ctx;
    auto pw = seg_impl->GetTextIndex(&op_ctx, text_fid);
    auto* index = pw.get();
    ASSERT_NE(index, nullptr);
    EXPECT_EQ(index->Count(), N);
    EXPECT_EQ(index->MatchQuery("anything", 1).count(), 0);
    auto not_null = index->IsNotNull();
    ASSERT_EQ(not_null.size(), static_cast<size_t>(N));
    EXPECT_EQ(not_null.count(), 0);

    // Raw readback of backfilled NULL TEXT rows must not assert in
    // TextLobRef::Decode.
    std::vector<int64_t> old_offsets(N);
    std::iota(old_offsets.begin(), old_offsets.end(), 0);
    auto old_col =
        seg_impl->bulk_subscript(&op_ctx, text_fid, old_offsets.data(), N);
    const auto& old_valid = GetFieldDataRowValidData(*old_col);
    ASSERT_EQ(old_valid.size(), N);
    for (int64_t i = 0; i < N; ++i) {
        EXPECT_FALSE(old_valid[i]);
    }

    constexpr int64_t M = 2;
    auto post_data = DataGen(schema_v1_, M, /*seed=*/52, /*ts_offset=*/N);
    AppendStringFieldData(post_data.raw_,
                          text_fid,
                          "doc_text",
                          DataType::TEXT,
                          {"text lob token", ""},
                          {true, false});
    auto reserved = segment->PreInsert(M);
    ASSERT_EQ(reserved, N);
    segment->Insert(reserved,
                    M,
                    post_data.row_ids_.data(),
                    post_data.timestamps_.data(),
                    post_data.raw_);
    index->Commit();
    index->Reload();

    EXPECT_EQ(index->Count(), N + M);
    auto match = index->MatchQuery("lob", 1);
    ASSERT_EQ(match.size(), static_cast<size_t>(N + M));
    EXPECT_EQ(match.count(), 1);
    EXPECT_TRUE(match[N]);
    auto not_null_after = index->IsNotNull();
    ASSERT_EQ(not_null_after.size(), static_cast<size_t>(N + M));
    EXPECT_EQ(not_null_after.count(), 1);
    EXPECT_TRUE(not_null_after[N]);

    // Verify raw readback across both backfilled NULL prefix and post-reload
    // spillover-backed rows via both bulk_subscript overloads.
    std::vector<int64_t> all_offsets(N + M);
    std::iota(all_offsets.begin(), all_offsets.end(), 0);
    auto all_col =
        seg_impl->bulk_subscript(&op_ctx, text_fid, all_offsets.data(), N + M);
    const auto& all_valid = GetFieldDataRowValidData(*all_col);
    const auto& all_strings = all_col->scalars().string_data().data();
    ASSERT_EQ(all_valid.size(), N + M);
    ASSERT_EQ(all_strings.size(), N + M);
    for (int64_t i = 0; i < N; ++i) {
        EXPECT_FALSE(all_valid[i]);
        EXPECT_TRUE(all_strings[i].empty());
    }
    EXPECT_TRUE(all_valid[N]);
    EXPECT_EQ(all_strings[N], "text lob token");
    EXPECT_FALSE(all_valid[N + 1]);
    EXPECT_TRUE(all_strings[N + 1].empty());

    std::vector<std::string> typed_out(N + M);
    TargetBitmap typed_valid(N + M);
    seg_impl->bulk_subscript(&op_ctx,
                             text_fid,
                             DataType::TEXT,
                             all_offsets.data(),
                             N + M,
                             typed_out.data(),
                             typed_valid);
    for (int64_t i = 0; i < N; ++i) {
        EXPECT_FALSE(typed_valid[i]);
        EXPECT_TRUE(typed_out[i].empty());
    }
    EXPECT_TRUE(typed_valid[N]);
    EXPECT_EQ(typed_out[N], "text lob token");
    EXPECT_FALSE(typed_valid[N + 1]);
    EXPECT_TRUE(typed_out[N + 1].empty());
}

// Online Reopen adding a nullable DataType::TEXT field (without default value,
// as enforced by 3.0 Proxy) must initialize its TextLobSpillover before
// publishing the schema so subsequent Insert, bulk_subscript, and TextMatch
// all work end-to-end.
TEST_F(SchemaReopenTest,
       ReopenTextTypeFieldSupportsInsertReadbackAndTextMatch) {
    auto segment = CreateGrowingSegment(schema_v1_, milvus::empty_index_meta);
    auto* seg_impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(seg_impl, nullptr);

    constexpr int64_t N = 5;
    auto dataset = DataGen(schema_v1_, N, /*seed=*/53);
    auto reserved0 = segment->PreInsert(N);
    ASSERT_EQ(reserved0, 0);
    segment->Insert(reserved0,
                    N,
                    dataset.row_ids_.data(),
                    dataset.timestamps_.data(),
                    dataset.raw_);
    ASSERT_EQ(segment->get_row_count(), N);

    auto schema_v2 = std::make_shared<Schema>();
    schema_v2->AddDebugField(
        "vec", DataType::VECTOR_FLOAT, 128, knowhere::metric::L2);
    auto pk_fid = schema_v2->AddDebugField("pk", DataType::INT64);
    std::map<std::string, std::string> analyzer_params;
    auto text_fid = schema_v2->AddDebugVarcharField(FieldName("doc_text"),
                                                    DataType::TEXT,
                                                    /*max_length=*/65535,
                                                    /*nullable=*/true,
                                                    /*enable_match=*/true,
                                                    /*enable_analyzer=*/true,
                                                    analyzer_params,
                                                    std::nullopt);
    schema_v2->set_primary_field_id(pk_fid);
    schema_v2->set_schema_version(2);

    seg_impl->Reopen(schema_v2);
    ASSERT_TRUE(seg_impl->HasTextLobSpillover(text_fid));

    milvus::OpContext op_ctx;
    auto pw = seg_impl->GetTextIndex(&op_ctx, text_fid);
    auto* index = pw.get();
    ASSERT_NE(index, nullptr);
    EXPECT_EQ(index->Count(), N);
    EXPECT_EQ(index->MatchQuery("anything", 1).count(), 0);
    EXPECT_EQ(index->IsNotNull().count(), 0);

    constexpr int64_t M = 2;
    auto post_data = DataGen(schema_v1_, M, /*seed=*/54, /*ts_offset=*/N);
    AppendStringFieldData(post_data.raw_,
                          text_fid,
                          "doc_text",
                          DataType::TEXT,
                          {"reopened text spillover", ""},
                          {true, false});
    auto reserved = segment->PreInsert(M);
    ASSERT_EQ(reserved, N);
    segment->Insert(reserved,
                    M,
                    post_data.row_ids_.data(),
                    post_data.timestamps_.data(),
                    post_data.raw_);
    index->Commit();
    index->Reload();

    EXPECT_EQ(index->Count(), N + M);
    auto match = index->MatchQuery("spillover", 1);
    ASSERT_EQ(match.size(), static_cast<size_t>(N + M));
    EXPECT_EQ(match.count(), 1);
    EXPECT_TRUE(match[N]);

    std::vector<int64_t> all_offsets(N + M);
    std::iota(all_offsets.begin(), all_offsets.end(), 0);
    auto col =
        seg_impl->bulk_subscript(&op_ctx, text_fid, all_offsets.data(), N + M);
    const auto& valid = GetFieldDataRowValidData(*col);
    const auto& strings = col->scalars().string_data().data();
    ASSERT_EQ(valid.size(), N + M);
    ASSERT_EQ(strings.size(), N + M);
    for (int64_t i = 0; i < N; ++i) {
        EXPECT_FALSE(valid[i]);
        EXPECT_TRUE(strings[i].empty());
    }
    EXPECT_TRUE(valid[N]);
    EXPECT_EQ(strings[N], "reopened text spillover");
    EXPECT_FALSE(valid[N + 1]);
    EXPECT_TRUE(strings[N + 1].empty());
}

// Edge case: num_rows == 0 on both FillAbsentFields() (growing reload of empty
// segment) and Reopen() must leave TextMatchIndex queryable at 0 docs and
// properly aligned for the first subsequent insert at offset 0.
TEST_F(SchemaReopenTest, EmptySegmentFillAbsentAndReopenKeepTextIndexAligned) {
    auto schema_v2 = std::make_shared<Schema>();
    schema_v2->AddDebugField(
        "vec", DataType::VECTOR_FLOAT, 128, knowhere::metric::L2);
    auto pk_fid = schema_v2->AddDebugField("pk", DataType::INT64);
    std::map<std::string, std::string> analyzer_params;
    DefaultValueType default_value;
    default_value.set_string_data("default empty seg");
    auto default_fid =
        schema_v2->AddDebugVarcharField(FieldName("text_default"),
                                        DataType::VARCHAR,
                                        /*max_length=*/65535,
                                        /*nullable=*/true,
                                        /*enable_match=*/true,
                                        /*enable_analyzer=*/true,
                                        analyzer_params,
                                        std::make_optional(default_value));
    auto null_fid = schema_v2->AddDebugVarcharField(FieldName("text_null"),
                                                    DataType::VARCHAR,
                                                    /*max_length=*/65535,
                                                    /*nullable=*/true,
                                                    /*enable_match=*/true,
                                                    /*enable_analyzer=*/true,
                                                    analyzer_params,
                                                    std::nullopt);
    schema_v2->set_primary_field_id(pk_fid);
    schema_v2->set_schema_version(2);

    milvus::OpContext op_ctx;

    // 1. Growing reload path with 0 rows -> FillAbsentFields() is a safe no-op.
    {
        auto segment =
            CreateGrowingSegment(schema_v2, milvus::empty_index_meta);
        auto* seg_impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
        ASSERT_NE(seg_impl, nullptr);
        ASSERT_EQ(segment->get_row_count(), 0);

        seg_impl->FillAbsentFields();

        auto default_pw = seg_impl->GetTextIndex(&op_ctx, default_fid);
        auto null_pw = seg_impl->GetTextIndex(&op_ctx, null_fid);
        EXPECT_EQ(default_pw.get()->Count(), 0);
        EXPECT_EQ(default_pw.get()->MatchQuery("default", 1).count(), 0);
        EXPECT_EQ(null_pw.get()->Count(), 0);

        auto post = DataGen(schema_v1_, 1, /*seed=*/81);
        AppendStringFieldData(post.raw_,
                              default_fid,
                              "text_default",
                              DataType::VARCHAR,
                              {"first row token"},
                              {true});
        AppendStringFieldData(post.raw_,
                              null_fid,
                              "text_null",
                              DataType::VARCHAR,
                              {"second field token"},
                              {true});
        auto reserved = segment->PreInsert(1);
        ASSERT_EQ(reserved, 0);
        segment->Insert(reserved,
                        1,
                        post.row_ids_.data(),
                        post.timestamps_.data(),
                        post.raw_);
        default_pw.get()->Commit();
        default_pw.get()->Reload();
        null_pw.get()->Commit();
        null_pw.get()->Reload();

        EXPECT_EQ(default_pw.get()->Count(), 1);
        auto m1 = default_pw.get()->MatchQuery("first", 1);
        ASSERT_EQ(m1.size(), 1U);
        EXPECT_TRUE(m1[0]);
        EXPECT_EQ(null_pw.get()->Count(), 1);
        auto m2 = null_pw.get()->MatchQuery("second", 1);
        ASSERT_EQ(m2.size(), 1U);
        EXPECT_TRUE(m2[0]);
    }

    // 2. Online Reopen path with 0 rows -> BackfillAbsentTextIndex handles 0.
    {
        auto segment =
            CreateGrowingSegment(schema_v1_, milvus::empty_index_meta);
        auto* seg_impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
        ASSERT_NE(seg_impl, nullptr);
        ASSERT_EQ(segment->get_row_count(), 0);

        seg_impl->Reopen(schema_v2);

        auto default_pw = seg_impl->GetTextIndex(&op_ctx, default_fid);
        auto null_pw = seg_impl->GetTextIndex(&op_ctx, null_fid);
        EXPECT_EQ(default_pw.get()->Count(), 0);
        EXPECT_EQ(default_pw.get()->MatchQuery("default", 1).count(), 0);
        EXPECT_EQ(null_pw.get()->Count(), 0);

        auto post = DataGen(schema_v1_, 1, /*seed=*/82);
        AppendStringFieldData(post.raw_,
                              default_fid,
                              "text_default",
                              DataType::VARCHAR,
                              {"reopen zero token"},
                              {true});
        AppendStringFieldData(
            post.raw_, null_fid, "text_null", DataType::VARCHAR, {""}, {false});
        auto reserved = segment->PreInsert(1);
        ASSERT_EQ(reserved, 0);
        segment->Insert(reserved,
                        1,
                        post.row_ids_.data(),
                        post.timestamps_.data(),
                        post.raw_);
        default_pw.get()->Commit();
        default_pw.get()->Reload();
        null_pw.get()->Commit();
        null_pw.get()->Reload();

        EXPECT_EQ(default_pw.get()->Count(), 1);
        auto m1 = default_pw.get()->MatchQuery("reopen", 1);
        ASSERT_EQ(m1.size(), 1U);
        EXPECT_TRUE(m1[0]);
        EXPECT_EQ(null_pw.get()->Count(), 1);
        EXPECT_EQ(null_pw.get()->IsNotNull().count(), 0);
    }
}

// #56915: Newly added element-nullable StructArray VARCHAR subfield with
// enable_match=true must backfill element-domain null docs and advance
// array_text_progress_ across [0, N) on growing reload so post-reload inserts
// are not permanently stalled behind an unacked [0, N) prefix.
TEST_F(SchemaReopenTest, LoadGrowingBackfillsStructArrayVarcharTextIndex) {
    auto schema_v1_struct = std::make_shared<Schema>();
    schema_v1_struct->AddDebugField(
        "vec", DataType::VECTOR_FLOAT, 128, knowhere::metric::L2);
    auto pk_fid_v1 = schema_v1_struct->AddDebugField("pk", DataType::INT64);
    auto score_fid_v1 = schema_v1_struct->AddDebugArrayField(
        "reviews[score]", DataType::INT32, /*nullable=*/false);
    schema_v1_struct->set_primary_field_id(pk_fid_v1);
    schema_v1_struct->set_schema_version(1);

    auto schema_v2 = std::make_shared<Schema>();
    schema_v2->AddDebugField(
        "vec", DataType::VECTOR_FLOAT, 128, knowhere::metric::L2);
    auto pk_fid = schema_v2->AddDebugField("pk", DataType::INT64);
    auto score_fid = schema_v2->AddDebugArrayField(
        "reviews[score]", DataType::INT32, /*nullable=*/false);
    ASSERT_EQ(score_fid, score_fid_v1);

    const FieldId body_fid(score_fid.get() + 1);
    proto::schema::FieldSchema body_proto;
    body_proto.set_fieldid(body_fid.get());
    body_proto.set_name("reviews[body]");
    body_proto.set_data_type(proto::schema::DataType::Array);
    body_proto.set_element_type(proto::schema::DataType::VarChar);
    body_proto.set_nullable(false);
    body_proto.set_element_nullable(true);
    for (const char* key :
         {"enable_match", "enable_analyzer", "__array_text_match__"}) {
        auto* param = body_proto.add_type_params();
        param->set_key(key);
        param->set_value("true");
    }
    schema_v2->AddField(FieldMeta::ParseFrom(body_proto));
    schema_v2->set_primary_field_id(pk_fid);
    schema_v2->set_schema_version(2);

    auto segment = CreateGrowingSegment(schema_v2, milvus::empty_index_meta);
    auto* seg_impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(seg_impl, nullptr);

    // 5 rows with 1, 2, 3, 4, 5 elements -> 15 total elements.
    constexpr int64_t N = 5;
    constexpr int64_t E = 15;
    auto dataset = DataGen(schema_v1_, N, /*seed=*/61);
    auto* score_fd = dataset.raw_->add_fields_data();
    score_fd->set_field_id(score_fid.get());
    score_fd->set_field_name("reviews[score]");
    score_fd->set_type(proto::schema::DataType::Array);
    auto* score_arrays = score_fd->mutable_scalars()->mutable_array_data();
    score_arrays->set_element_type(proto::schema::DataType::Int32);
    for (int64_t i = 0; i < N; ++i) {
        auto* row = score_arrays->add_data();
        auto* ints = row->mutable_int_data();
        for (int64_t j = 0; j < i + 1; ++j) {
            ints->add_data(static_cast<int32_t>(i * 10 + j));
        }
    }
    dataset.schema_ = schema_v1_struct;
    LoadGeneratedDataIntoSegment(dataset, seg_impl);
    ASSERT_EQ(segment->get_row_count(), N);

    seg_impl->FillAbsentFields();

    milvus::OpContext op_ctx;
    auto pw = seg_impl->GetTextIndex(&op_ctx, body_fid);
    auto* index = pw.get();
    ASSERT_NE(index, nullptr);

    EXPECT_EQ(index->Count(), E);
    EXPECT_EQ(index->MatchQuery("anything", 1).count(), 0);
    auto not_null = index->IsNotNull();
    ASSERT_EQ(not_null.size(), static_cast<size_t>(E));
    EXPECT_EQ(not_null.count(), 0);

    // Post-reload insert of 1 row with 2 elements: ["fresh struct match", null].
    auto post_data = DataGen(schema_v1_, 1, /*seed=*/62, /*ts_offset=*/N);
    auto* post_score_fd = post_data.raw_->add_fields_data();
    post_score_fd->set_field_id(score_fid.get());
    post_score_fd->set_field_name("reviews[score]");
    post_score_fd->set_type(proto::schema::DataType::Array);
    auto* post_score_arr =
        post_score_fd->mutable_scalars()->mutable_array_data();
    post_score_arr->set_element_type(proto::schema::DataType::Int32);
    auto* post_score_row = post_score_arr->add_data();
    post_score_row->mutable_int_data()->add_data(100);
    post_score_row->mutable_int_data()->add_data(101);

    auto* post_body_fd = post_data.raw_->add_fields_data();
    post_body_fd->set_field_id(body_fid.get());
    post_body_fd->set_field_name("reviews[body]");
    post_body_fd->set_type(proto::schema::DataType::Array);
    auto* post_body_arr = post_body_fd->mutable_scalars()->mutable_array_data();
    post_body_arr->set_element_type(proto::schema::DataType::VarChar);
    auto* post_body_row = post_body_arr->add_data();
    post_body_row->mutable_string_data()->add_data("fresh struct match");
    post_body_row->add_valid_data(true);
    post_body_row->mutable_string_data()->add_data("");
    post_body_row->add_valid_data(false);

    auto reserved = segment->PreInsert(1);
    ASSERT_EQ(reserved, N);
    segment->Insert(reserved,
                    1,
                    post_data.row_ids_.data(),
                    post_data.timestamps_.data(),
                    post_data.raw_);
    index->Commit();
    index->Reload();

    EXPECT_EQ(index->Count(), E + 2);
    auto match = index->MatchQuery("struct", 1);
    ASSERT_EQ(match.size(), static_cast<size_t>(E + 2));
    EXPECT_EQ(match.count(), 1);
    EXPECT_TRUE(match[E]);

    auto not_null_after = index->IsNotNull();
    ASSERT_EQ(not_null_after.size(), static_cast<size_t>(E + 2));
    EXPECT_EQ(not_null_after.count(), 1);
    for (int64_t i = 0; i < E; ++i) {
        EXPECT_FALSE(not_null_after[i]);
    }
    EXPECT_TRUE(not_null_after[E]);
    EXPECT_FALSE(not_null_after[E + 1]);
}

// Sibling bug of #56915: fill_empty_field must also feed backfilled GEOMETRY
// rows into the growing R-Tree index (both default_value and nullable-without-
// default) so historical rows are not missing once post-reload inserts activate
// the R-Tree.
TEST_F(SchemaReopenTest, LoadGrowingBackfillsGeometryRTreeIndex) {
    auto* geos_ctx = GetThreadLocalGEOSContext();
    const std::string default_wkb =
        Geometry(geos_ctx, "POINT (1 2)").to_wkb_string();
    const std::string far_wkb =
        Geometry(geos_ctx, "POINT (11 11)").to_wkb_string();

    auto schema_v2 = std::make_shared<Schema>();
    schema_v2->AddDebugField(
        "vec", DataType::VECTOR_FLOAT, 128, knowhere::metric::L2);
    auto pk_fid = schema_v2->AddDebugField("pk", DataType::INT64);
    DefaultValueType default_geo;
    default_geo.set_bytes_data(default_wkb);
    auto geo_default_fid = schema_v2->AddDebugFieldWithDefaultValue(
        "geo_default", DataType::GEOMETRY, default_geo, /*nullable=*/true);
    auto geo_null_fid =
        schema_v2->AddDebugField("geo_null", DataType::GEOMETRY, true);
    schema_v2->set_primary_field_id(pk_fid);
    schema_v2->set_schema_version(2);

    constexpr int64_t N = 10;
    std::map<FieldId, FieldIndexMeta> field_metas;
    field_metas.emplace(geo_default_fid,
                        FieldIndexMeta(geo_default_fid,
                                       {{knowhere::meta::INDEX_TYPE,
                                         milvus::index::RTREE_INDEX_TYPE}},
                                       {}));
    field_metas.emplace(geo_null_fid,
                        FieldIndexMeta(geo_null_fid,
                                       {{knowhere::meta::INDEX_TYPE,
                                         milvus::index::RTREE_INDEX_TYPE}},
                                       {}));
    auto index_meta = std::make_shared<CollectionIndexMeta>(
        /*max_index_row_cnt=*/N * 4, std::move(field_metas));

    ScopedSegcoreConfigRestore config_restore;
    SegcoreConfig config = SegcoreConfig::default_config();
    config.set_enable_interim_segment_index(true);
    auto segment =
        CreateGrowingSegment(schema_v2, index_meta, /*segment_id=*/1, config);
    auto* seg_impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(seg_impl, nullptr);

    auto dataset = DataGen(schema_v1_, N, /*seed=*/71);
    LoadGeneratedDataIntoSegment(dataset, seg_impl);
    ASSERT_EQ(segment->get_row_count(), N);

    seg_impl->FillAbsentFields();

    ASSERT_TRUE(seg_impl->HasIndex(geo_default_fid));
    ASSERT_TRUE(seg_impl->HasIndex(geo_null_fid));

    auto default_rtree_pw = seg_impl->get_indexing_record()
                                .get_field_indexing(geo_default_fid)
                                .get_segment_indexing();
    auto* default_rtree =
        dynamic_cast<index::RTreeIndex<std::string>*>(default_rtree_pw.get());
    ASSERT_NE(default_rtree, nullptr);

    auto null_rtree_pw = seg_impl->get_indexing_record()
                             .get_field_indexing(geo_null_fid)
                             .get_segment_indexing();
    auto* null_rtree =
        dynamic_cast<index::RTreeIndex<std::string>*>(null_rtree_pw.get());
    ASSERT_NE(null_rtree, nullptr);

    Geometry near_box(geos_ctx, "POLYGON ((0 0, 2 0, 2 3, 0 3, 0 0))");
    Geometry far_box(geos_ctx, "POLYGON ((10 10, 12 10, 12 12, 10 12, 10 10))");

    // Immediately after reload + FillAbsentFields: all N historical rows carry
    // the default point in geo_default and are null in geo_null.
    EXPECT_EQ(default_rtree->Count(), N);
    EXPECT_EQ(default_rtree->IsNotNull().count(), static_cast<size_t>(N));
    std::vector<int64_t> candidates;
    default_rtree->QueryCandidates(
        proto::plan::GISFunctionFilterExpr_GISOp_Intersects,
        near_box,
        candidates);
    std::sort(candidates.begin(), candidates.end());
    ASSERT_EQ(candidates.size(), static_cast<size_t>(N));
    for (int64_t i = 0; i < N; ++i) {
        EXPECT_EQ(candidates[i], i);
    }

    candidates.clear();
    default_rtree->QueryCandidates(
        proto::plan::GISFunctionFilterExpr_GISOp_Intersects,
        far_box,
        candidates);
    EXPECT_TRUE(candidates.empty());

    EXPECT_EQ(null_rtree->Count(), N);
    EXPECT_EQ(null_rtree->IsNotNull().count(), 0);
    candidates.clear();
    null_rtree->QueryCandidates(
        proto::plan::GISFunctionFilterExpr_GISOp_Intersects,
        near_box,
        candidates);
    EXPECT_TRUE(candidates.empty());

    // Post-reload inserts at offsets N and N+1.
    constexpr int64_t M = 2;
    auto post_data = DataGen(schema_v1_, M, /*seed=*/72, /*ts_offset=*/N);
    AppendGeometryFieldData(post_data.raw_,
                            geo_default_fid,
                            "geo_default",
                            {far_wkb, ""},
                            {true, false});
    AppendGeometryFieldData(post_data.raw_,
                            geo_null_fid,
                            "geo_null",
                            {default_wkb, ""},
                            {true, false});
    auto reserved = segment->PreInsert(M);
    ASSERT_EQ(reserved, N);
    segment->Insert(reserved,
                    M,
                    post_data.row_ids_.data(),
                    post_data.timestamps_.data(),
                    post_data.raw_);

    EXPECT_EQ(default_rtree->Count(), N + M);
    auto default_valid_after = default_rtree->IsNotNull();
    ASSERT_EQ(default_valid_after.size(), static_cast<size_t>(N + M));
    EXPECT_EQ(default_valid_after.count(), static_cast<size_t>(N + 1));
    EXPECT_TRUE(default_valid_after[N]);
    EXPECT_FALSE(default_valid_after[N + 1]);

    candidates.clear();
    default_rtree->QueryCandidates(
        proto::plan::GISFunctionFilterExpr_GISOp_Intersects,
        near_box,
        candidates);
    ASSERT_EQ(candidates.size(), static_cast<size_t>(N));

    candidates.clear();
    default_rtree->QueryCandidates(
        proto::plan::GISFunctionFilterExpr_GISOp_Intersects,
        far_box,
        candidates);
    ASSERT_EQ(candidates.size(), 1);
    EXPECT_EQ(candidates[0], N);

    EXPECT_EQ(null_rtree->Count(), N + M);
    auto null_valid_after = null_rtree->IsNotNull();
    ASSERT_EQ(null_valid_after.size(), static_cast<size_t>(N + M));
    EXPECT_EQ(null_valid_after.count(), 1);
    for (int64_t i = 0; i < N; ++i) {
        EXPECT_FALSE(null_valid_after[i]);
    }
    EXPECT_TRUE(null_valid_after[N]);
    EXPECT_FALSE(null_valid_after[N + 1]);

    candidates.clear();
    null_rtree->QueryCandidates(
        proto::plan::GISFunctionFilterExpr_GISOp_Intersects,
        near_box,
        candidates);
    ASSERT_EQ(candidates.size(), 1);
    EXPECT_EQ(candidates[0], N);
}
