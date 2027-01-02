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
#include "expr/ITypeExpr.h"
#include "index/Meta.h"
#include "index/contracts/query/INullReader.h"
#include "index/contracts/query/ISpatialReader.h"
#include "index/contracts/query/ITextMatchReader.h"
#include "index/test_utils/TextMatch.h"
#include "knowhere/comp/index_param.h"
#include "query/PlanImpl.h"
#include "segcore/SegmentGrowingImpl.h"
#include "test_utils/DataGen.h"
#include "test_utils/GenExprProto.h"
#include "test_utils/ManifestTestUtil.h"
#include "test_utils/SegcoreConfigUtils.h"
#include "test_utils/TmpPath.h"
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
                    data_v1.SharedRaw());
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
                    dataset.SharedRaw());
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

    EXPECT_ANY_THROW(seg_impl->PinGrowingIndex(nullptr, text_fid).Reader());

    seg_impl->Reopen(schema_v2);

    ASSERT_NO_THROW(seg_impl->PinGrowingIndex(nullptr, text_fid).Reader());
    auto pw = seg_impl->PinGrowingIndex(nullptr, text_fid);
    auto* index =
        dynamic_cast<const milvus::index::ITextMatchReader*>(&pw.Reader());
    ASSERT_NE(index, nullptr);

    // No explicit Commit/Reload: Reopen already made the backfill visible.
    // No default value -> all rows null, nothing matches.
    EXPECT_EQ(index::test::TextHits(*index, "anything").count(), 0);
    auto* null_reader =
        dynamic_cast<const milvus::index::INullReader*>(&pw.Reader());
    ASSERT_NE(null_reader, nullptr);
    auto not_null = null_reader->IsNotNull();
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
                    dataset.SharedRaw());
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

    auto pw = seg_impl->PinGrowingIndex(nullptr, text_fid);
    auto* index =
        dynamic_cast<const milvus::index::ITextMatchReader*>(&pw.Reader());
    ASSERT_NE(index, nullptr);

    // No explicit Commit/Reload: every old row carries the default text.
    EXPECT_EQ(index::test::TextHits(*index, "default").count(),
              static_cast<size_t>(N));
    EXPECT_EQ(index::test::TextHits(*index, "absent-token").count(), 0);
    auto* null_reader =
        dynamic_cast<const milvus::index::INullReader*>(&pw.Reader());
    ASSERT_NE(null_reader, nullptr);
    auto not_null = null_reader->IsNotNull();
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
                    dataset.SharedRaw());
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

    auto null_pw = seg_impl->PinGrowingIndex(nullptr, null_fid);
    ASSERT_TRUE(static_cast<bool>(null_pw));
    auto* null_index =
        dynamic_cast<const milvus::index::ITextMatchReader*>(&null_pw.Reader());
    ASSERT_NE(null_index, nullptr);
    EXPECT_EQ(index::test::TextHits(*null_index, "anything").count(), 0);
    auto* null_reader =
        dynamic_cast<const milvus::index::INullReader*>(&null_pw.Reader());
    ASSERT_NE(null_reader, nullptr);
    EXPECT_EQ(null_reader->IsNotNull().count(), 0);

    auto default_pw = seg_impl->PinGrowingIndex(nullptr, default_fid);
    ASSERT_TRUE(static_cast<bool>(default_pw));
    auto* default_index = dynamic_cast<const milvus::index::ITextMatchReader*>(
        &default_pw.Reader());
    ASSERT_NE(default_index, nullptr);
    EXPECT_EQ(index::test::TextHits(*default_index, "default").count(),
              static_cast<size_t>(N));
    auto* default_null_reader =
        dynamic_cast<const milvus::index::INullReader*>(&default_pw.Reader());
    ASSERT_NE(default_null_reader, nullptr);
    EXPECT_EQ(default_null_reader->IsNotNull().count(), static_cast<size_t>(N));
}

namespace {

constexpr int64_t kTextCommitAfterTestMs = 60 * 60 * 1000;

SegmentGrowingPtr
CreateGrowingSegmentWithTextCommitInterval(
    SchemaPtr schema,
    int64_t commit_interval_ms,
    IndexMetaPtr index_meta = milvus::empty_index_meta,
    int64_t segment_id = 1) {
    ScopedSegcoreConfigRestore restore;
    SegcoreConfig::default_config().set_growing_text_commit_interval_ms(
        commit_interval_ms);
    return CreateGrowingSegment(
        std::move(schema), std::move(index_meta), segment_id);
}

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
    auto* scalars = fd->mutable_scalars();
    auto* strings = scalars->mutable_string_data();
    for (const auto& val : values) {
        strings->add_data(val);
    }
    for (bool v : valid_data) {
        scalars->add_valid_data(v);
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
    auto* scalars = fd->mutable_scalars();
    auto* geoms = scalars->mutable_geometry_data();
    for (const auto& wkb : wkb_values) {
        geoms->add_data(wkb);
    }
    for (bool v : valid_data) {
        scalars->add_valid_data(v);
    }
}

}  // namespace

// #57177: Reopen may rewrite the same raw range if staging a new index fails.
TEST_F(SchemaReopenTest, ReopenRetryCountsBackfilledVarcharBytesOnce) {
    constexpr int64_t rows = 4;
    auto segment = CreateGrowingSegment(schema_v1_, empty_index_meta);
    auto insert_old = [&] {
        auto data =
            DataGen(schema_v1_, rows, /*seed=*/17, segment->get_row_count());
        segment->Insert(segment->PreInsert(rows),
                        rows,
                        data.row_ids_.data(),
                        data.timestamps_.data(),
                        data.SharedRaw());
    };
    insert_old();
    const auto batch_bytes = segment->GetMemoryUsageInBytes();

    auto make_schema = [&](std::map<std::string, std::string> params) {
        auto schema = std::make_shared<Schema>(*schema_v1_);
        schema->set_schema_version(2);
        DefaultValueType value;
        value.set_string_data(std::string(10, 'a'));
        schema->AddDebugVarcharField(FieldName("description"),
                                     DataType::VARCHAR,
                                     256,
                                     /*nullable=*/true,
                                     /*enable_match=*/true,
                                     /*enable_analyzer=*/true,
                                     params,
                                     value);
        schema->AddDebugField("note", DataType::VARCHAR, /*nullable=*/true);
        return schema;
    };
    auto schema = make_schema({});
    const auto description = schema->get_field_id(FieldName("description"));
    const auto note = schema->get_field_id(FieldName("note"));

    // The invalid analyzer fails after the raw column has been filled.
    auto bad_schema = make_schema({{"analyzer_params", "{not valid json"}});
    ASSERT_ANY_THROW(segment->Reopen(bad_schema));
    ASSERT_EQ(segment->get_schema_snapshot()->get_schema_version(), 1);
    auto* impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(impl, nullptr);
    ASSERT_FALSE(impl->get_insert_record().get_data_base(description)->empty());

    // The retry must account for the new suffix without counting the prefix twice.
    insert_old();
    const auto history = 2 * rows;
    segment->Reopen(schema);
    EXPECT_EQ(segment->GetMemoryUsageInBytes(), 2 * batch_bytes + history * 10);
    EXPECT_EQ(segment->get_field_avg_size(description), 10);
    EXPECT_EQ(segment->get_field_avg_size(note), 0);

    // Historical NULLs contribute zero bytes but count in the denominator.
    auto post =
        DataGen(schema_v1_, history, /*seed=*/42, /*ts_offset=*/history);
    for (const auto field : {description, note}) {
        AppendStringFieldData(
            post.raw_,
            field,
            (*schema)[field].get_name().get(),
            DataType::VARCHAR,
            std::vector<std::string>(history, std::string(30, 'b')),
            std::vector<bool>(history, true));
    }
    segment->Insert(segment->PreInsert(history),
                    history,
                    post.row_ids_.data(),
                    post.timestamps_.data(),
                    post.SharedRaw());
    EXPECT_EQ(segment->get_field_avg_size(description), 20);
    EXPECT_EQ(segment->get_field_avg_size(note), 15);
}

TEST_F(SchemaReopenTest, BackfilledAverageIsIndependentOfInsertBatchSize) {
    constexpr int64_t rows = 32;
    auto schema = std::make_shared<Schema>(*schema_v1_);
    schema->set_schema_version(2);
    const auto note =
        schema->AddDebugField("note", DataType::VARCHAR, /*nullable=*/true);

    // Each 30-byte insert alone rounds to zero against the 32 historical
    // NULLs. Reading that rounded average must not lose the accumulated bytes.
    for (const auto batch : {int64_t{1}, rows}) {
        auto segment = CreateGrowingSegment(schema_v1_, empty_index_meta);
        auto old = DataGen(schema_v1_, rows);
        segment->Insert(segment->PreInsert(rows),
                        rows,
                        old.row_ids_.data(),
                        old.timestamps_.data(),
                        old.SharedRaw());
        segment->Reopen(schema);
        EXPECT_EQ(segment->get_field_avg_size(note), 0);
        const auto* impl =
            dynamic_cast<const SegmentGrowingImpl*>(segment.get());
        ASSERT_NE(impl, nullptr);
        // Compare the same segment with and without the new field. Count
        // both memory and file bytes so this also covers growing mmap.
        auto note_charge = [&] {
            const auto base = impl->EstimateSegmentResourceUsage(*schema_v1_);
            const auto full = impl->EstimateSegmentResourceUsage();
            return (full.memory_bytes + full.file_bytes) -
                   (base.memory_bytes + base.file_bytes);
        };

        for (int64_t n = 0; n < rows; n += batch) {
            auto data = DataGen(schema_v1_, batch, /*seed=*/42, rows + n);
            AppendStringFieldData(
                data.raw_,
                note,
                "note",
                DataType::VARCHAR,
                std::vector<std::string>(batch, std::string(30, 'b')),
                std::vector<bool>(batch, true));
            segment->Insert(segment->PreInsert(batch),
                            batch,
                            data.row_ids_.data(),
                            data.timestamps_.data(),
                            data.SharedRaw());
            const auto inserted = n + batch;
            EXPECT_EQ(segment->get_field_avg_size(note),
                      inserted * 30 / (rows + inserted));
            // Even the first 30 bytes must be charged when the average
            // truncates to zero. The estimator applies a 1.2 safety margin.
            EXPECT_EQ(note_charge(), inserted * 36);
        }

        // Simulate a batch recorded in the counters but not yet published.
        // Half of the 960 bytes are attributable to the visible rows.
        segment->set_field_avg_size(note, 2 * rows, 0);
        EXPECT_EQ(note_charge(), rows * 36 / 2);
    }
}

TEST_F(SchemaReopenTest,
       FilteredVarcharChecksMaterializedSizeAfterNullBackfill) {
    constexpr int64_t rows = 32;
    auto segment = CreateGrowingSegment(schema_v1_, empty_index_meta);
    auto old = DataGen(schema_v1_, rows);
    segment->Insert(segment->PreInsert(rows),
                    rows,
                    old.row_ids_.data(),
                    old.timestamps_.data(),
                    old.SharedRaw());
    auto schema = std::make_shared<Schema>(*schema_v1_);
    schema->set_schema_version(2);
    const auto note =
        schema->AddDebugField("note", DataType::VARCHAR, /*nullable=*/true);
    segment->Reopen(schema);

    const std::string value(4096, 'x');
    auto data = DataGen(schema_v1_, 1, /*seed=*/42, /*ts_offset=*/rows);
    AppendStringFieldData(
        data.raw_, note, "note", DataType::VARCHAR, {value}, {true});
    segment->Insert(segment->PreInsert(1),
                    1,
                    data.row_ids_.data(),
                    data.timestamps_.data(),
                    data.SharedRaw());

    query::RetrievePlan plan(schema);
    plan.plan_node_ = std::make_unique<query::RetrievePlanNode>();
    plan.plan_node_->plannodes_ =
        milvus::test::CreateRetrievePlanByExpr(std::make_shared<expr::NullExpr>(
            expr::ColumnInfo(note, DataType::VARCHAR, {}, true),
            proto::plan::NullExpr_NullOp_IsNotNull));
    plan.field_ids_ = {note};
    const SegmentInterface& reader = *segment;
    auto result = reader.Retrieve(nullptr, &plan, MAX_TIMESTAMP, 8192, false);
    ASSERT_EQ(result->offset_size(), 1);
    ASSERT_EQ(result->fields_data_size(), 1);
    EXPECT_EQ(result->fields_data(0).scalars().string_data().data(0), value);

    // The single selected value exceeds the budget even though the segment
    // average passes the preflight check.
    ASSERT_EQ(segment->get_field_avg_size(note), 4096 / (rows + 1));
    try {
        reader.Retrieve(nullptr, &plan, MAX_TIMESTAMP, 1024, false);
        FAIL() << "expected the decoded result to exceed the byte budget";
    } catch (const SegcoreError& err) {
        EXPECT_EQ(err.get_error_code(), RetrieveError);
    }
}

TEST_F(SchemaReopenTest, ManifestLoadAccountsForAbsentVarchar) {
    schema_v1_->AddField(
        FieldName("RowID"), RowFieldID, DataType::INT64, false, std::nullopt);
    schema_v1_->AddField(FieldName("Timestamp"),
                         TimestampFieldID,
                         DataType::INT64,
                         false,
                         std::nullopt);
    milvus::test::TmpPath path;
    milvus::test::V3SegmentTestData data(
        schema_v1_, 1, 4, 128, TestLocalPath, path.get().string());
    proto::segcore::SegmentLoadInfo info;
    info.set_segmentid(3);
    info.set_storageversion(STORAGE_V3);
    info.set_num_of_rows(data.TotalRows());
    info.set_manifest_path(data.ManifestPathJson());

    auto schema_v2 = std::make_shared<Schema>(*schema_v1_);
    schema_v2->set_schema_version(2);
    DefaultValueType value;
    value.set_string_data("sample");
    const auto field = schema_v2->AddDebugFieldWithDefaultValue(
        "description", DataType::VARCHAR, value);

    auto load = [&](const SchemaPtr& schema) {
        auto segment =
            CreateGrowingSegment(schema, empty_index_meta, info.segmentid());
        segment->SetLoadInfo(info);
        milvus::tracer::TraceContext trace_ctx;
        segment->Load(trace_ctx, nullptr);
        return segment;
    };
    const auto before = load(schema_v1_)->GetMemoryUsageInBytes();
    auto segment = load(schema_v2);
    ASSERT_EQ(segment->get_row_count(), data.TotalRows());
    EXPECT_EQ(segment->get_field_avg_size(field), value.string_data().size());
    EXPECT_EQ(segment->GetMemoryUsageInBytes(),
              before + data.TotalRows() * value.string_data().size());
}

// #56915: Growing segment reload from binlogs written before AddField adds a
// nullable enable_match VARCHAR with default_value must backfill the growing
// text index for historical rows (and publish them immediately via FlushAll)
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

    auto segment =
        CreateGrowingSegmentWithTextCommitInterval(schema_v2, /*interval=*/0);
    auto* seg_impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(seg_impl, nullptr);

    constexpr int64_t N = 20;
    auto dataset = DataGen(schema_v1_, N, /*seed=*/21);
    LoadGeneratedDataIntoSegment(dataset, seg_impl);
    ASSERT_EQ(segment->get_row_count(), N);
    EXPECT_EQ(segment->get_field_avg_size(text_fid),
              default_value.string_data().size());

    milvus::OpContext op_ctx;
    auto pw = seg_impl->PinGrowingIndex(&op_ctx, text_fid);
    ASSERT_TRUE(static_cast<bool>(pw));
    EXPECT_EQ(pw.CoveredRowEnd(), N);
    EXPECT_EQ(pw.Reader().Count(), N);
    auto* index =
        dynamic_cast<const milvus::index::ITextMatchReader*>(&pw.Reader());
    ASSERT_NE(index, nullptr);
    auto* null_reader =
        dynamic_cast<const milvus::index::INullReader*>(&pw.Reader());
    ASSERT_NE(null_reader, nullptr);

    auto match_default = index::test::TextHits(*index, "default");
    ASSERT_EQ(match_default.size(), static_cast<size_t>(N));
    EXPECT_EQ(match_default.count(), static_cast<size_t>(N));
    EXPECT_EQ(index::test::TextHits(*index, "absent-token").count(), 0);
    auto not_null = null_reader->IsNotNull();
    ASSERT_EQ(not_null.size(), static_cast<size_t>(N));
    EXPECT_EQ(not_null.count(), static_cast<size_t>(N));

    // Calling FillAbsentFields again (as Load() does) must be an idempotent
    // no-op (no double-indexing).
    seg_impl->FillAbsentFields();
    auto pw_after_fill = seg_impl->PinGrowingIndex(&op_ctx, text_fid);
    ASSERT_TRUE(static_cast<bool>(pw_after_fill));
    EXPECT_EQ(pw_after_fill.CoveredRowEnd(), N);
    EXPECT_EQ(pw_after_fill.Reader().Count(), N);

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
                    post_data.SharedRaw());

    auto pw_after = seg_impl->PinGrowingIndex(&op_ctx, text_fid);
    ASSERT_TRUE(static_cast<bool>(pw_after));
    EXPECT_EQ(pw_after.CoveredRowEnd(), N + M);
    EXPECT_EQ(pw_after.Reader().Count(), N + M);
    auto* index_after = dynamic_cast<const milvus::index::ITextMatchReader*>(
        &pw_after.Reader());
    ASSERT_NE(index_after, nullptr);
    auto* null_after =
        dynamic_cast<const milvus::index::INullReader*>(&pw_after.Reader());
    ASSERT_NE(null_after, nullptr);

    auto match_alpha = index::test::TextHits(*index_after, "alpha");
    ASSERT_EQ(match_alpha.size(), static_cast<size_t>(N + M));
    EXPECT_EQ(match_alpha.count(), 1);
    EXPECT_TRUE(match_alpha[N]);

    auto match_default_after = index::test::TextHits(*index_after, "default");
    ASSERT_EQ(match_default_after.size(), static_cast<size_t>(N + M));
    EXPECT_EQ(match_default_after.count(), static_cast<size_t>(N + 1));
    for (int64_t i = 0; i < N; ++i) {
        EXPECT_TRUE(match_default_after[i]);
    }
    EXPECT_FALSE(match_default_after[N]);
    EXPECT_FALSE(match_default_after[N + 1]);
    EXPECT_TRUE(match_default_after[N + 2]);

    auto not_null_after = null_after->IsNotNull();
    ASSERT_EQ(not_null_after.size(), static_cast<size_t>(N + M));
    EXPECT_EQ(not_null_after.count(), static_cast<size_t>(N + 2));
    EXPECT_TRUE(not_null_after[N]);
    EXPECT_FALSE(not_null_after[N + 1]);
    EXPECT_TRUE(not_null_after[N + 2]);
}

// #56915: Growing reload with an absent nullable enable_match VARCHAR WITHOUT
// default_value must register [0, N) null docs so historical rows stay null and
// post-reload inserts land at exact offsets [N, N + M) without clipping.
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

    auto segment =
        CreateGrowingSegmentWithTextCommitInterval(schema_v2, /*interval=*/0);
    auto* seg_impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(seg_impl, nullptr);

    constexpr int64_t N = 20;
    auto dataset = DataGen(schema_v1_, N, /*seed=*/31);
    LoadGeneratedDataIntoSegment(dataset, seg_impl);
    ASSERT_EQ(segment->get_row_count(), N);

    seg_impl->FillAbsentFields();

    milvus::OpContext op_ctx;
    auto pw = seg_impl->PinGrowingIndex(&op_ctx, text_fid);
    ASSERT_TRUE(static_cast<bool>(pw));
    EXPECT_EQ(pw.CoveredRowEnd(), N);
    EXPECT_EQ(pw.Reader().Count(), N);
    auto* index =
        dynamic_cast<const milvus::index::ITextMatchReader*>(&pw.Reader());
    ASSERT_NE(index, nullptr);
    auto* null_reader =
        dynamic_cast<const milvus::index::INullReader*>(&pw.Reader());
    ASSERT_NE(null_reader, nullptr);

    EXPECT_EQ(index::test::TextHits(*index, "anything").count(), 0);
    auto not_null = null_reader->IsNotNull();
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
                    post_data.SharedRaw());

    auto pw_after = seg_impl->PinGrowingIndex(&op_ctx, text_fid);
    ASSERT_TRUE(static_cast<bool>(pw_after));
    EXPECT_EQ(pw_after.CoveredRowEnd(), N + M);
    EXPECT_EQ(pw_after.Reader().Count(), N + M);
    auto* index_after = dynamic_cast<const milvus::index::ITextMatchReader*>(
        &pw_after.Reader());
    ASSERT_NE(index_after, nullptr);
    auto* null_after =
        dynamic_cast<const milvus::index::INullReader*>(&pw_after.Reader());
    ASSERT_NE(null_after, nullptr);

    auto match_reload = index::test::TextHits(*index_after, "reload");
    ASSERT_EQ(match_reload.size(), static_cast<size_t>(N + M));
    EXPECT_EQ(match_reload.count(), 1);
    EXPECT_TRUE(match_reload[N]);

    auto match_needle = index::test::TextHits(*index_after, "needle");
    ASSERT_EQ(match_needle.size(), static_cast<size_t>(N + M));
    EXPECT_EQ(match_needle.count(), 1);
    EXPECT_TRUE(match_needle[N + 2]);

    auto not_null_after = null_after->IsNotNull();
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
// LoadFieldData must NOT be double-indexed (and must flush immediately even
// under a long commit interval), while a sibling absent enable_match field IS
// backfilled and flushed immediately.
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

    // Long commit interval proves LoadFieldData forces FlushAll() on reload
    // without waiting for the periodic text commit timer.
    auto segment = CreateGrowingSegmentWithTextCommitInterval(
        schema_v2, kTextCommitAfterTestMs);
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
    auto existing_pw = seg_impl->PinGrowingIndex(&op_ctx, existing_fid);
    ASSERT_TRUE(static_cast<bool>(existing_pw));
    EXPECT_EQ(existing_pw.CoveredRowEnd(), N);
    EXPECT_EQ(existing_pw.Reader().Count(), N);
    auto* existing_index = dynamic_cast<const milvus::index::ITextMatchReader*>(
        &existing_pw.Reader());
    ASSERT_NE(existing_index, nullptr);
    auto* existing_null =
        dynamic_cast<const milvus::index::INullReader*>(&existing_pw.Reader());
    ASSERT_NE(existing_null, nullptr);
    EXPECT_EQ(index::test::TextHits(*existing_index, "present").count(),
              static_cast<size_t>(N / 2));
    EXPECT_EQ(index::test::TextHits(*existing_index, "unused").count(), 0);
    auto existing_valid = existing_null->IsNotNull();
    ASSERT_EQ(existing_valid.size(), static_cast<size_t>(N));
    EXPECT_EQ(existing_valid.count(), static_cast<size_t>(N / 2));

    auto added_pw = seg_impl->PinGrowingIndex(&op_ctx, added_fid);
    ASSERT_TRUE(static_cast<bool>(added_pw));
    EXPECT_EQ(added_pw.CoveredRowEnd(), N);
    EXPECT_EQ(added_pw.Reader().Count(), N);
    auto* added_index = dynamic_cast<const milvus::index::ITextMatchReader*>(
        &added_pw.Reader());
    ASSERT_NE(added_index, nullptr);
    auto* added_null =
        dynamic_cast<const milvus::index::INullReader*>(&added_pw.Reader());
    ASSERT_NE(added_null, nullptr);
    EXPECT_EQ(index::test::TextHits(*added_index, "backfilled").count(),
              static_cast<size_t>(N));
    EXPECT_EQ(added_null->IsNotNull().count(), static_cast<size_t>(N));
}

// #56915: Newly added nullable DataType::TEXT fields with enable_match=true
// (both without default_value and with default_value) must get their growing
// text index backfilled on growing reload so historical rows are queryable and
// post-reload inserts align at the exact offsets.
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
    std::map<std::string, std::string> default_analyzer_params;
    DefaultValueType default_text;
    default_text.set_string_data("sample default lob text");
    auto text_default_fid =
        schema_v2->AddDebugVarcharField(FieldName("doc_text_default"),
                                        DataType::TEXT,
                                        /*max_length=*/65535,
                                        /*nullable=*/true,
                                        /*enable_match=*/true,
                                        /*enable_analyzer=*/true,
                                        default_analyzer_params,
                                        std::make_optional(default_text));
    schema_v2->set_primary_field_id(pk_fid);
    schema_v2->set_schema_version(2);

    auto segment =
        CreateGrowingSegmentWithTextCommitInterval(schema_v2, /*interval=*/0);
    auto* seg_impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(seg_impl, nullptr);

    constexpr int64_t N = 15;
    auto dataset = DataGen(schema_v1_, N, /*seed=*/51);
    LoadGeneratedDataIntoSegment(dataset, seg_impl);
    ASSERT_EQ(segment->get_row_count(), N);

    EXPECT_EQ(segment->get_field_avg_size(text_default_fid),
              default_text.string_data().size());
    seg_impl->FillAbsentFields();

    milvus::OpContext op_ctx;
    auto pw = seg_impl->PinGrowingIndex(&op_ctx, text_fid);
    ASSERT_TRUE(static_cast<bool>(pw));
    EXPECT_EQ(pw.CoveredRowEnd(), N);
    EXPECT_EQ(pw.Reader().Count(), N);
    auto* index =
        dynamic_cast<const milvus::index::ITextMatchReader*>(&pw.Reader());
    ASSERT_NE(index, nullptr);
    auto* null_reader =
        dynamic_cast<const milvus::index::INullReader*>(&pw.Reader());
    ASSERT_NE(null_reader, nullptr);
    EXPECT_EQ(index::test::TextHits(*index, "anything").count(), 0);
    auto not_null = null_reader->IsNotNull();
    ASSERT_EQ(not_null.size(), static_cast<size_t>(N));
    EXPECT_EQ(not_null.count(), 0);

    auto default_pw = seg_impl->PinGrowingIndex(&op_ctx, text_default_fid);
    ASSERT_TRUE(static_cast<bool>(default_pw));
    EXPECT_EQ(default_pw.CoveredRowEnd(), N);
    EXPECT_EQ(default_pw.Reader().Count(), N);
    auto* default_index = dynamic_cast<const milvus::index::ITextMatchReader*>(
        &default_pw.Reader());
    ASSERT_NE(default_index, nullptr);
    auto* default_null =
        dynamic_cast<const milvus::index::INullReader*>(&default_pw.Reader());
    ASSERT_NE(default_null, nullptr);
    EXPECT_EQ(index::test::TextHits(*default_index, "default").count(),
              static_cast<size_t>(N));
    auto default_not_null = default_null->IsNotNull();
    ASSERT_EQ(default_not_null.size(), static_cast<size_t>(N));
    EXPECT_EQ(default_not_null.count(), static_cast<size_t>(N));

    constexpr int64_t M = 2;
    auto post_data = DataGen(schema_v1_, M, /*seed=*/52, /*ts_offset=*/N);
    AppendStringFieldData(post_data.raw_,
                          text_fid,
                          "doc_text",
                          DataType::TEXT,
                          {"text lob token", ""},
                          {true, false});
    AppendStringFieldData(post_data.raw_,
                          text_default_fid,
                          "doc_text_default",
                          DataType::TEXT,
                          {"override lob token", ""},
                          {true, false});
    auto reserved = segment->PreInsert(M);
    ASSERT_EQ(reserved, N);
    segment->Insert(reserved,
                    M,
                    post_data.row_ids_.data(),
                    post_data.timestamps_.data(),
                    post_data.SharedRaw());

    auto pw_after = seg_impl->PinGrowingIndex(&op_ctx, text_fid);
    ASSERT_TRUE(static_cast<bool>(pw_after));
    EXPECT_EQ(pw_after.CoveredRowEnd(), N + M);
    EXPECT_EQ(pw_after.Reader().Count(), N + M);
    auto* index_after = dynamic_cast<const milvus::index::ITextMatchReader*>(
        &pw_after.Reader());
    ASSERT_NE(index_after, nullptr);
    auto* null_after =
        dynamic_cast<const milvus::index::INullReader*>(&pw_after.Reader());
    ASSERT_NE(null_after, nullptr);

    auto match = index::test::TextHits(*index_after, "lob");
    ASSERT_EQ(match.size(), static_cast<size_t>(N + M));
    EXPECT_EQ(match.count(), 1);
    EXPECT_TRUE(match[N]);
    auto not_null_after = null_after->IsNotNull();
    ASSERT_EQ(not_null_after.size(), static_cast<size_t>(N + M));
    EXPECT_EQ(not_null_after.count(), 1);
    EXPECT_TRUE(not_null_after[N]);

    auto default_pw_after =
        seg_impl->PinGrowingIndex(&op_ctx, text_default_fid);
    ASSERT_TRUE(static_cast<bool>(default_pw_after));
    EXPECT_EQ(default_pw_after.CoveredRowEnd(), N + M);
    EXPECT_EQ(default_pw_after.Reader().Count(), N + M);
    auto* default_index_after =
        dynamic_cast<const milvus::index::ITextMatchReader*>(
            &default_pw_after.Reader());
    ASSERT_NE(default_index_after, nullptr);
    auto* default_null_after = dynamic_cast<const milvus::index::INullReader*>(
        &default_pw_after.Reader());
    ASSERT_NE(default_null_after, nullptr);

    auto default_match = index::test::TextHits(*default_index_after, "default");
    ASSERT_EQ(default_match.size(), static_cast<size_t>(N + M));
    EXPECT_EQ(default_match.count(), static_cast<size_t>(N));
    auto override_match =
        index::test::TextHits(*default_index_after, "override");
    ASSERT_EQ(override_match.size(), static_cast<size_t>(N + M));
    EXPECT_EQ(override_match.count(), 1);
    EXPECT_TRUE(override_match[N]);
    auto default_valid_after = default_null_after->IsNotNull();
    ASSERT_EQ(default_valid_after.size(), static_cast<size_t>(N + M));
    EXPECT_EQ(default_valid_after.count(), static_cast<size_t>(N + 1));
    EXPECT_TRUE(default_valid_after[N]);
    EXPECT_FALSE(default_valid_after[N + 1]);
}

// #56915: Newly added element-nullable StructArray VARCHAR subfield with
// enable_match=true must backfill element-domain null docs across [0, N) on
// growing reload so post-reload inserts align at element offset E instead of
// stalling behind an unaccepted [0, N) prefix.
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

    auto segment =
        CreateGrowingSegmentWithTextCommitInterval(schema_v2, /*interval=*/0);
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
    auto pw = seg_impl->PinGrowingIndex(&op_ctx, body_fid);
    ASSERT_TRUE(static_cast<bool>(pw));
    EXPECT_EQ(pw.CoveredRowEnd(), N);
    EXPECT_EQ(pw.Reader().Count(), E);
    auto* index =
        dynamic_cast<const milvus::index::ITextMatchReader*>(&pw.Reader());
    ASSERT_NE(index, nullptr);
    auto* null_reader =
        dynamic_cast<const milvus::index::INullReader*>(&pw.Reader());
    ASSERT_NE(null_reader, nullptr);

    EXPECT_EQ(index::test::TextHits(*index, "anything").count(), 0);
    auto not_null = null_reader->IsNotNull();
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
                    post_data.SharedRaw());

    auto pw_after = seg_impl->PinGrowingIndex(&op_ctx, body_fid);
    ASSERT_TRUE(static_cast<bool>(pw_after));
    EXPECT_EQ(pw_after.CoveredRowEnd(), N + 1);
    EXPECT_EQ(pw_after.Reader().Count(), E + 2);
    auto* index_after = dynamic_cast<const milvus::index::ITextMatchReader*>(
        &pw_after.Reader());
    ASSERT_NE(index_after, nullptr);
    auto* null_after =
        dynamic_cast<const milvus::index::INullReader*>(&pw_after.Reader());
    ASSERT_NE(null_after, nullptr);

    auto match = index::test::TextHits(*index_after, "struct");
    ASSERT_EQ(match.size(), static_cast<size_t>(E + 2));
    EXPECT_EQ(match.count(), 1);
    EXPECT_TRUE(match[E]);

    auto not_null_after = null_after->IsNotNull();
    ASSERT_EQ(not_null_after.size(), static_cast<size_t>(E + 2));
    EXPECT_EQ(not_null_after.count(), 1);
    for (int64_t i = 0; i < E; ++i) {
        EXPECT_FALSE(not_null_after[i]);
    }
    EXPECT_TRUE(not_null_after[E]);
    EXPECT_FALSE(not_null_after[E + 1]);
}

// Sibling regression for #56915: growing reload with absent GEOMETRY fields
// (both default_value and nullable-without-default) must feed backfilled rows
// into the growing R-Tree spatial index and publish them immediately, while
// preserving row alignment across post-reload inserts.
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

    ScopedSegcoreConfigRestore restore;
    SegcoreConfig::default_config().set_enable_interim_segment_index(true);
    auto segment = CreateGrowingSegment(schema_v2,
                                        index_meta,
                                        /*segment_id=*/1,
                                        SegcoreConfig::default_config());
    auto* seg_impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(seg_impl, nullptr);

    auto dataset = DataGen(schema_v1_, N, /*seed=*/71);
    LoadGeneratedDataIntoSegment(dataset, seg_impl);
    ASSERT_EQ(segment->get_row_count(), N);

    seg_impl->FillAbsentFields();

    ASSERT_TRUE(seg_impl->HasIndex(geo_default_fid));
    ASSERT_TRUE(seg_impl->HasIndex(geo_null_fid));

    milvus::OpContext op_ctx;
    auto default_rtree_pw = seg_impl->PinGrowingIndex(&op_ctx, geo_default_fid);
    ASSERT_TRUE(static_cast<bool>(default_rtree_pw));
    EXPECT_EQ(default_rtree_pw.CoveredRowEnd(), N);
    EXPECT_EQ(default_rtree_pw.Reader().Count(), N);
    auto* default_rtree = dynamic_cast<const milvus::index::ISpatialReader*>(
        &default_rtree_pw.Reader());
    ASSERT_NE(default_rtree, nullptr);
    auto* default_null = dynamic_cast<const milvus::index::INullReader*>(
        &default_rtree_pw.Reader());
    ASSERT_NE(default_null, nullptr);

    auto null_rtree_pw = seg_impl->PinGrowingIndex(&op_ctx, geo_null_fid);
    ASSERT_TRUE(static_cast<bool>(null_rtree_pw));
    EXPECT_EQ(null_rtree_pw.CoveredRowEnd(), N);
    EXPECT_EQ(null_rtree_pw.Reader().Count(), N);
    auto* null_rtree = dynamic_cast<const milvus::index::ISpatialReader*>(
        &null_rtree_pw.Reader());
    ASSERT_NE(null_rtree, nullptr);
    auto* null_null_reader = dynamic_cast<const milvus::index::INullReader*>(
        &null_rtree_pw.Reader());
    ASSERT_NE(null_null_reader, nullptr);

    Geometry near_box(geos_ctx, "POLYGON ((0 0, 2 0, 2 3, 0 3, 0 0))");
    Geometry far_box(geos_ctx, "POLYGON ((10 10, 12 10, 12 12, 10 12, 10 10))");

    // Immediately after reload: all N historical rows carry the default point
    // in geo_default and are null in geo_null.
    EXPECT_EQ(default_null->IsNotNull().count(), static_cast<size_t>(N));
    auto near_hits = default_rtree->Candidates(
        milvus::index::SpatialOp::Intersects, near_box);
    ASSERT_EQ(near_hits.size(), static_cast<size_t>(N));
    EXPECT_EQ(near_hits.count(), static_cast<size_t>(N));
    for (int64_t i = 0; i < N; ++i) {
        EXPECT_TRUE(near_hits[i]);
    }

    auto far_hits = default_rtree->Candidates(
        milvus::index::SpatialOp::Intersects, far_box);
    ASSERT_EQ(far_hits.size(), static_cast<size_t>(N));
    EXPECT_EQ(far_hits.count(), 0);

    EXPECT_EQ(null_null_reader->IsNotNull().count(), 0);
    auto null_near_hits =
        null_rtree->Candidates(milvus::index::SpatialOp::Intersects, near_box);
    ASSERT_EQ(null_near_hits.size(), static_cast<size_t>(N));
    EXPECT_EQ(null_near_hits.count(), 0);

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
                    post_data.SharedRaw());

    auto default_pw_after = seg_impl->PinGrowingIndex(&op_ctx, geo_default_fid);
    ASSERT_TRUE(static_cast<bool>(default_pw_after));
    EXPECT_EQ(default_pw_after.CoveredRowEnd(), N + M);
    EXPECT_EQ(default_pw_after.Reader().Count(), N + M);
    auto* default_rtree_after =
        dynamic_cast<const milvus::index::ISpatialReader*>(
            &default_pw_after.Reader());
    ASSERT_NE(default_rtree_after, nullptr);
    auto* default_null_after = dynamic_cast<const milvus::index::INullReader*>(
        &default_pw_after.Reader());
    ASSERT_NE(default_null_after, nullptr);

    auto default_valid_after = default_null_after->IsNotNull();
    ASSERT_EQ(default_valid_after.size(), static_cast<size_t>(N + M));
    EXPECT_EQ(default_valid_after.count(), static_cast<size_t>(N + 1));
    EXPECT_TRUE(default_valid_after[N]);
    EXPECT_FALSE(default_valid_after[N + 1]);

    auto near_hits_after = default_rtree_after->Candidates(
        milvus::index::SpatialOp::Intersects, near_box);
    ASSERT_EQ(near_hits_after.size(), static_cast<size_t>(N + M));
    EXPECT_EQ(near_hits_after.count(), static_cast<size_t>(N));
    for (int64_t i = 0; i < N; ++i) {
        EXPECT_TRUE(near_hits_after[i]);
    }
    EXPECT_FALSE(near_hits_after[N]);
    EXPECT_FALSE(near_hits_after[N + 1]);

    auto far_hits_after = default_rtree_after->Candidates(
        milvus::index::SpatialOp::Intersects, far_box);
    ASSERT_EQ(far_hits_after.size(), static_cast<size_t>(N + M));
    EXPECT_EQ(far_hits_after.count(), 1);
    EXPECT_TRUE(far_hits_after[N]);

    auto null_pw_after = seg_impl->PinGrowingIndex(&op_ctx, geo_null_fid);
    ASSERT_TRUE(static_cast<bool>(null_pw_after));
    EXPECT_EQ(null_pw_after.CoveredRowEnd(), N + M);
    EXPECT_EQ(null_pw_after.Reader().Count(), N + M);
    auto* null_rtree_after = dynamic_cast<const milvus::index::ISpatialReader*>(
        &null_pw_after.Reader());
    ASSERT_NE(null_rtree_after, nullptr);
    auto* null_null_after = dynamic_cast<const milvus::index::INullReader*>(
        &null_pw_after.Reader());
    ASSERT_NE(null_null_after, nullptr);

    auto null_valid_after = null_null_after->IsNotNull();
    ASSERT_EQ(null_valid_after.size(), static_cast<size_t>(N + M));
    EXPECT_EQ(null_valid_after.count(), 1);
    for (int64_t i = 0; i < N; ++i) {
        EXPECT_FALSE(null_valid_after[i]);
    }
    EXPECT_TRUE(null_valid_after[N]);
    EXPECT_FALSE(null_valid_after[N + 1]);

    auto null_near_after = null_rtree_after->Candidates(
        milvus::index::SpatialOp::Intersects, near_box);
    ASSERT_EQ(null_near_after.size(), static_cast<size_t>(N + M));
    EXPECT_EQ(null_near_after.count(), 1);
    EXPECT_TRUE(null_near_after[N]);
}
