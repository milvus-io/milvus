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
#include <thread>
#include <vector>

#include "common/Geometry.h"
#include "common/IndexMeta.h"
#include "common/Schema.h"
#include "index/Meta.h"
#include "index/RTreeIndex.h"
#include "knowhere/comp/index_param.h"
#include "segcore/SegmentGrowingImpl.h"
#include "test_utils/DataGen.h"
#include "test_utils/SegcoreConfigUtils.h"
#include "test_utils/storage_test_utils.h"

using namespace milvus;
using namespace milvus::segcore;

/**
 * Test for Issue #46656: QueryNode panic with "unordered_map::at" during ProcessInsert
 *
 * Root Cause:
 * - IndexingRecord holds a const reference to Schema (schema_)
 * - When SegmentGrowingImpl::Reopen() updates schema_ to a new Schema object,
 *   the old Schema object may be destroyed
 * - IndexingRecord::schema_ becomes a dangling reference
 * - Accessing schema_.get_fields().at(fieldId) causes undefined behavior:
 *   - std::out_of_range if the hash table is partially corrupted
 *   - SIGFPE if the hash table's bucket_count becomes 0
 *
 * Fix:
 * - AppendingIndex no longer accesses internal schema_ reference
 * - Caller passes in valid field_meta from current schema
 */
class SchemaReopenTest : public testing::Test {
 protected:
    void
    SetUp() override {
        // Create initial schema V1 with vector field
        schema_v1_ = std::make_shared<Schema>();
        auto vec_fid = schema_v1_->AddDebugField(
            "vec", DataType::VECTOR_FLOAT, 128, knowhere::metric::L2);
        auto pk_fid = schema_v1_->AddDebugField("pk", DataType::INT64);
        schema_v1_->set_primary_field_id(pk_fid);
        schema_v1_->set_schema_version(1);

        // Create schema V2 with additional field
        schema_v2_ = std::make_shared<Schema>();
        schema_v2_->AddDebugField(
            "vec", DataType::VECTOR_FLOAT, 128, knowhere::metric::L2);
        auto pk_fid_v2 = schema_v2_->AddDebugField("pk", DataType::INT64);
        // Added fields must be nullable (enforced by the proxy on
        // AddCollectionField); an absent non-nullable scalar without a
        // default value is rejected by bulk_subscript_not_exist_field.
        schema_v2_->AddDebugField("new_field",
                                  DataType::VARCHAR,
                                  /*nullable=*/true);  // New field in V2
        schema_v2_->set_primary_field_id(pk_fid_v2);
        schema_v2_->set_schema_version(2);
    }

    SchemaPtr schema_v1_;
    SchemaPtr schema_v2_;
};

/**
 * Test: Insert after Reopen should not crash
 *
 * Before fix: This test would crash with std::out_of_range or SIGFPE
 * because IndexingRecord::AppendingIndex() accessed the dangling schema_ reference.
 *
 * After fix: Insert uses caller-provided field_meta, avoiding dangling reference.
 */
TEST_F(SchemaReopenTest, InsertAfterReopenShouldNotCrash) {
    // Step 1: Create segment with schema V1
    auto segment = CreateGrowingSegment(schema_v1_, nullptr);
    auto seg_impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(seg_impl, nullptr);

    // Step 2: Insert some data with schema V1
    int N = 100;
    auto data_v1 = DataGen(schema_v1_, N, /*seed=*/42);
    segment->PreInsert(N);
    segment->Insert(0,
                    N,
                    data_v1.row_ids_.data(),
                    data_v1.timestamps_.data(),
                    data_v1.raw_);

    // Step 3: Reopen with schema V2 (this may destroy old Schema object)
    seg_impl->Reopen(schema_v2_);

    // Step 4: Insert more data - this should NOT crash
    // Before fix: This would crash because IndexingRecord::schema_ is dangling
    // After fix: This works because AppendingIndex uses caller-provided field_meta
    auto data_v2 = DataGen(schema_v2_, N, /*seed=*/100);
    segment->PreInsert(N);

    // This insert should complete without crashing
    EXPECT_NO_THROW({
        segment->Insert(N,
                        N,
                        data_v2.row_ids_.data(),
                        data_v2.timestamps_.data(),
                        data_v2.raw_);
    });

    // Verify segment state is valid
    EXPECT_EQ(segment->get_row_count(), 2 * N);
}

/**
 * Test: Concurrent Insert and Reopen should not crash
 *
 * This simulates the chaos testing scenario where Insert and schema updates
 * happen concurrently after pod recovery.
 */
TEST_F(SchemaReopenTest, ConcurrentInsertAndReopenShouldNotCrash) {
    auto segment = CreateGrowingSegment(schema_v1_, nullptr);
    auto seg_impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(seg_impl, nullptr);

    std::atomic<bool> stop_flag{false};
    std::atomic<int> insert_count{0};
    std::vector<std::exception_ptr> exceptions;
    std::mutex exceptions_mutex;

    // Thread 1: Continuous inserts
    auto insert_thread = std::thread([&]() {
        int offset = 0;
        while (!stop_flag.load()) {
            try {
                int N = 10;
                auto data = DataGen(schema_v1_, N, offset);
                segment->PreInsert(N);
                segment->Insert(offset,
                                N,
                                data.row_ids_.data(),
                                data.timestamps_.data(),
                                data.raw_);
                offset += N;
                insert_count.fetch_add(1);
            } catch (...) {
                std::lock_guard<std::mutex> lock(exceptions_mutex);
                exceptions.push_back(std::current_exception());
                break;
            }
        }
    });

    // Thread 2: Periodic Reopen
    auto reopen_thread = std::thread([&]() {
        for (int i = 0; i < 5 && !stop_flag.load(); ++i) {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
            try {
                // Alternate between V1 and V2
                if (i % 2 == 0) {
                    seg_impl->Reopen(schema_v2_);
                } else {
                    seg_impl->Reopen(schema_v1_);
                }
            } catch (...) {
                std::lock_guard<std::mutex> lock(exceptions_mutex);
                exceptions.push_back(std::current_exception());
                break;
            }
        }
        stop_flag.store(true);
    });

    insert_thread.join();
    reopen_thread.join();

    // Verify no exceptions were thrown
    EXPECT_TRUE(exceptions.empty())
        << "Concurrent Insert/Reopen caused exceptions";

    // Verify some inserts completed
    EXPECT_GT(insert_count.load(), 0) << "Expected some inserts to complete";
}

/**
 * Test: Field not in IndexingRecord should be handled gracefully
 *
 * When a new field is added via Reopen, it won't exist in IndexingRecord's
 * field_indexings_ map. The code should handle this gracefully.
 */
TEST_F(SchemaReopenTest, NewFieldAfterReopenShouldBeSkipped) {
    auto segment = CreateGrowingSegment(schema_v1_, nullptr);
    auto seg_impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(seg_impl, nullptr);

    // Reopen with V2 which has a new field
    seg_impl->Reopen(schema_v2_);

    // Insert data that includes the new field
    int N = 100;
    auto data = DataGen(schema_v2_, N, 42);
    segment->PreInsert(N);

    // This should not crash - new field should be skipped in AppendingIndex
    // because it doesn't exist in field_indexings_
    EXPECT_NO_THROW({
        segment->Insert(
            0, N, data.row_ids_.data(), data.timestamps_.data(), data.raw_);
    });
}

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
    ASSERT_EQ(col->valid_data_size(), N);
    for (int i = 0; i < N; ++i) {
        ASSERT_FALSE(col->valid_data(i)) << "row " << i << " should be null";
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
    ASSERT_EQ(col->valid_data_size(), 2 * N);
    for (int i = 0; i < 2 * N; ++i) {
        ASSERT_FALSE(col->valid_data(i)) << "row " << i << " should be null";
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

    constexpr int64_t N = 20;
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

// #56915: Segcore-level coverage for nullable-without-default DataType::TEXT
// with enable_match=true (2.6 proxy currently rejects DataType::TEXT and
// bulk_subscript_not_exist_field does not support default_value for TEXT, so
// this only covers internal segcore nullable-without-default backfill).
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

    constexpr int64_t M = 2;
    auto post_data = DataGen(schema_v1_, M, /*seed=*/52, /*ts_offset=*/N);
    AppendStringFieldData(post_data.raw_,
                          text_fid,
                          "doc_text",
                          DataType::TEXT,
                          {"text match token", ""},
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
    auto match = index->MatchQuery("token", 1);
    ASSERT_EQ(match.size(), static_cast<size_t>(N + M));
    EXPECT_EQ(match.count(), 1);
    EXPECT_TRUE(match[N]);
    auto not_null_after = index->IsNotNull();
    ASSERT_EQ(not_null_after.size(), static_cast<size_t>(N + M));
    EXPECT_EQ(not_null_after.count(), 1);
    EXPECT_TRUE(not_null_after[N]);
}

// Sibling bug of #56915: fill_empty_field must also feed backfilled GEOMETRY
// rows into the growing R-Tree index (both default_value and nullable-without-
// default) so historical rows are not missing once post-reload inserts activate
// the R-Tree.
TEST_F(SchemaReopenTest, LoadGrowingBackfillsGeometryRTreeIndex) {
    ScopedSegcoreConfigRestore restore;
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

    // Calling FillAbsentFields again (e.g. StorageV3 Load + FinishLoad) must
    // be a no-op (no duplicate entries).
    seg_impl->FillAbsentFields();
    EXPECT_EQ(default_rtree->Count(), N);
    EXPECT_EQ(null_rtree->Count(), N);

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

// Reopen retry after a text-index build failure (with an intervening old-schema
// insert) must not duplicate ThreadSafeValidData length or trip
// GrowingOffsetMapping ordering assertions. After the retry succeeds, inserting
// a non-null row at offset N+K must align across raw column, valid_data,
// IsNotNull, and MatchQuery.
TEST_F(SchemaReopenTest,
       ReopenRetryAfterTextIndexFailurePreservesNullableValidityAndIndex) {
    auto make_schema = [&](uint64_t version,
                           std::map<std::string, std::string> analyzer_params) {
        auto sch = std::make_shared<Schema>();
        sch->AddDebugField(
            "vec", DataType::VECTOR_FLOAT, 128, knowhere::metric::L2);
        auto pk = sch->AddDebugField("pk", DataType::INT64);
        sch->AddDebugField("nvec",
                           DataType::VECTOR_FLOAT,
                           128,
                           knowhere::metric::L2,
                           /*nullable=*/true);
        sch->AddDebugVarcharField(FieldName("text_content"),
                                  DataType::VARCHAR,
                                  /*max_length=*/65535,
                                  /*nullable=*/true,
                                  /*enable_match=*/true,
                                  /*enable_analyzer=*/true,
                                  analyzer_params,
                                  std::nullopt);
        sch->set_primary_field_id(pk);
        sch->set_schema_version(version);
        return sch;
    };

    auto segment = CreateGrowingSegment(schema_v1_, milvus::empty_index_meta);
    auto* seg_impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(seg_impl, nullptr);

    constexpr int64_t N = 20;
    auto initial = DataGen(schema_v1_, N, /*seed=*/81);
    ASSERT_EQ(segment->PreInsert(N), 0);
    segment->Insert(0,
                    N,
                    initial.row_ids_.data(),
                    initial.timestamps_.data(),
                    initial.raw_);
    ASSERT_EQ(segment->get_row_count(), N);

    // Attempt 1: invalid analyzer JSON throws during BuildTextIndexForMeta
    // AFTER fill_empty_field already populated valid_data and nvec's mapping.
    auto v2_bad = make_schema(2, {{"analyzer_params", "{not valid json"}});
    auto nvec_fid = v2_bad->get_field_id(FieldName("nvec"));
    auto text_fid = v2_bad->get_field_id(FieldName("text_content"));
    std::string first_failure;
    try {
        seg_impl->Reopen(v2_bad);
        FAIL() << "Reopen with invalid analyzer params must throw";
    } catch (const std::exception& e) {
        first_failure = e.what();
    }
    EXPECT_NE(first_failure.find("failed to create text writer"),
              std::string::npos)
        << "attempt 1 did not reach text index build: " << first_failure;
    EXPECT_EQ(segment->get_schema().get_schema_version(), 1);
    EXPECT_EQ(seg_impl->get_insert_record()
                  .get_valid_data(text_fid)
                  ->get_data()
                  .size(),
              static_cast<size_t>(N));
    EXPECT_EQ(seg_impl->get_insert_record()
                  .get_data_base(nvec_fid)
                  ->get_offset_mapping()
                  .GetTotalCount(),
              N);
    milvus::OpContext op_ctx;
    EXPECT_ANY_THROW(seg_impl->GetTextIndex(&op_ctx, text_fid));

    // Old-schema insert between failed Reopen and retry advances row_count to
    // N + K while the failed field's valid_data still holds length N.
    constexpr int64_t K = 5;
    auto mid = DataGen(schema_v1_, K, /*seed=*/82, /*ts_offset=*/N);
    ASSERT_EQ(segment->PreInsert(K), N);
    segment->Insert(
        N, K, mid.row_ids_.data(), mid.timestamps_.data(), mid.raw_);
    ASSERT_EQ(segment->get_row_count(), N + K);

    // Attempt 2: corrected analyzer params succeed and converge valid_data and
    // nvec's offset mapping to exact length N + K without duplicating rows.
    auto v3_good = make_schema(3, {});
    ASSERT_NO_THROW(seg_impl->Reopen(v3_good));
    EXPECT_EQ(segment->get_schema().get_schema_version(), 3);
    EXPECT_EQ(seg_impl->get_insert_record()
                  .get_valid_data(text_fid)
                  ->get_data()
                  .size(),
              static_cast<size_t>(N + K));
    EXPECT_EQ(seg_impl->get_insert_record()
                  .get_data_base(nvec_fid)
                  ->get_offset_mapping()
                  .GetTotalCount(),
              N + K);

    // Post-retry insert of 1 non-null row at offset N + K.
    constexpr int64_t total_before = N + K;
    auto post = DataGen(schema_v1_, 1, /*seed=*/83, /*ts_offset=*/total_before);
    AppendStringFieldData(post.raw_,
                          text_fid,
                          "text_content",
                          DataType::VARCHAR,
                          {"recovered retry token"},
                          {true});
    auto reserved = segment->PreInsert(1);
    ASSERT_EQ(reserved, total_before);
    segment->Insert(
        reserved, 1, post.row_ids_.data(), post.timestamps_.data(), post.raw_);
    ASSERT_EQ(segment->get_row_count(), total_before + 1);

    auto pw = seg_impl->GetTextIndex(&op_ctx, text_fid);
    auto* index = pw.get();
    ASSERT_NE(index, nullptr);
    index->Commit();
    index->Reload();

    // Assert all four: raw column value, valid_data length, IsNotNull, and
    // MatchQuery at offset N + K.
    EXPECT_EQ(seg_impl->get_insert_record()
                  .get_valid_data(text_fid)
                  ->get_data()
                  .size(),
              static_cast<size_t>(total_before + 1));

    std::vector<int64_t> all_offsets(total_before + 1);
    std::iota(all_offsets.begin(), all_offsets.end(), 0);
    auto col = seg_impl->bulk_subscript(
        &op_ctx, text_fid, all_offsets.data(), total_before + 1);
    ASSERT_EQ(col->valid_data_size(), total_before + 1);
    for (int64_t i = 0; i < total_before; ++i) {
        EXPECT_FALSE(col->valid_data(i));
    }
    EXPECT_TRUE(col->valid_data(total_before));
    EXPECT_EQ(col->scalars().string_data().data(total_before),
              "recovered retry token");

    auto not_null = index->IsNotNull();
    ASSERT_EQ(not_null.size(), static_cast<size_t>(total_before + 1));
    EXPECT_EQ(not_null.count(), 1);
    for (int64_t i = 0; i < total_before; ++i) {
        EXPECT_FALSE(not_null[i]);
    }
    EXPECT_TRUE(not_null[total_before]);

    auto match = index->MatchQuery("recovered", 1);
    ASSERT_EQ(match.size(), static_cast<size_t>(total_before + 1));
    EXPECT_EQ(match.count(), 1);
    EXPECT_TRUE(match[total_before]);
}

// Reverse case: default-value VARCHAR Reopen failure + retry + inserting a NULL
// row at offset N must preserve exact valid_data length N+1 and report NULL at
// offset N across raw column, IsNotNull, and MatchQuery.
TEST_F(SchemaReopenTest,
       ReopenRetryAfterTextIndexFailureDefaultValueInsertNull) {
    auto make_schema = [&](uint64_t version,
                           std::map<std::string, std::string> analyzer_params) {
        auto sch = std::make_shared<Schema>();
        sch->AddDebugField(
            "vec", DataType::VECTOR_FLOAT, 128, knowhere::metric::L2);
        auto pk = sch->AddDebugField("pk", DataType::INT64);
        DefaultValueType default_value;
        default_value.set_string_data("sample default text");
        sch->AddDebugVarcharField(FieldName("text_content"),
                                  DataType::VARCHAR,
                                  /*max_length=*/65535,
                                  /*nullable=*/true,
                                  /*enable_match=*/true,
                                  /*enable_analyzer=*/true,
                                  analyzer_params,
                                  std::make_optional(default_value));
        sch->set_primary_field_id(pk);
        sch->set_schema_version(version);
        return sch;
    };

    auto segment = CreateGrowingSegment(schema_v1_, milvus::empty_index_meta);
    auto* seg_impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(seg_impl, nullptr);

    constexpr int64_t N = 20;
    auto initial = DataGen(schema_v1_, N, /*seed=*/91);
    ASSERT_EQ(segment->PreInsert(N), 0);
    segment->Insert(0,
                    N,
                    initial.row_ids_.data(),
                    initial.timestamps_.data(),
                    initial.raw_);
    ASSERT_EQ(segment->get_row_count(), N);

    auto v2_bad = make_schema(2, {{"analyzer_params", "{not valid json"}});
    auto text_fid = v2_bad->get_field_id(FieldName("text_content"));
    std::string first_failure;
    try {
        seg_impl->Reopen(v2_bad);
        FAIL() << "Reopen with invalid analyzer params must throw";
    } catch (const std::exception& e) {
        first_failure = e.what();
    }
    EXPECT_NE(first_failure.find("failed to create text writer"),
              std::string::npos)
        << "attempt 1 did not reach text index build: " << first_failure;
    EXPECT_EQ(segment->get_schema().get_schema_version(), 1);

    auto v3_good = make_schema(3, {});
    ASSERT_NO_THROW(seg_impl->Reopen(v3_good));
    EXPECT_EQ(segment->get_schema().get_schema_version(), 3);
    EXPECT_EQ(seg_impl->get_insert_record()
                  .get_valid_data(text_fid)
                  ->get_data()
                  .size(),
              static_cast<size_t>(N));

    // Insert 1 NULL row at offset N.
    auto post = DataGen(schema_v1_, 1, /*seed=*/92, /*ts_offset=*/N);
    AppendStringFieldData(
        post.raw_, text_fid, "text_content", DataType::VARCHAR, {""}, {false});
    auto reserved = segment->PreInsert(1);
    ASSERT_EQ(reserved, N);
    segment->Insert(
        reserved, 1, post.row_ids_.data(), post.timestamps_.data(), post.raw_);
    ASSERT_EQ(segment->get_row_count(), N + 1);

    milvus::OpContext op_ctx;
    auto pw = seg_impl->GetTextIndex(&op_ctx, text_fid);
    auto* index = pw.get();
    ASSERT_NE(index, nullptr);
    index->Commit();
    index->Reload();

    EXPECT_EQ(seg_impl->get_insert_record()
                  .get_valid_data(text_fid)
                  ->get_data()
                  .size(),
              static_cast<size_t>(N + 1));

    std::vector<int64_t> all_offsets(N + 1);
    std::iota(all_offsets.begin(), all_offsets.end(), 0);
    auto col =
        seg_impl->bulk_subscript(&op_ctx, text_fid, all_offsets.data(), N + 1);
    ASSERT_EQ(col->valid_data_size(), N + 1);
    for (int64_t i = 0; i < N; ++i) {
        EXPECT_TRUE(col->valid_data(i));
        EXPECT_EQ(col->scalars().string_data().data(i), "sample default text");
    }
    EXPECT_FALSE(col->valid_data(N));

    auto not_null = index->IsNotNull();
    ASSERT_EQ(not_null.size(), static_cast<size_t>(N + 1));
    EXPECT_EQ(not_null.count(), static_cast<size_t>(N));
    for (int64_t i = 0; i < N; ++i) {
        EXPECT_TRUE(not_null[i]);
    }
    EXPECT_FALSE(not_null[N]);

    auto match = index->MatchQuery("default", 1);
    ASSERT_EQ(match.size(), static_cast<size_t>(N + 1));
    EXPECT_EQ(match.count(), static_cast<size_t>(N));
    for (int64_t i = 0; i < N; ++i) {
        EXPECT_TRUE(match[i]);
    }
    EXPECT_FALSE(match[N]);
}

// Cross-batch (> 1024 rows) backfill boundary test for BackfillAbsentTextIndex
// covering both default_value and nullable-without-default VARCHAR fields.
TEST_F(SchemaReopenTest, LoadGrowingBackfillsTextIndexAcrossMultipleBatches) {
    auto schema_v2 = std::make_shared<Schema>();
    schema_v2->AddDebugField(
        "vec", DataType::VECTOR_FLOAT, 128, knowhere::metric::L2);
    auto pk_fid = schema_v2->AddDebugField("pk", DataType::INT64);
    std::map<std::string, std::string> analyzer_params_default;
    DefaultValueType default_value;
    default_value.set_string_data("batched default text");
    auto default_fid =
        schema_v2->AddDebugVarcharField(FieldName("text_default"),
                                        DataType::VARCHAR,
                                        /*max_length=*/65535,
                                        /*nullable=*/true,
                                        /*enable_match=*/true,
                                        /*enable_analyzer=*/true,
                                        analyzer_params_default,
                                        std::make_optional(default_value));
    std::map<std::string, std::string> analyzer_params_null;
    auto null_fid = schema_v2->AddDebugVarcharField(FieldName("text_null"),
                                                    DataType::VARCHAR,
                                                    /*max_length=*/65535,
                                                    /*nullable=*/true,
                                                    /*enable_match=*/true,
                                                    /*enable_analyzer=*/true,
                                                    analyzer_params_null,
                                                    std::nullopt);
    schema_v2->set_primary_field_id(pk_fid);
    schema_v2->set_schema_version(2);

    auto segment = CreateGrowingSegment(schema_v2, milvus::empty_index_meta);
    auto* seg_impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(seg_impl, nullptr);

    // 1025 rows crosses the 1024-row kTextBackfillBatchSize boundary (1024 + 1).
    constexpr int64_t N = 1025;
    auto dataset = DataGen(schema_v1_, N, /*seed=*/101);
    LoadGeneratedDataIntoSegment(dataset, seg_impl);
    ASSERT_EQ(segment->get_row_count(), N);

    seg_impl->FillAbsentFields();

    milvus::OpContext op_ctx;
    auto default_pw = seg_impl->GetTextIndex(&op_ctx, default_fid);
    auto* default_idx = default_pw.get();
    ASSERT_NE(default_idx, nullptr);
    EXPECT_EQ(default_idx->Count(), N);
    auto default_match = default_idx->MatchQuery("batched", 1);
    ASSERT_EQ(default_match.size(), static_cast<size_t>(N));
    EXPECT_EQ(default_match.count(), static_cast<size_t>(N));
    EXPECT_TRUE(default_match[0]);
    EXPECT_TRUE(default_match[1023]);
    EXPECT_TRUE(default_match[1024]);
    EXPECT_EQ(default_idx->IsNotNull().count(), static_cast<size_t>(N));

    auto null_pw = seg_impl->GetTextIndex(&op_ctx, null_fid);
    auto* null_idx = null_pw.get();
    ASSERT_NE(null_idx, nullptr);
    EXPECT_EQ(null_idx->Count(), N);
    EXPECT_EQ(null_idx->MatchQuery("anything", 1).count(), 0);
    auto null_valid = null_idx->IsNotNull();
    ASSERT_EQ(null_valid.size(), static_cast<size_t>(N));
    EXPECT_EQ(null_valid.count(), 0);

    // Post-reload insert at offset 1025 confirms alignment after multi-batch
    // backfill.
    auto post = DataGen(schema_v1_, 1, /*seed=*/102, /*ts_offset=*/N);
    AppendStringFieldData(post.raw_,
                          default_fid,
                          "text_default",
                          DataType::VARCHAR,
                          {"cross batch tail"},
                          {true});
    AppendStringFieldData(post.raw_,
                          null_fid,
                          "text_null",
                          DataType::VARCHAR,
                          {"cross batch tail"},
                          {true});
    ASSERT_EQ(segment->PreInsert(1), N);
    segment->Insert(
        N, 1, post.row_ids_.data(), post.timestamps_.data(), post.raw_);

    default_idx->Commit();
    default_idx->Reload();
    null_idx->Commit();
    null_idx->Reload();

    EXPECT_EQ(default_idx->Count(), N + 1);
    auto tail_default = default_idx->MatchQuery("tail", 1);
    ASSERT_EQ(tail_default.size(), static_cast<size_t>(N + 1));
    EXPECT_EQ(tail_default.count(), 1);
    EXPECT_TRUE(tail_default[N]);

    EXPECT_EQ(null_idx->Count(), N + 1);
    auto tail_null = null_idx->MatchQuery("tail", 1);
    ASSERT_EQ(tail_null.size(), static_cast<size_t>(N + 1));
    EXPECT_EQ(tail_null.count(), 1);
    EXPECT_TRUE(tail_null[N]);
}

// Empty segment (num_rows == 0) edge case for both online Reopen and growing
// reload FillAbsentFields: TextMatchIndex must be ready immediately and index
// subsequent inserts starting at offset 0.
TEST_F(SchemaReopenTest, EmptySegmentReopenAndFillAbsentFieldsTextIndex) {
    auto make_schema_v2 = []() {
        auto sch = std::make_shared<Schema>();
        sch->AddDebugField(
            "vec", DataType::VECTOR_FLOAT, 128, knowhere::metric::L2);
        auto pk = sch->AddDebugField("pk", DataType::INT64);
        std::map<std::string, std::string> analyzer_params;
        DefaultValueType default_value;
        default_value.set_string_data("empty segment default");
        sch->AddDebugVarcharField(FieldName("text_content"),
                                  DataType::VARCHAR,
                                  /*max_length=*/65535,
                                  /*nullable=*/true,
                                  /*enable_match=*/true,
                                  /*enable_analyzer=*/true,
                                  analyzer_params,
                                  std::make_optional(default_value));
        sch->set_primary_field_id(pk);
        sch->set_schema_version(2);
        return sch;
    };

    milvus::OpContext op_ctx;

    // Case 1: Empty segment Reopen.
    {
        auto segment =
            CreateGrowingSegment(schema_v1_, milvus::empty_index_meta);
        auto* seg_impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
        ASSERT_NE(seg_impl, nullptr);
        ASSERT_EQ(segment->get_row_count(), 0);

        auto schema_v2 = make_schema_v2();
        auto text_fid = schema_v2->get_field_id(FieldName("text_content"));
        seg_impl->Reopen(schema_v2);

        auto pw = seg_impl->GetTextIndex(&op_ctx, text_fid);
        auto* index = pw.get();
        ASSERT_NE(index, nullptr);
        EXPECT_EQ(index->Count(), 0);
        EXPECT_EQ(index->MatchQuery("default", 1).count(), 0);
        EXPECT_EQ(index->IsNotNull().size(), 0);

        auto post = DataGen(schema_v1_, 1, /*seed=*/111);
        AppendStringFieldData(post.raw_,
                              text_fid,
                              "text_content",
                              DataType::VARCHAR,
                              {"first empty reopen row"},
                              {true});
        ASSERT_EQ(segment->PreInsert(1), 0);
        segment->Insert(
            0, 1, post.row_ids_.data(), post.timestamps_.data(), post.raw_);
        index->Commit();
        index->Reload();
        EXPECT_EQ(index->Count(), 1);
        auto match = index->MatchQuery("first", 1);
        ASSERT_EQ(match.size(), 1);
        EXPECT_TRUE(match[0]);
    }

    // Case 2: Empty segment FillAbsentFields.
    {
        auto schema_v2 = make_schema_v2();
        auto text_fid = schema_v2->get_field_id(FieldName("text_content"));
        auto segment =
            CreateGrowingSegment(schema_v2, milvus::empty_index_meta);
        auto* seg_impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
        ASSERT_NE(seg_impl, nullptr);
        ASSERT_EQ(segment->get_row_count(), 0);

        seg_impl->FillAbsentFields();

        auto pw = seg_impl->GetTextIndex(&op_ctx, text_fid);
        auto* index = pw.get();
        ASSERT_NE(index, nullptr);
        EXPECT_EQ(index->Count(), 0);
        EXPECT_EQ(index->MatchQuery("default", 1).count(), 0);
        EXPECT_EQ(index->IsNotNull().size(), 0);

        auto post = DataGen(schema_v1_, 1, /*seed=*/112);
        AppendStringFieldData(post.raw_,
                              text_fid,
                              "text_content",
                              DataType::VARCHAR,
                              {"first empty reload row"},
                              {true});
        ASSERT_EQ(segment->PreInsert(1), 0);
        segment->Insert(
            0, 1, post.row_ids_.data(), post.timestamps_.data(), post.raw_);
        index->Commit();
        index->Reload();
        EXPECT_EQ(index->Count(), 1);
        auto match = index->MatchQuery("reload", 1);
        ASSERT_EQ(match.size(), 1);
        EXPECT_TRUE(match[0]);
    }
}

// Out-of-order Insert within a PreInsert-reserved range must work for nullable
// fields without triggering a gap assertion: AckResponder holds visibility at 0
// until the lower offset arrives, while ThreadSafeValidData writes each batch
// at its reserved logical offset.
TEST_F(SchemaReopenTest, OutOfOrderInsertPreservesNullableValidityAndValues) {
    auto run_case = [&](bool row1_valid,
                        const std::string& row1_val,
                        bool row0_valid,
                        const std::string& row0_val,
                        uint64_t seed_base) {
        auto schema = std::make_shared<Schema>();
        schema->AddDebugField(
            "vec", DataType::VECTOR_FLOAT, 128, knowhere::metric::L2);
        auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
        auto str_fid = schema->AddDebugField(
            "nullable_str", DataType::VARCHAR, /*nullable=*/true);
        schema->set_primary_field_id(pk_fid);
        schema->set_schema_version(1);

        auto segment = CreateGrowingSegment(schema, milvus::empty_index_meta);
        auto* seg_impl = dynamic_cast<SegmentGrowingImpl*>(segment.get());
        ASSERT_NE(seg_impl, nullptr);

        ASSERT_EQ(segment->PreInsert(2), 0);

        // Insert offset 1 first (out of order).
        auto data1 = DataGen(schema_v1_, 1, seed_base + 1, /*ts_offset=*/1);
        AppendStringFieldData(data1.raw_,
                              str_fid,
                              "nullable_str",
                              DataType::VARCHAR,
                              {row1_val},
                              {row1_valid});
        ASSERT_NO_THROW(segment->Insert(
            1, 1, data1.row_ids_.data(), data1.timestamps_.data(), data1.raw_));
        EXPECT_EQ(segment->get_row_count(), 0);

        // Insert offset 0 second; AckResponder coalesces [0, 2).
        auto data0 = DataGen(schema_v1_, 1, seed_base, /*ts_offset=*/0);
        AppendStringFieldData(data0.raw_,
                              str_fid,
                              "nullable_str",
                              DataType::VARCHAR,
                              {row0_val},
                              {row0_valid});
        ASSERT_NO_THROW(segment->Insert(
            0, 1, data0.row_ids_.data(), data0.timestamps_.data(), data0.raw_));
        EXPECT_EQ(segment->get_row_count(), 2);

        auto valid_data = seg_impl->get_insert_record().get_valid_data(str_fid);
        ASSERT_NE(valid_data, nullptr);
        EXPECT_EQ(valid_data->size(), 2U);
        EXPECT_EQ(valid_data->is_valid(0), row0_valid);
        EXPECT_EQ(valid_data->is_valid(1), row1_valid);

        milvus::OpContext op_ctx;
        std::vector<int64_t> offsets = {0, 1};
        auto col =
            seg_impl->bulk_subscript(&op_ctx, str_fid, offsets.data(), 2);
        ASSERT_EQ(col->valid_data_size(), 2);
        EXPECT_EQ(col->valid_data(0), row0_valid);
        EXPECT_EQ(col->valid_data(1), row1_valid);
        if (row0_valid) {
            EXPECT_EQ(col->scalars().string_data().data(0), row0_val);
        }
        if (row1_valid) {
            EXPECT_EQ(col->scalars().string_data().data(1), row1_val);
        }
    };

    // Sub-case A: both rows valid.
    run_case(/*row1_valid=*/true,
             "row_one_valid",
             /*row0_valid=*/true,
             "row_zero_valid",
             /*seed_base=*/120);

    // Sub-case B1: row 1 valid, row 0 NULL.
    run_case(/*row1_valid=*/true,
             "row_one_only",
             /*row0_valid=*/false,
             "",
             /*seed_base=*/130);

    // Sub-case B2: row 1 NULL, row 0 valid.
    run_case(/*row1_valid=*/false,
             "",
             /*row0_valid=*/true,
             "row_zero_only",
             /*seed_base=*/140);
}
