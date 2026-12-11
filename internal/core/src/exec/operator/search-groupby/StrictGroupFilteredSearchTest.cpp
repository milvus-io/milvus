// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include <gflags/gflags.h>
#include <gtest/gtest.h>
#include <array>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <unordered_set>
#include <utility>
#include <vector>
#include "monitor/Monitor.h"
#include "exec/operator/Utils.h"
#include "index/contracts/query/IVectorReader.h"
#include "common/Consts.h"

#include <unordered_map>
#include <unordered_set>
#include <mutex>

#include "common/PrometheusClient.h"
#include "exec/operator/search-groupby/GroupMembership.h"
#include "exec/operator/search-groupby/SearchGroupByOperator.h"
#include "index/Meta.h"
#include "index/contracts/query/INullReader.h"
#include "index/contracts/query/IScalarPredicateReader.h"
#include "index/contracts/query/IScalarValueReader.h"
#include "query/Utils.h"
#include "mmap/ChunkedColumn.h"
#include "segcore/ChunkedSegmentSealedImpl.h"
#include "segcore/SegcoreConfig.h"
#include "segcore/test_utils/ConsumerIndexTestUtils.h"
#include "test_utils/DataGen.h"
#include "test_utils/SegcoreConfigUtils.h"
#include "test_utils/cachinglayer_test_utils.h"
#include "test_utils/storage_test_utils.h"

namespace milvus::exec {

namespace {

class StrictGroupLogSink final : public google::LogSink {
 public:
    std::mutex mutex;
    std::vector<knowhere::Json> records;
    void
    send(google::LogSeverity,
         const char*,
         const char*,
         int,
         const std::tm*,
         const char* message,
         size_t length) override {
        const std::string text(message, length);
        const std::string marker = "strict_group_diagnostic ";
        auto pos = text.find(marker);
        if (pos != std::string::npos) {
            std::lock_guard<std::mutex> lock(mutex);
            records.push_back(
                knowhere::Json::parse(text.substr(pos + marker.size())));
        }
    }
};

size_t
CountInvalidRows(const BitsetView& invalid) {
    // New Knowhere views leave counts unknown until backend preparation.
    auto prepared = invalid;
    prepared.count_filtered_bits(0, prepared.num_bits());
    return prepared.count();
}

struct ScalarReadCounts {
    size_t in_calls = 0;
    size_t in_values = 0;
    size_t null_calls = 0;
    size_t lookup_calls = 0;
    size_t readers = 0;
    size_t gather_calls = 0;
    size_t gather_values = 0;
    size_t gather_nulls = 0;
};

class CountingScalarReader final
    : public index::IIndexReaderBase,
      public index::IScalarPredicateReader<int64_t>,
      public index::INullReader,
      public index::IScalarValueReader<int64_t> {
 public:
    CountingScalarReader(index::IIndexReaderBasePtr reader,
                         std::shared_ptr<ScalarReadCounts> counts)
        : counts_(std::move(counts)),
          reader_(std::move(reader)),
          predicates_(
              dynamic_cast<const index::IScalarPredicateReader<int64_t>*>(
                  reader_.get())),
          nulls_(dynamic_cast<const index::INullReader*>(reader_.get())),
          values_(dynamic_cast<const index::IScalarValueReader<int64_t>*>(
              reader_.get())) {
        AssertInfo(
            predicates_ != nullptr && nulls_ != nullptr && values_ != nullptr,
            "group membership fixture needs scalar predicate, null and value "
            "readers");
        ++counts_->readers;
    }

    void
    Prefetch() const override {
        reader_->Prefetch();
    }

    index::ReaderCaps
    Caps() const override {
        return reader_->Caps();
    }
    index::Domain
    CoordDomain() const override {
        return reader_->CoordDomain();
    }
    int64_t
    Count() const override {
        return reader_->Count();
    }
    DataType
    ValueType() const override {
        return reader_->ValueType();
    }

    TargetBitmap
    In(size_t n, const int64_t* values) const override {
        ++counts_->in_calls;
        counts_->in_values += n;
        return predicates_->In(n, values);
    }

    TargetBitmap
    NotIn(size_t n, const int64_t* values) const override {
        return predicates_->NotIn(n, values);
    }

    TargetBitmap
    Range(const int64_t& value, index::CompareOp op) const override {
        return predicates_->Range(value, op);
    }

    TargetBitmap
    Range(const int64_t& lo,
          bool lo_inc,
          const int64_t& hi,
          bool hi_inc) const override {
        return predicates_->Range(lo, lo_inc, hi, hi_inc);
    }

    TargetBitmap
    IsNull() const override {
        ++counts_->null_calls;
        return nulls_->IsNull();
    }

    TargetBitmap
    IsNotNull() const override {
        return nulls_->IsNotNull();
    }

    std::optional<int64_t>
    Lookup(int64_t offset) const override {
        ++counts_->lookup_calls;
        return values_->Lookup(offset);
    }

    void
    Gather(const int64_t* offsets,
           int64_t count,
           const std::function<void(int64_t, const int64_t*, bool)>& out)
        const override {
        ++counts_->gather_calls;
        counts_->gather_values += count;
        values_->Gather(
            offsets, count, [&](int64_t i, const int64_t* value, bool valid) {
                counts_->gather_nulls += !valid;
                out(i, value, valid);
            });
    }

 private:
    std::shared_ptr<ScalarReadCounts> counts_;
    index::IIndexReaderBasePtr reader_;
    const index::IScalarPredicateReader<int64_t>* predicates_;
    const index::INullReader* nulls_;
    const index::IScalarValueReader<int64_t>* values_;
};

class FailingIteratorReader final : public index::IVectorReader {
 public:
    explicit FailingIteratorReader(index::IIndexReaderBasePtr owner)
        : owner_(std::move(owner)),
          reader_(dynamic_cast<const index::IVectorReader*>(owner_.get())) {
        AssertInfo(reader_ != nullptr,
                   "iterator failure fixture needs a vector reader");
    }

    ErrorCode error = ErrorCode::FollyCancel;
    bool unsupported_status = false;
    mutable knowhere::Json received;

    void
    Search(const DatasetPtr& dataset,
           const index::VectorSearchParams& params,
           const BitsetView& filter,
           SearchResult& result) const override {
        reader_->Search(dataset, params, filter, result);
    }

    knowhere::expected<std::vector<knowhere::IndexNode::IteratorPtr>>
    Iterators(const DatasetPtr&,
              const knowhere::Json& params,
              const BitsetView&) const override {
        received = params;
        if (unsupported_status) {
            return knowhere::
                expected<std::vector<knowhere::IndexNode::IteratorPtr>>::Err(
                    knowhere::Status::not_implemented, "iterator unsupported");
        }
        throw SegcoreError(error, "injected backend preparation failure");
    }

    bool
    RefineEnabled() const override {
        return reader_->RefineEnabled();
    }
    bool
    HasRawData() const override {
        return reader_->HasRawData();
    }
    std::vector<uint8_t>
    GetVector(const DatasetPtr& dataset) const override {
        return reader_->GetVector(dataset);
    }
    std::unique_ptr<const knowhere::sparse::SparseRow<SparseValueType>[]>
    GetSparseVector(const DatasetPtr& dataset) const override {
        return reader_->GetSparseVector(dataset);
    }
    MetricType
    Metric() const override {
        return reader_->Metric();
    }
    IndexType
    KnowhereIndexType() const override {
        return reader_->KnowhereIndexType();
    }
    int64_t
    Dim() const override {
        return reader_->Dim();
    }
    knowhere::Json
    PrepareSearchParams(
        const index::VectorSearchParams& params) const override {
        return reader_->PrepareSearchParams(params);
    }
    bool
    HasValidData() const override {
        return reader_->HasValidData();
    }
    int64_t
    ValidCount() const override {
        return reader_->ValidCount();
    }
    bool
    IsRowValid(int64_t offset) const override {
        return reader_->IsRowValid(offset);
    }
    void
    ApplyValidDataByRange(int64_t offset,
                          int64_t count,
                          TargetBitmapView out) const override {
        reader_->ApplyValidDataByRange(offset, count, out);
    }
    void
    ApplyValidDataByOffsets(const int64_t* offsets,
                            int64_t count,
                            TargetBitmapView out) const override {
        reader_->ApplyValidDataByOffsets(offsets, count, out);
    }
    knowhere::expected<knowhere::DataSetPtr>
    CalcDistByIDs(const knowhere::DataSetPtr& dataset,
                  const BitsetView& filter,
                  const int64_t* labels,
                  size_t count,
                  bool cosine) const override {
        return reader_->CalcDistByIDs(dataset, filter, labels, count, cosine);
    }
    std::pair<std::vector<uint8_t>, std::vector<size_t>>
    GetEmbListByIds(const DatasetPtr& dataset,
                    const std::string& metric) const override {
        return reader_->GetEmbListByIds(dataset, metric);
    }

 private:
    index::IIndexReaderBasePtr owner_;
    const index::IVectorReader* reader_;
};

class SequenceIterator final : public knowhere::IndexNode::iterator {
 public:
    explicit SequenceIterator(std::vector<std::pair<int64_t, float>> values)
        : values_(std::move(values)) {
    }

    knowhere::expected<std::pair<int64_t, float>>
    Next() override {
        return values_.at(position_++);
    }

    knowhere::expected<bool>
    HasNext() override {
        return position_ < values_.size();
    }

 private:
    std::vector<std::pair<int64_t, float>> values_;
    size_t position_{0};
};

std::shared_ptr<VectorIterator>
MakeSequenceVectorIterator(
    const std::vector<std::pair<int64_t, float>>& candidates,
    const BitsetView& invalid = {},
    bool empty_leading_chunk = false) {
    std::vector<std::pair<int64_t, float>> eligible;
    eligible.reserve(candidates.size());
    for (const auto& candidate : candidates) {
        if (invalid.empty() || !invalid.test(candidate.first)) {
            eligible.emplace_back(candidate);
        }
    }
    auto iterator =
        std::make_shared<ChunkMergeIterator>(empty_leading_chunk ? 2 : 1);
    if (empty_leading_chunk) {
        iterator->AddIterator(std::make_shared<SequenceIterator>(
            std::vector<std::pair<int64_t, float>>{}));
    }
    iterator->AddIterator(std::make_shared<SequenceIterator>(eligible));
    iterator->seal();
    return iterator;
}

// Test adapter: compare a single classification with row-wise expectations.
template <typename T>
std::optional<TargetBitmap>
BuildOffsetsBitmap(milvus::OpContext* ctx,
                   const segcore::SegmentInternalInterface& segment,
                   FieldId field,
                   int64_t rows,
                   const std::vector<std::optional<T>>& groups,
                   const TargetBitmap* base,
                   const index::IIndexReaderBase* key_index = nullptr) {
    std::vector<std::optional<T>> unique;
    for (const auto& group : groups) {
        if (std::find(unique.begin(), unique.end(), group) == unique.end())
            unique.push_back(group);
    }
    auto offsets = BuildGroupOffsets<T>(
        ctx, segment, field, rows, unique, base, key_index);
    if (!offsets)
        return std::nullopt;
    TargetBitmap result(rows, false);
    for (const auto& group : *offsets)
        for (auto offset : group) result[offset] = true;
    return result;
}

// Project master composite keys for the shared single-field regression matrix.
void
SearchSingleGroup(milvus::OpContext* ctx,
                  const std::vector<std::shared_ptr<VectorIterator>>& iterators,
                  const SearchInfo& info,
                  std::vector<GroupByValueType>& groups,
                  const segcore::SegmentInternalInterface& segment,
                  std::vector<int64_t>& offsets,
                  std::vector<float>& distances,
                  std::vector<size_t>& prefix,
                  SearchResult* result) {
    std::vector<CompositeGroupKey> composite;
    SearchGroupBy(ctx,
                  iterators,
                  info,
                  composite,
                  segment,
                  offsets,
                  distances,
                  prefix,
                  nullptr,
                  result);
    for (const auto& key : composite) {
        ASSERT_EQ(key.values_.size(), 1);
        groups.push_back(key[0]);
    }
}
}  // namespace

TEST(VectorIteratorFilteredChunksTest, EmptyLeadingChunkKeepsSuccessors) {
    ChunkMergeIterator iterator(2);
    iterator.AddIterator(std::make_shared<SequenceIterator>(
        std::vector<std::pair<int64_t, float>>{}));
    iterator.AddIterator(std::make_shared<SequenceIterator>(
        std::vector<std::pair<int64_t, float>>{{3, 1.0F}, {4, 2.0F}}));
    iterator.seal();
    ASSERT_TRUE(iterator.HasNext());
    EXPECT_EQ(iterator.Next()->first, 3);
    ASSERT_TRUE(iterator.HasNext());
    EXPECT_EQ(iterator.Next()->first, 4);
    EXPECT_FALSE(iterator.HasNext());
}

TEST(StrictGroupSearchEligibilityTest,
     RequiresStrictMultiResultSingleQueryRowLevelSearch) {
    SearchInfo eligible;
    eligible.topk_ = 10;
    eligible.group_size_ = 3;
    eligible.strict_group_size_ = true;
    eligible.group_by_field_ids_ = {FieldId(101)};
    EXPECT_TRUE(query::CanUseStrictGroupSearch(eligible, 1));

    auto disabled = eligible;
    disabled.strict_group_strategy_ = StrictGroupStrategy::Original;
    EXPECT_FALSE(query::CanUseStrictGroupSearch(disabled, 1));

    auto non_strict = eligible;
    non_strict.strict_group_size_ = false;
    EXPECT_FALSE(query::CanUseStrictGroupSearch(non_strict, 1));

    auto single_result_group = eligible;
    single_result_group.group_size_ = 1;
    EXPECT_FALSE(query::CanUseStrictGroupSearch(single_result_group, 1));

    auto empty_topk = eligible;
    empty_topk.topk_ = 0;
    EXPECT_FALSE(query::CanUseStrictGroupSearch(empty_topk, 1));
    EXPECT_FALSE(query::CanUseStrictGroupSearch(eligible, 2));

    auto element_level = eligible;
    element_level.struct_element_offsets_ =
        std::make_shared<StructElementOffsetsSealed>();
    EXPECT_FALSE(query::CanUseStrictGroupSearch(element_level, 1));
}

TEST(StrictGroupLocalExhaustionTest,
     AvailabilityAndPartialResultsAcrossStrategies) {
    gflags::FlagSaver restore_flags;
    gflags::SetCommandLineOption("minloglevel", "0");
    StrictGroupLogSink sink;
    google::AddLogSink(&sink);
    Defer remove_sink([&] { google::RemoveLogSink(&sink); });
    for (auto strategy : {StrictGroupStrategy::PerGroup}) {
        for (int n = 120; n < 128; ++n) {
            for (int available : {0, 1, 2, 4}) {
                for (int topk : {1, 3}) {
                    for (bool debug : {false, true}) {
                        gflags::SetCommandLineOption("v", debug ? "5" : "4");
                        SCOPED_TRACE(testing::Message()
                                     << static_cast<int>(strategy) << "/" << n
                                     << "/" << available << "/" << topk << "/"
                                     << debug);
                        sink.records.clear();
                        auto schema = std::make_shared<Schema>();
                        auto pk = schema->AddDebugField("pk", DataType::INT64);
                        auto field =
                            schema->AddDebugField("group", DataType::INT64);
                        schema->set_primary_field_id(pk);
                        std::vector<int64_t> labels(n, 99);
                        labels[0] = 10;
                        if (topk == 3) {
                            labels[1] = 20;
                            labels[2] = 30;  // This group has no remaining row.
                            for (int i = n - 3; i < n; ++i) labels[i] = 20;
                        }
                        for (int i = 0; i < available; ++i)
                            labels[n - 10 + i] = 10;
                        labels[n - 6] = 10;
                        TargetBitmap base(n, false);
                        base[n - 6] =
                            true;  // Excluded by the original predicate.
                        auto data = segcore::DataGen(schema, n);
                        for (auto& column : *data.raw_->mutable_fields_data()) {
                            if (column.field_id() == field.get()) {
                                auto* values = column.mutable_scalars()
                                                   ->mutable_long_data();
                                for (int i = 0; i < n; ++i)
                                    values->set_data(i, labels[i]);
                            }
                        }
                        auto segment =
                            CreateSealedWithFieldDataLoaded(schema, data);
                        std::vector<std::pair<int64_t, float>> candidates;
                        for (int i = 0; i < n; ++i)
                            candidates.emplace_back(i, i);
                        SearchResult result;
                        result.total_nq_ = 1;
                        result.total_data_cnt_ = n;
                        auto original = MakeSequenceVectorIterator(
                            candidates, BitsetView(base));
                        result.vector_iterators_ =
                            std::vector<std::shared_ptr<VectorIterator>>{
                                original};
                        size_t provider_calls = 0;
                        result.SetVectorSearchProvider(
                            BitsetView(base),
                            [&](const BitsetView& invalid,
                                int64_t k,
                                SearchResult& batch) {
                                ++provider_calls;
                                EXPECT_TRUE(invalid.test(n - 6));
                                for (int i = 0; i < topk; ++i)
                                    EXPECT_TRUE(invalid.test(i));
                                size_t valid_count = 0;
                                for (int i = 0; i < n; ++i)
                                    valid_count += !invalid.test(i);
                                EXPECT_GT(
                                    valid_count,
                                    0);  // Empty filters never reach the backend.
                                EXPECT_EQ(CountInvalidRows(invalid),
                                          n - valid_count);
                                if (k) {
                                    for (int i = 0;
                                         i < n && batch.seg_offsets_.size() < k;
                                         ++i) {
                                        if (!invalid.test(i)) {
                                            batch.seg_offsets_.push_back(i);
                                            batch.distances_.push_back(i);
                                        }
                                    }
                                }
                            });
                        SearchInfo info;
                        info.topk_ = topk;
                        info.group_size_ = 3;
                        info.strict_group_size_ = true;
                        info.group_by_field_ids_ = {field};
                        info.metric_type_ = knowhere::metric::L2;
                        info.strict_group_strategy_ = strategy;
                        const auto before =
                            milvus::monitor::
                                internal_core_strict_group_phase2_original_remaining_candidates
                                    .Collect()
                                    .histogram.sample_sum;
                        std::vector<GroupByValueType> groups;
                        std::vector<int64_t> offsets;
                        std::vector<float> distances;
                        std::vector<size_t> prefix;
                        SearchSingleGroup(nullptr,
                                          *result.vector_iterators_,
                                          info,
                                          groups,
                                          *segment,
                                          offsets,
                                          distances,
                                          prefix,
                                          &result);
                        const size_t expected =
                            1 + std::min(available, 2) + (topk == 3 ? 4 : 0);
                        EXPECT_EQ(offsets.size(), expected);
                        EXPECT_EQ(std::unordered_set<int64_t>(offsets.begin(),
                                                              offsets.end())
                                      .size(),
                                  expected);
                        EXPECT_EQ(
                            std::count(offsets.begin(), offsets.end(), n - 6),
                            0);
                        std::unordered_map<int64_t, size_t> counts;
                        for (auto offset : offsets) ++counts[labels[offset]];
                        EXPECT_EQ(counts[10], 1 + std::min(available, 2));
                        if (topk == 3) {
                            EXPECT_EQ(counts[20], 3);
                            EXPECT_EQ(counts[30], 1);
                        }
                        EXPECT_EQ(counts[99], 0);
                        EXPECT_EQ(provider_calls,
                                  (available > 0) + (topk == 3));
                        EXPECT_EQ(
                            milvus::monitor::
                                internal_core_strict_group_phase2_original_remaining_candidates
                                    .Collect()
                                    .histogram.sample_sum,
                            before);
                        // Directly prove the original consumer stopped at group lock.
                        ASSERT_TRUE(original->HasNext());
                        EXPECT_EQ(original->Next()->first, topk);
                        if (!debug) {
                            EXPECT_TRUE(sink.records.empty());
                        } else {
                            ASSERT_FALSE(sink.records.empty());
                            const auto& last = sink.records.back();
                            EXPECT_EQ(last["stage"], "finish");
                            EXPECT_EQ(last["original_iterator_skipped"], true);
                            EXPECT_EQ(last["original_remaining_candidates"], 0);
                            const char* reason = "quota_satisfied";
                            if (topk == 1 && available == 0)
                                reason = "no_available_rows";
                            else if (topk == 3 || available < 2) {
                                reason = "insufficient_available_rows";
                            }
                            EXPECT_EQ(last["completion_reason"], reason);
                            for (const auto& record : sink.records) {
                                EXPECT_NE(record["stage"], "original_begin");
                            }
                        }
                    }
                }
            }
        }
    }
}

TEST(StrictGroupPerGroupTest, OrdinarySearchSettingsDoNotMutatePhaseOne) {
    SearchInfo original;
    original.topk_ = 50;
    original.group_by_field_ids_ = {FieldId(101)};
    original.group_size_ = 3;
    original.strict_group_size_ = true;
    original.iterative_filter_execution = true;
    original.iterator_v2_info_ = SearchIteratorV2Info{};
    original.field_id_ = FieldId(100);
    original.metric_type_ = knowhere::metric::IP;
    original.search_params_ = {
        {"ef", 123},
        {"nprobe", 128},
        {"search_list", 200},
        {"radius", 0.5},
        {"iterator_refine_ratio", 0.5},
        {"backend_options", {{"mode", "custom"}, {"values", {1, 2, 3}}}},
        {knowhere::meta::TOPK, 50}};
    const auto original_params = original.search_params_;
    for (int64_t remaining : {1, 2}) {
        auto ordinary = query::StrictGroupSearchInfo(original, remaining);
        EXPECT_FALSE(UseVectorIterator(ordinary));
        EXPECT_FALSE(ordinary.iterator_v2_info_);
        EXPECT_FALSE(ordinary.strict_group_size_);
        EXPECT_EQ(ordinary.topk_, remaining);
        EXPECT_EQ(ordinary.search_params_[knowhere::meta::TOPK], remaining);
        EXPECT_EQ(ordinary.field_id_, original.field_id_);
        EXPECT_EQ(ordinary.metric_type_, original.metric_type_);
        EXPECT_EQ(ordinary.round_decimal_, -1);
        auto expected_params = original_params;
        expected_params[knowhere::meta::TOPK] = remaining;
        expected_params["skip_refine"] = false;
        EXPECT_EQ(ordinary.search_params_, expected_params);
        ordinary.search_params_["backend_options"]["mode"] = "changed";
    }
    EXPECT_TRUE(UseVectorIterator(original));
    EXPECT_EQ(original.topk_, 50);
    EXPECT_EQ(original.search_params_[knowhere::meta::TOPK], 50);
    EXPECT_EQ(original.search_params_, original_params);
}

TEST(StrictGroupPerGroupTest, IndependentSearchPreservesScoringContext) {
    SearchInfo original;
    original.topk_ = 50;
    original.metric_type_ = knowhere::metric::BM25;
    original.field_id_ = FieldId(100);
    original.group_by_field_ids_ = {FieldId(101)};
    original.strict_group_size_ = true;
    original.group_size_ = 3;
    original.strict_group_skip_refine_ = true;
    original.search_params_ = {{knowhere::meta::BM25_AVGDL, 123.5},
                               {knowhere::meta::BM25_K1, 1.5},
                               {knowhere::meta::BM25_B, 0.7},
                               {"drop_ratio_search", 0.2},
                               {"skip_refine", false},
                               {"ef", 2},
                               {"nprobe", 128}};
    const auto params = original.search_params_;
    const auto ordinary = query::StrictGroupSearchInfo(original, 4);
    EXPECT_EQ(ordinary.metric_type_, original.metric_type_);
    auto expected_params = params;
    expected_params[knowhere::meta::TOPK] = 4;
    expected_params["skip_refine"] = true;
    EXPECT_EQ(ordinary.search_params_, expected_params);
    EXPECT_EQ(original.search_params_, params);
}

TEST(StrictGroupPhase1Test, SkipRefineAllPathsAndEligibility) {
    SearchInfo info;
    info.topk_ = 50;
    info.group_size_ = 3;
    info.strict_group_size_ = true;
    info.group_by_field_ids_ = {FieldId(101)};
    for (bool skip : {false, true}) {
        info.strict_group_skip_refine_ = skip;
        for (int nq : {1, 2}) {
            knowhere::Json params = {{"skip_refine", !skip}, {"ef", 123}};
            query::ApplyStrictGroupSkipRefine(info, nq, params);
            EXPECT_EQ(params["skip_refine"], nq == 1 ? skip : !skip);
            EXPECT_EQ(params["ef"], 123);
        }
        EXPECT_EQ(
            query::StrictGroupSearchInfo(info, 2).search_params_["skip_refine"],
            skip);
        EXPECT_FALSE(info.search_params_.contains("skip_refine"));
    }
    info.strict_group_strategy_ = StrictGroupStrategy::Original;
    EXPECT_TRUE(query::CanUseStrictGroupControls(info, 1));
    EXPECT_FALSE(query::CanUseStrictGroupSearch(info, 1));
    info.group_size_ = 1;
    EXPECT_FALSE(query::CanUseStrictGroupControls(info, 1));
    knowhere::Json params = knowhere::Json::object();
    query::ApplyStrictGroupSkipRefine(info, 1, params);
    EXPECT_TRUE(params.empty());
    info.group_size_ = 3;
    info.strict_group_size_ = false;
    EXPECT_FALSE(query::CanUseStrictGroupControls(info, 1));
}

TEST(StrictGroupPhase1Test, BackendReceivesRefinementOverride) {
    const std::array<float, 4> values{};
    auto opened = test::consumer::BuildVectorReader<float>(
        DataType::VECTOR_FLOAT,
        knowhere::IndexEnum::INDEX_FAISS_IDMAP,
        knowhere::metric::L2,
        values.size(),
        1,
        values.data());
    FailingIteratorReader reader(std::move(opened.reader));
    reader.error = ErrorCode::Unsupported;
    SearchInfo info;
    info.topk_ = 50;
    info.group_size_ = 3;
    info.strict_group_size_ = true;
    info.group_by_field_ids_ = {FieldId(101)};
    info.metric_type_ = knowhere::metric::L2;
    FieldIndexMeta meta(
        FieldId(100), {{"index_type", "HNSW"}, {"metric_type", "L2"}}, {});
    segcore::VecIndexConfig interim(10000,
                                    meta,
                                    segcore::SegcoreConfig::default_config(),
                                    SegmentType::Growing,
                                    false);
    for (bool skip : {false, true}) {
        info.strict_group_skip_refine_ = skip;
        SearchResult result;
        EXPECT_THROW(PrepareVectorIteratorsFromIndex(
                         info, 1, nullptr, result, {}, reader),
                     SegcoreError);
        EXPECT_EQ(reader.received["skip_refine"], skip);
        // Interim-index rewriting must not silently drop the per-group setting.
        auto ordinary = query::StrictGroupSearchInfo(info, 2);
        auto growing = interim.GetSearchConf(ordinary);
        EXPECT_EQ(growing.search_params_.value("skip_refine", false), skip);
        EXPECT_EQ(reader.PrepareSearchParams(
                      ProjectVectorSearchParams(ordinary))["skip_refine"],
                  skip);
    }
}

TEST(StrictGroupPhase1Test, WeightScalesWithQuotaAndSaturates) {
    SearchInfo info;
    info.topk_ = 50;
    info.group_size_ = 3;
    EXPECT_EQ(query::StrictGroupPhase1CandidateLimit(info), 0);
    info.strict_group_phase1_candidate_weight_ = 50;
    EXPECT_EQ(query::StrictGroupPhase1CandidateLimit(info), 7500);
    info.topk_ = 10;
    EXPECT_EQ(query::StrictGroupPhase1CandidateLimit(info), 1500);
    info.topk_ = 0;
    EXPECT_EQ(query::StrictGroupPhase1CandidateLimit(info), 0);
    info.topk_ = 10;
    info.group_size_ = 0;
    EXPECT_EQ(query::StrictGroupPhase1CandidateLimit(info), 0);
    info.group_size_ = 3;
    info.strict_group_phase1_candidate_weight_ =
        std::numeric_limits<int64_t>::max();
    EXPECT_EQ(query::StrictGroupPhase1CandidateLimit(info),
              std::numeric_limits<int64_t>::max());
    info.strict_group_phase1_candidate_weight_ = 2;
    info.topk_ = std::numeric_limits<int64_t>::max();
    EXPECT_EQ(query::StrictGroupPhase1CandidateLimit(info),
              std::numeric_limits<int64_t>::max());
    info.strict_group_phase1_candidate_weight_ = 0;
    EXPECT_EQ(query::StrictGroupPhase1CandidateLimit(info), 0);
}

TEST(StrictGroupPhase1Test, WeightFreezesDiscoveryButNotCompletion) {
    // Weight=2 stops at 18 candidates: group 20 has only one accepted row
    // at that point, so completion must continue beyond the phase-one limit.
    std::vector<int64_t> labels(17, 10);
    labels.insert(labels.end(), 7, 20);
    labels.insert(labels.end(), 12, 30);
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    auto field = schema->AddDebugField("group", DataType::INT64);
    schema->set_primary_field_id(pk);
    auto data = segcore::DataGen(schema, labels.size());
    for (auto& column : *data.raw_->mutable_fields_data()) {
        if (column.field_id() == field.get()) {
            auto* values = column.mutable_scalars()->mutable_long_data();
            for (size_t i = 0; i < labels.size(); ++i) {
                values->set_data(i, labels[i]);
            }
        }
    }
    auto segment = CreateSealedWithFieldDataLoaded(schema, data);
    for (auto strategy :
         {StrictGroupStrategy::Original, StrictGroupStrategy::PerGroup}) {
        for (int provider :
             {0, 1, 2}) {  // no provider, full provider, no result
            for (bool unused : {false}) {
                for (int64_t weight : {0, 1, 2, 3, 4, 20}) {
                    for (int nq : {1, 2}) {
                        for (int gs : {1, 3}) {
                            for (bool strict : {false, true}) {
                                SCOPED_TRACE(::testing::Message()
                                             << int(strategy) << "/" << provider
                                             << "/" << weight << "/" << nq
                                             << "/" << gs << "/" << strict);
                                std::vector<std::pair<int64_t, float>>
                                    candidates;
                                for (size_t i = 0; i < labels.size(); ++i) {
                                    candidates.emplace_back(i, float(i));
                                }
                                SearchResult result;
                                result.total_nq_ = nq;
                                result.total_data_cnt_ = labels.size();
                                result.vector_iterators_ = std::vector<
                                    std::shared_ptr<VectorIterator>>{};
                                for (int q = 0; q < nq; ++q) {
                                    result.vector_iterators_->push_back(
                                        MakeSequenceVectorIterator(candidates));
                                }
                                if (provider == 1) {
                                    result.SetVectorSearchProvider(
                                        {},
                                        [&](const BitsetView& invalid,
                                            int64_t k,
                                            SearchResult& batch) {
                                            {
                                                for (auto [id, distance] :
                                                     candidates) {
                                                    if (!invalid.test(id) &&
                                                        batch.seg_offsets_
                                                                .size() < k) {
                                                        batch.seg_offsets_
                                                            .push_back(id);
                                                        batch.distances_
                                                            .push_back(
                                                                distance);
                                                    }
                                                }
                                            }
                                        });
                                }
                                SearchInfo info;
                                info.topk_ = 3;
                                info.group_size_ = gs;
                                info.strict_group_size_ = strict;
                                info.group_by_field_ids_ = {field};
                                info.metric_type_ = knowhere::metric::L2;
                                info.strict_group_phase1_candidate_weight_ =
                                    weight;
                                info.strict_group_strategy_ = strategy;
                                std::vector<GroupByValueType> groups;
                                std::vector<int64_t> offsets;
                                std::vector<float> distances;
                                std::vector<size_t> prefix;
                                SearchSingleGroup(
                                    nullptr,
                                    *result.vector_iterators_,
                                    info,
                                    groups,
                                    *segment,
                                    offsets,
                                    distances,
                                    prefix,
                                    provider == 2 ? nullptr : &result);
                                size_t group_count = 3;
                                if (strict && gs > 1 && nq == 1 && weight > 0 &&
                                    weight < 3) {
                                    group_count = weight == 1 ? 1 : 2;
                                }
                                ASSERT_EQ(prefix.size(), nq + 1);
                                for (int q = 0; q < nq; ++q) {
                                    std::unordered_map<int64_t, int> counts;
                                    std::unordered_set<int64_t> ids;
                                    for (size_t i = prefix[q];
                                         i < prefix[q + 1];
                                         ++i) {
                                        ++counts[labels[offsets[i]]];
                                        EXPECT_TRUE(
                                            ids.insert(offsets[i]).second);
                                    }
                                    EXPECT_EQ(counts.size(), group_count);
                                    if (strict) {
                                        for (auto [label, count] : counts)
                                            EXPECT_EQ(count, gs);
                                    }
                                    if (group_count < 3)
                                        EXPECT_EQ(counts.count(30), 0);
                                    if (group_count < 2)
                                        EXPECT_EQ(counts.count(20), 0);
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

TEST(StrictGroupPerGroupTest, SearchProviderCapabilityAndErrors) {
    SearchResult result;
    auto filter = std::make_shared<TargetBitmap>(8, false);
    EXPECT_FALSE(result.SearchFilteredVectors(filter, 1));
    result.SetVectorSearchProvider(
        {}, [](const BitsetView&, int64_t, SearchResult&) {
            throw std::runtime_error("backend failure");
        });
    EXPECT_TRUE(result.CanSearchFilteredVectors());
    EXPECT_FALSE(result.SearchFilteredVectors(filter, 0));
    EXPECT_THROW(result.SearchFilteredVectors(filter, 1), std::runtime_error);
    result.ClearVectorSearchProvider();
    EXPECT_FALSE(result.CanSearchFilteredVectors());
    EXPECT_FALSE(result.SearchFilteredVectors(filter, 1));
}

TEST(StrictGroupPerGroupTest, IsolatedFiltersReuseStorageAndKeepShortResults) {
    StrictGroupLogSink sink;
    google::AddLogSink(&sink);
    Defer remove_sink([&] { google::RemoveLogSink(&sink); });
    // A fills before B locks; C is never locked. B/C have rows in later chunks.
    const std::vector<int64_t> labels{10, 10, 10, 20, 99, 20, 20, 30, 30};
    for (bool disabled : {false, true}) {
        // Full results, invalid padding, duplicate result, and empty result.
        for (int response : {0, 1, 2, 3}) {
            sink.records.clear();
            auto schema = std::make_shared<Schema>();
            auto pk = schema->AddDebugField("pk", DataType::INT64);
            auto field = schema->AddDebugField("group", DataType::INT64);
            schema->set_primary_field_id(pk);
            auto data = segcore::DataGen(schema, labels.size());
            for (auto& column : *data.raw_->mutable_fields_data()) {
                if (column.field_id() == field.get()) {
                    auto* values =
                        column.mutable_scalars()->mutable_long_data();
                    for (size_t i = 0; i < labels.size(); ++i) {
                        values->set_data(i, labels[i]);
                    }
                }
            }
            auto segment = CreateSealedWithFieldDataLoaded(schema, data);
            std::vector<std::pair<int64_t, float>> candidates;
            for (size_t i = 0; i < labels.size(); ++i) {
                candidates.emplace_back(i, static_cast<float>(i));
            }
            SearchResult result;
            result.total_nq_ = 1;
            result.total_data_cnt_ = labels.size();
            result.vector_iterators_ =
                std::vector<std::shared_ptr<VectorIterator>>{
                    MakeSequenceVectorIterator(candidates)};
            int batches = 0;
            result.SetVectorSearchProvider(
                {},
                [&](const BitsetView& invalid,
                    int64_t topk,
                    SearchResult& batch) {
                    ASSERT_EQ(topk, 2);
                    ++batches;
                    // A is already full, B's first result is retained, C excluded.
                    for (size_t i = 0; i < labels.size(); ++i) {
                        EXPECT_EQ(invalid.test(i), i != 5 && i != 6);
                    }
                    EXPECT_EQ(CountInvalidRows(invalid), labels.size() - 2);
                    if (response != 3) {
                        batch.seg_offsets_ = {5,
                                              response == 1
                                                  ? INVALID_SEG_OFFSET
                                                  : (response == 2 ? 5 : 6)};
                        batch.distances_ = {5.0F, 6.0F};
                    }
                });
            SearchInfo info;
            info.topk_ = 2;
            info.group_size_ = 3;
            info.strict_group_size_ = true;
            info.group_by_field_ids_ = {field};
            info.metric_type_ = knowhere::metric::L2;
            info.strict_group_strategy_ = StrictGroupStrategy::PerGroup;
            info.strict_group_strategy_ = disabled
                                              ? StrictGroupStrategy::Original
                                              : StrictGroupStrategy::PerGroup;
            const bool debug = response % 2 == 1;
            gflags::FlagSaver restore_flags;
            gflags::SetCommandLineOption("minloglevel", "0");
            gflags::SetCommandLineOption("v", debug ? "5" : "4");
            std::vector<GroupByValueType> groups;
            std::vector<int64_t> offsets;
            std::vector<float> distances;
            std::vector<size_t> prefix;
            SearchSingleGroup(nullptr,
                              *result.vector_iterators_,
                              info,
                              groups,
                              *segment,
                              offsets,
                              distances,
                              prefix,
                              &result);
            EXPECT_EQ(batches, disabled ? 0 : 1);
            const size_t expected_rows =
                disabled || response == 0 ? 6 : (response == 3 ? 4 : 5);
            EXPECT_EQ(offsets.size(), expected_rows);
            auto expected_offsets = std::unordered_set<int64_t>{0, 1, 2, 3};
            if (expected_rows >= 5)
                expected_offsets.insert(5);
            if (expected_rows == 6)
                expected_offsets.insert(6);
            EXPECT_EQ(
                std::unordered_set<int64_t>(offsets.begin(), offsets.end()),
                expected_offsets);
            if (debug && !disabled) {
                ASSERT_FALSE(sink.records.empty());
                EXPECT_EQ(sink.records.back()["completion_reason"],
                          "search_short_result");
                EXPECT_EQ(sink.records.back()["original_iterator_skipped"],
                          true);
                EXPECT_EQ(sink.records.back()["original_remaining_candidates"],
                          0);
            }
        }
    }
}

class StrictGroupPerGroupPaddingTest
    : public ::testing::TestWithParam<int64_t> {};

TEST_P(StrictGroupPerGroupPaddingTest, MultipleGroupsAndSharedFilterLifetime) {
    const int64_t n = GetParam();
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    auto field = schema->AddDebugField("group", DataType::INT64);
    schema->set_primary_field_id(pk);
    auto data = segcore::DataGen(schema, n, 42, 0, 4);
    // Keep group quotas satisfiable for every logical-size remainder.
    for (auto& column : *data.raw_->mutable_fields_data()) {
        if (column.field_id() == field.get()) {
            auto* values = column.mutable_scalars()->mutable_long_data();
            for (int64_t i = 0; i < n; ++i) {
                values->set_data(i, i % 4);
            }
        }
    }
    auto segment = CreateSealedWithFieldDataLoaded(schema, data);
    auto labels = data.get_col<int64_t>(field);
    std::unordered_map<int64_t, std::vector<int64_t>> by_group;
    for (int64_t i = 0; i < n; ++i) {
        by_group[labels[i]].push_back(i);
    }
    std::vector<std::optional<int64_t>> targets;
    std::vector<std::pair<int64_t, float>> candidates;
    for (auto& [group, rows] : by_group) {
        ASSERT_GE(rows.size(), 4);
        targets.emplace_back(group);
        candidates.emplace_back(rows[0], candidates.size());
        if (targets.size() == 3)
            break;
    }
    for (int64_t i = 0; i < n; ++i) candidates.emplace_back(i, n + i);
    // First group already has two hits when the third group locks.
    candidates.insert(candidates.begin() + 1, {by_group[*targets[0]][1], 0.5F});
    TargetBitmap base(n, false);
    auto excluded = by_group[*targets[1]][1];
    base[excluded] = true;
    SearchResult result;
    result.total_nq_ = 1;
    result.total_data_cnt_ = n;
    result.vector_iterators_ = std::vector<std::shared_ptr<VectorIterator>>{
        MakeSequenceVectorIterator(candidates, BitsetView(base))};
    size_t batches = 0;
    const uint8_t* bitmap_address = nullptr;
    result.SetVectorSearchProvider(
        BitsetView(base),
        [&](const BitsetView& invalid, int64_t topk, SearchResult& batch) {
            ASSERT_EQ(topk, batches == 0 ? 1 : 2);
            if (bitmap_address)
                EXPECT_EQ(bitmap_address, invalid.data());
            bitmap_address = invalid.data();
            auto target = *targets.at(batches++);
            for (int64_t i = 0; i < n; ++i) {
                bool accepted = std::any_of(
                    candidates.begin(),
                    candidates.begin() + 4,
                    [&](const auto& item) { return item.first == i; });
                EXPECT_EQ(invalid.test(i),
                          base[i] || labels[i] != target || accepted);
            }
            size_t expected_filtered = 0;
            for (int64_t i = 0; i < n; ++i) {
                expected_filtered += invalid.test(i);
            }
            EXPECT_EQ(CountInvalidRows(invalid), expected_filtered);
            for (int64_t i = 0; i < n && batch.seg_offsets_.size() < topk;
                 ++i) {
                if (!invalid.test(i)) {
                    batch.seg_offsets_.push_back(i);
                    batch.distances_.push_back(n + i);
                }
            }
        });
    SearchInfo info;
    info.topk_ = 3;
    info.group_size_ = 3;
    info.strict_group_size_ = true;
    info.group_by_field_ids_ = {field};
    info.metric_type_ = knowhere::metric::L2;
    info.strict_group_strategy_ = StrictGroupStrategy::PerGroup;
    std::vector<GroupByValueType> groups;
    std::vector<int64_t> offsets;
    std::vector<float> distances;
    std::vector<size_t> prefix;
    SearchSingleGroup(nullptr,
                      *result.vector_iterators_,
                      info,
                      groups,
                      *segment,
                      offsets,
                      distances,
                      prefix,
                      &result);
    EXPECT_EQ(batches, 3);
    EXPECT_EQ(offsets.size(), 9);
    EXPECT_EQ(
        std::unordered_set<int64_t>(offsets.begin(), offsets.end()).size(), 9);
    EXPECT_EQ(std::count(offsets.begin(), offsets.end(), excluded), 0);
}

INSTANTIATE_TEST_SUITE_P(
    AllByteRemainders,
    StrictGroupPerGroupPaddingTest,
    ::testing::Values(120, 121, 122, 123, 124, 125, 126, 127));

TEST(GroupMembershipTest, RawScansHonorCancellation) {
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    auto field = schema->AddDebugField("group", DataType::INT64);
    schema->set_primary_field_id(pk);
    constexpr size_t rows = 4096;
    auto data = segcore::DataGen(schema, rows);
    auto sealed = CreateSealedWithFieldDataLoaded(schema, data);
    auto growing = segcore::CreateGrowingSegment(schema, empty_index_meta);
    auto offset = growing->PreInsert(rows);
    growing->Insert(offset,
                    rows,
                    data.row_ids_.data(),
                    data.timestamps_.data(),
                    std::make_shared<InsertRecordProto>(*data.raw_));
    folly::CancellationSource source;
    milvus::OpContext ctx(source.getToken());
    source.requestCancellation();
    for (const auto* segment :
         {dynamic_cast<const segcore::SegmentInternalInterface*>(sealed.get()),
          dynamic_cast<const segcore::SegmentInternalInterface*>(
              growing.get())}) {
        ASSERT_NE(segment, nullptr);
        EXPECT_THROW(BuildGroupOffsets<int64_t>(&ctx,
                                                *segment,
                                                field,
                                                rows,
                                                {int64_t(1)},
                                                nullptr,
                                                /*key_index=*/nullptr),
                     SegcoreError);
        try {
            BuildOffsetsBitmap<int64_t>(
                &ctx, *segment, field, rows, {int64_t(1)}, nullptr);
            FAIL() << "cancelled membership scan completed";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), ErrorCode::FollyCancel);
        }
    }
}

TEST(GroupMembershipTest, CancellationDuringRawScanStopsBeforeNextChunk) {
    // Cancel when the accessor reaches chunk 1, after chunk 0 was consumed.
    // No timing or thread scheduling dependency: cancellation must throw
    // before chunk 2 is pinned.
    class CancellingSegment : public segcore::ChunkedSegmentSealedImpl {
     public:
        class CancellingColumn : public ChunkedColumn {
         public:
            CancellingColumn(std::shared_ptr<CacheSlot<Chunk>> slot,
                             const FieldMeta& field,
                             folly::CancellationSource& source,
                             int& pins)
                : ChunkedColumn(std::move(slot), field),
                  source_(source),
                  pins_(pins) {
            }
            PinWrapper<Chunk*>
            GetChunk(OpContext* ctx, int64_t chunk) const override {
                ++pins_;
                if (chunk == 1) {
                    source_.requestCancellation();
                }
                return ChunkedColumn::GetChunk(ctx, chunk);
            }

         private:
            folly::CancellationSource& source_;
            int& pins_;
        };

        CancellingSegment(SchemaPtr schema,
                          FieldId field,
                          folly::CancellationSource& source)
            : ChunkedSegmentSealedImpl(schema,
                                       empty_index_meta,
                                       segcore::SegcoreConfig::default_config(),
                                       991),
              values_(2048, 1) {
            std::vector<std::unique_ptr<Chunk>> chunks;
            chunks.reserve(4);
            auto guard = std::make_shared<ChunkMmapGuard>(nullptr, 0, "");
            for (int i = 0; i < 4; ++i) {
                chunks.push_back(std::make_unique<FixedWidthChunk>(
                    2048,
                    1,
                    reinterpret_cast<char*>(values_.data()),
                    values_.size() * sizeof(int64_t),
                    sizeof(int64_t),
                    false,
                    guard));
            }
            auto translator = std::make_unique<TestChunkTranslator>(
                std::vector<int64_t>(4, 2048),
                "membership_cancellation",
                std::move(chunks));
            auto slot =
                cachinglayer::Manager::GetInstance().CreateCacheSlot<Chunk>(
                    std::move(translator), nullptr);
            column_ = std::make_shared<CancellingColumn>(
                std::move(slot), (*schema)[field], source, pins);
        }
        std::shared_ptr<ColumnInterface>
        GetColumn(FieldId) const override {
            return column_;
        }
        bool
        HasFieldData(FieldId) const override {
            return true;
        }
        int64_t
        num_chunk_data(FieldId, OpContext* = nullptr) const override {
            return 4;
        }
        int64_t
        size_per_chunk() const override {
            return 2048;
        }
        int64_t
        chunk_size(FieldId, int64_t, OpContext* = nullptr) const override {
            return 2048;
        }
        int64_t
        num_rows_until_chunk(FieldId,
                             int64_t id,
                             OpContext* = nullptr) const override {
            return id * 2048;
        }
        mutable int pins = 0;

     private:
        std::vector<int64_t> values_;
        std::shared_ptr<ChunkStorage> column_;
    };
    auto schema = std::make_shared<Schema>();
    auto field = schema->AddDebugField("group", DataType::INT64);
    schema->set_primary_field_id(field);
    folly::CancellationSource source;
    milvus::OpContext ctx(source.getToken());
    CancellingSegment segment(schema, field, source);
    try {
        BuildOffsetsBitmap<int64_t>(
            &ctx, segment, field, 8192, {int64_t(1)}, nullptr);
        FAIL() << "membership continued after cancellation";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), ErrorCode::FollyCancel);
    }
    EXPECT_EQ(segment.pins, 2);
}

TEST(StrictGroupPhase2ExecutorTest, SharedBaseFilterIsLazyAndReleased) {
    SearchResult result;
    auto owner = std::make_shared<TargetBitmap>(1000, false);
    (*owner)[17] = true;
    std::weak_ptr<TargetBitmap> weak_owner = owner;
    result.vector_search_filter_owner_ = owner;
    result.SetVectorSearchProvider(
        BitsetView(*owner),
        [](const BitsetView& filter, int64_t, SearchResult&) {
            EXPECT_TRUE(filter.test(17));
            EXPECT_TRUE(filter.test(33));
        });
    EXPECT_EQ(result.vector_search_base_filter_, nullptr);
    owner.reset();
    EXPECT_FALSE(weak_owner.expired());
    TargetBitmap extra(1000, false);
    extra[33] = true;
    auto searched = result.SearchFilteredVectors(
        std::make_shared<TargetBitmap>(std::move(extra)), 1);
    ASSERT_TRUE(searched.has_value());
    EXPECT_NE(result.vector_search_base_filter_, nullptr);
    result.ClearVectorSearchProvider();
    EXPECT_TRUE(weak_owner.expired());
    EXPECT_FALSE(result.CanSearchFilteredVectors());
    EXPECT_EQ(result.GetVectorSearchBaseFilter(), nullptr);
}

TEST(StrictGroupPhase2ExecutorTest, BackendPreparationPreservesTypedErrors) {
    const std::array<float, 4> values{};
    auto opened = test::consumer::BuildVectorReader<float>(
        DataType::VECTOR_FLOAT,
        knowhere::IndexEnum::INDEX_FAISS_IDMAP,
        knowhere::metric::L2,
        values.size(),
        1,
        values.data());
    FailingIteratorReader reader(std::move(opened.reader));
    SearchInfo info;
    info.group_by_field_ids_ = {FieldId(100)};
    info.topk_ = 1;
    info.metric_type_ = knowhere::metric::L2;
    for (bool original : {false, true}) {
        SearchResult result;
        result.allow_filtered_vector_search_ = original;
        for (auto code : {ErrorCode::FollyCancel,
                          ErrorCode::FollyOtherException,
                          ErrorCode::DataFormatBroken,
                          ErrorCode::Unsupported}) {
            reader.error = code;
            try {
                PrepareVectorIteratorsFromIndex(
                    info, 1, nullptr, result, BitsetView{}, reader);
                FAIL() << "backend must throw";
            } catch (const SegcoreError& error) {
                EXPECT_EQ(error.get_error_code(), code);
            }
        }
    }
    reader.unsupported_status = true;
    SearchResult result;
    try {
        PrepareVectorIteratorsFromIndex(
            info, 1, nullptr, result, BitsetView{}, reader);
        FAIL() << "unsupported iterator must throw";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), ErrorCode::Unsupported);
        EXPECT_NE(std::string(error.what()).find("doesn't support"),
                  std::string::npos);
    }
}

TEST(GroupMembershipTest, GrowingMmapStringUsesElementView) {
    auto& config = storage::MmapManager::GetInstance().GetMmapConfig();
    const bool previous = config.GetEnableGrowingMmap();
    config.growing_enable_mmap = true;
    auto restore = std::shared_ptr<void>(
        nullptr, [&](void*) { config.growing_enable_mmap = previous; });
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    auto field = schema->AddDebugField("group", DataType::VARCHAR);
    schema->set_primary_field_id(pk);
    auto data = segcore::DataGen(schema, 100, 42, 0, 4);
    auto segment = segcore::CreateGrowingSegment(schema, empty_index_meta);
    auto offset = segment->PreInsert(100);
    segment->Insert(offset,
                    100,
                    data.row_ids_.data(),
                    data.timestamps_.data(),
                    std::make_shared<InsertRecordProto>(*data.raw_));
    auto values = data.get_col<std::string>(field);
    auto* growing = dynamic_cast<segcore::SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(growing, nullptr);
    ASSERT_TRUE(
        growing->get_insert_record().get_data<std::string>(field)->is_mmap());
    std::vector<std::optional<std::string>> groups{values[0]};
    auto membership = BuildOffsetsBitmap<std::string>(
        nullptr, *growing, field, 100, groups, nullptr);
    auto classified = BuildGroupOffsets<std::string>(
        nullptr, *growing, field, 100, groups, nullptr, /*key_index=*/nullptr);
    ASSERT_TRUE(classified);
    std::vector<int64_t> expected;
    for (size_t i = 0; i < values.size(); ++i) {
        if (values[i] == values[0])
            expected.push_back(i);
    }
    EXPECT_EQ((*classified)[0], expected);
    ASSERT_TRUE(membership.has_value());
    auto bitmap = std::move(membership);
    ASSERT_TRUE(bitmap.has_value());
    for (size_t i = 0; i < values.size(); ++i) {
        EXPECT_EQ((*bitmap)[i], values[i] == values[0]);
    }
}

// Loads an STL_SORT index over an INT64 group field and counts its reads.
// With raw_data, load derives the resource request, so the index reports raw
// values as STL_SORT does in production.
void
LoadCountingSortIndex(segcore::SegmentSealed& segment,
                      FieldId field,
                      int64_t rows,
                      const int64_t* values,
                      const bool* valid,
                      const std::shared_ptr<ScalarReadCounts>& counters,
                      bool raw_data = true) {
    auto opened = test::consumer::BuildScalarReader<int64_t>(
        field, DataType::INT64, index::ASCENDING_SORT, rows, values, valid);
    test::expr_index::DecorateIndex(
        opened, [counters](index::IIndexReaderBasePtr reader) {
            return std::make_unique<CountingScalarReader>(std::move(reader),
                                                          counters);
        });
    auto load_info = test::consumer::MakeLoadIndexInfo(
        std::move(opened), DataType::INT64, field.get());
    if (raw_data) {
        load_info.load_resource_request.reset();
    }
    segment.LoadIndex(load_info);
}

template <typename Values, typename Valid>
void
ExpectGroupKeys(const DataGetter<int64_t>& getter,
                const Values& values,
                const Valid& valid) {
    for (size_t row = 0; row < values.size(); ++row) {
        auto key = getter.Get(row);
        if (valid[row]) {
            ASSERT_TRUE(key.has_value()) << "row " << row;
            EXPECT_EQ(*key, values[row]) << "row " << row;
        } else {
            EXPECT_FALSE(key.has_value()) << "row " << row;
        }
    }
}

// The rows of each group; NULL rows form the nullopt group.
template <typename Values, typename Valid>
std::vector<std::vector<int64_t>>
ExpectedGroupOffsets(const std::vector<std::optional<int64_t>>& groups,
                     const Values& values,
                     const Valid& valid) {
    std::vector<std::vector<int64_t>> offsets(groups.size());
    for (size_t row = 0; row < values.size(); ++row) {
        std::optional<int64_t> key =
            valid[row] ? std::optional<int64_t>(values[row]) : std::nullopt;
        auto it = std::find(groups.begin(), groups.end(), key);
        if (it != groups.end()) {
            offsets[it - groups.begin()].push_back(row);
        }
    }
    return offsets;
}

TEST(GroupMembershipTest, RawAndIndexClassificationAgree) {
    constexpr int64_t kRowCount = 120;
    auto schema = std::make_shared<Schema>();
    auto pk_field = schema->AddDebugField("pk", DataType::INT64);
    auto group_field =
        schema->AddDebugField("nullable_group", DataType::INT64, true);
    schema->set_primary_field_id(pk_field);
    auto data = segcore::DataGen(schema,
                                 kRowCount,
                                 /*seed=*/42,
                                 /*ts_offset=*/0,
                                 /*repeat_count=*/4);

    auto raw_segment = CreateSealedWithFieldDataLoaded(schema, data);
    auto index_segment =
        segcore::CreateSealedSegment(schema, empty_index_meta, 7001);
    LoadGeneratedDataIntoSegment(
        data, index_segment.get(), false, {group_field.get()});

    auto values = data.get_col<int64_t>(group_field);
    auto valid = data.get_col_valid(group_field);
    auto counters = std::make_shared<ScalarReadCounts>();
    LoadCountingSortIndex(*index_segment,
                          group_field,
                          kRowCount,
                          values.data(),
                          valid.data(),
                          counters);
    // Phase one reads the keys from the index; membership reuses its reader.
    auto getter = GetDataGetter<int64_t>(nullptr, *index_segment, group_field);
    const auto* key_index = getter->IndexReader();
    ASSERT_NE(key_index, nullptr);

    TargetBitmap base_filter(kRowCount, false);
    base_filter[1] = true;  // filtered null
    base_filter[4] = true;  // filtered value group
    base_filter[117] = true;
    std::vector<std::optional<int64_t>> groups{
        std::nullopt, values[0], values[4], values[20]};

    auto raw = BuildOffsetsBitmap<int64_t>(
        nullptr, *raw_segment, group_field, kRowCount, groups, &base_filter);
    auto indexed = BuildOffsetsBitmap<int64_t>(nullptr,
                                               *index_segment,
                                               group_field,
                                               kRowCount,
                                               groups,
                                               &base_filter,
                                               key_index);
    // Raw classification is one pass over the column; the index answers one
    // lookup per group.
    std::vector<std::optional<int64_t>> unique_groups;
    for (const auto& group : groups) {
        if (std::find(unique_groups.begin(), unique_groups.end(), group) ==
            unique_groups.end())
            unique_groups.push_back(group);
    }
    auto classified = BuildGroupOffsets<int64_t>(nullptr,
                                                 *raw_segment,
                                                 group_field,
                                                 kRowCount,
                                                 unique_groups,
                                                 &base_filter,
                                                 /*key_index=*/nullptr);
    ASSERT_TRUE(classified);
    for (size_t i = 0; i < unique_groups.size(); ++i) {
        std::vector<int64_t> expected;
        for (size_t row = 0; row < kRowCount; ++row) {
            std::optional<int64_t> key =
                valid[row] ? std::optional<int64_t>(values[row]) : std::nullopt;
            if (!base_filter[row] && key == unique_groups[i])
                expected.push_back(row);
        }
        EXPECT_EQ((*classified)[i], expected);
    }
    // One In per value group and one IsNull for the NULL group, on the
    // getter's reader.
    const auto value_groups = static_cast<size_t>(std::count_if(
        unique_groups.begin(), unique_groups.end(), [](const auto& group) {
            return group.has_value();
        }));
    counters->in_calls = 0;
    counters->in_values = 0;
    counters->null_calls = 0;
    counters->readers = 0;
    auto indexed_classified = BuildGroupOffsets<int64_t>(nullptr,
                                                         *index_segment,
                                                         group_field,
                                                         kRowCount,
                                                         unique_groups,
                                                         &base_filter,
                                                         key_index);
    ASSERT_TRUE(indexed_classified);
    EXPECT_EQ(*indexed_classified, *classified);
    EXPECT_EQ(counters->in_calls, value_groups);
    EXPECT_EQ(counters->in_values, value_groups);
    EXPECT_EQ(counters->null_calls, 1);
    EXPECT_EQ(counters->readers, 0);
    // BuildGroupOffsets contract: without a key reader it scans the raw
    // column, and this segment has none.
    counters->in_calls = 0;
    counters->null_calls = 0;
    EXPECT_FALSE(BuildGroupOffsets<int64_t>(nullptr,
                                            *index_segment,
                                            group_field,
                                            kRowCount,
                                            unique_groups,
                                            &base_filter,
                                            /*key_index=*/nullptr));
    EXPECT_EQ(counters->in_calls, 0);
    EXPECT_EQ(counters->null_calls, 0);
    // A key index whose row count differs from the search is not trusted.
    EXPECT_FALSE(BuildGroupOffsets<int64_t>(nullptr,
                                            *index_segment,
                                            group_field,
                                            kRowCount + 8,
                                            unique_groups,
                                            nullptr,
                                            key_index));
    ASSERT_TRUE(raw.has_value());
    ASSERT_TRUE(indexed.has_value());
    ASSERT_EQ(indexed->size(), raw->size());
    for (size_t i = 0; i < raw->size(); ++i) {
        EXPECT_EQ((*indexed)[i], (*raw)[i]) << "offset " << i;
    }
    // Both sources present: without a key reader, membership scans the column.
    LoadGeneratedDataIntoSegment(
        data,
        index_segment.get(),
        false,
        {pk_field.get(), RowFieldID.get(), TimestampFieldID.get()});
    ASSERT_TRUE(index_segment->HasFieldData(group_field));
    counters->in_calls = 0;
    counters->null_calls = 0;
    auto both = BuildOffsetsBitmap<int64_t>(
        nullptr, *index_segment, group_field, kRowCount, groups, &base_filter);
    ASSERT_TRUE(both.has_value());
    EXPECT_EQ(counters->in_calls, 0);
    EXPECT_EQ(counters->null_calls, 0);
    // The union bitmap owns its bits and no longer needs the source column.
    raw_segment->DropFieldData(group_field);
    auto raw_bitmap = std::move(raw);
    ASSERT_TRUE(raw_bitmap.has_value());
    for (size_t i = 0; i < raw_bitmap->size(); ++i) {
        EXPECT_EQ((*raw_bitmap)[i], (*both)[i]) << "offset " << i;
        if (base_filter[i]) {
            EXPECT_FALSE((*raw_bitmap)[i]);
        }
    }
}

TEST(GroupMembershipTest, IndexRawDataServesGroupKeysAndMembership) {
    constexpr int64_t kRowCount = 120;
    auto schema = std::make_shared<Schema>();
    auto pk_field = schema->AddDebugField("pk", DataType::INT64);
    auto group_field =
        schema->AddDebugField("nullable_group", DataType::INT64, true);
    schema->set_primary_field_id(pk_field);
    auto data = segcore::DataGen(schema,
                                 kRowCount,
                                 /*seed=*/7,
                                 /*ts_offset=*/0,
                                 /*repeat_count=*/4);
    auto segment = segcore::CreateSealedSegment(schema, empty_index_meta, 7002);
    LoadGeneratedDataIntoSegment(
        data, segment.get(), false, {group_field.get()});
    auto values = data.get_col<int64_t>(group_field);
    auto valid = data.get_col_valid(group_field);
    auto counters = std::make_shared<ScalarReadCounts>();
    LoadCountingSortIndex(*segment,
                          group_field,
                          kRowCount,
                          values.data(),
                          valid.data(),
                          counters);
    // The column is present too.
    LoadGeneratedDataIntoSegment(
        data,
        segment.get(),
        false,
        {pk_field.get(), RowFieldID.get(), TimestampFieldID.get()});
    ASSERT_TRUE(segment->HasFieldData(group_field));

    segcore::ScopedSegcoreConfigRestore restore;
    auto& config = segcore::SegcoreConfig::default_config();
    std::vector<std::optional<int64_t>> groups{std::nullopt};
    for (auto value : {values[0], values[4]}) {
        if (std::find(groups.begin(), groups.end(), value) == groups.end()) {
            groups.emplace_back(value);
        }
    }
    const auto expected_offsets = ExpectedGroupOffsets(groups, values, valid);

    // Default: phase-one keys and membership both come from the index, and
    // membership reuses the getter's reader.
    config.set_prefer_field_data_when_index_has_raw_data(false);
    auto indexed_getter =
        GetDataGetter<int64_t>(nullptr, *segment, group_field);
    ASSERT_NE(indexed_getter->IndexReader(), nullptr);
    ExpectGroupKeys(*indexed_getter, values, valid);
    EXPECT_EQ(counters->lookup_calls, static_cast<size_t>(kRowCount));
    const auto readers = counters->readers;
    auto indexed_offsets =
        BuildGroupOffsets<int64_t>(nullptr,
                                   *segment,
                                   group_field,
                                   kRowCount,
                                   groups,
                                   nullptr,
                                   indexed_getter->IndexReader());
    ASSERT_TRUE(indexed_offsets.has_value());
    EXPECT_EQ(*indexed_offsets, expected_offsets);
    EXPECT_EQ(counters->in_calls, groups.size() - 1);
    EXPECT_EQ(counters->null_calls, 1);
    EXPECT_EQ(counters->readers, readers);

    // Preferring field data reads keys and membership from the column.
    config.set_prefer_field_data_when_index_has_raw_data(true);
    counters->lookup_calls = 0;
    counters->in_calls = 0;
    counters->null_calls = 0;
    auto column_getter = GetDataGetter<int64_t>(nullptr, *segment, group_field);
    EXPECT_EQ(column_getter->IndexReader(), nullptr);
    ExpectGroupKeys(*column_getter, values, valid);
    EXPECT_EQ(counters->lookup_calls, 0);
    auto column_offsets =
        BuildGroupOffsets<int64_t>(nullptr,
                                   *segment,
                                   group_field,
                                   kRowCount,
                                   groups,
                                   nullptr,
                                   column_getter->IndexReader());
    ASSERT_TRUE(column_offsets.has_value());
    EXPECT_EQ(*column_offsets, expected_offsets);
    EXPECT_EQ(counters->in_calls, 0);
    EXPECT_EQ(counters->null_calls, 0);
}

TEST(GroupMembershipTest, GroupKeysFollowTheRequestSnapshot) {
    constexpr int64_t kRowCount = 120;
    auto schema = std::make_shared<Schema>();
    auto pk_field = schema->AddDebugField("pk", DataType::INT64);
    auto group_field =
        schema->AddDebugField("nullable_group", DataType::INT64, true);
    schema->set_primary_field_id(pk_field);
    auto data = segcore::DataGen(schema,
                                 kRowCount,
                                 /*seed=*/11,
                                 /*ts_offset=*/0,
                                 /*repeat_count=*/4);
    auto values = data.get_col<int64_t>(group_field);
    auto valid = data.get_col_valid(group_field);
    segcore::ScopedSegcoreConfigRestore restore;
    segcore::SegcoreConfig::default_config()
        .set_prefer_field_data_when_index_has_raw_data(false);

    // A request pins the state before the index arrives.
    auto segment = CreateSealedWithFieldDataLoaded(schema, data);
    auto before = segment->CaptureReadSnapshot();
    ASSERT_NE(before, nullptr);
    auto counters = std::make_shared<ScalarReadCounts>();
    LoadCountingSortIndex(*segment,
                          group_field,
                          kRowCount,
                          values.data(),
                          valid.data(),
                          counters);
    auto after = segment->CaptureReadSnapshot();
    std::vector<std::optional<int64_t>> groups{std::nullopt, values[0]};
    const auto expected_offsets = ExpectedGroupOffsets(groups, values, valid);

    // The pinned state has no index: keys and membership read its column.
    counters->readers = 0;
    auto pinned = GetDataGetter<int64_t>(nullptr,
                                         *segment,
                                         group_field,
                                         std::nullopt,
                                         std::nullopt,
                                         false,
                                         before.get());
    EXPECT_EQ(pinned->IndexReader(), nullptr);
    ExpectGroupKeys(*pinned, values, valid);
    auto pinned_offsets = BuildGroupOffsets<int64_t>(nullptr,
                                                     *segment,
                                                     group_field,
                                                     kRowCount,
                                                     groups,
                                                     nullptr,
                                                     pinned->IndexReader(),
                                                     before.get());
    ASSERT_TRUE(pinned_offsets.has_value());
    EXPECT_EQ(*pinned_offsets, expected_offsets);
    EXPECT_EQ(counters->readers, 0);
    EXPECT_EQ(counters->lookup_calls, 0);
    EXPECT_EQ(counters->in_calls, 0);
    EXPECT_EQ(counters->null_calls, 0);

    // The current state serves the values from the index.
    auto current = GetDataGetter<int64_t>(nullptr,
                                          *segment,
                                          group_field,
                                          std::nullopt,
                                          std::nullopt,
                                          false,
                                          after.get());
    ASSERT_NE(current->IndexReader(), nullptr);
    ExpectGroupKeys(*current, values, valid);
    EXPECT_EQ(counters->lookup_calls, static_cast<size_t>(kRowCount));
    // Without a request snapshot the getter reads the current state.
    EXPECT_NE(
        GetDataGetter<int64_t>(nullptr, *segment, group_field)->IndexReader(),
        nullptr);
}

TEST(GroupMembershipTest, IndexWithoutRawDataServesKeysWithoutColumn) {
    constexpr int64_t kRowCount = 120;
    auto schema = std::make_shared<Schema>();
    auto pk_field = schema->AddDebugField("pk", DataType::INT64);
    auto group_field =
        schema->AddDebugField("nullable_group", DataType::INT64, true);
    schema->set_primary_field_id(pk_field);
    auto data = segcore::DataGen(schema,
                                 kRowCount,
                                 /*seed=*/13,
                                 /*ts_offset=*/0,
                                 /*repeat_count=*/4);
    auto segment = segcore::CreateSealedSegment(schema, empty_index_meta, 7003);
    LoadGeneratedDataIntoSegment(
        data, segment.get(), false, {group_field.get()});
    auto values = data.get_col<int64_t>(group_field);
    auto valid = data.get_col_valid(group_field);
    auto counters = std::make_shared<ScalarReadCounts>();
    LoadCountingSortIndex(*segment,
                          group_field,
                          kRowCount,
                          values.data(),
                          valid.data(),
                          counters,
                          /*raw_data=*/false);

    // No column and no raw data: the getter falls back to any index with a
    // value reader, and membership reads that same index.
    auto getter = GetDataGetter<int64_t>(nullptr, *segment, group_field);
    ASSERT_NE(getter->IndexReader(), nullptr);
    ExpectGroupKeys(*getter, values, valid);
    std::vector<std::optional<int64_t>> groups{std::nullopt, values[0]};
    auto offsets = BuildGroupOffsets<int64_t>(nullptr,
                                              *segment,
                                              group_field,
                                              kRowCount,
                                              groups,
                                              nullptr,
                                              getter->IndexReader());
    ASSERT_TRUE(offsets.has_value());
    EXPECT_EQ(*offsets, ExpectedGroupOffsets(groups, values, valid));
    EXPECT_EQ(counters->in_calls, 1);
    EXPECT_EQ(counters->null_calls, 1);
}

// Loads a nullable group field together with an index that carries raw
// values, then reads every key and one membership through that index.
template <typename Key, typename Stored = Key>
void
ExpectIndexServesGroupKeys(const char* label,
                           DataType type,
                           const std::string& index_type) {
    SCOPED_TRACE(label);
    constexpr int64_t kRowCount = 64;
    auto schema = std::make_shared<Schema>();
    auto pk_field = schema->AddDebugField("pk", DataType::INT64);
    auto field = schema->AddDebugField("group", type, true);
    schema->set_primary_field_id(pk_field);
    auto data = segcore::DataGen(schema,
                                 kRowCount,
                                 /*seed=*/5,
                                 /*ts_offset=*/0,
                                 /*repeat_count=*/4);
    auto values = data.get_col<Stored>(field);
    auto valid = data.get_col_valid(field);
    auto segment = segcore::CreateSealedSegment(schema, empty_index_meta, 7100);
    LoadGeneratedDataIntoSegment(data, segment.get(), false, {field.get()});
    auto opened = test::consumer::BuildScalarReader<Stored>(
        field, type, index_type, kRowCount, values.data(), valid.data());
    auto load_info =
        test::consumer::MakeLoadIndexInfo(std::move(opened), type, field.get());
    load_info.load_resource_request.reset();
    segment->LoadIndex(load_info);
    // With the column present, only the snapshot's value reader can serve the
    // keys from the index.
    LoadGeneratedDataIntoSegment(
        data,
        segment.get(),
        false,
        {pk_field.get(), RowFieldID.get(), TimestampFieldID.get()});
    segcore::ScopedSegcoreConfigRestore restore;
    segcore::SegcoreConfig::default_config()
        .set_prefer_field_data_when_index_has_raw_data(false);

    auto getter = GetDataGetter<Key>(nullptr, *segment, field);
    ASSERT_NE(getter->IndexReader(), nullptr);
    std::optional<Key> first;
    for (int64_t row = 0; row < kRowCount; ++row) {
        auto key = getter->Get(row);
        if (valid[row]) {
            ASSERT_TRUE(key.has_value()) << "row " << row;
            EXPECT_EQ(*key, Key(values[row])) << "row " << row;
            if (!first.has_value()) {
                first = Key(values[row]);
            }
        } else {
            EXPECT_FALSE(key.has_value()) << "row " << row;
        }
    }
    ASSERT_TRUE(first.has_value());
    std::vector<std::optional<Key>> groups{std::nullopt, first};
    std::vector<std::vector<int64_t>> expected(groups.size());
    for (int64_t row = 0; row < kRowCount; ++row) {
        if (!valid[row]) {
            expected[0].push_back(row);
        } else if (Key(values[row]) == *first) {
            expected[1].push_back(row);
        }
    }
    auto offsets = BuildGroupOffsets<Key>(nullptr,
                                          *segment,
                                          field,
                                          kRowCount,
                                          groups,
                                          nullptr,
                                          getter->IndexReader());
    ASSERT_TRUE(offsets.has_value());
    EXPECT_EQ(*offsets, expected);
}

TEST(GroupMembershipTest, IndexValueReadersMatchGroupKeyTypes) {
    ASSERT_NO_FATAL_FAILURE(ExpectIndexServesGroupKeys<int8_t>(
        "INT8", DataType::INT8, index::ASCENDING_SORT));
    ASSERT_NO_FATAL_FAILURE(ExpectIndexServesGroupKeys<int16_t>(
        "INT16", DataType::INT16, index::ASCENDING_SORT));
    ASSERT_NO_FATAL_FAILURE(ExpectIndexServesGroupKeys<int32_t>(
        "INT32", DataType::INT32, index::ASCENDING_SORT));
    ASSERT_NO_FATAL_FAILURE(ExpectIndexServesGroupKeys<int64_t>(
        "INT64", DataType::INT64, index::ASCENDING_SORT));
    ASSERT_NO_FATAL_FAILURE(ExpectIndexServesGroupKeys<int64_t>(
        "TIMESTAMPTZ", DataType::TIMESTAMPTZ, index::ASCENDING_SORT));
    ASSERT_NO_FATAL_FAILURE(ExpectIndexServesGroupKeys<std::string>(
        "VARCHAR STL_SORT", DataType::VARCHAR, index::ASCENDING_SORT));
    ASSERT_NO_FATAL_FAILURE(ExpectIndexServesGroupKeys<std::string>(
        "VARCHAR Trie", DataType::VARCHAR, index::MARISA_TRIE));
}

// Strict per-group search on a group field served by its index: the column is
// registered but never loaded, as with a lazy load. Labels follow
// IsolatedFiltersReuseStorageAndKeepShortResults: group 10 fills in phase
// one, group 20 needs phase two, and group 30 is never locked.
TEST(StrictGroupPerGroupTest, IndexServedGroupFieldLeavesColumnUnloaded) {
    const std::vector<int64_t> labels{10, 10, 10, 20, 99, 20, 20, 30, 30};
    const auto rows = static_cast<int64_t>(labels.size());
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    auto field = schema->AddDebugField("group", DataType::INT64);
    schema->set_primary_field_id(pk);
    auto data = segcore::DataGen(schema, rows);
    for (auto& column : *data.raw_->mutable_fields_data()) {
        if (column.field_id() == field.get()) {
            auto* values = column.mutable_scalars()->mutable_long_data();
            for (int64_t i = 0; i < rows; ++i) {
                values->set_data(i, labels[i]);
            }
        }
    }
    auto cm = storage::RemoteChunkManagerSingleton::GetInstance()
                  .GetRemoteChunkManager();
    auto load_info =
        PrepareInsertBinlog(kCollectionID, kPartitionID, kSegmentID, data, cm);
    load_info.field_infos.at(field.get()).warmup_policy = "disable";
    auto segment = segcore::CreateSealedSegment(schema);
    segment->LoadFieldData(load_info);
    auto counters = std::make_shared<ScalarReadCounts>();
    LoadCountingSortIndex(
        *segment, field, rows, labels.data(), nullptr, counters);
    auto* sealed =
        dynamic_cast<segcore::ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    const int64_t first_row = 0;
    auto column_loaded = [&] {
        return sealed->TestGetPublishedStateSnapshot()
            ->runtime->fields.at(field)
            ->CellsLoaded(&first_row, 1);
    };
    ASSERT_TRUE(segment->HasFieldData(field));
    ASSERT_FALSE(column_loaded());

    std::vector<std::pair<int64_t, float>> candidates;
    for (int64_t i = 0; i < rows; ++i) {
        candidates.emplace_back(i, static_cast<float>(i));
    }
    SearchResult result;
    result.total_nq_ = 1;
    result.total_data_cnt_ = rows;
    result.vector_iterators_ = std::vector<std::shared_ptr<VectorIterator>>{
        MakeSequenceVectorIterator(candidates)};
    int batches = 0;
    result.SetVectorSearchProvider(
        {}, [&](const BitsetView& invalid, int64_t topk, SearchResult& batch) {
            ++batches;
            EXPECT_EQ(topk, 2);
            // Membership of group 20 without the already accepted row 3.
            for (int64_t i = 0; i < rows; ++i) {
                EXPECT_EQ(invalid.test(i), i != 5 && i != 6) << "row " << i;
            }
            batch.seg_offsets_ = {5, 6};
            batch.distances_ = {5.0F, 6.0F};
        });
    SearchInfo info;
    info.topk_ = 2;
    info.group_size_ = 3;
    info.strict_group_size_ = true;
    info.group_by_field_ids_ = {field};
    info.metric_type_ = knowhere::metric::L2;
    info.strict_group_strategy_ = StrictGroupStrategy::PerGroup;
    std::vector<GroupByValueType> groups;
    std::vector<int64_t> offsets;
    std::vector<float> distances;
    std::vector<size_t> prefix;
    SearchSingleGroup(nullptr,
                      *result.vector_iterators_,
                      info,
                      groups,
                      *segment,
                      offsets,
                      distances,
                      prefix,
                      &result);
    // Phase one read the keys from the index, and phase two built group 20
    // from it, so the per-group search ran.
    EXPECT_EQ(batches, 1);
    EXPECT_GT(counters->lookup_calls, 0);
    EXPECT_EQ(counters->in_calls, 1);
    EXPECT_EQ(std::unordered_set<int64_t>(offsets.begin(), offsets.end()),
              (std::unordered_set<int64_t>{0, 1, 2, 3, 5, 6}));
    EXPECT_FALSE(column_loaded());
}

TEST(GroupMembershipTest, RawStringBoolAndNullGroupsRespectBaseFilter) {
    constexpr int64_t kRowCount = 40;
    auto schema = std::make_shared<Schema>();
    auto pk_field = schema->AddDebugField("pk", DataType::INT64);
    auto string_field =
        schema->AddDebugField("nullable_string", DataType::VARCHAR, true);
    auto bool_field = schema->AddDebugField("bool_group", DataType::BOOL);
    schema->set_primary_field_id(pk_field);
    auto data = segcore::DataGen(schema,
                                 kRowCount,
                                 /*seed=*/99,
                                 /*ts_offset=*/0,
                                 /*repeat_count=*/4);
    auto segment = CreateSealedWithFieldDataLoaded(schema, data);
    TargetBitmap base_filter(kRowCount, false);
    base_filter[0] = true;
    base_filter[3] = true;
    base_filter[10] = true;

    auto strings = data.get_col<std::string>(string_field);
    auto valid = data.get_col_valid(string_field);
    std::vector<std::optional<std::string>> string_groups{
        std::nullopt, strings[0], strings[8]};
    auto string_membership = BuildOffsetsBitmap<std::string>(nullptr,
                                                             *segment,
                                                             string_field,
                                                             kRowCount,
                                                             string_groups,
                                                             &base_filter);
    ASSERT_TRUE(string_membership.has_value());
    auto string_bitmap = std::move(string_membership);
    ASSERT_TRUE(string_bitmap.has_value());

    for (size_t i = 0; i < kRowCount; ++i) {
        std::optional<std::string> value =
            valid[i] ? std::optional<std::string>(strings[i]) : std::nullopt;
        auto found =
            std::find(string_groups.begin(), string_groups.end(), value);
        auto expected = !base_filter[i] && found != string_groups.end();
        EXPECT_EQ((*string_bitmap)[i], expected) << "offset " << i;
    }

    std::vector<std::optional<bool>> bool_groups{false, true};
    auto bool_membership = BuildOffsetsBitmap<bool>(
        nullptr, *segment, bool_field, kRowCount, bool_groups, &base_filter);
    ASSERT_TRUE(bool_membership.has_value());
    auto bool_bitmap = std::move(bool_membership);
    ASSERT_TRUE(bool_bitmap.has_value());
    EXPECT_EQ(bool_bitmap->count(), kRowCount - base_filter.count());
}

TEST(GroupMembershipTest, RejectsMismatchedFilterSize) {
    auto schema = std::make_shared<Schema>();
    auto pk_field = schema->AddDebugField("pk", DataType::INT64);
    auto group_field = schema->AddDebugField("group", DataType::INT64);
    schema->set_primary_field_id(pk_field);
    auto data = segcore::DataGen(schema, 10);
    auto segment = CreateSealedWithFieldDataLoaded(schema, data);
    TargetBitmap wrong_size(9, false);

    auto membership = BuildOffsetsBitmap<int64_t>(
        nullptr, *segment, group_field, 10, {0}, &wrong_size);
    EXPECT_FALSE(membership.has_value());
}

TEST(StrictGroupEligibilityTest, CompositeAndMultiQueryKeepOriginalPath) {
    auto schema = std::make_shared<Schema>();
    auto pk = schema->AddDebugField("pk", DataType::INT64);
    auto group = schema->AddDebugField("group", DataType::INT64);
    auto other = schema->AddDebugField("other", DataType::INT64);
    schema->set_primary_field_id(pk);
    auto data = segcore::DataGen(schema, 4, 42, 0, 4);
    auto segment = CreateSealedWithFieldDataLoaded(schema, data);
    for (bool composite : {false, true}) {
        SearchResult result;
        result.total_nq_ = composite ? 1 : 2;
        result.total_data_cnt_ = 4;
        result.vector_iterators_.emplace();
        for (int i = 0; i < result.total_nq_; ++i) {
            result.vector_iterators_->push_back(
                MakeSequenceVectorIterator({{0, 0.0F}, {1, 1.0F}}));
        }
        result.SetVectorSearchProvider(
            BitsetView{}, [](const BitsetView&, int64_t, SearchResult&) {
                FAIL() << "unsupported group shape must not register filtered "
                          "Search";
            });
        SearchInfo info;
        info.topk_ = 1;
        info.group_size_ = 2;
        info.strict_group_size_ = true;
        info.group_by_field_ids_ = {group};
        if (composite) {
            info.group_by_field_ids_.push_back(other);
        }
        info.metric_type_ = knowhere::metric::L2;
        std::vector<CompositeGroupKey> groups;
        std::vector<int64_t> offsets;
        std::vector<float> distances;
        std::vector<size_t> prefix;
        SearchGroupBy(nullptr,
                      *result.vector_iterators_,
                      info,
                      groups,
                      *segment,
                      offsets,
                      distances,
                      prefix,
                      nullptr,
                      &result);
        EXPECT_EQ(offsets.size(), result.total_nq_ * 2);
        EXPECT_EQ(groups.size(), offsets.size());
        for (const auto& key : groups) {
            EXPECT_EQ(key.values_.size(), composite ? 2 : 1);
        }
        EXPECT_EQ(prefix.size(), result.total_nq_ + 1);
        EXPECT_EQ(prefix.back(), offsets.size());
    }
}

}  // namespace milvus::exec
