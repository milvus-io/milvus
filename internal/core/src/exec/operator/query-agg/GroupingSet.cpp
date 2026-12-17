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

#include "GroupingSet.h"

#include <algorithm>
#include <cstddef>

#include "common/BitUtil.h"
#include "common/EasyAssert.h"
#include "common/Utils.h"
#include "exec/HashTable.h"
#include "exec/VectorHasher.h"
#include "exec/operator/query-agg/Aggregate.h"
#include "exec/operator/query-agg/AggregateInfo.h"
#include "exec/operator/query-agg/RowContainer.h"
#include "folly/Range.h"
#include "segcore/SegcoreConfig.h"

namespace milvus {
namespace exec {
GroupingSet::~GroupingSet() {
    if (isGlobal_) {
        if (globalAggregationBuffer_) {
            for (auto& aggregate : aggregates_) {
                aggregate.function_->destroy(globalAggregationBuffer_.get());
            }
        }
    } else if (hash_table_) {
        for (auto* row : hash_table_->rows()->allRows()) {
            for (auto& aggregate : aggregates_) {
                aggregate.function_->destroy(row);
            }
        }
    }
}

void
GroupingSet::addInput(const RowVectorPtr& input) {
    auto numRows = input->size();
    numInputRows_ += numRows;
    if (const auto* runs = dynamic_cast<const GroupedRuns*>(input.get())) {
        addRuns(input, *runs);
        return;
    }
    if (isGlobal_) {
        addGlobalAggregationInput(input);
        return;
    }
    addInputForActiveRows(input);
}

void
GroupingSet::initializeGlobalAggregation() {
    if (globalAggregationInitialized_) {
        return;
    }
    lookup_ = std::make_unique<HashLookup>(hashers_);
    lookup_->reset(1);

    // Row layout is:
    //  - alternating null flag - one bit per flag, one pair per
    //                                             aggregation,
    //  - uint32_t row size,
    //  - fixed-width accumulators - one per aggregate
    //
    // Here we always make space for a row size since we only have one row and no
    // RowContainer.  The whole row is allocated to guarantee that alignment
    // requirements of all aggregate functions are satisfied.

    // Allocate space for the null and initialized flags.
    size_t numAggregates = aggregates_.size();
    int32_t rowSizeOffset = milvus::bits::nBytes(numAggregates);
    int32_t offset = rowSizeOffset + sizeof(int32_t);
    int32_t accumulatorFlagsOffset = 0;
    int32_t alignment = 1;

    for (auto& aggregate : aggregates_) {
        auto& function = aggregate.function_;
        Accumulator accumulator(function.get());
        // Accumulator offset must be aligned by their alignment size.
        offset = milvus::bits::roundUp(offset, accumulator.alignment());
        function->setOffsets(offset,
                             RowContainer::nullByte(accumulatorFlagsOffset),
                             RowContainer::nullMask(accumulatorFlagsOffset),
                             rowSizeOffset);
        offset += accumulator.fixedWidthSize();
        accumulatorFlagsOffset += 1;
        alignment =
            RowContainer::combineAlignments(accumulator.alignment(), alignment);
    }
    AssertInfo(__builtin_popcount(alignment) == 1,
               "alignment of aggregations must be power of two");
    offset = milvus::Align(offset, alignment);
    // Use unique_ptr for exception-safe memory management
    // If initializeNewGroups throws, the buffer will be automatically cleaned up
    globalAggregationBuffer_ = std::make_unique<char[]>(offset);
    lookup_->hits_[0] = globalAggregationBuffer_.get();
    const auto singleGroup = std::vector<vector_size_t>{0};
    for (auto& aggregate : aggregates_) {
        aggregate.function_->initializeNewGroups(lookup_->hits_.data(),
                                                 singleGroup);
    }
    globalAggregationInitialized_ = true;
}

void
GroupingSet::addGlobalAggregationInput(const milvus::RowVectorPtr& input) {
    initializeGlobalAggregation();
    auto* group = lookup_->hits_[0];
    auto numRows = input->size();
    for (auto i = 0; i < aggregates_.size(); i++) {
        auto& function = aggregates_[i].function_;
        populateTempVectors(i, input);
        function->addSingleGroupRawInput(group, numRows, tempVectors_);
    }
    tempVectors_.clear();
}

bool
GroupingSet::getGlobalAggregationOutput(milvus::RowVectorPtr& result) {
    initializeGlobalAggregation();  // when input from upstream operator is empty, we need to initialize the accumulators for global aggregation
    AssertInfo(lookup_->hits_.size() == 1,
               "GlobalAggregation should have exactly one output line");
    auto groups = lookup_->hits_.data();
    result->resize(1);
    for (auto i = 0; i < aggregates_.size(); i++) {
        auto& function = aggregates_[i].function_;
        auto resultVector = result->child(aggregates_[i].output_);
        function->extractValues(groups, 1, &resultVector);
    }
    return true;
}

bool
GroupingSet::getOutput(milvus::RowVectorPtr& result) {
    if (isGlobal_) {
        return getGlobalAggregationOutput(result);
    }
    // For non-global aggregation, if hash_table_ is null, it means no input data
    // Return false directly without creating empty hash table
    if (!hash_table_) {
        return false;
    }
    const auto& all_rows = hash_table_->rows()->allRows();
    if (!all_rows.empty()) {
        extractGroups(result);
        return result->size() > 0;
    }
    return false;
}

std::vector<Accumulator>
GroupingSet::accumulators() {
    std::vector<Accumulator> accumulators;
    accumulators.reserve(aggregates_.size());
    for (auto& aggregate : aggregates_) {
        accumulators.emplace_back(Accumulator{aggregate.function_.get()});
    }
    return accumulators;
}

void
GroupingSet::ensureInputFits(const RowVectorPtr& input) {
    //TODO memory check
}

void
GroupingSet::extractGroups(const milvus::RowVectorPtr& result) {
    RowContainer* rows = hash_table_->rows();
    const auto& groups = rows->allRows();
    bool candidate_scan = !aggregates_.empty();
    for (const auto& aggregate : aggregates_) {
        candidate_scan &= aggregate.function_->isCandidateScan();
    }

    char** output_groups = const_cast<char**>(groups.data());
    size_t output_count = groups.size();
    std::vector<char*> selected_groups;
    if (candidate_scan) {
        selected_groups.reserve(groups.size());
        for (auto* group : groups) {
            const bool has_candidate = std::any_of(
                aggregates_.begin(),
                aggregates_.end(),
                [group](const AggregateInfo& aggregate) {
                    return aggregate.function_->hasCandidateOutput(group);
                });
            if (has_candidate) {
                selected_groups.push_back(group);
            }
        }
        output_groups = selected_groups.data();
        output_count = selected_groups.size();
    }

    result->resize(output_count);
    auto totalKeys = rows->KeyTypes().size();
    auto groups_range = folly::Range<char**>(output_groups, output_count);
    for (auto i = 0; i < totalKeys; i++) {
        auto keyVector = result->child(i);
        rows->extractColumn(
            groups_range.data(), groups_range.size(), i, keyVector);
    }
    for (auto i = 0; i < aggregates_.size(); i++) {
        auto& function = aggregates_[i].function_;
        auto aggregateVector = result->child(aggregates_[i].output_);
        function->extractValues(
            groups_range.data(), groups_range.size(), &aggregateVector);
    }
}

void
GroupingSet::probeGroups(const RowVectorPtr& input) {
    AssertInfo(
        !isGlobal_,
        "Global aggregations should not reach add input for active rows");
    if (!hash_table_) {
        createHashTable();
    }
    ensureInputFits(input);
    hash_table_->prepareForGroupProbe(*lookup_, input);
    hash_table_->groupProbe(*lookup_);
    if (!lookup_->newGroups_.empty()) {
        for (auto& aggregate : aggregates_) {
            aggregate.function_->initializeNewGroups(lookup_->hits_.data(),
                                                     lookup_->newGroups_);
        }
    }
}

void
GroupingSet::addRuns(const RowVectorPtr& input, const GroupedRuns& runs) {
    if (isGlobal_) {
        initializeGlobalAggregation();
    } else {
        probeGroups(input);
    }
    auto& hits = lookup_->hits_;
    if (!runs.values_) {
        // COUNT(field) and COUNT(*) agree for a non-nullable input.
        for (size_t i = 0; i < runs.lengths_.size(); ++i) {
            for (auto& agg : aggregates_) {
                agg.function_->addSingleGroupRawInput(
                    hits[isGlobal_ ? 0 : i], runs.lengths_[i], {});
            }
        }
        return;
    }

    // Probe once per run. Replay contributions in input order: rounding a
    // partial sum per parent changes SUM and AVG for floating-point inputs.
    std::vector<char*> groups;
    const auto count = runs.values_->size();
    if (!isGlobal_) {
        groups.reserve(count);
        for (size_t i = 0; i < runs.lengths_.size(); ++i) {
            groups.insert(groups.end(), runs.lengths_[i], hits[i]);
        }
        AssertInfo(groups.size() == static_cast<size_t>(count),
                   "grouped run length does not match value count");
    }
    for (auto& agg : aggregates_) {
        if (!agg.input_column_idxes_.empty()) {
            tempVectors_.push_back(runs.values_);
        }
        if (isGlobal_) {
            agg.function_->addSingleGroupRawInput(hits[0], count, tempVectors_);
        } else {
            agg.function_->addRawInput(groups.data(), count, tempVectors_);
        }
        tempVectors_.clear();
    }
}

void
GroupingSet::addInputForActiveRows(const RowVectorPtr& input) {
    probeGroups(input);
    auto& hits = lookup_->hits_;
    auto* groups = hits.data();
    auto numGroups = hits.size();
    for (auto i = 0; i < aggregates_.size(); i++) {
        auto& function = aggregates_[i].function_;
        populateTempVectors(i, input);
        function->addRawInput(groups, numGroups, tempVectors_);
    }
    tempVectors_.clear();
}

void
GroupingSet::populateTempVectors(int32_t aggregateIndex,
                                 const milvus::RowVectorPtr& input) {
    const auto& channel_idxes = aggregates_[aggregateIndex].input_column_idxes_;
    tempVectors_.resize(channel_idxes.size());
    for (auto i = 0; i < channel_idxes.size(); i++) {
        tempVectors_[i] = input->child(channel_idxes[i]);
    }
}

int32_t
GroupingSet::outputRowCount() const {
    if (!lookup_) {
        return 0;
    }
    return lookup_->newGroups_.size();
}

void
initializeAggregates(const std::vector<AggregateInfo>& aggregates,
                     RowContainer& rows) {
    const auto numKeys = rows.KeyTypes().size();
    int i = 0;
    for (auto& aggregate : aggregates) {
        auto& function = aggregate.function_;
        const auto& rowColumn = rows.columnAt(numKeys + i);
        function->setOffsets(rowColumn.offset(),
                             rowColumn.nullByte(),
                             rowColumn.nullMask(),
                             rows.rowSizeOffset());
        i++;
    }
}

void
GroupingSet::createHashTable() {
    auto maxGroups =
        segcore::SegcoreConfig::default_config().get_max_group_by_groups();
    hash_table_ = std::make_unique<HashTable>(
        std::move(hashers_), accumulators(), maxGroups);
    auto& rows = *(hash_table_->rows());
    initializeAggregates(aggregates_, rows);
    lookup_ = std::make_unique<HashLookup>(hash_table_->hashers());
}

}  // namespace exec
}  // namespace milvus
