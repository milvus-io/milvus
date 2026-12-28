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

#include <cmath>
#include <limits>
#include <memory>
#include <vector>

#include "SimpleNumericAggregate.h"

namespace milvus {
namespace exec {

// (count, mean, M2) accumulator for var_pop, var_samp, stddev_pop and
// stddev_samp, M2 being the sum of squared deviations from the mean. The plan
// lists it twice, once emitting the mean and once M2, beside a count. The
// proxy merges these partial states with Chan's formula.
template <typename TInput>
class M2Aggregate : public SimpleNumericAggregate<TInput, double, double> {
    using BaseAggregate = SimpleNumericAggregate<TInput, double, double>;

    // mean is relative to shift, the first value of the group. Deviations
    // from a value of the group keep their precision under a large offset.
    struct Accumulator {
        int64_t count;
        double shift;
        double mean;
        double m2;
    };

 public:
    // Both plan aggregates run the same updates on the same rows, so the mean
    // and M2 they emit belong to 1 state.
    explicit M2Aggregate(bool emitMean)
        : BaseAggregate(DataType::DOUBLE), emitMean_(emitMean) {
    }

    int32_t
    accumulatorFixedWidthSize() const override {
        return sizeof(Accumulator);
    }

    int32_t
    accumulatorAlignmentSize() const override {
        return alignof(Accumulator);
    }

    void
    extractValues(char** groups,
                  int32_t numGroups,
                  VectorPtr* result) override {
        BaseAggregate::doExtractValues(
            groups, numGroups, result, [&](char* group) {
                auto* acc = Aggregate::value<Accumulator>(group);
                return emitMean_ ? acc->shift + acc->mean : acc->m2;
            });
    }

    void
    addRawInput(char** groups,
                int numGroups,
                const std::vector<VectorPtr>& input) override {
        auto column = inputColumn(input);
        for (auto i = 0; i < column->size(); i++) {
            if (column->ValidAt(i)) {
                auto x = static_cast<double>(column->ValueAt<TInput>(i));
                merge(groups[i],
                      1,
                      x - shiftFor(groups[i], x),
                      0,
                      !std::isfinite(x));
            }
        }
    }

    void
    addSingleGroupRawInput(char* group,
                           int64_t numRows,
                           const std::vector<VectorPtr>& input) override {
        // 2 passes over the batch avoid a division per row.
        auto column = inputColumn(input);
        int64_t n = 0;
        double shift = 0;
        double sum = 0;
        bool non_finite = false;
        for (auto i = 0; i < column->size(); i++) {
            if (column->ValidAt(i)) {
                auto x = static_cast<double>(column->ValueAt<TInput>(i));
                non_finite |= !std::isfinite(x);
                if (n++ == 0) {
                    shift = shiftFor(group, x);
                }
                sum += x - shift;
            }
        }
        if (n == 0) {
            return;
        }
        if (non_finite) {
            merge(group, n, 0, 0, true);
            return;
        }
        auto mean = sum / static_cast<double>(n);
        double m2 = 0;
        for (auto i = 0; i < column->size(); i++) {
            if (column->ValidAt(i)) {
                auto d = static_cast<double>(column->ValueAt<TInput>(i)) -
                         shift - mean;
                m2 += d * d;
            }
        }
        merge(group, n, mean, m2, false);
    }

 protected:
    void
    initializeNewGroupsInternal(
        char** groups, folly::Range<const vector_size_t*> indices) override {
        Aggregate::setAllNulls(groups, indices);
        for (auto i : indices) {
            *Aggregate::value<Accumulator>(groups[i]) = {};
        }
    }

 private:
    static ColumnVectorPtr
    inputColumn(const std::vector<VectorPtr>& input) {
        auto column = std::dynamic_pointer_cast<ColumnVector>(input[0]);
        AssertInfo(column != nullptr,
                   "input column for m2 aggregation must be ColumnVector");
        return column;
    }

    // Returns the shift of the group, set to x if the group has no values.
    double
    shiftFor(char* group, double x) {
        auto* acc = Aggregate::value<Accumulator>(group);
        if (acc->count == 0) {
            acc->shift = x;
        }
        return acc->shift;
    }

    // Chan's formula on a mean relative to the group's shift. A single value
    // (n = 1, m2 = 0) is Welford's update. An M2 that overflows to +Inf stays
    // +Inf instead of turning into NaN.
    void
    merge(char* group, int64_t n, double mean, double m2, bool non_finite) {
        Aggregate::clearNull(group);
        auto* acc = Aggregate::value<Accumulator>(group);
        // Only a non-finite input sets both partials to NaN. Keep the
        // finite-input overflow rule below even when the mean overflows.
        if (non_finite || std::isnan(acc->m2)) {
            acc->count += n;
            acc->mean = acc->m2 = std::numeric_limits<double>::quiet_NaN();
            return;
        }
        if (acc->count == 0) {
            acc->count = n;
            acc->mean = mean;
            acc->m2 = m2;
        } else {
            auto count = acc->count + n;
            auto delta = mean - acc->mean;
            auto weight = static_cast<double>(n) / static_cast<double>(count);
            // count * weight is at least 1/2, so this order overflows only
            // when the term itself does.
            acc->m2 +=
                m2 + delta * (static_cast<double>(acc->count) * weight) * delta;
            acc->mean += delta * weight;
            acc->count = count;
        }
        if (std::isnan(acc->m2)) {
            acc->m2 = std::numeric_limits<double>::infinity();
        }
    }

    bool emitMean_;
};

void
registerM2Aggregate();

}  // namespace exec
}  // namespace milvus
