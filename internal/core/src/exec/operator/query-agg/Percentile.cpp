// Licensed to the LF AI & Data foundation under one or more contributor
// license agreements. See the NOTICE file distributed with this work for
// additional information regarding copyright ownership.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy at http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.

#include "Percentile.h"
#include "pb/plan.pb.h"

#include <algorithm>
#include <climits>
#include <cmath>
#include <limits>
#include <cstring>
#include <unordered_map>

namespace milvus::exec {
namespace {

using SchemaDataType = proto::schema::DataType;

bool
IsInteger(SchemaDataType type) {
    return type == proto::schema::Int8 || type == proto::schema::Int16 ||
           type == proto::schema::Int32 || type == proto::schema::Int64;
}

void
CheckType(SchemaDataType type) {
    if (!IsInteger(type) && type != proto::schema::Float &&
        type != proto::schema::Double && type != proto::schema::Timestamptz) {
        ThrowInfo(DataFormatBroken, "Invalid percentile input type {}", type);
    }
}

void
CheckCancelled(const folly::CancellationToken& token) {
    if (token.isCancellationRequested()) {
        ThrowInfo(FollyCancel, "Percentile aggregation cancelled");
    }
}

// Signed words compare in the same order as the source numbers. Zero has
// one representation so the group lookup and endpoint equality agree.
int64_t
FloatingWord(double v) {
    int64_t bits = 0;
    if (v != 0) {
        std::memcpy(&bits, &v, sizeof(bits));
    }
    return bits < 0 ? bits ^ INT64_MAX : bits;
}

int64_t
NumericWord(const ColumnVector& col, size_t row) {
    switch (col.type()) {
        case DataType::BOOL:
            return col.ValueAt<bool>(row);
        case DataType::INT8:
            return col.ValueAt<int8_t>(row);
        case DataType::INT16:
            return col.ValueAt<int16_t>(row);
        case DataType::INT32:
            return col.ValueAt<int32_t>(row);
        case DataType::TIMESTAMPTZ:
        case DataType::INT64:
            return col.ValueAt<int64_t>(row);
        case DataType::FLOAT:
            return FloatingWord(col.ValueAt<float>(row));
        case DataType::DOUBLE:
            return FloatingWord(col.ValueAt<double>(row));
        default:
            ThrowInfo(DataTypeInvalid,
                      "Unsupported percentile column {}",
                      col.type());
    }
}

void
AppendWord(std::string& key, uint64_t value) {
    for (unsigned i = 0; i < 8; ++i) {
        key.push_back(static_cast<char>(value >> (i * 8)));
    }
}

std::string
EncodePercentileGroupKey(const std::vector<VectorPtr>& columns, size_t row) {
    std::string key;
    for (size_t i = 1; i < columns.size(); ++i) {
        auto& col = *static_cast<ColumnVector*>(columns[i].get());
        key.push_back(col.ValidAt(row) ? 1 : 0);
        if (!col.ValidAt(row)) {
            continue;
        }
        if (IsStringDataType(col.type())) {
            const auto& str = col.ValueAtRef<std::string>(row);
            AppendWord(key, str.size());
            key.append(str);
        } else {
            AppendWord(key, NumericWord(col, row));
        }
    }
    return key;
}

struct EdgeState {
    int64_t below = 0;  // strictly between the preceding endpoint and this one
    int64_t equal = 0;
    std::vector<int64_t> interior;  // collected strictly AFTER this endpoint
};

struct PercentileState {
    std::vector<int64_t> samples;
    bool resolved = false;
    const proto::plan::PercentileTarget* target = nullptr;
    std::vector<EdgeState> edges;
};

class PercentileAggregate final : public Aggregate {
 public:
    PercentileAggregate(DataType type,
                        std::string field,
                        folly::CancellationToken token,
                        std::shared_ptr<const proto::plan::PercentileScan> scan)
        : Aggregate(DataType::NONE),
          type_(type),
          field_(std::move(field)),
          token_(std::move(token)),
          scan_(std::move(scan)) {
        CheckType(static_cast<SchemaDataType>(type_));
        if (scan_) {
            for (const auto& target : scan_->targets()) {
                targets_.emplace(target.group_key(), &target);
            }
        }
    }

    bool
    isFixedSize() const override {
        return false;
    }
    int32_t
    accumulatorFixedWidthSize() const override {
        return sizeof(PercentileState*);
    }
    int32_t
    accumulatorAlignmentSize() const override {
        return alignof(PercentileState*);
    }
    void
    destroy(char* group) noexcept override {
        auto& state = *value<PercentileState*>(group);
        delete state;
        state = nullptr;
    }
    void
    addSingleGroupRawInput(char* group,
                           int64_t rows,
                           const std::vector<VectorPtr>& input) override {
        if (!isCandidateScan()) {
            auto& samples = (*value<PercentileState*>(group))->samples;
            samples.reserve(rows - input[0]->nullCount());
        }
        for (int64_t row = 0; row < rows; ++row) add(group, input, row);
    }
    void
    addRawInput(char** groups,
                int rows,
                const std::vector<VectorPtr>& input) override {
        for (int row = 0; row < rows; ++row) add(groups[row], input, row);
    }
    void
    extractValues(char** groups, int32_t count, VectorPtr* result) override {
        auto column = std::static_pointer_cast<ColumnVector>(*result);
        for (int row = 0; row < count; ++row) {
            CheckCancelled(token_);
            auto& state = **value<PercentileState*>(groups[row]);
            std::vector<int64_t> words;
            if (state.target) {
                words.push_back(state.edges.size());
                for (const auto& edge : state.edges) {
                    words.insert(words.end(),
                                 {edge.below,
                                  edge.equal,
                                  static_cast<int64_t>(edge.interior.size())});
                    words.insert(words.end(),
                                 edge.interior.begin(),
                                 edge.interior.end());
                }
            } else if (!state.samples.empty()) {
                auto& samples = state.samples;
                std::sort(samples.begin(), samples.end());
                CheckCancelled(token_);
                const uint64_t n = samples.size();
                const uint64_t buckets = std::min<uint64_t>(
                    n, scan_ && scan_->buckets() ? scan_->buckets() : 1024);
                words = {static_cast<int64_t>(n),
                         samples.front(),
                         static_cast<int64_t>(buckets)};
                uint64_t previous = 0;
                for (uint64_t j = 1; j <= buckets; ++j) {
                    const uint64_t cut =
                        (n / buckets) * j +
                        ((n % buckets) * j + buckets - 1) / buckets;
                    words.push_back(samples[cut - 1]);
                    words.push_back(cut - previous);
                    previous = cut;
                }
            }
            AssertInfo(words.size() <= INT_MAX,
                       "Percentile state exceeds array size");
            int64_t empty = 0;
            column->SetValueAt<Array>(
                row,
                Array(reinterpret_cast<char*>(words.empty() ? &empty
                                                            : words.data()),
                      words.size(),
                      words.size() * sizeof(int64_t),
                      DataType::INT64,
                      nullptr));
        }
    }

    bool
    isCandidateScan() const override {
        return scan_ && scan_->targets_size() > 0;
    }

    bool
    hasCandidateOutput(char* group) const override {
        return (*value<PercentileState*>(group))->target != nullptr;
    }

 protected:
    void
    initializeNewGroupsInternal(
        char** groups, folly::Range<const vector_size_t*> indices) override {
        for (auto i : indices)
            *value<PercentileState*>(groups[i]) = new PercentileState();
    }

 private:
    void
    add(char* group, const std::vector<VectorPtr>& input, size_t row) {
        if ((row & 4095) == 0)
            CheckCancelled(token_);
        auto& col = *static_cast<ColumnVector*>(input[0].get());
        if (!col.ValidAt(row))
            return;
        auto& state = **value<PercentileState*>(group);
        if (!targets_.empty()) {
            if (!state.resolved) {
                auto found =
                    targets_.find(EncodePercentileGroupKey(input, row));
                if (found != targets_.end()) {
                    state.target = found->second;
                    state.edges.resize(state.target->edges_size());
                }
                state.resolved = true;
            }
            if (!state.target)
                return;
        }
        if ((type_ == DataType::FLOAT &&
             !std::isfinite(col.ValueAt<float>(row))) ||
            (type_ == DataType::DOUBLE &&
             !std::isfinite(col.ValueAt<double>(row)))) {
            ThrowInfo(DataFormatBroken,
                      "Non-finite percentile input in field {}",
                      field_);
        }
        const auto word = NumericWord(col, row);
        if (!state.target) {
            state.samples.push_back(word);
            return;
        }
        const auto& edges = state.target->edges();
        auto it = std::lower_bound(edges.begin(), edges.end(), word);
        if (it == edges.end())
            return;
        auto i = it - edges.begin();
        if (*it == word) {
            ++state.edges[i].equal;
        } else {
            ++state.edges[i].below;
            if (i > 0 && state.target->collect_after(i - 1))
                state.edges[i - 1].interior.push_back(word);
        }
    }
    DataType type_;
    std::string field_;
    folly::CancellationToken token_;
    std::shared_ptr<const proto::plan::PercentileScan> scan_;
    std::unordered_map<std::string, const proto::plan::PercentileTarget*>
        targets_;
};

}  // namespace

std::unique_ptr<Aggregate>
CreatePercentileAggregate(milvus::DataType input_type,
                          const std::string& field_name,
                          const folly::CancellationToken& cancel_token) {
    return std::make_unique<PercentileAggregate>(
        input_type, field_name, cancel_token, nullptr);
}

void
registerPercentileAggregate() {
    registerAggregateFunction(
        "percentile",
        [](const std::vector<DataType>& argumentTypes,
           const AggregateFunctionContext& context)
            -> std::unique_ptr<Aggregate> {
            AssertInfo(argumentTypes.size() == 1 && !context.field_name.empty(),
                       "Exact percentile requires one direct field");
            return std::make_unique<PercentileAggregate>(
                argumentTypes[0],
                context.field_name,
                context.cancellation_token,
                context.percentile);
        });
}

}  // namespace milvus::exec
