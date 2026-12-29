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

#include "common/Types_fwd.h"
#include "fmt/core.h"
#include "pb/plan.pb.h"

namespace milvus {

inline DataType
FromValCase(milvus::proto::plan::GenericValue::ValCase val_case) {
    switch (val_case) {
        case milvus::proto::plan::GenericValue::ValCase::kBoolVal:
            return milvus::DataType::BOOL;
        case milvus::proto::plan::GenericValue::ValCase::kInt64Val:
            return DataType::INT64;
        case milvus::proto::plan::GenericValue::ValCase::kFloatVal:
            return DataType::DOUBLE;
        case milvus::proto::plan::GenericValue::ValCase::kStringVal:
            return DataType::VARCHAR;
        case milvus::proto::plan::GenericValue::ValCase::kArrayVal:
            return DataType::ARRAY;
        default:
            return DataType::NONE;
    }
}

}  // namespace milvus

template <>
struct fmt::formatter<milvus::OpType> : formatter<string_view> {
    auto
    format(milvus::OpType c, format_context& ctx) const {
        string_view name = "unknown";
        switch (c) {
            case milvus::OpType::Invalid:
                name = "Invalid";
                break;
            case milvus::OpType::GreaterThan:
                name = "GreaterThan";
                break;
            case milvus::OpType::GreaterEqual:
                name = "GreaterEqual";
                break;
            case milvus::OpType::LessThan:
                name = "LessThan";
                break;
            case milvus::OpType::LessEqual:
                name = "LessEqual";
                break;
            case milvus::OpType::Equal:
                name = "Equal";
                break;
            case milvus::OpType::NotEqual:
                name = "NotEqual";
                break;
            case milvus::OpType::PrefixMatch:
                name = "PrefixMatch";
                break;
            case milvus::OpType::PostfixMatch:
                name = "PostfixMatch";
                break;
            case milvus::OpType::Match:
                name = "Match";
                break;
            case milvus::OpType::Range:
                name = "Range";
                break;
            case milvus::OpType::In:
                name = "In";
                break;
            case milvus::OpType::NotIn:
                name = "NotIn";
                break;
            case milvus::OpType::OpType_INT_MIN_SENTINEL_DO_NOT_USE_:
                name = "OpType_INT_MIN_SENTINEL_DO_NOT_USE";
                break;
            case milvus::OpType::OpType_INT_MAX_SENTINEL_DO_NOT_USE_:
                name = "OpType_INT_MAX_SENTINEL_DO_NOT_USE";
                break;
            case milvus::OpType::TextMatch:
                name = "TextMatch";
                break;
            case milvus::OpType::PhraseMatch:
                name = "PhraseMatch";
                break;
            case milvus::OpType::InnerMatch:
                name = "InnerMatch";
                break;
            case milvus::OpType::RegexMatch:
                name = "RegexMatch";
                break;
            case milvus::OpType::TextMatchFuzzy:
                name = "TextMatchFuzzy";
                break;
        }
        return formatter<string_view>::format(name, ctx);
    }
};
