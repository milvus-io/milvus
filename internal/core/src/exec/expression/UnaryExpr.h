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

#include <fmt/core.h>
#include <folly/Unit.h>

#include <optional>
#include <utility>

#include "common/EasyAssert.h"
#include "common/Types.h"
#include "common/Vector.h"
#include "exec/expression/Expr.h"
#include "exec/expression/Element.h"
#include "index/Meta.h"
#include "index/HybridScalarIndex.h"
#include "index/ScalarIndex.h"
#include "segcore/SegmentInterface.h"
#include "query/Utils.h"
#include "common/RegexQuery.h"
#include "common/Volnitsky.h"
#include "index/NgramInvertedIndex.h"
#include "exec/expression/Utils.h"
#include "common/bson_view.h"
#include "index/json_stats/bson_inverted.h"
#include "cachinglayer/CacheSlot.h"
#include "index/NgramInvertedIndex.h"

namespace milvus {
namespace exec {

// Optional context for UnaryCompare to hold pre-built objects that are
// expensive to construct per-row (e.g. LikePatternMatcher for Match ops).
// Callers on hot paths should pre-construct and reuse across rows.
struct UnaryCompareContext {
    const LikePatternMatcher* like_matcher = nullptr;
    const PartialRegexMatcher* regex_matcher = nullptr;
};

template <typename T, typename U>
bool
UnaryCompare(const T& get_value,
             const U& val,
             proto::plan::OpType op_type,
             const UnaryCompareContext* context = nullptr) {
    switch (op_type) {
        case proto::plan::GreaterThan:
            return get_value > val;
        case proto::plan::GreaterEqual:
            return get_value >= val;
        case proto::plan::LessThan:
            return get_value < val;
        case proto::plan::LessEqual:
            return get_value <= val;
        case proto::plan::Equal:
            return get_value == val;
        case proto::plan::NotEqual:
            return get_value != val;
        case proto::plan::InnerMatch:
        case proto::plan::PostfixMatch:
        case proto::plan::PrefixMatch:
            if constexpr (std::is_same_v<U, std::string> ||
                          std::is_same_v<U, std::string_view>) {
                return milvus::query::Match(get_value, val, op_type);
            } else {
                ThrowInfo(OpTypeInvalid,
                          "PrefixMatch/PostfixMatch/InnerMatch only supports "
                          "string type");
            }
        case proto::plan::Match:
            if constexpr (std::is_same_v<U, std::string> ||
                          std::is_same_v<U, std::string_view>) {
                if (context && context->like_matcher) {
                    return (*context->like_matcher)(get_value);
                }
                LikePatternMatcher fallback(val);
                return fallback(get_value);
            } else {
                ThrowInfo(OpTypeInvalid,
                          "Match operation only supports string type");
            }
        case proto::plan::RegexMatch:
            if constexpr (std::is_same_v<U, std::string> ||
                          std::is_same_v<U, std::string_view>) {
                if (context && context->regex_matcher) {
                    return (*context->regex_matcher)(get_value);
                }
                PartialRegexMatcher fallback(val);
                return fallback(get_value);
            } else {
                ThrowInfo(OpTypeInvalid,
                          "RegexMatch operation only supports string type");
            }
        default:
            ThrowInfo(UnexpectedError,
                      fmt::format("unsupported op_type:{} for UnaryCompare",
                                  op_type));
    }
}

template <typename T, FilterType filter_type = FilterType::sequential>
struct UnaryElementFuncForMatch {
    using IndexInnerType =
        std::conditional_t<std::is_same_v<T, std::string_view>, std::string, T>;

    // Pre-built matcher — owned by PhyUnaryRangeFilterExpr and reused
    // across batches; nullptr means build a local one (mirrors
    // UnaryElementFuncForRegexMatch).
    const LikePatternMatcher* matcher = nullptr;

    void
    operator()(const T* src,
               size_t size,
               const IndexInnerType& val,
               TargetBitmapView res) {
        static_assert(
            filter_type == FilterType::sequential,
            "this override operator() of UnaryElementFuncForMatch does "
            "not support FilterType::random");

        if constexpr (std::is_same_v<T, std::string> ||
                      std::is_same_v<T, std::string_view>) {
            std::unique_ptr<LikePatternMatcher> local_matcher;
            const LikePatternMatcher* m = matcher;
            if (m == nullptr) {
                local_matcher = std::make_unique<LikePatternMatcher>(val);
                m = local_matcher.get();
            }
            for (int i = 0; i < size; ++i) {
                res[i] = (*m)(src[i]);
            }
        } else {
            ThrowInfo(OpTypeInvalid,
                      "Match operation only supports string type");
        }
    }

    void
    operator()(const T* src,
               size_t size,
               const IndexInnerType& val,
               TargetBitmapView res,
               const TargetBitmapView& bitmap_input,
               int start_cursor,
               const int32_t* offsets = nullptr) {
        if constexpr (std::is_same_v<T, std::string> ||
                      std::is_same_v<T, std::string_view>) {
            std::unique_ptr<LikePatternMatcher> local_matcher;
            const LikePatternMatcher* m = matcher;
            if (m == nullptr) {
                local_matcher = std::make_unique<LikePatternMatcher>(val);
                m = local_matcher.get();
            }
            bool has_bitmap_input = !bitmap_input.empty();
            for (int i = 0; i < size; ++i) {
                if (has_bitmap_input && !bitmap_input[i + start_cursor]) {
                    continue;
                }
                if constexpr (filter_type == FilterType::random) {
                    res[i] = (*m)(src[offsets ? offsets[i] : i]);
                } else {
                    res[i] = (*m)(src[i]);
                }
            }
        } else {
            ThrowInfo(OpTypeInvalid,
                      "Match operation only supports string type");
        }
    }
};

template <typename T, FilterType filter_type = FilterType::sequential>
struct UnaryElementFuncForRegexMatch {
    using IndexInnerType =
        std::conditional_t<std::is_same_v<T, std::string_view>, std::string, T>;

    // Pre-built matcher and searcher — owned by PhyUnaryRangeFilterExpr,
    // constructed once per segment, passed by pointer to avoid per-batch
    // reconstruction.
    const PartialRegexMatcher* matcher = nullptr;
    const VolnitskySearcher* searcher = nullptr;  // null if no literal

    void
    operator()(const T* src,
               size_t size,
               const IndexInnerType& val,
               TargetBitmapView res) {
        static_assert(
            filter_type == FilterType::sequential,
            "this override operator() of UnaryElementFuncForRegexMatch does "
            "not support FilterType::random");

        if constexpr (std::is_same_v<T, std::string> ||
                      std::is_same_v<T, std::string_view>) {
            // Fallback: construct locally if no pre-built objects
            std::unique_ptr<PartialRegexMatcher> local_matcher;
            const PartialRegexMatcher* m = matcher;
            if (!m) {
                local_matcher = std::make_unique<PartialRegexMatcher>(val);
                m = local_matcher.get();
            }

            if (searcher) {
                for (int i = 0; i < size; ++i) {
                    res[i] = searcher->contains(src[i]) && (*m)(src[i]);
                }
            } else {
                for (int i = 0; i < size; ++i) {
                    res[i] = (*m)(src[i]);
                }
            }
        } else {
            ThrowInfo(OpTypeInvalid,
                      "RegexMatch operation only supports string type");
        }
    }

    void
    operator()(const T* src,
               size_t size,
               const IndexInnerType& val,
               TargetBitmapView res,
               const TargetBitmapView& bitmap_input,
               int start_cursor,
               const int32_t* offsets = nullptr) {
        if constexpr (std::is_same_v<T, std::string> ||
                      std::is_same_v<T, std::string_view>) {
            std::unique_ptr<PartialRegexMatcher> local_matcher;
            const PartialRegexMatcher* m = matcher;
            if (!m) {
                local_matcher = std::make_unique<PartialRegexMatcher>(val);
                m = local_matcher.get();
            }

            bool has_bitmap_input = !bitmap_input.empty();
            if (searcher) {
                for (int i = 0; i < size; ++i) {
                    if (has_bitmap_input && !bitmap_input[i + start_cursor])
                        continue;
                    auto idx = (filter_type == FilterType::random && offsets)
                                   ? offsets[i]
                                   : i;
                    res[i] = searcher->contains(src[idx]) && (*m)(src[idx]);
                }
            } else {
                for (int i = 0; i < size; ++i) {
                    if (has_bitmap_input && !bitmap_input[i + start_cursor])
                        continue;
                    if constexpr (filter_type == FilterType::random) {
                        res[i] = (*m)(src[offsets ? offsets[i] : i]);
                    } else {
                        res[i] = (*m)(src[i]);
                    }
                }
            }
        } else {
            ThrowInfo(OpTypeInvalid,
                      "RegexMatch operation only supports string type");
        }
    }
};

template <typename T,
          proto::plan::OpType op,
          FilterType filter_type = FilterType::sequential>
struct UnaryElementFunc {
    using IndexInnerType =
        std::conditional_t<std::is_same_v<T, std::string_view>, std::string, T>;

    void
    operator()(const T* src,
               size_t size,
               TargetBitmapView res,
               const IndexInnerType& val) {
        static_assert(filter_type == FilterType::sequential,
                      "this override operator() of UnaryElementFunc does not "
                      "support FilterType::random");
        if constexpr (op == proto::plan::OpType::Match) {
            UnaryElementFuncForMatch<T> func;
            func(src, size, val, res);
            return;
        }
        if constexpr (op == proto::plan::OpType::RegexMatch) {
            UnaryElementFuncForRegexMatch<T> func;
            func(src, size, val, res);
            return;
        }

        if constexpr (std::is_same_v<T, std::string_view> ||
                      std::is_same_v<T, std::string>) {
            for (int i = 0; i < size; ++i) {
                if constexpr (op == proto::plan::OpType::Equal) {
                    res[i] = src[i] == val;
                } else if constexpr (op == proto::plan::OpType::NotEqual) {
                    res[i] = src[i] != val;
                } else if constexpr (op == proto::plan::OpType::GreaterThan) {
                    res[i] = src[i] > val;
                } else if constexpr (op == proto::plan::OpType::LessThan) {
                    res[i] = src[i] < val;
                } else if constexpr (op == proto::plan::OpType::GreaterEqual) {
                    res[i] = src[i] >= val;
                } else if constexpr (op == proto::plan::OpType::LessEqual) {
                    res[i] = src[i] <= val;
                } else if constexpr (op == proto::plan::OpType::PrefixMatch ||
                                     op == proto::plan::OpType::PostfixMatch ||
                                     op == proto::plan::OpType::InnerMatch) {
                    res[i] = milvus::query::Match(src[i], val, op);
                } else {
                    ThrowInfo(
                        UnexpectedError,
                        fmt::format(
                            "unsupported op_type:{} for UnaryElementFunc", op));
                }
            }
            return;
        }

        if constexpr (op == proto::plan::OpType::Equal) {
            res.inplace_compare_val<T, milvus::bitset::CompareOpType::EQ>(
                src, size, val);
        } else if constexpr (op == proto::plan::OpType::NotEqual) {
            res.inplace_compare_val<T, milvus::bitset::CompareOpType::NE>(
                src, size, val);
        } else if constexpr (op == proto::plan::OpType::GreaterThan) {
            res.inplace_compare_val<T, milvus::bitset::CompareOpType::GT>(
                src, size, val);
        } else if constexpr (op == proto::plan::OpType::LessThan) {
            res.inplace_compare_val<T, milvus::bitset::CompareOpType::LT>(
                src, size, val);
        } else if constexpr (op == proto::plan::OpType::GreaterEqual) {
            res.inplace_compare_val<T, milvus::bitset::CompareOpType::GE>(
                src, size, val);
        } else if constexpr (op == proto::plan::OpType::LessEqual) {
            res.inplace_compare_val<T, milvus::bitset::CompareOpType::LE>(
                src, size, val);
        } else {
            ThrowInfo(
                UnexpectedError,
                fmt::format("unsupported op_type:{} for UnaryElementFunc", op));
        }
    }

    void
    operator()(const T* src,
               size_t size,
               const IndexInnerType& val,
               TargetBitmapView res,
               const TargetBitmapView& bitmap_input,
               size_t start_cursor,
               const int32_t* offsets = nullptr) {
        bool has_bitmap_input = !bitmap_input.empty();
        if constexpr (op == proto::plan::OpType::Match) {
            UnaryElementFuncForMatch<T, filter_type> func;
            func(src, size, val, res, bitmap_input, start_cursor, offsets);
            return;
        }
        if constexpr (op == proto::plan::OpType::RegexMatch) {
            UnaryElementFuncForRegexMatch<T, filter_type> func;
            func(src, size, val, res, bitmap_input, start_cursor, offsets);
            return;
        }

        // This is the original code, which is kept for the documentation purposes
        // also, for iterative filter
        if constexpr (filter_type == FilterType::random) {
            for (int i = 0; i < size; ++i) {
                auto offset = (offsets != nullptr) ? offsets[i] : i;
                if constexpr (op == proto::plan::OpType::Equal) {
                    res[i] = src[offset] == val;
                } else if constexpr (op == proto::plan::OpType::NotEqual) {
                    res[i] = src[offset] != val;
                } else if constexpr (op == proto::plan::OpType::GreaterThan) {
                    res[i] = src[offset] > val;
                } else if constexpr (op == proto::plan::OpType::LessThan) {
                    res[i] = src[offset] < val;
                } else if constexpr (op == proto::plan::OpType::GreaterEqual) {
                    res[i] = src[offset] >= val;
                } else if constexpr (op == proto::plan::OpType::LessEqual) {
                    res[i] = src[offset] <= val;
                } else if constexpr (op == proto::plan::OpType::PrefixMatch ||
                                     op == proto::plan::OpType::PostfixMatch ||
                                     op == proto::plan::OpType::InnerMatch) {
                    res[i] = milvus::query::Match(src[offset], val, op);
                } else {
                    ThrowInfo(UnexpectedError,
                              "unsupported op_type:{} for UnaryElementFunc",
                              op);
                }
            }
            return;
        }

        if (has_bitmap_input) {
            if constexpr (std::is_same_v<T, std::string_view> ||
                          std::is_same_v<T, std::string>) {
                for (int i = 0; i < size; ++i) {
                    if (!bitmap_input[i + start_cursor]) {
                        continue;
                    }
                    if constexpr (op == proto::plan::OpType::Equal) {
                        res[i] = src[i] == val;
                    } else if constexpr (op == proto::plan::OpType::NotEqual) {
                        res[i] = src[i] != val;
                    } else if constexpr (op ==
                                         proto::plan::OpType::GreaterThan) {
                        res[i] = src[i] > val;
                    } else if constexpr (op == proto::plan::OpType::LessThan) {
                        res[i] = src[i] < val;
                    } else if constexpr (op ==
                                         proto::plan::OpType::GreaterEqual) {
                        res[i] = src[i] >= val;
                    } else if constexpr (op == proto::plan::OpType::LessEqual) {
                        res[i] = src[i] <= val;
                    } else if constexpr (op ==
                                             proto::plan::OpType::PrefixMatch ||
                                         op == proto::plan::OpType::
                                                   PostfixMatch ||
                                         op ==
                                             proto::plan::OpType::InnerMatch) {
                        res[i] = milvus::query::Match(src[i], val, op);
                    } else {
                        ThrowInfo(UnexpectedError,
                                  "unsupported op_type:{} for UnaryElementFunc",
                                  op);
                    }
                }
                return;
            }
        }

        if constexpr (op == proto::plan::OpType::PrefixMatch ||
                      op == proto::plan::OpType::PostfixMatch ||
                      op == proto::plan::OpType::InnerMatch) {
            for (int i = 0; i < size; ++i) {
                res[i] = milvus::query::Match(src[i], val, op);
            }
            return;
        }

        if constexpr (op == proto::plan::OpType::Equal) {
            res.inplace_compare_val<T, milvus::bitset::CompareOpType::EQ>(
                src, size, val);
        } else if constexpr (op == proto::plan::OpType::NotEqual) {
            res.inplace_compare_val<T, milvus::bitset::CompareOpType::NE>(
                src, size, val);
        } else if constexpr (op == proto::plan::OpType::GreaterThan) {
            res.inplace_compare_val<T, milvus::bitset::CompareOpType::GT>(
                src, size, val);
        } else if constexpr (op == proto::plan::OpType::LessThan) {
            res.inplace_compare_val<T, milvus::bitset::CompareOpType::LT>(
                src, size, val);
        } else if constexpr (op == proto::plan::OpType::GreaterEqual) {
            res.inplace_compare_val<T, milvus::bitset::CompareOpType::GE>(
                src, size, val);
        } else if constexpr (op == proto::plan::OpType::LessEqual) {
            res.inplace_compare_val<T, milvus::bitset::CompareOpType::LE>(
                src, size, val);
        } else {
            ThrowInfo(UnexpectedError,
                      "unsupported op_type:{} for UnaryElementFunc",
                      op);
        }
    }
};

#define UnaryArrayCompare(cmp)                                           \
    do {                                                                 \
        if constexpr (std::is_same_v<GetType, proto::plan::Array>) {     \
            res[i] = false;                                              \
        } else {                                                         \
            if (!HasArrayElementAt(src[offset], index)) {                \
                res[i] = false;                                          \
                valid_res[i] = false;                                    \
                continue;                                                \
            }                                                            \
            auto array_data =                                            \
                src[offset].template get_data_unchecked<GetType>(index); \
            res[i] = (cmp);                                              \
        }                                                                \
    } while (false)

template <typename ValueType,
          proto::plan::OpType op,
          FilterType filter_type,
          typename ArrayType = ArrayView>
struct UnaryElementFuncForArray {
    using GetType = std::conditional_t<std::is_same_v<ValueType, std::string>,
                                       std::string_view,
                                       ValueType>;
    // For `s[i][tags] == [..]` (index >= 0 with an Array literal), compare
    // the inner Array of struct element i; a missing or null one is UNKNOWN.
    // Returns false when the row result is UNKNOWN.
    static bool
    SameArray(const ArrayType& row,
              const proto::plan::Array& val,
              int index,
              bool& same) {
        if constexpr (std::is_same_v<ArrayType, ArrayValueView>) {
            if (index >= 0) {
                auto inner = NestedArrayElementAt(row, index);
                if (!inner.has_value()) {
                    return false;
                }
                same = inner->is_same_array(val);
                return true;
            }
        }
        same = row.is_same_array(val);
        return true;
    }

    void
    operator()(const ArrayType* src,
               ValidityView valid_data,
               size_t size,
               const ValueType& val,
               int index,
               TargetBitmapView res,
               TargetBitmapView valid_res,
               const TargetBitmapView& bitmap_input,
               size_t start_cursor,
               const int32_t* offsets = nullptr) {
        bool has_bitmap_input = !bitmap_input.empty();
        // Pre-construct LikePatternMatcher/PartialRegexMatcher before the loop
        // to avoid re-parsing the pattern on every row.
        [[maybe_unused]] std::optional<LikePatternMatcher> matcher;
        if constexpr (op == proto::plan::OpType::Match) {
            if constexpr (std::is_same_v<ValueType, std::string>) {
                matcher.emplace(val);
            }
        }
        [[maybe_unused]] std::optional<PartialRegexMatcher> regex_matcher;
        if constexpr (op == proto::plan::OpType::RegexMatch) {
            if constexpr (std::is_same_v<ValueType, std::string>) {
                regex_matcher.emplace(val);
            }
        }
        if constexpr (!std::is_same_v<GetType, proto::plan::Array>) {
            AssertInfo(index >= 0,
                       "array element predicate requires nested path");
        }
        for (int i = 0; i < size; ++i) {
            auto offset = i;
            if constexpr (filter_type == FilterType::random) {
                offset = (offsets) ? offsets[i] : i;
            }
            if (valid_data && !valid_data[offset]) {
                res[i] = valid_res[i] = false;
                continue;
            }
            if (has_bitmap_input && !bitmap_input[i + start_cursor]) {
                continue;
            }
            if constexpr (op == proto::plan::OpType::Equal ||
                          op == proto::plan::OpType::NotEqual) {
                if constexpr (std::is_same_v<GetType, proto::plan::Array>) {
                    bool same = false;
                    if (!SameArray(src[offset], val, index, same)) {
                        res[i] = false;
                        valid_res[i] = false;
                        continue;
                    }
                    res[i] = (op == proto::plan::OpType::Equal) == same;
                } else {
                    if (!HasArrayElementAt(src[offset], index)) {
                        res[i] = false;
                        valid_res[i] = false;
                        continue;
                    }
                    auto array_data =
                        src[offset].template get_data_unchecked<GetType>(index);
                    res[i] = (op == proto::plan::OpType::Equal)
                                 ? array_data == val
                                 : array_data != val;
                }
            } else if constexpr (op == proto::plan::OpType::GreaterThan) {
                UnaryArrayCompare(array_data > val);
            } else if constexpr (op == proto::plan::OpType::LessThan) {
                UnaryArrayCompare(array_data < val);
            } else if constexpr (op == proto::plan::OpType::GreaterEqual) {
                UnaryArrayCompare(array_data >= val);
            } else if constexpr (op == proto::plan::OpType::LessEqual) {
                UnaryArrayCompare(array_data <= val);
            } else if constexpr (op == proto::plan::OpType::PrefixMatch ||
                                 op == proto::plan::OpType::PostfixMatch ||
                                 op == proto::plan::OpType::InnerMatch) {
                UnaryArrayCompare(milvus::query::Match(array_data, val, op));
            } else if constexpr (op == proto::plan::OpType::Match) {
                if constexpr (std::is_same_v<GetType, proto::plan::Array>) {
                    ThrowInfo(OpTypeInvalid,
                              "Match operation is not supported for nested "
                              "Array type");
                } else if constexpr (std::is_same_v<GetType,
                                                    std::string_view> ||
                                     std::is_same_v<GetType, std::string>) {
                    if (!HasArrayElementAt(src[offset], index)) {
                        res[i] = false;
                        valid_res[i] = false;
                        continue;
                    }
                    auto array_data =
                        src[offset].template get_data_unchecked<GetType>(index);
                    res[i] = (*matcher)(array_data);
                } else {
                    ThrowInfo(OpTypeInvalid,
                              "Match operation only supports string type");
                }
            } else if constexpr (op == proto::plan::OpType::RegexMatch) {
                if constexpr (std::is_same_v<GetType, proto::plan::Array>) {
                    ThrowInfo(OpTypeInvalid,
                              "RegexMatch operation is not supported for "
                              "nested Array type");
                } else if constexpr (std::is_same_v<GetType,
                                                    std::string_view> ||
                                     std::is_same_v<GetType, std::string>) {
                    if (!HasArrayElementAt(src[offset], index)) {
                        res[i] = false;
                        valid_res[i] = false;
                        continue;
                    }
                    auto array_data =
                        src[offset].template get_data_unchecked<GetType>(index);
                    res[i] = (*regex_matcher)(array_data);
                } else {
                    ThrowInfo(OpTypeInvalid,
                              "RegexMatch operation only supports string type");
                }
            } else {
                ThrowInfo(UnexpectedError,
                          "unsupported op_type:{} for "
                          "UnaryElementFuncForArray",
                          op);
            }
        }
    }
};

template <typename T>
struct UnaryIndexFuncForMatch {
    using IndexInnerType =
        std::conditional_t<std::is_same_v<T, std::string_view>, std::string, T>;
    using Index = index::ScalarIndex<IndexInnerType>;
    TargetBitmap
    operator()(Index* index,
               const IndexInnerType& val,
               proto::plan::OpType op) {
        AssertInfo(op == proto::plan::OpType::Match ||
                       op == proto::plan::OpType::PostfixMatch ||
                       op == proto::plan::OpType::InnerMatch ||
                       op == proto::plan::OpType::PrefixMatch,
                   "op must be one of the following: Match, PrefixMatch, "
                   "PostfixMatch, InnerMatch");

        if constexpr (std::is_same_v<T, std::string> ||
                      std::is_same_v<T, std::string_view>) {
            if (index->SupportPatternMatch()) {
                return index->PatternMatch(val, op);
            }

            if (!index->HasRawData()) {
                ThrowInfo(Unsupported,
                          "index don't support pattern match and don't have "
                          "raw data");
            }
            // retrieve raw data to do brute force query, may be very slow.
            auto cnt = index->Count();
            TargetBitmap res(cnt);
            if (op == proto::plan::OpType::InnerMatch ||
                op == proto::plan::OpType::PostfixMatch ||
                op == proto::plan::OpType::PrefixMatch) {
                for (int64_t i = 0; i < cnt; i++) {
                    auto raw = index->Reverse_Lookup(i);
                    if (!raw.has_value()) {
                        res[i] = false;
                        continue;
                    }
                    res[i] = milvus::query::Match(raw.value(), val, op);
                }
                return res;
            } else {
                LikePatternMatcher matcher(val);
                for (int64_t i = 0; i < cnt; i++) {
                    auto raw = index->Reverse_Lookup(i);
                    if (!raw.has_value()) {
                        res[i] = false;
                        continue;
                    }
                    res[i] = matcher(raw.value());
                }
                return res;
            }
        }
        ThrowInfo(ErrorCode::Unsupported,
                  "UnaryIndexFuncForMatch is only supported on string types");
    }
};

template <typename T, proto::plan::OpType op>
struct UnaryIndexFunc {
    using IndexInnerType =
        std::conditional_t<std::is_same_v<T, std::string_view>, std::string, T>;
    using Index = index::ScalarIndex<IndexInnerType>;
    TargetBitmap
    operator()(Index* index, const IndexInnerType& val) {
        if constexpr (op == proto::plan::OpType::Equal) {
            return index->In(1, &val);
        } else if constexpr (op == proto::plan::OpType::NotEqual) {
            return index->NotIn(1, &val);
        } else if constexpr (op == proto::plan::OpType::GreaterThan) {
            return index->Range(val, OpType::GreaterThan);
        } else if constexpr (op == proto::plan::OpType::LessThan) {
            return index->Range(val, OpType::LessThan);
        } else if constexpr (op == proto::plan::OpType::GreaterEqual) {
            return index->Range(val, OpType::GreaterEqual);
        } else if constexpr (op == proto::plan::OpType::LessEqual) {
            return index->Range(val, OpType::LessEqual);
        } else if constexpr (op == proto::plan::OpType::PrefixMatch ||
                             op == proto::plan::OpType::Match ||
                             op == proto::plan::OpType::PostfixMatch ||
                             op == proto::plan::OpType::InnerMatch) {
            UnaryIndexFuncForMatch<T> func;
            return func(index, val, op);
        } else if constexpr (op == proto::plan::OpType::RegexMatch) {
            if constexpr (std::is_same_v<T, std::string> ||
                          std::is_same_v<T, std::string_view>) {
                // Prefer PatternMatch which iterates unique values
                // (O(unique) vs O(total_rows) for Reverse_Lookup)
                if (index->SupportPatternMatch()) {
                    return index->PatternMatch(val, op);
                }
                // Fallback to Reverse_Lookup for indexes without
                // PatternMatch support
                if (!index->HasRawData()) {
                    ThrowInfo(Unsupported,
                              "index doesn't have raw data for RegexMatch");
                }
                auto cnt = index->Count();
                TargetBitmap res(cnt);
                PartialRegexMatcher matcher(val);
                for (int64_t i = 0; i < cnt; i++) {
                    auto raw = index->Reverse_Lookup(i);
                    if (!raw.has_value()) {
                        res[i] = false;
                        continue;
                    }
                    res[i] = matcher(raw.value());
                }
                return res;
            }
            ThrowInfo(ErrorCode::Unsupported,
                      "RegexMatch is only supported on string types");
        } else {
            ThrowInfo(
                UnexpectedError,
                fmt::format("unsupported op_type:{} for UnaryIndexFunc", op));
        }
    }
};

template <typename T, typename U>
void
BatchUnaryCompare(const T* src,
                  size_t size,
                  U& val,
                  proto::plan::OpType op_type,
                  TargetBitmapView res) {
    if constexpr (std::is_integral_v<T> || std::is_floating_point_v<T>) {
        using milvus::bitset::CompareOpType;
        switch (op_type) {
            case proto::plan::GreaterThan: {
                res.inplace_compare_val<T>(
                    src, size, static_cast<T>(val), CompareOpType::GT);
                return;
            }
            case proto::plan::GreaterEqual: {
                res.inplace_compare_val<T>(
                    src, size, static_cast<T>(val), CompareOpType::GE);
                return;
            }
            case proto::plan::LessThan: {
                res.inplace_compare_val<T>(
                    src, size, static_cast<T>(val), CompareOpType::LT);
                return;
            }
            case proto::plan::LessEqual: {
                res.inplace_compare_val<T>(
                    src, size, static_cast<T>(val), CompareOpType::LE);
                return;
            }
            case proto::plan::Equal: {
                res.inplace_compare_val<T>(
                    src, size, static_cast<T>(val), CompareOpType::EQ);
                return;
            }
            case proto::plan::NotEqual: {
                res.inplace_compare_val<T>(
                    src, size, static_cast<T>(val), CompareOpType::NE);
                return;
            }
            default:
                break;
        }
    }
    switch (op_type) {
        case proto::plan::GreaterThan: {
            for (int i = 0; i < size; ++i) {
                res[i] = src[i] > val;
            }
            break;
        }
        case proto::plan::GreaterEqual: {
            for (int i = 0; i < size; ++i) {
                res[i] = src[i] >= val;
            }
            break;
        }
        case proto::plan::LessThan: {
            for (int i = 0; i < size; ++i) {
                res[i] = src[i] < val;
            }
            break;
        }
        case proto::plan::LessEqual: {
            for (int i = 0; i < size; ++i) {
                res[i] = src[i] <= val;
            }
            break;
        }
        case proto::plan::Equal: {
            for (int i = 0; i < size; ++i) {
                res[i] = src[i] == val;
            }
            break;
        }
        case proto::plan::NotEqual: {
            for (int i = 0; i < size; ++i) {
                res[i] = src[i] != val;
            }
            break;
        }
        case proto::plan::InnerMatch:
        case proto::plan::PostfixMatch:
        case proto::plan::PrefixMatch: {
            for (int i = 0; i < size; ++i) {
                res[i] = milvus::query::Match(src[i], val, op_type);
            }
            break;
        }
        case proto::plan::Match: {
            if constexpr (std::is_same_v<U, std::string> ||
                          std::is_same_v<U, std::string_view>) {
                LikePatternMatcher matcher(val);
                for (int i = 0; i < size; ++i) {
                    res[i] = matcher(src[i]);
                }
                break;
            }
        }
        case proto::plan::RegexMatch: {
            if constexpr (std::is_same_v<U, std::string> ||
                          std::is_same_v<U, std::string_view>) {
                PartialRegexMatcher matcher(val);
                for (int i = 0; i < size; ++i) {
                    res[i] = matcher(src[i]);
                }
                break;
            }
        }
        default: {
            ThrowInfo(
                UnexpectedError,
                fmt::format("unsupported op_type:{} for BatchUnaryCompare",
                            op_type));
        }
    }
}

template <typename GetType, typename ValType>
class ShreddingExecutor {
    using InnerType =
        std::conditional_t<std::is_same_v<GetType, std::string_view>,
                           std::string,
                           GetType>;

 public:
    ShreddingExecutor(proto::plan::OpType op_type,
                      const std::string& pointer,
                      ValType val)
        : op_type_(op_type), val_(val), pointer_(pointer) {
    }

    void
    operator()(const GetType* src,
               ValidityView valid,
               size_t size,
               TargetBitmapView res,
               TargetBitmapView valid_res) {
        if constexpr (std::is_same_v<GetType, proto::plan::Array>) {
            ThrowInfo(ErrorCode::UnexpectedError,
                      "need using ShreddingArrayBsonExecutor for array type in "
                      "shredding data");
        } else {
            ExecuteOperation(src, size, res);
            ApplyValidMask(valid, res, valid_res, size);
        }
    }

 private:
    void
    ExecuteOperation(const GetType* src, size_t size, TargetBitmapView res) {
        BatchUnaryCompare<GetType, InnerType>(src, size, val_, op_type_, res);
    }

    proto::plan::OpType op_type_;
    InnerType val_;
    std::string pointer_;
};

// Executor for shredding ARRAY type stored as BSON binary in variable-length
// columns (std::string_view). Only supports Equal/NotEqual.
class ShreddingArrayBsonExecutor {
 public:
    ShreddingArrayBsonExecutor(proto::plan::OpType op_type,
                               const std::string& pointer,
                               const proto::plan::Array& val)
        : op_type_(op_type), val_(val), pointer_(pointer) {
    }

    void
    operator()(const std::string_view* src,
               ValidityView valid,
               size_t size,
               TargetBitmapView res,
               TargetBitmapView valid_res) {
        for (size_t i = 0; i < size; ++i) {
            if (valid && !valid[i]) {
                res[i] = valid_res[i] = false;
                continue;
            }
            milvus::BsonView bson(
                reinterpret_cast<const uint8_t*>(src[i].data()), src[i].size());
            auto array_view = bson.ParseAsArrayAtOffset(0);
            if (!array_view.has_value()) {
                res[i] = valid_res[i] = false;
                continue;
            }
            bool equal = CompareTwoJsonArray(array_view.value(), val_);
            switch (op_type_) {
                case proto::plan::Equal:
                    res[i] = equal;
                    break;
                case proto::plan::NotEqual:
                    res[i] = !equal;
                    break;
                default:
                    ThrowInfo(UnexpectedError,
                              fmt::format("unsupported op_type:{} for ARRAY in "
                                          "ShreddingArrayBsonExecutor",
                                          op_type_));
            }
        }
    }

 private:
    proto::plan::OpType op_type_;
    const proto::plan::Array& val_;
    std::string pointer_;
};

class PhyUnaryRangeFilterExpr : public SegmentExpr {
 public:
    PhyUnaryRangeFilterExpr(
        std::vector<std::shared_ptr<Expr>> input,
        const std::shared_ptr<const milvus::expr::UnaryRangeFilterExpr>& expr,
        const std::string& name,
        milvus::OpContext* op_ctx,
        const segcore::SegmentInternalInterface* segment,
        int64_t active_count,
        int64_t batch_size,
        int32_t consistency_level,
        const query::PlanOptions& plan_options = {},
        bool enable_sub_expr_cache_write = true,
        const segcore::SegmentReadSnapshot* snapshot = nullptr)
        : SegmentExpr(std::move(input),
                      name,
                      op_ctx,
                      segment,
                      expr->column_.field_id_,
                      expr->column_.nested_path_,
                      FromValCase(expr->val_.val_case()),
                      active_count,
                      batch_size,
                      consistency_level,
                      false,
                      false,
                      plan_options,
                      snapshot),
          expr_(expr),
          enable_sub_expr_cache_write_(enable_sub_expr_cache_write) {
        if (expr_->op_type_ == proto::plan::OpType::Match) {
            EnsureLikeMatcherCache();
        }
        if (expr_->op_type_ == proto::plan::OpType::RegexMatch) {
            // Validate even if phase 1 later produces zero candidates.
            EnsureRegexCache();
        }
        auto val_type = FromValCase(expr_->val_.val_case());
        if ((val_type == DataType::STRING || val_type == DataType::VARCHAR) &&
            (expr_->op_type_ == proto::plan::OpType::InnerMatch ||
             expr_->op_type_ == proto::plan::OpType::Match ||
             expr_->op_type_ == proto::plan::OpType::PrefixMatch ||
             expr_->op_type_ == proto::plan::OpType::PostfixMatch ||
             expr_->op_type_ == proto::plan::OpType::RegexMatch)) {
            // try to pin ngram index for json
            auto field_id = expr_->column_.field_id_;
            auto schema = snapshot ? snapshot->get_schema_snapshot()
                                   : segment->get_schema_snapshot();
            const auto& field_meta = (*schema)[field_id];

            if (field_meta.is_json()) {
                auto pointer =
                    milvus::Json::pointer(expr_->column_.nested_path_);
                pinned_ngram_index_ = snapshot
                                          ? snapshot->GetNgramIndexForJson(
                                                op_ctx_, field_id, pointer)
                                          : segment->GetNgramIndexForJson(
                                                op_ctx_, field_id, pointer);
            } else {
                pinned_ngram_index_ =
                    snapshot ? snapshot->GetNgramIndex(op_ctx_, field_id)
                             : segment->GetNgramIndex(op_ctx_, field_id);
            }
        }
        // DetermineExecPath();
    }

    void
    Eval(EvalCtx& context, VectorPtr& result) override;

    bool
    IsLinearScanScalarIndexPath() const override {
        if (num_index_chunk_ != 1 || pinned_index_.empty() ||
            pinned_index_[0].get() == nullptr) {
            return false;
        }
        const auto* str_idx =
            dynamic_cast<const index::ScalarIndex<std::string>*>(
                pinned_index_[0].get());
        if (str_idx == nullptr) {
            return false;
        }
        auto idx_type = str_idx->GetIndexType();
        if (idx_type == index::ScalarIndexType::HYBRID) {
            if (const auto* hyb =
                    dynamic_cast<const index::HybridScalarIndex<std::string>*>(
                        str_idx);
                hyb != nullptr && hyb->internal_index_ != nullptr) {
                idx_type = hyb->internal_index_->GetIndexType();
            }
        }
        if (expr_->op_type_ == proto::plan::OpType::InnerMatch ||
            expr_->op_type_ == proto::plan::OpType::PostfixMatch) {
            return idx_type == index::ScalarIndexType::STLSORT ||
                   idx_type == index::ScalarIndexType::MARISA;
        }
        if (expr_->op_type_ == proto::plan::OpType::Match) {
            if (idx_type == index::ScalarIndexType::MARISA) {
                return true;
            }
            if (idx_type == index::ScalarIndexType::STLSORT ||
                idx_type == index::ScalarIndexType::INVERTED) {
                return extract_fixed_prefix_from_pattern(
                           expr_->val_.string_val())
                    .empty();
            }
        }
        return false;
    }

    bool
    IsLinearScanJsonStatsPath() const override {
        if (expr_->op_type_ == proto::plan::OpType::InnerMatch ||
            expr_->op_type_ == proto::plan::OpType::PostfixMatch) {
            return true;
        }
        if (expr_->op_type_ == proto::plan::OpType::Match) {
            return extract_fixed_prefix_from_pattern(expr_->val_.string_val())
                .empty();
        }
        return false;
    }

    bool
    SupportsJsonStatsExecPath() const override {
        return true;
    }

    bool
    CanUseOffsetsForSequentialBatch() override {
        EnsureExecPathDetermined();
        return expr_->column_.element_level_ &&
               exec_path_ == ExprExecPath::RawData && SupportOffsetInput();
    }

    bool
    ConsumesBitmapInput() const override;

    void
    DetermineExecPath() override;

    bool
    SupportsRawExprCache() const override {
        return !expr_->column_.element_level_ &&
               !IsTextIndexOpType(expr_->op_type_) && !CanUseNgramIndex();
    }

    bool
    SupportOffsetInput() override {
        if (IsTextIndexOpType(expr_->op_type_)) {
            return expr_->column_.element_level_;
        }
        return true;
    }

    std::string
    ToString() const override {
        return fmt::format("{}", expr_->ToString());
    }

    std::optional<milvus::expr::ColumnInfo>
    GetColumnInfo() const override {
        return expr_->column_;
    }

    bool
    IsElementLevelExpression() const override {
        return expr_->column_.element_level_;
    }

    bool
    RequiresRawArrayElements() const override {
        return IsElementLevelExpression() &&
               !IsTextIndexOpType(expr_->op_type_);
    }

    bool
    IsSource() const override {
        return true;
    }

    int64_t
    GrowingTextCoveredRowEnd() const override {
        return growing_text_covered_row_end_;
    }

    std::shared_ptr<const milvus::expr::UnaryRangeFilterExpr>
    GetLogicalExpr() {
        return expr_;
    }

    // The concrete string literal to hand to a scalar index's ShouldUseOp cost
    // guard, for the anchored pattern ops (PrefixMatch/PostfixMatch/InnerMatch)
    // and general LIKE/regex whose index cost depends on the pattern. Empty
    // for every other op (including the equality family, which FMINDEX declines
    // outright), so the guard is judged on the op alone. Lets FMINDEX decline
    // degenerate high-hit patterns to the raw-data scan on the VARCHAR path.
    std::string
    StringLiteralForCostGuard() const;

    // Check if ngram index can be used (index exists + literal is valid + no offset input)
    bool
    CanUseNgramIndex() const override;

    // Execute ngram Phase1 only (index query), ANDs result into candidates
    // Requires: CanUseNgramIndex() == true
    // Requires: candidates must be non-empty (caller initializes with all-true,
    //           then ANDs with pre_filter/offset_input before calling)
    void
    ExecuteNgramPhase1(TargetBitmap& candidates);

    // Execute ngram Phase2 (post-filter verification) on candidate bitset
    // - segment_offset: starting position in segment
    // - batch_size: number of rows to process
    // - candidates: bitmap of size batch_size
    // Requires: CanUseNgramIndex() == true
    void
    ExecuteNgramPhase2(TargetBitmap& candidates,
                       int64_t segment_offset,
                       int64_t batch_size);

 private:
    template <typename T>
    VectorPtr
    ExecRangeVisitorImpl(EvalCtx& context);

    template <typename T>
    VectorPtr
    ExecRangeVisitorImplForIndex();

    template <typename T>
    VectorPtr
    ExecRangeVisitorImplForData(EvalCtx& context);

    template <typename ExprValueType>
    VectorPtr
    ExecRangeVisitorImplJson(EvalCtx& context);

    VectorPtr
    ExecRangeVisitorImplJsonPreciseNumeric(EvalCtx& context);

    template <typename ExprValueType>
    VectorPtr
    ExecRangeVisitorImplJsonByStats();

    template <typename T>
    VectorPtr
    ExecRangeVisitorImplForPk(EvalCtx& context);

    template <typename ExprValueType>
    VectorPtr
    ExecRangeVisitorImplArray(EvalCtx& context);

    template <typename T>
    VectorPtr
    ExecRangeVisitorImplArrayForIndex(EvalCtx& context);

    template <typename T>
    VectorPtr
    ExecArrayEqualForIndex(EvalCtx& context, bool reverse);

    // Check overflow and cache result for performace
    template <typename T>
    ColumnVectorPtr
    PreCheckOverflow(int64_t batch_size, OffsetVector* input = nullptr);

    template <typename T>
    bool
    CanUseIndexForArray();

    VectorPtr
    ExecTextMatch(const OffsetVector* offsets);

    std::optional<VectorPtr>
    ExecNgramMatch(EvalCtx& context);

    // FM Match/RegexMatch bitmaps are supersets, never final predicate results.
    // Only this path consumes them, with canonical recheck on sealed VARCHAR.
    bool
    CanUseFMPatternCandidates();

    bool
    PinnedIndexIsFMIndex() const;

    std::optional<VectorPtr>
    ExecFMPatternCandidates(EvalCtx& context);

    void
    PrefetchRawData() override;

    template <typename T>
    void
    PrefetchRawData();

 private:
    std::shared_ptr<const milvus::expr::UnaryRangeFilterExpr> expr_;
    bool arg_inited_{false};
    SingleElement value_arg_;
    PinWrapper<index::NgramInvertedIndex*> pinned_ngram_index_{nullptr};
    PinWrapper<index::BsonInvertedIndex*> bson_index_{nullptr};
    bool enable_sub_expr_cache_write_{true};

    // Cached regex objects — constructed once per segment, reused across batches.
    bool regex_cache_inited_{false};
    bool regex_scan_cache_inited_{false};
    std::unique_ptr<PartialRegexMatcher> cached_regex_matcher_;
    std::string cached_volnitsky_literal_;
    std::unique_ptr<VolnitskySearcher> cached_volnitsky_searcher_;

    void
    EnsureRegexCache() {
        if (regex_cache_inited_)
            return;
        regex_cache_inited_ = true;
        if (expr_->op_type_ != proto::plan::OpType::RegexMatch)
            return;
        auto pattern = GetValueFromProto<std::string>(expr_->val_);
        cached_regex_matcher_ = std::make_unique<PartialRegexMatcher>(pattern);
    }

    void
    EnsureRegexScanCache() {
        EnsureRegexCache();
        if (regex_scan_cache_inited_ || !cached_regex_matcher_) {
            return;
        }
        regex_scan_cache_inited_ = true;
        // FM candidate rechecks do not use a substring prefilter. Defer its
        // analysis and 64KB Volnitsky table until raw scanning actually occurs.
        // Scan selectivity need not come from the FMIndex prefix: a mandatory
        // suffix in x.*RARE can prune far more rows than the prefix "x".
        // RequiredLiteral declines syntax it cannot safely analyze.
        cached_volnitsky_literal_ = cached_regex_matcher_->RequiredLiteral();
        if (!cached_volnitsky_literal_.empty()) {
            cached_volnitsky_searcher_ =
                std::make_unique<VolnitskySearcher>(cached_volnitsky_literal_);
        }
    }

    // Cached LIKE pattern matcher — constructed once per segment, reused
    // across batches (the pattern is an expression constant).
    bool like_cache_inited_{false};
    std::unique_ptr<LikePatternMatcher> cached_like_matcher_;
    int64_t growing_text_covered_row_end_{std::numeric_limits<int64_t>::max()};

    void
    EnsureLikeMatcherCache() {
        if (like_cache_inited_)
            return;
        like_cache_inited_ = true;
        if (expr_->op_type_ != proto::plan::OpType::Match)
            return;
        auto pattern = GetValueFromProto<std::string>(expr_->val_);
        cached_like_matcher_ = std::make_unique<LikePatternMatcher>(pattern);
    }
};
}  // namespace exec
}  // namespace milvus
