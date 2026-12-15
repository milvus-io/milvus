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
#include <optional>
#include <fmt/core.h>

#include "common/EasyAssert.h"
#include "common/Types.h"
#include "common/Vector.h"
#include "exec/expression/Expr.h"
#include "segcore/SegmentInterface.h"
#include "exec/expression/Element.h"

namespace milvus {

namespace exec {

namespace {

template <typename T, typename U>
decltype(auto)
safe_mod(T a, U b) {
    if (b == 0) {
        ThrowInfo(ErrorCode::ExprInvalid,
                  "modulus by zero in arithmetic expression");
    }
    if constexpr (std::is_floating_point_v<T> || std::is_floating_point_v<U>) {
        return std::fmod(a, b);
    } else {
        // x % -1 is always 0, but INT64_MIN % -1 traps (SIGFPE) on x86.
        if (b == -1) {
            return decltype(a % b){0};
        }
        return a % b;
    }
}

// Integer division that rejects the one overflowing case (INT64_MIN / -1)
// instead of trapping (SIGFPE) or wrapping. The caller checks b != 0.
template <typename T, typename U>
decltype(auto)
safe_div(T a, U b) {
    using R = decltype(a / b);
    if constexpr (std::is_integral_v<R> && std::is_signed_v<R>) {
        if (b == -1) {
            if (static_cast<R>(a) == std::numeric_limits<R>::min()) {
                ThrowInfo(ErrorCode::ExprInvalid,
                          "integer overflow in arithmetic expression: {} / -1",
                          a);
            }
            return static_cast<R>(-static_cast<R>(a));
        }
    }
    return a / b;
}

template <proto::plan::OpType cmp_op>
struct CmpOpHelper {
    using op = void;
};
template <>
struct CmpOpHelper<proto::plan::OpType::Equal> {
    static constexpr auto op = milvus::bitset::CompareOpType::EQ;
};
template <>
struct CmpOpHelper<proto::plan::OpType::GreaterEqual> {
    static constexpr auto op = milvus::bitset::CompareOpType::GE;
};
template <>
struct CmpOpHelper<proto::plan::OpType::GreaterThan> {
    static constexpr auto op = milvus::bitset::CompareOpType::GT;
};
template <>
struct CmpOpHelper<proto::plan::OpType::LessEqual> {
    static constexpr auto op = milvus::bitset::CompareOpType::LE;
};
template <>
struct CmpOpHelper<proto::plan::OpType::LessThan> {
    static constexpr auto op = milvus::bitset::CompareOpType::LT;
};
template <>
struct CmpOpHelper<proto::plan::OpType::NotEqual> {
    static constexpr auto op = milvus::bitset::CompareOpType::NE;
};

template <proto::plan::ArithOpType arith_op>
struct ArithOpHelper {
    using op = void;
};
template <>
struct ArithOpHelper<proto::plan::ArithOpType::Add> {
    static constexpr auto op = milvus::bitset::ArithOpType::Add;
};
template <>
struct ArithOpHelper<proto::plan::ArithOpType::Sub> {
    static constexpr auto op = milvus::bitset::ArithOpType::Sub;
};
template <>
struct ArithOpHelper<proto::plan::ArithOpType::Mul> {
    static constexpr auto op = milvus::bitset::ArithOpType::Mul;
};
template <>
struct ArithOpHelper<proto::plan::ArithOpType::Div> {
    static constexpr auto op = milvus::bitset::ArithOpType::Div;
};
template <>
struct ArithOpHelper<proto::plan::ArithOpType::Mod> {
    static constexpr auto op = milvus::bitset::ArithOpType::Mod;
};
template <>
struct ArithOpHelper<proto::plan::ArithOpType::BitAnd> {
    static constexpr auto op = milvus::bitset::ArithOpType::BitAnd;
};
template <>
struct ArithOpHelper<proto::plan::ArithOpType::BitOr> {
    static constexpr auto op = milvus::bitset::ArithOpType::BitOr;
};
template <>
struct ArithOpHelper<proto::plan::ArithOpType::BitXor> {
    static constexpr auto op = milvus::bitset::ArithOpType::BitXor;
};
template <>
struct ArithOpHelper<proto::plan::ArithOpType::Shl> {
    static constexpr auto op = milvus::bitset::ArithOpType::Shl;
};
template <>
struct ArithOpHelper<proto::plan::ArithOpType::Shr> {
    static constexpr auto op = milvus::bitset::ArithOpType::Shr;
};

}  // namespace

template <typename T,
          proto::plan::OpType cmp_op,
          proto::plan::ArithOpType arith_op,
          FilterType filter_type = FilterType::sequential>
struct ArithOpElementFunc {
    typedef std::conditional_t<std::is_integral_v<T> &&
                                   !std::is_same_v<bool, T>,
                               int64_t,
                               T>
        HighPrecisonType;
    void
    operator()(const T* src,
               size_t size,
               HighPrecisonType val,
               HighPrecisonType right_operand,
               TargetBitmapView res,
               const int32_t* offsets = nullptr) {
        // Validate divisor for division/modulo operations
        if constexpr (arith_op == proto::plan::ArithOpType::Div ||
                      arith_op == proto::plan::ArithOpType::Mod) {
            if (right_operand == 0) {
                ThrowInfo(
                    ErrorCode::ExprInvalid,
                    "division or modulus by zero in arithmetic expression");
            }
        }

        // This is the original code, kept here for the documentation purposes
        // and also this code will be used for iterative filter since iterative filter does not execute as a batch manner
        bool scalar_path = filter_type == FilterType::random;
        if constexpr (std::is_integral_v<T> && !std::is_same_v<T, bool> &&
                      (arith_op == proto::plan::ArithOpType::Div ||
                       arith_op == proto::plan::ArithOpType::Mod)) {
            // Keep -1 off the SIMD path: INT64_MIN / -1 must raise an error
            // (see safe_div) and x % -1 must yield 0 (see safe_mod).
            scalar_path = scalar_path || right_operand == -1;
        }
        if (scalar_path) {
            for (int i = 0; i < size; ++i) {
                auto offset = (filter_type == FilterType::random && offsets)
                                  ? offsets[i]
                                  : i;
                if constexpr (cmp_op == proto::plan::OpType::Equal) {
                    if constexpr (arith_op == proto::plan::ArithOpType::Add) {
                        res[i] = (src[offset] + right_operand) == val;
                    } else if constexpr (arith_op ==
                                         proto::plan::ArithOpType::Sub) {
                        res[i] = (src[offset] - right_operand) == val;
                    } else if constexpr (arith_op ==
                                         proto::plan::ArithOpType::Mul) {
                        res[i] = (src[offset] * right_operand) == val;
                    } else if constexpr (arith_op ==
                                         proto::plan::ArithOpType::Div) {
                        res[i] = safe_div(src[offset], right_operand) == val;
                    } else if constexpr (arith_op ==
                                         proto::plan::ArithOpType::Mod) {
                        res[i] = safe_mod(long(src[offset]),
                                          long(right_operand)) == val;
                    } else if constexpr (arith_op ==
                                         proto::plan::ArithOpType::BitAnd) {
                        res[i] =
                            (long(src[offset]) & long(right_operand)) == val;
                    } else if constexpr (arith_op ==
                                         proto::plan::ArithOpType::BitOr) {
                        res[i] =
                            (long(src[offset]) | long(right_operand)) == val;
                    } else if constexpr (arith_op ==
                                         proto::plan::ArithOpType::BitXor) {
                        res[i] =
                            (long(src[offset]) ^ long(right_operand)) == val;
                    } else if constexpr (arith_op ==
                                         proto::plan::ArithOpType::Shl) {
                        res[i] =
                            (long(src[offset]) << long(right_operand)) == val;
                    } else if constexpr (arith_op ==
                                         proto::plan::ArithOpType::Shr) {
                        res[i] =
                            (long(src[offset]) >> long(right_operand)) == val;
                    } else {
                        ThrowInfo(UnexpectedError,
                                  fmt::format("unsupported arith type:{} for "
                                              "ArithOpElementFunc",
                                              arith_op));
                    }
                } else if constexpr (cmp_op == proto::plan::OpType::NotEqual) {
                    if constexpr (arith_op == proto::plan::ArithOpType::Add) {
                        res[i] = (src[offset] + right_operand) != val;
                    } else if constexpr (arith_op ==
                                         proto::plan::ArithOpType::Sub) {
                        res[i] = (src[offset] - right_operand) != val;
                    } else if constexpr (arith_op ==
                                         proto::plan::ArithOpType::Mul) {
                        res[i] = (src[offset] * right_operand) != val;
                    } else if constexpr (arith_op ==
                                         proto::plan::ArithOpType::Div) {
                        res[i] = safe_div(src[offset], right_operand) != val;
                    } else if constexpr (arith_op ==
                                         proto::plan::ArithOpType::Mod) {
                        res[i] = safe_mod(long(src[offset]),
                                          long(right_operand)) != val;
                    } else if constexpr (arith_op ==
                                         proto::plan::ArithOpType::BitAnd) {
                        res[i] =
                            (long(src[offset]) & long(right_operand)) != val;
                    } else if constexpr (arith_op ==
                                         proto::plan::ArithOpType::BitOr) {
                        res[i] =
                            (long(src[offset]) | long(right_operand)) != val;
                    } else if constexpr (arith_op ==
                                         proto::plan::ArithOpType::BitXor) {
                        res[i] =
                            (long(src[offset]) ^ long(right_operand)) != val;
                    } else if constexpr (arith_op ==
                                         proto::plan::ArithOpType::Shl) {
                        res[i] =
                            (long(src[offset]) << long(right_operand)) != val;
                    } else if constexpr (arith_op ==
                                         proto::plan::ArithOpType::Shr) {
                        res[i] =
                            (long(src[offset]) >> long(right_operand)) != val;
                    } else {
                        ThrowInfo(UnexpectedError,
                                  fmt::format("unsupported arith type:{} for "
                                              "ArithOpElementFunc",
                                              arith_op));
                    }
                } else if constexpr (cmp_op ==
                                     proto::plan::OpType::GreaterThan) {
                    if constexpr (arith_op == proto::plan::ArithOpType::Add) {
                        res[i] = (src[offset] + right_operand) > val;
                    } else if constexpr (arith_op ==
                                         proto::plan::ArithOpType::Sub) {
                        res[i] = (src[offset] - right_operand) > val;
                    } else if constexpr (arith_op ==
                                         proto::plan::ArithOpType::Mul) {
                        res[i] = (src[offset] * right_operand) > val;
                    } else if constexpr (arith_op ==
                                         proto::plan::ArithOpType::Div) {
                        res[i] = safe_div(src[offset], right_operand) > val;
                    } else if constexpr (arith_op ==
                                         proto::plan::ArithOpType::Mod) {
                        res[i] = safe_mod(long(src[offset]),
                                          long(right_operand)) > val;
                    } else if constexpr (arith_op ==
                                         proto::plan::ArithOpType::BitAnd) {
                        res[i] =
                            (long(src[offset]) & long(right_operand)) > val;
                    } else if constexpr (arith_op ==
                                         proto::plan::ArithOpType::BitOr) {
                        res[i] =
                            (long(src[offset]) | long(right_operand)) > val;
                    } else if constexpr (arith_op ==
                                         proto::plan::ArithOpType::BitXor) {
                        res[i] =
                            (long(src[offset]) ^ long(right_operand)) > val;
                    } else if constexpr (arith_op ==
                                         proto::plan::ArithOpType::Shl) {
                        res[i] =
                            (long(src[offset]) << long(right_operand)) > val;
                    } else if constexpr (arith_op ==
                                         proto::plan::ArithOpType::Shr) {
                        res[i] =
                            (long(src[offset]) >> long(right_operand)) > val;
                    } else {
                        ThrowInfo(UnexpectedError,
                                  fmt::format("unsupported arith type:{} for "
                                              "ArithOpElementFunc",
                                              arith_op));
                    }
                } else if constexpr (cmp_op ==
                                     proto::plan::OpType::GreaterEqual) {
                    if constexpr (arith_op == proto::plan::ArithOpType::Add) {
                        res[i] = (src[offset] + right_operand) >= val;
                    } else if constexpr (arith_op ==
                                         proto::plan::ArithOpType::Sub) {
                        res[i] = (src[offset] - right_operand) >= val;
                    } else if constexpr (arith_op ==
                                         proto::plan::ArithOpType::Mul) {
                        res[i] = (src[offset] * right_operand) >= val;
                    } else if constexpr (arith_op ==
                                         proto::plan::ArithOpType::Div) {
                        res[i] = safe_div(src[offset], right_operand) >= val;
                    } else if constexpr (arith_op ==
                                         proto::plan::ArithOpType::Mod) {
                        res[i] = safe_mod(long(src[offset]),
                                          long(right_operand)) >= val;
                    } else if constexpr (arith_op ==
                                         proto::plan::ArithOpType::BitAnd) {
                        res[i] =
                            (long(src[offset]) & long(right_operand)) >= val;
                    } else if constexpr (arith_op ==
                                         proto::plan::ArithOpType::BitOr) {
                        res[i] =
                            (long(src[offset]) | long(right_operand)) >= val;
                    } else if constexpr (arith_op ==
                                         proto::plan::ArithOpType::BitXor) {
                        res[i] =
                            (long(src[offset]) ^ long(right_operand)) >= val;
                    } else if constexpr (arith_op ==
                                         proto::plan::ArithOpType::Shl) {
                        res[i] =
                            (long(src[offset]) << long(right_operand)) >= val;
                    } else if constexpr (arith_op ==
                                         proto::plan::ArithOpType::Shr) {
                        res[i] =
                            (long(src[offset]) >> long(right_operand)) >= val;
                    } else {
                        ThrowInfo(UnexpectedError,
                                  fmt::format("unsupported arith type:{} for "
                                              "ArithOpElementFunc",
                                              arith_op));
                    }
                } else if constexpr (cmp_op == proto::plan::OpType::LessThan) {
                    if constexpr (arith_op == proto::plan::ArithOpType::Add) {
                        res[i] = (src[offset] + right_operand) < val;
                    } else if constexpr (arith_op ==
                                         proto::plan::ArithOpType::Sub) {
                        res[i] = (src[offset] - right_operand) < val;
                    } else if constexpr (arith_op ==
                                         proto::plan::ArithOpType::Mul) {
                        res[i] = (src[offset] * right_operand) < val;
                    } else if constexpr (arith_op ==
                                         proto::plan::ArithOpType::Div) {
                        res[i] = safe_div(src[offset], right_operand) < val;
                    } else if constexpr (arith_op ==
                                         proto::plan::ArithOpType::Mod) {
                        res[i] = safe_mod(long(src[offset]),
                                          long(right_operand)) < val;
                    } else if constexpr (arith_op ==
                                         proto::plan::ArithOpType::BitAnd) {
                        res[i] =
                            (long(src[offset]) & long(right_operand)) < val;
                    } else if constexpr (arith_op ==
                                         proto::plan::ArithOpType::BitOr) {
                        res[i] =
                            (long(src[offset]) | long(right_operand)) < val;
                    } else if constexpr (arith_op ==
                                         proto::plan::ArithOpType::BitXor) {
                        res[i] =
                            (long(src[offset]) ^ long(right_operand)) < val;
                    } else if constexpr (arith_op ==
                                         proto::plan::ArithOpType::Shl) {
                        res[i] =
                            (long(src[offset]) << long(right_operand)) < val;
                    } else if constexpr (arith_op ==
                                         proto::plan::ArithOpType::Shr) {
                        res[i] =
                            (long(src[offset]) >> long(right_operand)) < val;
                    } else {
                        ThrowInfo(UnexpectedError,
                                  fmt::format("unsupported arith type:{} for "
                                              "ArithOpElementFunc",
                                              arith_op));
                    }
                } else if constexpr (cmp_op == proto::plan::OpType::LessEqual) {
                    if constexpr (arith_op == proto::plan::ArithOpType::Add) {
                        res[i] = (src[offset] + right_operand) <= val;
                    } else if constexpr (arith_op ==
                                         proto::plan::ArithOpType::Sub) {
                        res[i] = (src[offset] - right_operand) <= val;
                    } else if constexpr (arith_op ==
                                         proto::plan::ArithOpType::Mul) {
                        res[i] = (src[offset] * right_operand) <= val;
                    } else if constexpr (arith_op ==
                                         proto::plan::ArithOpType::Div) {
                        res[i] = safe_div(src[offset], right_operand) <= val;
                    } else if constexpr (arith_op ==
                                         proto::plan::ArithOpType::Mod) {
                        res[i] = safe_mod(long(src[offset]),
                                          long(right_operand)) <= val;
                    } else if constexpr (arith_op ==
                                         proto::plan::ArithOpType::BitAnd) {
                        res[i] =
                            (long(src[offset]) & long(right_operand)) <= val;
                    } else if constexpr (arith_op ==
                                         proto::plan::ArithOpType::BitOr) {
                        res[i] =
                            (long(src[offset]) | long(right_operand)) <= val;
                    } else if constexpr (arith_op ==
                                         proto::plan::ArithOpType::BitXor) {
                        res[i] =
                            (long(src[offset]) ^ long(right_operand)) <= val;
                    } else if constexpr (arith_op ==
                                         proto::plan::ArithOpType::Shl) {
                        res[i] =
                            (long(src[offset]) << long(right_operand)) <= val;
                    } else if constexpr (arith_op ==
                                         proto::plan::ArithOpType::Shr) {
                        res[i] =
                            (long(src[offset]) >> long(right_operand)) <= val;
                    } else {
                        ThrowInfo(UnexpectedError,
                                  fmt::format("unsupported arith type:{} for "
                                              "ArithOpElementFunc",
                                              arith_op));
                    }
                }
            }
            return;
        }

        // more efficient SIMD version
        if constexpr (!std::is_same_v<decltype(CmpOpHelper<cmp_op>::op),
                                      void>) {
            constexpr auto cmp_op_cvt = CmpOpHelper<cmp_op>::op;
            if constexpr (!std::is_same_v<decltype(ArithOpHelper<arith_op>::op),
                                          void>) {
                constexpr auto arith_op_cvt = ArithOpHelper<arith_op>::op;

                res.inplace_arith_compare<T, arith_op_cvt, cmp_op_cvt>(
                    src, right_operand, val, size);
            } else {
                ThrowInfo(
                    UnexpectedError,
                    fmt::format(
                        "unsupported arith type:{} for ArithOpElementFunc",
                        arith_op));
            }
        } else {
            ThrowInfo(
                UnexpectedError,
                fmt::format("unsupported cmp type:{} for ArithOpElementFunc",
                            cmp_op));
        }
    }
};

template <typename T,
          proto::plan::OpType cmp_op,
          proto::plan::ArithOpType arith_op,
          FilterType filter_type>
struct ArithOpIndexFunc {
    typedef std::conditional_t<std::is_integral_v<T> &&
                                   !std::is_same_v<bool, T>,
                               int64_t,
                               T>
        HighPrecisonType;
    TargetBitmap
    operator()(const index::IScalarValueReader<T>* index,
               size_t size,
               HighPrecisonType val,
               HighPrecisonType right_operand,
               const int32_t* offsets = nullptr) {
        // Validate divisor for division/modulo operations
        if constexpr (arith_op == proto::plan::ArithOpType::Div ||
                      arith_op == proto::plan::ArithOpType::Mod) {
            if (right_operand == 0) {
                ThrowInfo(
                    ErrorCode::ExprInvalid,
                    "division or modulus by zero in arithmetic expression");
            }
        }

        TargetBitmap res(size);
        for (size_t i = 0; i < size; ++i) {
            auto offset = i;
            if constexpr (filter_type == FilterType::random) {
                offset = (offsets) ? offsets[i] : i;
            }
            auto raw = index->Lookup(offset);
            if (!raw.has_value()) {
                res[i] = false;
                continue;
            }
            if constexpr (cmp_op == proto::plan::OpType::Equal) {
                if constexpr (arith_op == proto::plan::ArithOpType::Add) {
                    res[i] = (raw.value() + right_operand) == val;
                } else if constexpr (arith_op ==
                                     proto::plan::ArithOpType::Sub) {
                    res[i] = (raw.value() - right_operand) == val;
                } else if constexpr (arith_op ==
                                     proto::plan::ArithOpType::Mul) {
                    res[i] = (raw.value() * right_operand) == val;
                } else if constexpr (arith_op ==
                                     proto::plan::ArithOpType::Div) {
                    res[i] = safe_div(raw.value(), right_operand) == val;
                } else if constexpr (arith_op ==
                                     proto::plan::ArithOpType::Mod) {
                    res[i] =
                        safe_mod(long(raw.value()), long(right_operand)) == val;
                } else if constexpr (arith_op ==
                                     proto::plan::ArithOpType::BitAnd) {
                    res[i] = (long(raw.value()) & long(right_operand)) == val;
                } else if constexpr (arith_op ==
                                     proto::plan::ArithOpType::BitOr) {
                    res[i] = (long(raw.value()) | long(right_operand)) == val;
                } else if constexpr (arith_op ==
                                     proto::plan::ArithOpType::BitXor) {
                    res[i] = (long(raw.value()) ^ long(right_operand)) == val;
                } else if constexpr (arith_op ==
                                     proto::plan::ArithOpType::Shl) {
                    res[i] = (long(raw.value()) << long(right_operand)) == val;
                } else if constexpr (arith_op ==
                                     proto::plan::ArithOpType::Shr) {
                    res[i] = (long(raw.value()) >> long(right_operand)) == val;
                } else {
                    ThrowInfo(
                        UnexpectedError,
                        fmt::format(
                            "unsupported arith type:{} for ArithOpElementFunc",
                            arith_op));
                }
            } else if constexpr (cmp_op == proto::plan::OpType::NotEqual) {
                if constexpr (arith_op == proto::plan::ArithOpType::Add) {
                    res[i] = (raw.value() + right_operand) != val;
                } else if constexpr (arith_op ==
                                     proto::plan::ArithOpType::Sub) {
                    res[i] = (raw.value() - right_operand) != val;
                } else if constexpr (arith_op ==
                                     proto::plan::ArithOpType::Mul) {
                    res[i] = (raw.value() * right_operand) != val;
                } else if constexpr (arith_op ==
                                     proto::plan::ArithOpType::Div) {
                    res[i] = safe_div(raw.value(), right_operand) != val;
                } else if constexpr (arith_op ==
                                     proto::plan::ArithOpType::Mod) {
                    res[i] =
                        safe_mod(long(raw.value()), long(right_operand)) != val;
                } else if constexpr (arith_op ==
                                     proto::plan::ArithOpType::BitAnd) {
                    res[i] = (long(raw.value()) & long(right_operand)) != val;
                } else if constexpr (arith_op ==
                                     proto::plan::ArithOpType::BitOr) {
                    res[i] = (long(raw.value()) | long(right_operand)) != val;
                } else if constexpr (arith_op ==
                                     proto::plan::ArithOpType::BitXor) {
                    res[i] = (long(raw.value()) ^ long(right_operand)) != val;
                } else if constexpr (arith_op ==
                                     proto::plan::ArithOpType::Shl) {
                    res[i] = (long(raw.value()) << long(right_operand)) != val;
                } else if constexpr (arith_op ==
                                     proto::plan::ArithOpType::Shr) {
                    res[i] = (long(raw.value()) >> long(right_operand)) != val;
                } else {
                    ThrowInfo(
                        UnexpectedError,
                        fmt::format(
                            "unsupported arith type:{} for ArithOpElementFunc",
                            arith_op));
                }
            } else if constexpr (cmp_op == proto::plan::OpType::GreaterThan) {
                if constexpr (arith_op == proto::plan::ArithOpType::Add) {
                    res[i] = (raw.value() + right_operand) > val;
                } else if constexpr (arith_op ==
                                     proto::plan::ArithOpType::Sub) {
                    res[i] = (raw.value() - right_operand) > val;
                } else if constexpr (arith_op ==
                                     proto::plan::ArithOpType::Mul) {
                    res[i] = (raw.value() * right_operand) > val;
                } else if constexpr (arith_op ==
                                     proto::plan::ArithOpType::Div) {
                    res[i] = safe_div(raw.value(), right_operand) > val;
                } else if constexpr (arith_op ==
                                     proto::plan::ArithOpType::Mod) {
                    res[i] =
                        safe_mod(long(raw.value()), long(right_operand)) > val;
                } else if constexpr (arith_op ==
                                     proto::plan::ArithOpType::BitAnd) {
                    res[i] = (long(raw.value()) & long(right_operand)) > val;
                } else if constexpr (arith_op ==
                                     proto::plan::ArithOpType::BitOr) {
                    res[i] = (long(raw.value()) | long(right_operand)) > val;
                } else if constexpr (arith_op ==
                                     proto::plan::ArithOpType::BitXor) {
                    res[i] = (long(raw.value()) ^ long(right_operand)) > val;
                } else if constexpr (arith_op ==
                                     proto::plan::ArithOpType::Shl) {
                    res[i] = (long(raw.value()) << long(right_operand)) > val;
                } else if constexpr (arith_op ==
                                     proto::plan::ArithOpType::Shr) {
                    res[i] = (long(raw.value()) >> long(right_operand)) > val;
                } else {
                    ThrowInfo(
                        UnexpectedError,
                        fmt::format(
                            "unsupported arith type:{} for ArithOpElementFunc",
                            arith_op));
                }
            } else if constexpr (cmp_op == proto::plan::OpType::GreaterEqual) {
                if constexpr (arith_op == proto::plan::ArithOpType::Add) {
                    res[i] = (raw.value() + right_operand) >= val;
                } else if constexpr (arith_op ==
                                     proto::plan::ArithOpType::Sub) {
                    res[i] = (raw.value() - right_operand) >= val;
                } else if constexpr (arith_op ==
                                     proto::plan::ArithOpType::Mul) {
                    res[i] = (raw.value() * right_operand) >= val;
                } else if constexpr (arith_op ==
                                     proto::plan::ArithOpType::Div) {
                    res[i] = safe_div(raw.value(), right_operand) >= val;
                } else if constexpr (arith_op ==
                                     proto::plan::ArithOpType::Mod) {
                    res[i] =
                        safe_mod(long(raw.value()), long(right_operand)) >= val;
                } else if constexpr (arith_op ==
                                     proto::plan::ArithOpType::BitAnd) {
                    res[i] = (long(raw.value()) & long(right_operand)) >= val;
                } else if constexpr (arith_op ==
                                     proto::plan::ArithOpType::BitOr) {
                    res[i] = (long(raw.value()) | long(right_operand)) >= val;
                } else if constexpr (arith_op ==
                                     proto::plan::ArithOpType::BitXor) {
                    res[i] = (long(raw.value()) ^ long(right_operand)) >= val;
                } else if constexpr (arith_op ==
                                     proto::plan::ArithOpType::Shl) {
                    res[i] = (long(raw.value()) << long(right_operand)) >= val;
                } else if constexpr (arith_op ==
                                     proto::plan::ArithOpType::Shr) {
                    res[i] = (long(raw.value()) >> long(right_operand)) >= val;
                } else {
                    ThrowInfo(
                        UnexpectedError,
                        fmt::format(
                            "unsupported arith type:{} for ArithOpElementFunc",
                            arith_op));
                }
            } else if constexpr (cmp_op == proto::plan::OpType::LessThan) {
                if constexpr (arith_op == proto::plan::ArithOpType::Add) {
                    res[i] = (raw.value() + right_operand) < val;
                } else if constexpr (arith_op ==
                                     proto::plan::ArithOpType::Sub) {
                    res[i] = (raw.value() - right_operand) < val;
                } else if constexpr (arith_op ==
                                     proto::plan::ArithOpType::Mul) {
                    res[i] = (raw.value() * right_operand) < val;
                } else if constexpr (arith_op ==
                                     proto::plan::ArithOpType::Div) {
                    res[i] = safe_div(raw.value(), right_operand) < val;
                } else if constexpr (arith_op ==
                                     proto::plan::ArithOpType::Mod) {
                    res[i] =
                        safe_mod(long(raw.value()), long(right_operand)) < val;
                } else if constexpr (arith_op ==
                                     proto::plan::ArithOpType::BitAnd) {
                    res[i] = (long(raw.value()) & long(right_operand)) < val;
                } else if constexpr (arith_op ==
                                     proto::plan::ArithOpType::BitOr) {
                    res[i] = (long(raw.value()) | long(right_operand)) < val;
                } else if constexpr (arith_op ==
                                     proto::plan::ArithOpType::BitXor) {
                    res[i] = (long(raw.value()) ^ long(right_operand)) < val;
                } else if constexpr (arith_op ==
                                     proto::plan::ArithOpType::Shl) {
                    res[i] = (long(raw.value()) << long(right_operand)) < val;
                } else if constexpr (arith_op ==
                                     proto::plan::ArithOpType::Shr) {
                    res[i] = (long(raw.value()) >> long(right_operand)) < val;
                } else {
                    ThrowInfo(
                        UnexpectedError,
                        fmt::format(
                            "unsupported arith type:{} for ArithOpElementFunc",
                            arith_op));
                }
            } else if constexpr (cmp_op == proto::plan::OpType::LessEqual) {
                if constexpr (arith_op == proto::plan::ArithOpType::Add) {
                    res[i] = (raw.value() + right_operand) <= val;
                } else if constexpr (arith_op ==
                                     proto::plan::ArithOpType::Sub) {
                    res[i] = (raw.value() - right_operand) <= val;
                } else if constexpr (arith_op ==
                                     proto::plan::ArithOpType::Mul) {
                    res[i] = (raw.value() * right_operand) <= val;
                } else if constexpr (arith_op ==
                                     proto::plan::ArithOpType::Div) {
                    res[i] = safe_div(raw.value(), right_operand) <= val;
                } else if constexpr (arith_op ==
                                     proto::plan::ArithOpType::Mod) {
                    res[i] =
                        safe_mod(long(raw.value()), long(right_operand)) <= val;
                } else if constexpr (arith_op ==
                                     proto::plan::ArithOpType::BitAnd) {
                    res[i] = (long(raw.value()) & long(right_operand)) <= val;
                } else if constexpr (arith_op ==
                                     proto::plan::ArithOpType::BitOr) {
                    res[i] = (long(raw.value()) | long(right_operand)) <= val;
                } else if constexpr (arith_op ==
                                     proto::plan::ArithOpType::BitXor) {
                    res[i] = (long(raw.value()) ^ long(right_operand)) <= val;
                } else if constexpr (arith_op ==
                                     proto::plan::ArithOpType::Shl) {
                    res[i] = (long(raw.value()) << long(right_operand)) <= val;
                } else if constexpr (arith_op ==
                                     proto::plan::ArithOpType::Shr) {
                    res[i] = (long(raw.value()) >> long(right_operand)) <= val;
                } else {
                    ThrowInfo(
                        UnexpectedError,
                        fmt::format(
                            "unsupported arith type:{} for ArithOpElementFunc",
                            arith_op));
                }
            }
        }
        return res;
    }
};

class PhyTimestamptzArithCompareExpr;
class PhyBinaryArithOpEvalRangeExpr : public SegmentExpr {
    friend class PhyTimestamptzArithCompareExpr;

 public:
    PhyBinaryArithOpEvalRangeExpr(
        std::vector<std::shared_ptr<Expr>> input,
        const std::shared_ptr<const milvus::expr::BinaryArithOpEvalRangeExpr>&
            expr,
        const std::string& name,
        milvus::OpContext* op_ctx,
        const segcore::SegmentInternalInterface* segment,
        int64_t active_count,
        int64_t batch_size,
        int32_t consistency_level)
        : SegmentExpr(std::move(input),
                      name,
                      op_ctx,
                      segment,
                      expr->column_.field_id_,
                      expr->column_.nested_path_,
                      DataType::NONE,
                      active_count,
                      batch_size,
                      consistency_level),
          expr_(expr) {
        // DetermineExecPath();
    }

    void
    Eval(EvalCtx& context, VectorPtr& result) override;

    void
    DetermineExecPath() override {
        auto data_type = expr_->column_.data_type_;
        if (expr_->column_.element_level_) {
            data_type = expr_->column_.element_type_;
        }

        // JSON, ARRAY and VECTOR_ARRAY types cannot use index for arith ops.
        if (data_type == DataType::JSON || data_type == DataType::ARRAY ||
            data_type == DataType::VECTOR_ARRAY) {
            exec_path_ = ExprExecPath::RawData;
            return;
        }

        auto req = MakeIndexRequirement(RequiredReader::ValueLookup);
        req.value_type = data_type;
        SelectAndCreateIndexReader(req);
    }

    void
    DetermineUpdateExecPath() override {
        SelectUpdatedValuePath();
    }

    bool
    SupportsRawExprCache() const override {
        if (expr_->column_.element_level_) {
            return false;
        }
        switch (expr_->column_.data_type_) {
            case DataType::BOOL:
            case DataType::INT8:
            case DataType::INT16:
            case DataType::INT32:
            case DataType::INT64:
            case DataType::FLOAT:
            case DataType::DOUBLE:
            case DataType::JSON:
            case DataType::ARRAY:
                return true;
            default:
                return false;
        }
    }

    std::string
    ToString() const override {
        return fmt::format("{}", expr_->ToString());
    }

    bool
    IsSource() const override {
        return true;
    }

    std::optional<milvus::expr::ColumnInfo>
    GetColumnInfo() const override {
        return expr_->column_;
    }

    bool
    IsElementLevelExpression() const override {
        return expr_->column_.element_level_;
    }

 private:
    template <typename T>
    VectorPtr
    ExecRangeVisitorImpl(OffsetVector* input = nullptr,
                         const TargetBitmapView* candidates = nullptr);

    template <typename T>
    VectorPtr
    ExecRangeVisitorImplForIndex(OffsetVector* input = nullptr);

    template <typename T>
    VectorPtr
    ExecRangeVisitorImplForData(OffsetVector* input = nullptr,
                                const TargetBitmapView* candidates = nullptr);

    template <typename ValueType>
    VectorPtr
    ExecRangeVisitorImplForJson(OffsetVector* input = nullptr);

    template <typename ValueType>
    VectorPtr
    ExecRangeVisitorImplForArray(OffsetVector* input = nullptr);

    template <typename ArrayType, typename ValueType, bool ElementLevel>
    VectorPtr
    ExecArrayLength(OffsetVector* input = nullptr);

    bool
    UsesColumnArrayLengths() const;

 public:
    bool
    CanExecuteAllAtOnce() const override {
        // Preserve the existing full-segment optimization only for legacy Raw
        // arrays. Decoding backends must retain bounded expression windows.
        return (segment_->type() == SegmentType::Sealed &&
                UsesColumnArrayLengths() &&
                array_length_column_->GetLocalFormat() ==
                    ColumnInterface::LocalFormat::Raw &&
                expr_->column_.element_type_ != DataType::ARRAY &&
                !(*segment_->get_schema_snapshot())[field_id_]
                     .is_native_list_array()) ||
               SegmentExpr::CanExecuteAllAtOnce();
    }

 private:
    std::shared_ptr<const milvus::expr::BinaryArithOpEvalRangeExpr> expr_;
    SingleElement right_operand_arg_;
    SingleElement value_arg_;
    bool arg_inited_{false};
    mutable std::optional<bool> use_column_array_lengths_;
    mutable std::shared_ptr<ColumnInterface> array_length_column_;
};

}  //namespace exec
}  // namespace milvus
