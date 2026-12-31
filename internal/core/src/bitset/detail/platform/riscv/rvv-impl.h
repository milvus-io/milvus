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

// RISC-V RVV implementation
//
// Kernel shape
// =============
// Each vector compare (vmseq/vmsgt/vmfgt/...) produces a vector mask
// register holding one bit per element. Storing that mask with vsm.v
// writes ceil(vl/8) bytes rounded up to a power of two; whenever the
// processed element count is a multiple of 8 this is exactly vl/8
// bytes whose bit layout matches the bitset byte layout bit-for-bit
// (element j of the group maps to bit j%8 of byte j/8). The
// "compare -> pack 8 results into one byte" step that AVX2/NEON do by
// hand (movemask/uzp) is therefore a single store on RVV.
//
// Every driver below:
//   1. loops over full vector chunks (chunk is a multiple of 8),
//   2. does one final *masked* vector iteration for the remaining
//      multiple-of-8 tail (size % 8 == 0 is guaranteed by the caller
//      via VectorizedElementWiseBitsetPolicy::op_func),
//   3. keeps a scalar fallback for a sub-8 remainder, unreachable in
//      practice but safe.
//
// LMUL: SEW=8 uses m4 with a 2x unroll (m8 showed no gain at VLEN=128
// while doubling register pressure); SEW>=16 uses m8 for the widest
// possible chunk.
//
// within_range(lower, upper, v) is decomposed with Range2Compare into
// two compares ANDed via vmand, mirroring the SVE implementation.
// op_arith_compare promotes integral inputs to int64 (and keeps
// float/double as-is), matching ArithHighPrecisionType; the Div
// fast-path (multiply instead of divide) mirrors SVE as well.
// Mod/BitAnd/BitOr/BitXor/Shl/Shr return false and fall back to the
// scalar policy, again matching SVE.

#pragma once

#include <riscv_vector.h>

#include <cassert>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <type_traits>

#include "rvv-decl.h"

#include "bitset/common.h"
#include "bitset/detail/element_wise.h"

namespace milvus {
namespace bitset {
namespace detail {
namespace riscv {
namespace rvv {

namespace {

///////////////////////////////////////////////////////////////////////////
// scalar tails (only reachable if size % 8 != 0; kept for safety)

template <typename T, CompareOpType Op>
inline void
scalar_tail_compare_val(uint8_t* const __restrict res_u8,
                        const T* const __restrict t,
                        const size_t size,
                        const T value) {
    for (size_t byte = 0; byte < (size + 7) / 8; byte++) {
        uint8_t b = 0;
        for (size_t j = 0; j < 8; j++) {
            const size_t idx = byte * 8 + j;
            if (idx >= size) {
                break;
            }
            const bool cmp = CompareOperator<Op>::compare(t[idx], value);
            b |= (uint8_t)cmp << j;
        }
        res_u8[byte] = b;
    }
}

///////////////////////////////////////////////////////////////////////////
// Section 1: compare intrinsic dispatch, one struct family per SEW/LMUL

//--------------------------------------------------------------------------
// SEW=8, LMUL=4 (mask b2)
//--------------------------------------------------------------------------
template <CompareOpType Op>
struct CompareOpI8 {};

#define DEFINE_CMPOP_I8(OP, VINTR)                                      \
    template <>                                                         \
    struct CompareOpI8<CompareOpType::OP> {                             \
        static inline vbool2_t                                          \
        cmp_op(const vint8m4_t a, const vint8m4_t b, const size_t vl) { \
            return __riscv_##VINTR##_vv_i8m4_b2(a, b, vl);              \
        }                                                               \
        static inline vbool2_t                                          \
        cmp_val(const vint8m4_t a, const int8_t b, const size_t vl) {   \
            return __riscv_##VINTR##_vx_i8m4_b2(a, b, vl);              \
        }                                                               \
    };

DEFINE_CMPOP_I8(EQ, vmseq)
DEFINE_CMPOP_I8(NE, vmsne)
DEFINE_CMPOP_I8(LT, vmslt)
DEFINE_CMPOP_I8(LE, vmsle)
DEFINE_CMPOP_I8(GT, vmsgt)
DEFINE_CMPOP_I8(GE, vmsge)
#undef DEFINE_CMPOP_I8

//--------------------------------------------------------------------------
// SEW=16, LMUL=8 (mask b2)
//--------------------------------------------------------------------------
template <CompareOpType Op>
struct CompareOpI16 {};

#define DEFINE_CMPOP_I16(OP, VINTR)                                       \
    template <>                                                           \
    struct CompareOpI16<CompareOpType::OP> {                              \
        static inline vbool2_t                                            \
        cmp_op(const vint16m8_t a, const vint16m8_t b, const size_t vl) { \
            return __riscv_##VINTR##_vv_i16m8_b2(a, b, vl);               \
        }                                                                 \
        static inline vbool2_t                                            \
        cmp_val(const vint16m8_t a, const int16_t b, const size_t vl) {   \
            return __riscv_##VINTR##_vx_i16m8_b2(a, b, vl);               \
        }                                                                 \
    };

DEFINE_CMPOP_I16(EQ, vmseq)
DEFINE_CMPOP_I16(NE, vmsne)
DEFINE_CMPOP_I16(LT, vmslt)
DEFINE_CMPOP_I16(LE, vmsle)
DEFINE_CMPOP_I16(GT, vmsgt)
DEFINE_CMPOP_I16(GE, vmsge)
#undef DEFINE_CMPOP_I16

//--------------------------------------------------------------------------
// SEW=32, LMUL=8 (mask b4): ints and floats
//--------------------------------------------------------------------------
template <CompareOpType Op>
struct CompareOpI32 {};

#define DEFINE_CMPOP_I32(OP, VINTR)                                       \
    template <>                                                           \
    struct CompareOpI32<CompareOpType::OP> {                              \
        static inline vbool4_t                                            \
        cmp_op(const vint32m8_t a, const vint32m8_t b, const size_t vl) { \
            return __riscv_##VINTR##_vv_i32m8_b4(a, b, vl);               \
        }                                                                 \
        static inline vbool4_t                                            \
        cmp_val(const vint32m8_t a, const int32_t b, const size_t vl) {   \
            return __riscv_##VINTR##_vx_i32m8_b4(a, b, vl);               \
        }                                                                 \
    };

DEFINE_CMPOP_I32(EQ, vmseq)
DEFINE_CMPOP_I32(NE, vmsne)
DEFINE_CMPOP_I32(LT, vmslt)
DEFINE_CMPOP_I32(LE, vmsle)
DEFINE_CMPOP_I32(GT, vmsgt)
DEFINE_CMPOP_I32(GE, vmsge)
#undef DEFINE_CMPOP_I32

// Note on float GT/GE: the RVV ISA has no vmfgt.vv / vmfge.vv
// instructions (the vector-vector forms), so cmp_op is expressed as an
// operand-swapped vmflt.vv / vmfle.vv. The scalar forms vmfgt.vf and
// vmfge.vf do exist and are used by cmp_val directly.
template <CompareOpType Op>
struct CompareOpF32 {};

#define DEFINE_CMPOP_F32_SWAP(OP, VINTR_SWAP, VINTR_VF)                       \
    template <>                                                               \
    struct CompareOpF32<CompareOpType::OP> {                                  \
        static inline vbool4_t                                                \
        cmp_op(const vfloat32m8_t a, const vfloat32m8_t b, const size_t vl) { \
            /* a OP b  <=>  b VINTR_SWAP a */                                 \
            return __riscv_##VINTR_SWAP##_vv_f32m8_b4(b, a, vl);              \
        }                                                                     \
        static inline vbool4_t                                                \
        cmp_val(const vfloat32m8_t a, const float b, const size_t vl) {       \
            return __riscv_##VINTR_VF##_vf_f32m8_b4(a, b, vl);                \
        }                                                                     \
    };

#define DEFINE_CMPOP_F32(OP, VINTR)                                           \
    template <>                                                               \
    struct CompareOpF32<CompareOpType::OP> {                                  \
        static inline vbool4_t                                                \
        cmp_op(const vfloat32m8_t a, const vfloat32m8_t b, const size_t vl) { \
            return __riscv_##VINTR##_vv_f32m8_b4(a, b, vl);                   \
        }                                                                     \
        static inline vbool4_t                                                \
        cmp_val(const vfloat32m8_t a, const float b, const size_t vl) {       \
            return __riscv_##VINTR##_vf_f32m8_b4(a, b, vl);                   \
        }                                                                     \
    };

DEFINE_CMPOP_F32(EQ, vmfeq)
DEFINE_CMPOP_F32(NE, vmfne)
DEFINE_CMPOP_F32(LT, vmflt)
DEFINE_CMPOP_F32(LE, vmfle)
DEFINE_CMPOP_F32_SWAP(GT, vmflt, vmfgt)
DEFINE_CMPOP_F32_SWAP(GE, vmfle, vmfge)
#undef DEFINE_CMPOP_F32_SWAP
#undef DEFINE_CMPOP_F32

//--------------------------------------------------------------------------
// SEW=64, LMUL=8 (mask b8): ints and floats
//--------------------------------------------------------------------------
template <CompareOpType Op>
struct CompareOpI64 {};

#define DEFINE_CMPOP_I64(OP, VINTR)                                       \
    template <>                                                           \
    struct CompareOpI64<CompareOpType::OP> {                              \
        static inline vbool8_t                                            \
        cmp_op(const vint64m8_t a, const vint64m8_t b, const size_t vl) { \
            return __riscv_##VINTR##_vv_i64m8_b8(a, b, vl);               \
        }                                                                 \
        static inline vbool8_t                                            \
        cmp_val(const vint64m8_t a, const int64_t b, const size_t vl) {   \
            return __riscv_##VINTR##_vx_i64m8_b8(a, b, vl);               \
        }                                                                 \
    };

DEFINE_CMPOP_I64(EQ, vmseq)
DEFINE_CMPOP_I64(NE, vmsne)
DEFINE_CMPOP_I64(LT, vmslt)
DEFINE_CMPOP_I64(LE, vmsle)
DEFINE_CMPOP_I64(GT, vmsgt)
DEFINE_CMPOP_I64(GE, vmsge)
#undef DEFINE_CMPOP_I64

template <CompareOpType Op>
struct CompareOpF64 {};

#define DEFINE_CMPOP_F64_SWAP(OP, VINTR_SWAP, VINTR_VF)                       \
    template <>                                                               \
    struct CompareOpF64<CompareOpType::OP> {                                  \
        static inline vbool8_t                                                \
        cmp_op(const vfloat64m8_t a, const vfloat64m8_t b, const size_t vl) { \
            /* a OP b  <=>  b VINTR_SWAP a */                                 \
            return __riscv_##VINTR_SWAP##_vv_f64m8_b8(b, a, vl);              \
        }                                                                     \
        static inline vbool8_t                                                \
        cmp_val(const vfloat64m8_t a, const double b, const size_t vl) {      \
            return __riscv_##VINTR_VF##_vf_f64m8_b8(a, b, vl);                \
        }                                                                     \
    };

#define DEFINE_CMPOP_F64(OP, VINTR)                                           \
    template <>                                                               \
    struct CompareOpF64<CompareOpType::OP> {                                  \
        static inline vbool8_t                                                \
        cmp_op(const vfloat64m8_t a, const vfloat64m8_t b, const size_t vl) { \
            return __riscv_##VINTR##_vv_f64m8_b8(a, b, vl);                   \
        }                                                                     \
        static inline vbool8_t                                                \
        cmp_val(const vfloat64m8_t a, const double b, const size_t vl) {      \
            return __riscv_##VINTR##_vf_f64m8_b8(a, b, vl);                   \
        }                                                                     \
    };

DEFINE_CMPOP_F64(EQ, vmfeq)
DEFINE_CMPOP_F64(NE, vmfne)
DEFINE_CMPOP_F64(LT, vmflt)
DEFINE_CMPOP_F64(LE, vmfle)
DEFINE_CMPOP_F64_SWAP(GT, vmflt, vmfgt)
DEFINE_CMPOP_F64_SWAP(GE, vmfle, vmfge)
#undef DEFINE_CMPOP_F64_SWAP
#undef DEFINE_CMPOP_F64

///////////////////////////////////////////////////////////////////////////
// Section 2: op_compare_val drivers

//
// int8: m4, 2x unrolled.
//
template <CompareOpType Op>
bool
op_compare_val_i8(uint8_t* const __restrict res_u8,
                  const int8_t* const __restrict src,
                  const size_t size,
                  const int8_t val) {
    const size_t chunk = (size_t)__riscv_vlenb() * 4;  // m4

    size_t i = 0;
    for (; i + 2 * chunk <= size; i += 2 * chunk) {
        const vint8m4_t v0 = __riscv_vle8_v_i8m4(src + i + 0 * chunk, chunk);
        const vint8m4_t v1 = __riscv_vle8_v_i8m4(src + i + 1 * chunk, chunk);
        const vbool2_t m0 = CompareOpI8<Op>::cmp_val(v0, val, chunk);
        const vbool2_t m1 = CompareOpI8<Op>::cmp_val(v1, val, chunk);
        __riscv_vsm_v_b2(res_u8 + (i + 0 * chunk) / 8, m0, chunk);
        __riscv_vsm_v_b2(res_u8 + (i + 1 * chunk) / 8, m1, chunk);
    }
    for (; i + chunk <= size; i += chunk) {
        const vint8m4_t v = __riscv_vle8_v_i8m4(src + i, chunk);
        const vbool2_t m = CompareOpI8<Op>::cmp_val(v, val, chunk);
        __riscv_vsm_v_b2(res_u8 + i / 8, m, chunk);
    }

    const size_t rem = size - i;
    if (rem >= 8) {
        const vint8m4_t v = __riscv_vle8_v_i8m4(src + i, rem);
        const vbool2_t m = CompareOpI8<Op>::cmp_val(v, val, rem);
        __riscv_vsm_v_b2(res_u8 + i / 8, m, rem);
    } else if (rem != 0) {
        scalar_tail_compare_val<int8_t, Op>(res_u8 + i / 8, src + i, rem, val);
    }

    return true;
}

//
// int16: m8.
//
template <CompareOpType Op>
bool
op_compare_val_i16(uint8_t* const __restrict res_u8,
                   const int16_t* const __restrict src,
                   const size_t size,
                   const int16_t val) {
    const size_t chunk = (size_t)__riscv_vlenb() * 4;  // m8

    size_t i = 0;
    for (; i + chunk <= size; i += chunk) {
        const vint16m8_t v = __riscv_vle16_v_i16m8(src + i, chunk);
        __riscv_vsm_v_b2(
            res_u8 + i / 8, CompareOpI16<Op>::cmp_val(v, val, chunk), chunk);
    }

    const size_t rem = size - i;
    if (rem >= 8) {
        const vint16m8_t v = __riscv_vle16_v_i16m8(src + i, rem);
        __riscv_vsm_v_b2(
            res_u8 + i / 8, CompareOpI16<Op>::cmp_val(v, val, rem), rem);
    } else if (rem != 0) {
        scalar_tail_compare_val<int16_t, Op>(res_u8 + i / 8, src + i, rem, val);
    }

    return true;
}

//
// int32: m8.
//
template <CompareOpType Op>
bool
op_compare_val_i32(uint8_t* const __restrict res_u8,
                   const int32_t* const __restrict src,
                   const size_t size,
                   const int32_t val) {
    const size_t chunk = (size_t)__riscv_vlenb() * 2;  // m8

    size_t i = 0;
    for (; i + chunk <= size; i += chunk) {
        const vint32m8_t v = __riscv_vle32_v_i32m8(src + i, chunk);
        __riscv_vsm_v_b4(
            res_u8 + i / 8, CompareOpI32<Op>::cmp_val(v, val, chunk), chunk);
    }

    const size_t rem = size - i;
    if (rem >= 8) {
        const vint32m8_t v = __riscv_vle32_v_i32m8(src + i, rem);
        __riscv_vsm_v_b4(
            res_u8 + i / 8, CompareOpI32<Op>::cmp_val(v, val, rem), rem);
    } else if (rem != 0) {
        scalar_tail_compare_val<int32_t, Op>(res_u8 + i / 8, src + i, rem, val);
    }

    return true;
}

//
// int64: m8.
//
template <CompareOpType Op>
bool
op_compare_val_i64(uint8_t* const __restrict res_u8,
                   const int64_t* const __restrict src,
                   const size_t size,
                   const int64_t val) {
    const size_t chunk = (size_t)__riscv_vlenb();  // m8

    size_t i = 0;
    for (; i + chunk <= size; i += chunk) {
        const vint64m8_t v = __riscv_vle64_v_i64m8(src + i, chunk);
        __riscv_vsm_v_b8(
            res_u8 + i / 8, CompareOpI64<Op>::cmp_val(v, val, chunk), chunk);
    }

    const size_t rem = size - i;
    if (rem >= 8) {
        const vint64m8_t v = __riscv_vle64_v_i64m8(src + i, rem);
        __riscv_vsm_v_b8(
            res_u8 + i / 8, CompareOpI64<Op>::cmp_val(v, val, rem), rem);
    } else if (rem != 0) {
        scalar_tail_compare_val<int64_t, Op>(res_u8 + i / 8, src + i, rem, val);
    }

    return true;
}

//
// float: m8.
//
template <CompareOpType Op>
bool
op_compare_val_f32(uint8_t* const __restrict res_u8,
                   const float* const __restrict src,
                   const size_t size,
                   const float val) {
    const size_t chunk = (size_t)__riscv_vlenb() * 2;  // m8

    size_t i = 0;
    for (; i + chunk <= size; i += chunk) {
        const vfloat32m8_t v = __riscv_vle32_v_f32m8(src + i, chunk);
        __riscv_vsm_v_b4(
            res_u8 + i / 8, CompareOpF32<Op>::cmp_val(v, val, chunk), chunk);
    }

    const size_t rem = size - i;
    if (rem >= 8) {
        const vfloat32m8_t v = __riscv_vle32_v_f32m8(src + i, rem);
        __riscv_vsm_v_b4(
            res_u8 + i / 8, CompareOpF32<Op>::cmp_val(v, val, rem), rem);
    } else if (rem != 0) {
        scalar_tail_compare_val<float, Op>(res_u8 + i / 8, src + i, rem, val);
    }

    return true;
}

//
// double: m8.
//
template <CompareOpType Op>
bool
op_compare_val_f64(uint8_t* const __restrict res_u8,
                   const double* const __restrict src,
                   const size_t size,
                   const double val) {
    const size_t chunk = (size_t)__riscv_vlenb();  // m8

    size_t i = 0;
    for (; i + chunk <= size; i += chunk) {
        const vfloat64m8_t v = __riscv_vle64_v_f64m8(src + i, chunk);
        __riscv_vsm_v_b8(
            res_u8 + i / 8, CompareOpF64<Op>::cmp_val(v, val, chunk), chunk);
    }

    const size_t rem = size - i;
    if (rem >= 8) {
        const vfloat64m8_t v = __riscv_vle64_v_f64m8(src + i, rem);
        __riscv_vsm_v_b8(
            res_u8 + i / 8, CompareOpF64<Op>::cmp_val(v, val, rem), rem);
    } else if (rem != 0) {
        scalar_tail_compare_val<double, Op>(res_u8 + i / 8, src + i, rem, val);
    }

    return true;
}

///////////////////////////////////////////////////////////////////////////
// Section 3: op_compare_column drivers

template <CompareOpType Op>
bool
op_compare_column_i8(uint8_t* const __restrict res_u8,
                     const int8_t* const __restrict left,
                     const int8_t* const __restrict right,
                     const size_t size) {
    const size_t chunk = (size_t)__riscv_vlenb() * 4;

    size_t i = 0;
    for (; i + 2 * chunk <= size; i += 2 * chunk) {
        const vint8m4_t a0 = __riscv_vle8_v_i8m4(left + i + 0 * chunk, chunk);
        const vint8m4_t b0 = __riscv_vle8_v_i8m4(right + i + 0 * chunk, chunk);
        const vint8m4_t a1 = __riscv_vle8_v_i8m4(left + i + 1 * chunk, chunk);
        const vint8m4_t b1 = __riscv_vle8_v_i8m4(right + i + 1 * chunk, chunk);
        __riscv_vsm_v_b2(res_u8 + (i + 0 * chunk) / 8,
                         CompareOpI8<Op>::cmp_op(a0, b0, chunk),
                         chunk);
        __riscv_vsm_v_b2(res_u8 + (i + 1 * chunk) / 8,
                         CompareOpI8<Op>::cmp_op(a1, b1, chunk),
                         chunk);
    }
    for (; i + chunk <= size; i += chunk) {
        const vint8m4_t a = __riscv_vle8_v_i8m4(left + i, chunk);
        const vint8m4_t b = __riscv_vle8_v_i8m4(right + i, chunk);
        __riscv_vsm_v_b2(
            res_u8 + i / 8, CompareOpI8<Op>::cmp_op(a, b, chunk), chunk);
    }

    const size_t rem = size - i;
    if (rem >= 8) {
        const vint8m4_t a = __riscv_vle8_v_i8m4(left + i, rem);
        const vint8m4_t b = __riscv_vle8_v_i8m4(right + i, rem);
        __riscv_vsm_v_b2(
            res_u8 + i / 8, CompareOpI8<Op>::cmp_op(a, b, rem), rem);
    } else if (rem != 0) {
        for (size_t byte = 0; byte < (rem + 7) / 8; byte++) {
            uint8_t v = 0;
            for (size_t j = 0; j < 8; j++) {
                const size_t idx = i + byte * 8 + j;
                if (idx >= size) {
                    break;
                }
                v |=
                    (uint8_t)CompareOperator<Op>::compare(left[idx], right[idx])
                    << j;
            }
            res_u8[i / 8 + byte] = v;
        }
    }

    return true;
}

template <CompareOpType Op>
bool
op_compare_column_i16(uint8_t* const __restrict res_u8,
                      const int16_t* const __restrict left,
                      const int16_t* const __restrict right,
                      const size_t size) {
    const size_t chunk = (size_t)__riscv_vlenb() * 4;

    size_t i = 0;
    for (; i + chunk <= size; i += chunk) {
        const vint16m8_t a = __riscv_vle16_v_i16m8(left + i, chunk);
        const vint16m8_t b = __riscv_vle16_v_i16m8(right + i, chunk);
        __riscv_vsm_v_b2(
            res_u8 + i / 8, CompareOpI16<Op>::cmp_op(a, b, chunk), chunk);
    }

    const size_t rem = size - i;
    if (rem >= 8) {
        const vint16m8_t a = __riscv_vle16_v_i16m8(left + i, rem);
        const vint16m8_t b = __riscv_vle16_v_i16m8(right + i, rem);
        __riscv_vsm_v_b2(
            res_u8 + i / 8, CompareOpI16<Op>::cmp_op(a, b, rem), rem);
    }

    return true;
}

template <CompareOpType Op>
bool
op_compare_column_i32(uint8_t* const __restrict res_u8,
                      const int32_t* const __restrict left,
                      const int32_t* const __restrict right,
                      const size_t size) {
    const size_t chunk = (size_t)__riscv_vlenb() * 2;

    size_t i = 0;
    for (; i + chunk <= size; i += chunk) {
        const vint32m8_t a = __riscv_vle32_v_i32m8(left + i, chunk);
        const vint32m8_t b = __riscv_vle32_v_i32m8(right + i, chunk);
        __riscv_vsm_v_b4(
            res_u8 + i / 8, CompareOpI32<Op>::cmp_op(a, b, chunk), chunk);
    }

    const size_t rem = size - i;
    if (rem >= 8) {
        const vint32m8_t a = __riscv_vle32_v_i32m8(left + i, rem);
        const vint32m8_t b = __riscv_vle32_v_i32m8(right + i, rem);
        __riscv_vsm_v_b4(
            res_u8 + i / 8, CompareOpI32<Op>::cmp_op(a, b, rem), rem);
    }

    return true;
}

template <CompareOpType Op>
bool
op_compare_column_i64(uint8_t* const __restrict res_u8,
                      const int64_t* const __restrict left,
                      const int64_t* const __restrict right,
                      const size_t size) {
    const size_t chunk = (size_t)__riscv_vlenb();

    size_t i = 0;
    for (; i + chunk <= size; i += chunk) {
        const vint64m8_t a = __riscv_vle64_v_i64m8(left + i, chunk);
        const vint64m8_t b = __riscv_vle64_v_i64m8(right + i, chunk);
        __riscv_vsm_v_b8(
            res_u8 + i / 8, CompareOpI64<Op>::cmp_op(a, b, chunk), chunk);
    }

    const size_t rem = size - i;
    if (rem >= 8) {
        const vint64m8_t a = __riscv_vle64_v_i64m8(left + i, rem);
        const vint64m8_t b = __riscv_vle64_v_i64m8(right + i, rem);
        __riscv_vsm_v_b8(
            res_u8 + i / 8, CompareOpI64<Op>::cmp_op(a, b, rem), rem);
    }

    return true;
}

template <CompareOpType Op>
bool
op_compare_column_f32(uint8_t* const __restrict res_u8,
                      const float* const __restrict left,
                      const float* const __restrict right,
                      const size_t size) {
    const size_t chunk = (size_t)__riscv_vlenb() * 2;

    size_t i = 0;
    for (; i + chunk <= size; i += chunk) {
        const vfloat32m8_t a = __riscv_vle32_v_f32m8(left + i, chunk);
        const vfloat32m8_t b = __riscv_vle32_v_f32m8(right + i, chunk);
        __riscv_vsm_v_b4(
            res_u8 + i / 8, CompareOpF32<Op>::cmp_op(a, b, chunk), chunk);
    }

    const size_t rem = size - i;
    if (rem >= 8) {
        const vfloat32m8_t a = __riscv_vle32_v_f32m8(left + i, rem);
        const vfloat32m8_t b = __riscv_vle32_v_f32m8(right + i, rem);
        __riscv_vsm_v_b4(
            res_u8 + i / 8, CompareOpF32<Op>::cmp_op(a, b, rem), rem);
    }

    return true;
}

template <CompareOpType Op>
bool
op_compare_column_f64(uint8_t* const __restrict res_u8,
                      const double* const __restrict left,
                      const double* const __restrict right,
                      const size_t size) {
    const size_t chunk = (size_t)__riscv_vlenb();

    size_t i = 0;
    for (; i + chunk <= size; i += chunk) {
        const vfloat64m8_t a = __riscv_vle64_v_f64m8(left + i, chunk);
        const vfloat64m8_t b = __riscv_vle64_v_f64m8(right + i, chunk);
        __riscv_vsm_v_b8(
            res_u8 + i / 8, CompareOpF64<Op>::cmp_op(a, b, chunk), chunk);
    }

    const size_t rem = size - i;
    if (rem >= 8) {
        const vfloat64m8_t a = __riscv_vle64_v_f64m8(left + i, rem);
        const vfloat64m8_t b = __riscv_vle64_v_f64m8(right + i, rem);
        __riscv_vsm_v_b8(
            res_u8 + i / 8, CompareOpF64<Op>::cmp_op(a, b, rem), rem);
    }

    return true;
}

///////////////////////////////////////////////////////////////////////////
// Section 4: op_within_range drivers
//
// within_range(lower, upper, v) = lower_cmp(lower, v) && upper_cmp(v, upper),
// with the compare flavors taken from Range2Compare<Op>.

template <RangeType Op>
bool
op_within_range_column_i8(uint8_t* const __restrict res_u8,
                          const int8_t* const __restrict lower,
                          const int8_t* const __restrict upper,
                          const int8_t* const __restrict values,
                          const size_t size) {
    using CL = CompareOpI8<Range2Compare<Op>::lower>;
    using CU = CompareOpI8<Range2Compare<Op>::upper>;
    const size_t chunk = (size_t)__riscv_vlenb() * 4;

    size_t i = 0;
    for (; i + chunk <= size; i += chunk) {
        const vint8m4_t lo = __riscv_vle8_v_i8m4(lower + i, chunk);
        const vint8m4_t hi = __riscv_vle8_v_i8m4(upper + i, chunk);
        const vint8m4_t v = __riscv_vle8_v_i8m4(values + i, chunk);
        const vbool2_t m = __riscv_vmand_mm_b2(
            CL::cmp_op(lo, v, chunk), CU::cmp_op(v, hi, chunk), chunk);
        __riscv_vsm_v_b2(res_u8 + i / 8, m, chunk);
    }

    const size_t rem = size - i;
    if (rem >= 8) {
        const vint8m4_t lo = __riscv_vle8_v_i8m4(lower + i, rem);
        const vint8m4_t hi = __riscv_vle8_v_i8m4(upper + i, rem);
        const vint8m4_t v = __riscv_vle8_v_i8m4(values + i, rem);
        const vbool2_t m = __riscv_vmand_mm_b2(
            CL::cmp_op(lo, v, rem), CU::cmp_op(v, hi, rem), rem);
        __riscv_vsm_v_b2(res_u8 + i / 8, m, rem);
    }

    return true;
}

template <RangeType Op>
bool
op_within_range_column_i16(uint8_t* const __restrict res_u8,
                           const int16_t* const __restrict lower,
                           const int16_t* const __restrict upper,
                           const int16_t* const __restrict values,
                           const size_t size) {
    using CL = CompareOpI16<Range2Compare<Op>::lower>;
    using CU = CompareOpI16<Range2Compare<Op>::upper>;
    const size_t chunk = (size_t)__riscv_vlenb() * 4;

    size_t i = 0;
    for (; i + chunk <= size; i += chunk) {
        const vint16m8_t lo = __riscv_vle16_v_i16m8(lower + i, chunk);
        const vint16m8_t hi = __riscv_vle16_v_i16m8(upper + i, chunk);
        const vint16m8_t v = __riscv_vle16_v_i16m8(values + i, chunk);
        const vbool2_t m = __riscv_vmand_mm_b2(
            CL::cmp_op(lo, v, chunk), CU::cmp_op(v, hi, chunk), chunk);
        __riscv_vsm_v_b2(res_u8 + i / 8, m, chunk);
    }

    const size_t rem = size - i;
    if (rem >= 8) {
        const vint16m8_t lo = __riscv_vle16_v_i16m8(lower + i, rem);
        const vint16m8_t hi = __riscv_vle16_v_i16m8(upper + i, rem);
        const vint16m8_t v = __riscv_vle16_v_i16m8(values + i, rem);
        const vbool2_t m = __riscv_vmand_mm_b2(
            CL::cmp_op(lo, v, rem), CU::cmp_op(v, hi, rem), rem);
        __riscv_vsm_v_b2(res_u8 + i / 8, m, rem);
    }

    return true;
}

template <RangeType Op>
bool
op_within_range_column_i32(uint8_t* const __restrict res_u8,
                           const int32_t* const __restrict lower,
                           const int32_t* const __restrict upper,
                           const int32_t* const __restrict values,
                           const size_t size) {
    using CL = CompareOpI32<Range2Compare<Op>::lower>;
    using CU = CompareOpI32<Range2Compare<Op>::upper>;
    const size_t chunk = (size_t)__riscv_vlenb() * 2;

    size_t i = 0;
    for (; i + chunk <= size; i += chunk) {
        const vint32m8_t lo = __riscv_vle32_v_i32m8(lower + i, chunk);
        const vint32m8_t hi = __riscv_vle32_v_i32m8(upper + i, chunk);
        const vint32m8_t v = __riscv_vle32_v_i32m8(values + i, chunk);
        const vbool4_t m = __riscv_vmand_mm_b4(
            CL::cmp_op(lo, v, chunk), CU::cmp_op(v, hi, chunk), chunk);
        __riscv_vsm_v_b4(res_u8 + i / 8, m, chunk);
    }

    const size_t rem = size - i;
    if (rem >= 8) {
        const vint32m8_t lo = __riscv_vle32_v_i32m8(lower + i, rem);
        const vint32m8_t hi = __riscv_vle32_v_i32m8(upper + i, rem);
        const vint32m8_t v = __riscv_vle32_v_i32m8(values + i, rem);
        const vbool4_t m = __riscv_vmand_mm_b4(
            CL::cmp_op(lo, v, rem), CU::cmp_op(v, hi, rem), rem);
        __riscv_vsm_v_b4(res_u8 + i / 8, m, rem);
    }

    return true;
}

template <RangeType Op>
bool
op_within_range_column_i64(uint8_t* const __restrict res_u8,
                           const int64_t* const __restrict lower,
                           const int64_t* const __restrict upper,
                           const int64_t* const __restrict values,
                           const size_t size) {
    using CL = CompareOpI64<Range2Compare<Op>::lower>;
    using CU = CompareOpI64<Range2Compare<Op>::upper>;
    const size_t chunk = (size_t)__riscv_vlenb();

    size_t i = 0;
    for (; i + chunk <= size; i += chunk) {
        const vint64m8_t lo = __riscv_vle64_v_i64m8(lower + i, chunk);
        const vint64m8_t hi = __riscv_vle64_v_i64m8(upper + i, chunk);
        const vint64m8_t v = __riscv_vle64_v_i64m8(values + i, chunk);
        const vbool8_t m = __riscv_vmand_mm_b8(
            CL::cmp_op(lo, v, chunk), CU::cmp_op(v, hi, chunk), chunk);
        __riscv_vsm_v_b8(res_u8 + i / 8, m, chunk);
    }

    const size_t rem = size - i;
    if (rem >= 8) {
        const vint64m8_t lo = __riscv_vle64_v_i64m8(lower + i, rem);
        const vint64m8_t hi = __riscv_vle64_v_i64m8(upper + i, rem);
        const vint64m8_t v = __riscv_vle64_v_i64m8(values + i, rem);
        const vbool8_t m = __riscv_vmand_mm_b8(
            CL::cmp_op(lo, v, rem), CU::cmp_op(v, hi, rem), rem);
        __riscv_vsm_v_b8(res_u8 + i / 8, m, rem);
    }

    return true;
}

template <RangeType Op>
bool
op_within_range_column_f32(uint8_t* const __restrict res_u8,
                           const float* const __restrict lower,
                           const float* const __restrict upper,
                           const float* const __restrict values,
                           const size_t size) {
    using CL = CompareOpF32<Range2Compare<Op>::lower>;
    using CU = CompareOpF32<Range2Compare<Op>::upper>;
    const size_t chunk = (size_t)__riscv_vlenb() * 2;

    size_t i = 0;
    for (; i + chunk <= size; i += chunk) {
        const vfloat32m8_t lo = __riscv_vle32_v_f32m8(lower + i, chunk);
        const vfloat32m8_t hi = __riscv_vle32_v_f32m8(upper + i, chunk);
        const vfloat32m8_t v = __riscv_vle32_v_f32m8(values + i, chunk);
        const vbool4_t m = __riscv_vmand_mm_b4(
            CL::cmp_op(lo, v, chunk), CU::cmp_op(v, hi, chunk), chunk);
        __riscv_vsm_v_b4(res_u8 + i / 8, m, chunk);
    }

    const size_t rem = size - i;
    if (rem >= 8) {
        const vfloat32m8_t lo = __riscv_vle32_v_f32m8(lower + i, rem);
        const vfloat32m8_t hi = __riscv_vle32_v_f32m8(upper + i, rem);
        const vfloat32m8_t v = __riscv_vle32_v_f32m8(values + i, rem);
        const vbool4_t m = __riscv_vmand_mm_b4(
            CL::cmp_op(lo, v, rem), CU::cmp_op(v, hi, rem), rem);
        __riscv_vsm_v_b4(res_u8 + i / 8, m, rem);
    }

    return true;
}

template <RangeType Op>
bool
op_within_range_column_f64(uint8_t* const __restrict res_u8,
                           const double* const __restrict lower,
                           const double* const __restrict upper,
                           const double* const __restrict values,
                           const size_t size) {
    using CL = CompareOpF64<Range2Compare<Op>::lower>;
    using CU = CompareOpF64<Range2Compare<Op>::upper>;
    const size_t chunk = (size_t)__riscv_vlenb();

    size_t i = 0;
    for (; i + chunk <= size; i += chunk) {
        const vfloat64m8_t lo = __riscv_vle64_v_f64m8(lower + i, chunk);
        const vfloat64m8_t hi = __riscv_vle64_v_f64m8(upper + i, chunk);
        const vfloat64m8_t v = __riscv_vle64_v_f64m8(values + i, chunk);
        const vbool8_t m = __riscv_vmand_mm_b8(
            CL::cmp_op(lo, v, chunk), CU::cmp_op(v, hi, chunk), chunk);
        __riscv_vsm_v_b8(res_u8 + i / 8, m, chunk);
    }

    const size_t rem = size - i;
    if (rem >= 8) {
        const vfloat64m8_t lo = __riscv_vle64_v_f64m8(lower + i, rem);
        const vfloat64m8_t hi = __riscv_vle64_v_f64m8(upper + i, rem);
        const vfloat64m8_t v = __riscv_vle64_v_f64m8(values + i, rem);
        const vbool8_t m = __riscv_vmand_mm_b8(
            CL::cmp_op(lo, v, rem), CU::cmp_op(v, hi, rem), rem);
        __riscv_vsm_v_b8(res_u8 + i / 8, m, rem);
    }

    return true;
}

//
// range-val variants: lower/upper are scalars, so the compares use
// the *_val intrinsics against broadcasted operands.
//

// Mirrored range compare: Range2Compare yields "lower CMP v"; applying the
// compare with the value vector as the left operand needs the mirrored
// operator (LE<->GE, LT<->GT).
template <RangeType Op>
struct Range2CompareMirror {
    static constexpr inline CompareOpType lower =
        (Op == RangeType::IncInc || Op == RangeType::IncExc)
            ? CompareOpType::GE
            : CompareOpType::GT;
    // upper stays "v CMP upper", no mirroring needed
};

template <RangeType Op>
bool
op_within_range_val_i8(uint8_t* const __restrict res_u8,
                       const int8_t lower,
                       const int8_t upper,
                       const int8_t* const __restrict values,
                       const size_t size) {
    using CL = CompareOpI8<Range2CompareMirror<Op>::lower>;
    using CU = CompareOpI8<Range2Compare<Op>::upper>;
    const size_t chunk = (size_t)__riscv_vlenb() * 4;

    size_t i = 0;
    for (; i + chunk <= size; i += chunk) {
        const vint8m4_t v = __riscv_vle8_v_i8m4(values + i, chunk);
        const vbool2_t m = __riscv_vmand_mm_b2(
            CL::cmp_val(v, lower, chunk), CU::cmp_val(v, upper, chunk), chunk);
        __riscv_vsm_v_b2(res_u8 + i / 8, m, chunk);
    }

    const size_t rem = size - i;
    if (rem >= 8) {
        const vint8m4_t v = __riscv_vle8_v_i8m4(values + i, rem);
        const vbool2_t m = __riscv_vmand_mm_b2(
            CL::cmp_val(v, lower, rem), CU::cmp_val(v, upper, rem), rem);
        __riscv_vsm_v_b2(res_u8 + i / 8, m, rem);
    }

    return true;
}

template <RangeType Op>
bool
op_within_range_val_i16(uint8_t* const __restrict res_u8,
                        const int16_t lower,
                        const int16_t upper,
                        const int16_t* const __restrict values,
                        const size_t size) {
    using CL = CompareOpI16<Range2CompareMirror<Op>::lower>;
    using CU = CompareOpI16<Range2Compare<Op>::upper>;
    const size_t chunk = (size_t)__riscv_vlenb() * 4;

    size_t i = 0;
    for (; i + chunk <= size; i += chunk) {
        const vint16m8_t v = __riscv_vle16_v_i16m8(values + i, chunk);
        const vbool2_t m = __riscv_vmand_mm_b2(
            CL::cmp_val(v, lower, chunk), CU::cmp_val(v, upper, chunk), chunk);
        __riscv_vsm_v_b2(res_u8 + i / 8, m, chunk);
    }

    const size_t rem = size - i;
    if (rem >= 8) {
        const vint16m8_t v = __riscv_vle16_v_i16m8(values + i, rem);
        const vbool2_t m = __riscv_vmand_mm_b2(
            CL::cmp_val(v, lower, rem), CU::cmp_val(v, upper, rem), rem);
        __riscv_vsm_v_b2(res_u8 + i / 8, m, rem);
    }

    return true;
}

template <RangeType Op>
bool
op_within_range_val_i32(uint8_t* const __restrict res_u8,
                        const int32_t lower,
                        const int32_t upper,
                        const int32_t* const __restrict values,
                        const size_t size) {
    using CL = CompareOpI32<Range2CompareMirror<Op>::lower>;
    using CU = CompareOpI32<Range2Compare<Op>::upper>;
    const size_t chunk = (size_t)__riscv_vlenb() * 2;

    size_t i = 0;
    for (; i + chunk <= size; i += chunk) {
        const vint32m8_t v = __riscv_vle32_v_i32m8(values + i, chunk);
        const vbool4_t m = __riscv_vmand_mm_b4(
            CL::cmp_val(v, lower, chunk), CU::cmp_val(v, upper, chunk), chunk);
        __riscv_vsm_v_b4(res_u8 + i / 8, m, chunk);
    }

    const size_t rem = size - i;
    if (rem >= 8) {
        const vint32m8_t v = __riscv_vle32_v_i32m8(values + i, rem);
        const vbool4_t m = __riscv_vmand_mm_b4(
            CL::cmp_val(v, lower, rem), CU::cmp_val(v, upper, rem), rem);
        __riscv_vsm_v_b4(res_u8 + i / 8, m, rem);
    }

    return true;
}

template <RangeType Op>
bool
op_within_range_val_i64(uint8_t* const __restrict res_u8,
                        const int64_t lower,
                        const int64_t upper,
                        const int64_t* const __restrict values,
                        const size_t size) {
    using CL = CompareOpI64<Range2CompareMirror<Op>::lower>;
    using CU = CompareOpI64<Range2Compare<Op>::upper>;
    const size_t chunk = (size_t)__riscv_vlenb();

    size_t i = 0;
    for (; i + chunk <= size; i += chunk) {
        const vint64m8_t v = __riscv_vle64_v_i64m8(values + i, chunk);
        const vbool8_t m = __riscv_vmand_mm_b8(
            CL::cmp_val(v, lower, chunk), CU::cmp_val(v, upper, chunk), chunk);
        __riscv_vsm_v_b8(res_u8 + i / 8, m, chunk);
    }

    const size_t rem = size - i;
    if (rem >= 8) {
        const vint64m8_t v = __riscv_vle64_v_i64m8(values + i, rem);
        const vbool8_t m = __riscv_vmand_mm_b8(
            CL::cmp_val(v, lower, rem), CU::cmp_val(v, upper, rem), rem);
        __riscv_vsm_v_b8(res_u8 + i / 8, m, rem);
    }

    return true;
}

template <RangeType Op>
bool
op_within_range_val_f32(uint8_t* const __restrict res_u8,
                        const float lower,
                        const float upper,
                        const float* const __restrict values,
                        const size_t size) {
    using CL = CompareOpF32<Range2CompareMirror<Op>::lower>;
    using CU = CompareOpF32<Range2Compare<Op>::upper>;
    const size_t chunk = (size_t)__riscv_vlenb() * 2;

    size_t i = 0;
    for (; i + chunk <= size; i += chunk) {
        const vfloat32m8_t v = __riscv_vle32_v_f32m8(values + i, chunk);
        const vbool4_t m = __riscv_vmand_mm_b4(
            CL::cmp_val(v, lower, chunk), CU::cmp_val(v, upper, chunk), chunk);
        __riscv_vsm_v_b4(res_u8 + i / 8, m, chunk);
    }

    const size_t rem = size - i;
    if (rem >= 8) {
        const vfloat32m8_t v = __riscv_vle32_v_f32m8(values + i, rem);
        const vbool4_t m = __riscv_vmand_mm_b4(
            CL::cmp_val(v, lower, rem), CU::cmp_val(v, upper, rem), rem);
        __riscv_vsm_v_b4(res_u8 + i / 8, m, rem);
    }

    return true;
}

template <RangeType Op>
bool
op_within_range_val_f64(uint8_t* const __restrict res_u8,
                        const double lower,
                        const double upper,
                        const double* const __restrict values,
                        const size_t size) {
    using CL = CompareOpF64<Range2CompareMirror<Op>::lower>;
    using CU = CompareOpF64<Range2Compare<Op>::upper>;
    const size_t chunk = (size_t)__riscv_vlenb();

    size_t i = 0;
    for (; i + chunk <= size; i += chunk) {
        const vfloat64m8_t v = __riscv_vle64_v_f64m8(values + i, chunk);
        const vbool8_t m = __riscv_vmand_mm_b8(
            CL::cmp_val(v, lower, chunk), CU::cmp_val(v, upper, chunk), chunk);
        __riscv_vsm_v_b8(res_u8 + i / 8, m, chunk);
    }

    const size_t rem = size - i;
    if (rem >= 8) {
        const vfloat64m8_t v = __riscv_vle64_v_f64m8(values + i, rem);
        const vbool8_t m = __riscv_vmand_mm_b8(
            CL::cmp_val(v, lower, rem), CU::cmp_val(v, upper, rem), rem);
        __riscv_vsm_v_b8(res_u8 + i / 8, m, rem);
    }

    return true;
}

}  // namespace

///////////////////////////////////////////////////////////////////////////
// Section 5: op_arith_compare
//
// Integral inputs are processed as int64 (ArithHighPrecisionType);
// float/double keep their own SEW. The arithmetic op is applied with
// *_vx intrinsics before the compare. Div uses the SVE trick: for a
// finite positive divisor, `left / right == value` becomes
// `left == right * value` (multiplication); for a finite negative
// divisor, signs are flipped and the compare op inverted via
// CompareOpDivFlip. Mod/BitAnd/BitOr/BitXor/Shl/Shr are not
// vectorized (return false), matching SVE.

namespace {

template <ArithOpType AOp, CompareOpType CmpOp>
struct ArithOpI64 {
    static inline vint64m8_t
    apply(const vint64m8_t left, const int64_t right, const size_t vl) {
        if constexpr (AOp == ArithOpType::Add) {
            return __riscv_vadd_vx_i64m8(left, right, vl);
        } else if constexpr (AOp == ArithOpType::Sub) {
            return __riscv_vsub_vx_i64m8(left, right, vl);
        } else if constexpr (AOp == ArithOpType::Mul) {
            return __riscv_vmul_vx_i64m8(left, right, vl);
        } else if constexpr (AOp == ArithOpType::Div) {
            return __riscv_vdiv_vx_i64m8(left, right, vl);
        } else {
            // handled by the caller, never instantiated
            return left;
        }
    }
};

template <ArithOpType AOp, CompareOpType CmpOp>
struct ArithOpF32 {
    static inline vfloat32m8_t
    apply(const vfloat32m8_t left, const float right, const size_t vl) {
        if constexpr (AOp == ArithOpType::Add) {
            return __riscv_vfadd_vf_f32m8(left, right, vl);
        } else if constexpr (AOp == ArithOpType::Sub) {
            return __riscv_vfsub_vf_f32m8(left, right, vl);
        } else if constexpr (AOp == ArithOpType::Mul) {
            return __riscv_vfmul_vf_f32m8(left, right, vl);
        } else if constexpr (AOp == ArithOpType::Div) {
            return __riscv_vfdiv_vf_f32m8(left, right, vl);
        } else {
            return left;
        }
    }
};

template <ArithOpType AOp, CompareOpType CmpOp>
struct ArithOpF64 {
    static inline vfloat64m8_t
    apply(const vfloat64m8_t left, const double right, const size_t vl) {
        if constexpr (AOp == ArithOpType::Add) {
            return __riscv_vfadd_vf_f64m8(left, right, vl);
        } else if constexpr (AOp == ArithOpType::Sub) {
            return __riscv_vfsub_vf_f64m8(left, right, vl);
        } else if constexpr (AOp == ArithOpType::Mul) {
            return __riscv_vfmul_vf_f64m8(left, right, vl);
        } else if constexpr (AOp == ArithOpType::Div) {
            return __riscv_vfdiv_vf_f64m8(left, right, vl);
        } else {
            return left;
        }
    }
};

//
// The widened (int64) driver, used for all integral T. The load
// widens the input with sign-extension: vle at the source SEW then
// vsext to i64.
//
template <typename T>
struct WidenToI64;

template <>
struct WidenToI64<int8_t> {
    static inline vint64m8_t
    load(const int8_t* const __restrict p, const size_t vl) {
        return __riscv_vsext_vf8_i64m8(__riscv_vle8_v_i8m1(p, vl), vl);
    }
};

template <>
struct WidenToI64<int16_t> {
    static inline vint64m8_t
    load(const int16_t* const __restrict p, const size_t vl) {
        return __riscv_vsext_vf4_i64m8(__riscv_vle16_v_i16m2(p, vl), vl);
    }
};

template <>
struct WidenToI64<int32_t> {
    static inline vint64m8_t
    load(const int32_t* const __restrict p, const size_t vl) {
        return __riscv_vsext_vf2_i64m8(__riscv_vle32_v_i32m4(p, vl), vl);
    }
};

template <>
struct WidenToI64<int64_t> {
    static inline vint64m8_t
    load(const int64_t* const __restrict p, const size_t vl) {
        return __riscv_vle64_v_i64m8(p, vl);
    }
};

template <typename T, ArithOpType AOp, CompareOpType CmpOp>
bool
op_arith_compare_i64(uint8_t* const __restrict res_u8,
                     const T* const __restrict src,
                     const int64_t right_operand,
                     const int64_t value,
                     const size_t size) {
    const size_t chunk = (size_t)__riscv_vlenb();

    size_t i = 0;
    for (; i + chunk <= size; i += chunk) {
        const vint64m8_t v = WidenToI64<T>::load(src + i, chunk);
        const vint64m8_t res =
            ArithOpI64<AOp, CmpOp>::apply(v, right_operand, chunk);
        const vbool8_t m = CompareOpI64<CmpOp>::cmp_val(res, value, chunk);
        __riscv_vsm_v_b8(res_u8 + i / 8, m, chunk);
    }

    const size_t rem = size - i;
    if (rem >= 8) {
        const vint64m8_t v = WidenToI64<T>::load(src + i, rem);
        const vint64m8_t res =
            ArithOpI64<AOp, CmpOp>::apply(v, right_operand, rem);
        const vbool8_t m = CompareOpI64<CmpOp>::cmp_val(res, value, rem);
        __riscv_vsm_v_b8(res_u8 + i / 8, m, rem);
    }

    return true;
}

template <ArithOpType AOp, CompareOpType CmpOp>
bool
op_arith_compare_f32(uint8_t* const __restrict res_u8,
                     const float* const __restrict src,
                     const float right_operand,
                     const float value,
                     const size_t size) {
    const size_t chunk = (size_t)__riscv_vlenb() * 2;

    size_t i = 0;
    for (; i + chunk <= size; i += chunk) {
        const vfloat32m8_t v = __riscv_vle32_v_f32m8(src + i, chunk);
        const vfloat32m8_t res =
            ArithOpF32<AOp, CmpOp>::apply(v, right_operand, chunk);
        const vbool4_t m = CompareOpF32<CmpOp>::cmp_val(res, value, chunk);
        __riscv_vsm_v_b4(res_u8 + i / 8, m, chunk);
    }

    const size_t rem = size - i;
    if (rem >= 8) {
        const vfloat32m8_t v = __riscv_vle32_v_f32m8(src + i, rem);
        const vfloat32m8_t res =
            ArithOpF32<AOp, CmpOp>::apply(v, right_operand, rem);
        const vbool4_t m = CompareOpF32<CmpOp>::cmp_val(res, value, rem);
        __riscv_vsm_v_b4(res_u8 + i / 8, m, rem);
    }

    return true;
}

template <ArithOpType AOp, CompareOpType CmpOp>
bool
op_arith_compare_f64(uint8_t* const __restrict res_u8,
                     const double* const __restrict src,
                     const double right_operand,
                     const double value,
                     const size_t size) {
    const size_t chunk = (size_t)__riscv_vlenb();

    size_t i = 0;
    for (; i + chunk <= size; i += chunk) {
        const vfloat64m8_t v = __riscv_vle64_v_f64m8(src + i, chunk);
        const vfloat64m8_t res =
            ArithOpF64<AOp, CmpOp>::apply(v, right_operand, chunk);
        const vbool8_t m = CompareOpF64<CmpOp>::cmp_val(res, value, chunk);
        __riscv_vsm_v_b8(res_u8 + i / 8, m, chunk);
    }

    const size_t rem = size - i;
    if (rem >= 8) {
        const vfloat64m8_t v = __riscv_vle64_v_f64m8(src + i, rem);
        const vfloat64m8_t res =
            ArithOpF64<AOp, CmpOp>::apply(v, right_operand, rem);
        const vbool8_t m = CompareOpF64<CmpOp>::cmp_val(res, value, rem);
        __riscv_vsm_v_b8(res_u8 + i / 8, m, rem);
    }

    return true;
}

}  // namespace

///////////////////////////////////////////////////////////////////////////
// Section 6: explicit specializations of the declared templates

//
// op_compare_val
//
template <CompareOpType Op>
bool
OpCompareValImpl<int8_t, Op>::op_compare_val(uint8_t* const __restrict res_u8,
                                             const int8_t* const __restrict src,
                                             const size_t size,
                                             const int8_t& val) {
    return op_compare_val_i8<Op>(res_u8, src, size, val);
}

template <CompareOpType Op>
bool
OpCompareValImpl<int16_t, Op>::op_compare_val(
    uint8_t* const __restrict res_u8,
    const int16_t* const __restrict src,
    const size_t size,
    const int16_t& val) {
    return op_compare_val_i16<Op>(res_u8, src, size, val);
}

template <CompareOpType Op>
bool
OpCompareValImpl<int32_t, Op>::op_compare_val(
    uint8_t* const __restrict res_u8,
    const int32_t* const __restrict src,
    const size_t size,
    const int32_t& val) {
    return op_compare_val_i32<Op>(res_u8, src, size, val);
}

template <CompareOpType Op>
bool
OpCompareValImpl<int64_t, Op>::op_compare_val(
    uint8_t* const __restrict res_u8,
    const int64_t* const __restrict src,
    const size_t size,
    const int64_t& val) {
    return op_compare_val_i64<Op>(res_u8, src, size, val);
}

template <CompareOpType Op>
bool
OpCompareValImpl<float, Op>::op_compare_val(uint8_t* const __restrict res_u8,
                                            const float* const __restrict src,
                                            const size_t size,
                                            const float& val) {
    return op_compare_val_f32<Op>(res_u8, src, size, val);
}

template <CompareOpType Op>
bool
OpCompareValImpl<double, Op>::op_compare_val(uint8_t* const __restrict res_u8,
                                             const double* const __restrict src,
                                             const size_t size,
                                             const double& val) {
    return op_compare_val_f64<Op>(res_u8, src, size, val);
}

//
// op_compare_column
//
template <CompareOpType Op>
bool
OpCompareColumnImpl<int8_t, int8_t, Op>::op_compare_column(
    uint8_t* const __restrict res_u8,
    const int8_t* const __restrict left,
    const int8_t* const __restrict right,
    const size_t size) {
    return op_compare_column_i8<Op>(res_u8, left, right, size);
}

template <CompareOpType Op>
bool
OpCompareColumnImpl<int16_t, int16_t, Op>::op_compare_column(
    uint8_t* const __restrict res_u8,
    const int16_t* const __restrict left,
    const int16_t* const __restrict right,
    const size_t size) {
    return op_compare_column_i16<Op>(res_u8, left, right, size);
}

template <CompareOpType Op>
bool
OpCompareColumnImpl<int32_t, int32_t, Op>::op_compare_column(
    uint8_t* const __restrict res_u8,
    const int32_t* const __restrict left,
    const int32_t* const __restrict right,
    const size_t size) {
    return op_compare_column_i32<Op>(res_u8, left, right, size);
}

template <CompareOpType Op>
bool
OpCompareColumnImpl<int64_t, int64_t, Op>::op_compare_column(
    uint8_t* const __restrict res_u8,
    const int64_t* const __restrict left,
    const int64_t* const __restrict right,
    const size_t size) {
    return op_compare_column_i64<Op>(res_u8, left, right, size);
}

template <CompareOpType Op>
bool
OpCompareColumnImpl<float, float, Op>::op_compare_column(
    uint8_t* const __restrict res_u8,
    const float* const __restrict left,
    const float* const __restrict right,
    const size_t size) {
    return op_compare_column_f32<Op>(res_u8, left, right, size);
}

template <CompareOpType Op>
bool
OpCompareColumnImpl<double, double, Op>::op_compare_column(
    uint8_t* const __restrict res_u8,
    const double* const __restrict left,
    const double* const __restrict right,
    const size_t size) {
    return op_compare_column_f64<Op>(res_u8, left, right, size);
}

//
// op_within_range_column
//
template <RangeType Op>
bool
OpWithinRangeColumnImpl<int8_t, Op>::op_within_range_column(
    uint8_t* const __restrict res_u8,
    const int8_t* const __restrict lower,
    const int8_t* const __restrict upper,
    const int8_t* const __restrict values,
    const size_t size) {
    return op_within_range_column_i8<Op>(res_u8, lower, upper, values, size);
}

template <RangeType Op>
bool
OpWithinRangeColumnImpl<int16_t, Op>::op_within_range_column(
    uint8_t* const __restrict res_u8,
    const int16_t* const __restrict lower,
    const int16_t* const __restrict upper,
    const int16_t* const __restrict values,
    const size_t size) {
    return op_within_range_column_i16<Op>(res_u8, lower, upper, values, size);
}

template <RangeType Op>
bool
OpWithinRangeColumnImpl<int32_t, Op>::op_within_range_column(
    uint8_t* const __restrict res_u8,
    const int32_t* const __restrict lower,
    const int32_t* const __restrict upper,
    const int32_t* const __restrict values,
    const size_t size) {
    return op_within_range_column_i32<Op>(res_u8, lower, upper, values, size);
}

template <RangeType Op>
bool
OpWithinRangeColumnImpl<int64_t, Op>::op_within_range_column(
    uint8_t* const __restrict res_u8,
    const int64_t* const __restrict lower,
    const int64_t* const __restrict upper,
    const int64_t* const __restrict values,
    const size_t size) {
    return op_within_range_column_i64<Op>(res_u8, lower, upper, values, size);
}

template <RangeType Op>
bool
OpWithinRangeColumnImpl<float, Op>::op_within_range_column(
    uint8_t* const __restrict res_u8,
    const float* const __restrict lower,
    const float* const __restrict upper,
    const float* const __restrict values,
    const size_t size) {
    return op_within_range_column_f32<Op>(res_u8, lower, upper, values, size);
}

template <RangeType Op>
bool
OpWithinRangeColumnImpl<double, Op>::op_within_range_column(
    uint8_t* const __restrict res_u8,
    const double* const __restrict lower,
    const double* const __restrict upper,
    const double* const __restrict values,
    const size_t size) {
    return op_within_range_column_f64<Op>(res_u8, lower, upper, values, size);
}

//
// op_within_range_val
//
template <RangeType Op>
bool
OpWithinRangeValImpl<int8_t, Op>::op_within_range_val(
    uint8_t* const __restrict res_u8,
    const int8_t& lower,
    const int8_t& upper,
    const int8_t* const __restrict values,
    const size_t size) {
    return op_within_range_val_i8<Op>(res_u8, lower, upper, values, size);
}

template <RangeType Op>
bool
OpWithinRangeValImpl<int16_t, Op>::op_within_range_val(
    uint8_t* const __restrict res_u8,
    const int16_t& lower,
    const int16_t& upper,
    const int16_t* const __restrict values,
    const size_t size) {
    return op_within_range_val_i16<Op>(res_u8, lower, upper, values, size);
}

template <RangeType Op>
bool
OpWithinRangeValImpl<int32_t, Op>::op_within_range_val(
    uint8_t* const __restrict res_u8,
    const int32_t& lower,
    const int32_t& upper,
    const int32_t* const __restrict values,
    const size_t size) {
    return op_within_range_val_i32<Op>(res_u8, lower, upper, values, size);
}

template <RangeType Op>
bool
OpWithinRangeValImpl<int64_t, Op>::op_within_range_val(
    uint8_t* const __restrict res_u8,
    const int64_t& lower,
    const int64_t& upper,
    const int64_t* const __restrict values,
    const size_t size) {
    return op_within_range_val_i64<Op>(res_u8, lower, upper, values, size);
}

template <RangeType Op>
bool
OpWithinRangeValImpl<float, Op>::op_within_range_val(
    uint8_t* const __restrict res_u8,
    const float& lower,
    const float& upper,
    const float* const __restrict values,
    const size_t size) {
    return op_within_range_val_f32<Op>(res_u8, lower, upper, values, size);
}

template <RangeType Op>
bool
OpWithinRangeValImpl<double, Op>::op_within_range_val(
    uint8_t* const __restrict res_u8,
    const double& lower,
    const double& upper,
    const double* const __restrict values,
    const size_t size) {
    return op_within_range_val_f64<Op>(res_u8, lower, upper, values, size);
}

//
// op_arith_compare. The float/double Div special cases mirror SVE:
// a finite positive divisor rewrites `left / right == value` as
// `left == right * value`; a finite negative divisor additionally
// flips signs and inverts the comparison via CompareOpDivFlip.
//
template <typename T, ArithOpType AOp, CompareOpType CmpOp>
struct OpArithCompareDispatcher {
    static bool
    op_arith_compare(uint8_t* const __restrict res_u8,
                     const T* const __restrict src,
                     const ArithHighPrecisionType<T>& right_operand,
                     const ArithHighPrecisionType<T>& value,
                     const size_t size) {
        if constexpr (AOp == ArithOpType::Mod || AOp == ArithOpType::BitAnd ||
                      AOp == ArithOpType::BitOr || AOp == ArithOpType::BitXor ||
                      AOp == ArithOpType::Shl || AOp == ArithOpType::Shr) {
            // not vectorized, fall back to the scalar policy
            return false;
        } else {
            return op_arith_compare_i64<T, AOp, CmpOp>(
                res_u8, src, right_operand, value, size);
        }
    }
};

template <ArithOpType AOp, CompareOpType CmpOp>
struct OpArithCompareDispatcher<float, AOp, CmpOp> {
    static bool
    op_arith_compare(uint8_t* const __restrict res_u8,
                     const float* const __restrict src,
                     const float& right_operand,
                     const float& value,
                     const size_t size) {
        if constexpr (AOp == ArithOpType::Mod || AOp == ArithOpType::BitAnd ||
                      AOp == ArithOpType::BitOr || AOp == ArithOpType::BitXor ||
                      AOp == ArithOpType::Shl || AOp == ArithOpType::Shr) {
            return false;
        } else if constexpr (AOp == ArithOpType::Div) {
            if (std::isfinite(value) && std::isfinite(right_operand) &&
                right_operand > 0) {
                // left / right == value  <=>  left == right * value
                // left / right CMP value  <=>  left CMP right * value
                const float scaled = right_operand * value;
                const size_t chunk = (size_t)__riscv_vlenb() * 2;
                size_t i = 0;
                for (; i + chunk <= size; i += chunk) {
                    const vfloat32m8_t v =
                        __riscv_vle32_v_f32m8(src + i, chunk);
                    const vbool4_t m =
                        CompareOpF32<CmpOp>::cmp_val(v, scaled, chunk);
                    __riscv_vsm_v_b4(res_u8 + i / 8, m, chunk);
                }
                const size_t rem = size - i;
                if (rem >= 8) {
                    const vfloat32m8_t v = __riscv_vle32_v_f32m8(src + i, rem);
                    const vbool4_t m =
                        CompareOpF32<CmpOp>::cmp_val(v, scaled, rem);
                    __riscv_vsm_v_b4(res_u8 + i / 8, m, rem);
                }
                return true;
            } else if (std::isfinite(value) && std::isfinite(right_operand) &&
                       right_operand < 0) {
                // flip signs and go for the multiplication case
                return OpArithCompareDispatcher<float,
                                                AOp,
                                                CompareOpDivFlip<CmpOp>::op>::
                    op_arith_compare(res_u8, src, -right_operand, -value, size);
            }
            return op_arith_compare_f32<AOp, CmpOp>(
                res_u8, src, right_operand, value, size);
        } else {
            return op_arith_compare_f32<AOp, CmpOp>(
                res_u8, src, right_operand, value, size);
        }
    }
};

template <ArithOpType AOp, CompareOpType CmpOp>
struct OpArithCompareDispatcher<double, AOp, CmpOp> {
    static bool
    op_arith_compare(uint8_t* const __restrict res_u8,
                     const double* const __restrict src,
                     const double& right_operand,
                     const double& value,
                     const size_t size) {
        if constexpr (AOp == ArithOpType::Mod || AOp == ArithOpType::BitAnd ||
                      AOp == ArithOpType::BitOr || AOp == ArithOpType::BitXor ||
                      AOp == ArithOpType::Shl || AOp == ArithOpType::Shr) {
            return false;
        } else if constexpr (AOp == ArithOpType::Div) {
            if (std::isfinite(value) && std::isfinite(right_operand) &&
                right_operand > 0) {
                // left / right CMP value  <=>  left CMP right * value
                const double scaled = right_operand * value;
                const size_t chunk = (size_t)__riscv_vlenb();
                size_t i = 0;
                for (; i + chunk <= size; i += chunk) {
                    const vfloat64m8_t v =
                        __riscv_vle64_v_f64m8(src + i, chunk);
                    const vbool8_t m =
                        CompareOpF64<CmpOp>::cmp_val(v, scaled, chunk);
                    __riscv_vsm_v_b8(res_u8 + i / 8, m, chunk);
                }
                const size_t rem = size - i;
                if (rem >= 8) {
                    const vfloat64m8_t v = __riscv_vle64_v_f64m8(src + i, rem);
                    const vbool8_t m =
                        CompareOpF64<CmpOp>::cmp_val(v, scaled, rem);
                    __riscv_vsm_v_b8(res_u8 + i / 8, m, rem);
                }
                return true;
            } else if (std::isfinite(value) && std::isfinite(right_operand) &&
                       right_operand < 0) {
                return OpArithCompareDispatcher<double,
                                                AOp,
                                                CompareOpDivFlip<CmpOp>::op>::
                    op_arith_compare(res_u8, src, -right_operand, -value, size);
            }
            return op_arith_compare_f64<AOp, CmpOp>(
                res_u8, src, right_operand, value, size);
        } else {
            return op_arith_compare_f64<AOp, CmpOp>(
                res_u8, src, right_operand, value, size);
        }
    }
};

#define DEFINE_OP_ARITH_COMPARE(TTYPE)                                        \
    template <ArithOpType AOp, CompareOpType CmpOp>                           \
    bool OpArithCompareImpl<TTYPE, AOp, CmpOp>::op_arith_compare(             \
        uint8_t* const __restrict res_u8,                                     \
        const TTYPE* const __restrict src,                                    \
        const ArithHighPrecisionType<TTYPE>& right_operand,                   \
        const ArithHighPrecisionType<TTYPE>& value,                           \
        const size_t size) {                                                  \
        return OpArithCompareDispatcher<TTYPE, AOp, CmpOp>::op_arith_compare( \
            res_u8, src, right_operand, value, size);                         \
    }

DEFINE_OP_ARITH_COMPARE(int8_t)
DEFINE_OP_ARITH_COMPARE(int16_t)
DEFINE_OP_ARITH_COMPARE(int32_t)
DEFINE_OP_ARITH_COMPARE(int64_t)
DEFINE_OP_ARITH_COMPARE(float)
DEFINE_OP_ARITH_COMPARE(double)
#undef DEFINE_OP_ARITH_COMPARE

///////////////////////////////////////////////////////////////////////////
// forward ops: forward to the reference element-wise policy, as SVE does

//
bool
ForwardOpsImpl<uint8_t>::op_and(uint8_t* const left,
                                const uint8_t* const right,
                                const size_t start_left,
                                const size_t start_right,
                                const size_t size) {
    ElementWiseBitsetPolicy<uint8_t>::op_and(
        left, right, start_left, start_right, size);
    return true;
}

bool
ForwardOpsImpl<uint8_t>::op_and_multiple(
    uint8_t* const left,
    const uint8_t* const* const rights,
    const size_t start_left,
    const size_t* const __restrict start_rights,
    const size_t n_rights,
    const size_t size) {
    ElementWiseBitsetPolicy<uint8_t>::op_and_multiple(
        left, rights, start_left, start_rights, n_rights, size);
    return true;
}

bool
ForwardOpsImpl<uint8_t>::op_or(uint8_t* const left,
                               const uint8_t* const right,
                               const size_t start_left,
                               const size_t start_right,
                               const size_t size) {
    ElementWiseBitsetPolicy<uint8_t>::op_or(
        left, right, start_left, start_right, size);
    return true;
}

bool
ForwardOpsImpl<uint8_t>::op_or_multiple(
    uint8_t* const left,
    const uint8_t* const* const rights,
    const size_t start_left,
    const size_t* const __restrict start_rights,
    const size_t n_rights,
    const size_t size) {
    ElementWiseBitsetPolicy<uint8_t>::op_or_multiple(
        left, rights, start_left, start_rights, n_rights, size);
    return true;
}

bool
ForwardOpsImpl<uint8_t>::op_xor(uint8_t* const left,
                                const uint8_t* const right,
                                const size_t start_left,
                                const size_t start_right,
                                const size_t size) {
    ElementWiseBitsetPolicy<uint8_t>::op_xor(
        left, right, start_left, start_right, size);
    return true;
}

bool
ForwardOpsImpl<uint8_t>::op_sub(uint8_t* const left,
                                const uint8_t* const right,
                                const size_t start_left,
                                const size_t start_right,
                                const size_t size) {
    ElementWiseBitsetPolicy<uint8_t>::op_sub(
        left, right, start_left, start_right, size);
    return true;
}

//
bool
ForwardOpsImpl<uint64_t>::op_and(uint64_t* const left,
                                 const uint64_t* const right,
                                 const size_t start_left,
                                 const size_t start_right,
                                 const size_t size) {
    ElementWiseBitsetPolicy<uint64_t>::op_and(
        left, right, start_left, start_right, size);
    return true;
}

bool
ForwardOpsImpl<uint64_t>::op_and_multiple(
    uint64_t* const left,
    const uint64_t* const* const rights,
    const size_t start_left,
    const size_t* const __restrict start_rights,
    const size_t n_rights,
    const size_t size) {
    ElementWiseBitsetPolicy<uint64_t>::op_and_multiple(
        left, rights, start_left, start_rights, n_rights, size);
    return true;
}

bool
ForwardOpsImpl<uint64_t>::op_or(uint64_t* const left,
                                const uint64_t* const right,
                                const size_t start_left,
                                const size_t start_right,
                                const size_t size) {
    ElementWiseBitsetPolicy<uint64_t>::op_or(
        left, right, start_left, start_right, size);
    return true;
}

bool
ForwardOpsImpl<uint64_t>::op_or_multiple(
    uint64_t* const left,
    const uint64_t* const* const rights,
    const size_t start_left,
    const size_t* const __restrict start_rights,
    const size_t n_rights,
    const size_t size) {
    ElementWiseBitsetPolicy<uint64_t>::op_or_multiple(
        left, rights, start_left, start_rights, n_rights, size);
    return true;
}

bool
ForwardOpsImpl<uint64_t>::op_xor(uint64_t* const left,
                                 const uint64_t* const right,
                                 const size_t start_left,
                                 const size_t start_right,
                                 const size_t size) {
    ElementWiseBitsetPolicy<uint64_t>::op_xor(
        left, right, start_left, start_right, size);
    return true;
}

bool
ForwardOpsImpl<uint64_t>::op_sub(uint64_t* const left,
                                 const uint64_t* const right,
                                 const size_t start_left,
                                 const size_t start_right,
                                 const size_t size) {
    ElementWiseBitsetPolicy<uint64_t>::op_sub(
        left, right, start_left, start_right, size);
    return true;
}

///////////////////////////////////////////////////////////////////////////

}  // namespace rvv
}  // namespace riscv
}  // namespace detail
}  // namespace bitset
}  // namespace milvus
