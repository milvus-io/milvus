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

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstring>
#include <limits>
#include <optional>
#include <xsimd/xsimd.hpp>

#include "plan/ElementRange.h"

namespace milvus::exec {

// Use the same typed bounds in the SIMD loop and the scalar tail.
template <typename T>
class FilteredValues {
 public:
    explicit FilteredValues(const plan::ElementRange& range)
        : lower_(static_cast<T>(range.lower)),
          upper_(static_cast<T>(range.upper)) {
        constexpr T infinity = std::numeric_limits<T>::infinity();
        if (!range.include_lower) {
            lower_ = std::nextafter(lower_, infinity);
        }
        if (!range.include_upper) {
            upper_ = std::nextafter(upper_, -infinity);
        }
    }

    template <bool Maximum>
    std::optional<T>
    Reduce(const void* data, size_t count) const {
        // Keep the ordinary MIN/MAX initial value separate from match state.
        constexpr T initial = Maximum ? std::numeric_limits<T>::lowest()
                                      : std::numeric_limits<T>::max();
        Batch lanes(initial);
        typename Batch::batch_bool_type seen(false);
        T tail = initial;
        bool found = false;
        Visit(
            data,
            count,
            [&](const Batch& x, const auto& inside) {
                seen = seen | inside;
                const auto candidate = xsimd::select(inside, x, Batch(initial));
                lanes = Maximum ? xsimd::max(lanes, candidate)
                                : xsimd::min(lanes, candidate);
            },
            [&](T x) {
                found = true;
                tail = Maximum ? std::max(tail, x) : std::min(tail, x);
            });
        if (!found && !xsimd::any(seen)) {
            return std::nullopt;
        }
        return Maximum ? std::max(xsimd::reduce_max(lanes), tail)
                       : std::min(xsimd::reduce_min(lanes), tail);
    }

    // With no destination COUNT needs only the number of selected elements.
    // Otherwise preserve input order, including across SIMD lanes, for SUM.
    size_t
    Select(const void* data, size_t count, T* output) const {
        size_t n = 0;
        Visit(
            data,
            count,
            [&](const Batch& x, const auto& inside) {
                auto bits = inside.mask();
                if (!output) {
                    n += std::popcount(bits);
                } else if (xsimd::all(inside)) {
                    x.store_unaligned(output + n);
                    n += Batch::size;
                } else if (bits) {
                    std::array<T, Batch::size> values;
                    x.store_unaligned(values.data());
                    while (bits) {
                        output[n++] = values[std::countr_zero(bits)];
                        bits &= bits - 1;
                    }
                }
            },
            [&](T x) {
                if (output) {
                    output[n] = x;
                }
                ++n;
            });
        return n;
    }

 private:
    using Batch = xsimd::batch<T>;

    template <typename Vector, typename Scalar>
    void
    Visit(const void* data, size_t count, Vector vector, Scalar scalar) const {
        if (lower_ > upper_) {
            return;
        }
        constexpr size_t width = Batch::size;
        const Batch lower(lower_), upper(upper_);
        const auto* bytes = static_cast<const unsigned char*>(data);
        size_t i = 0;
        for (; count - i >= width; i += width) {
            // Array payloads need not be naturally aligned.
            std::array<T, width> values;
            std::memcpy(values.data(), bytes + i * sizeof(T), sizeof(values));
            const auto x = Batch::load_unaligned(values.data());
            vector(x, (x >= lower) & (x <= upper));
        }
        for (; i < count; ++i) {
            T x;
            std::memcpy(&x, bytes + i * sizeof(T), sizeof(T));
            if (x >= lower_ && x <= upper_) {
                scalar(x);
            }
        }
    }

    T lower_;
    T upper_;
};

}  // namespace milvus::exec
