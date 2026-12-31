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

#include <cstddef>
#include <cstdint>
#include <limits>

#include "common/EasyAssert.h"
#include "common/Types.h"
#include "index/SortedMembership.h"

namespace milvus::index::detail {

// Scanning the row -> position map is one sequential pass with a fixed cost
// per row, cheaper than a raw column scan at any selectivity. Writing matched
// rows one at a time grows with the match: a random bit write per row, plus a
// posting lookup per string value. One scan costs about as much as writing
// an eighth of the rows here, so scan once the work of writing, in row units,
// exceeds count / divisor. A posting lookup costs less than a row write in
// these layouts and is counted as one.
constexpr size_t kNumericScanDivisor = 8;
constexpr size_t kStringScanDivisor = 8;
constexpr size_t kStringPostingWeight = 1;

// Values that are not adjacent in sorted order match several position
// ranges, one vectorized scan each, so the budget grows with the scan count.
// A scalar lookup per row costs about as much as writing every row, so it
// never pays.
inline bool
NumericScanPays(size_t count, size_t matched, size_t scans = 1) {
    return scans <= kNumericScanDivisor &&
           matched > scans * (count / kNumericScanDivisor);
}

inline bool
StringScanPays(size_t count, size_t postings, size_t rows, size_t scans = 1) {
    return scans <= kStringScanDivisor &&
           postings * kStringPostingWeight + rows >
               scans * (count / kStringScanDivisor);
}

// Rows whose positions fall in any of `ranges`, before masking nulls.
inline TargetBitmap
ScanPositionRangesUnmasked(const int32_t* positions,
                           size_t count,
                           const SortedRanges& ranges) {
    // The scan overwrites every bit, so the first range needs no merge.
    TargetBitmap result(count, false);
    TargetBitmap scan;
    bool first = true;
    for (const auto& [lo, hi] : ranges) {
        if (lo >= hi) {
            continue;
        }
        AssertInfo(
            hi <= static_cast<size_t>(std::numeric_limits<int32_t>::max()),
            "sorted position {} exceeds int32 domain",
            hi);
        auto& target = first ? result : scan;
        if (!first && scan.size() != count) {
            scan = TargetBitmap(count);
        }
        target.inplace_within_range_val<int32_t, bitset::RangeType::IncExc>(
            static_cast<int32_t>(lo),
            static_cast<int32_t>(hi),
            positions,
            count);
        if (!first) {
            result |= scan;
        }
        first = false;
    }
    return result;
}

// The row -> position map preserves value order, so the rows holding values
// at positions [lo, hi) are exactly the valid rows r with
// lo <= positions[r] < hi. A null row may hold any position (older builds
// left it 0), so results are masked by validity.
inline TargetBitmap
ScanPositionRanges(const int32_t* positions,
                   size_t count,
                   const TargetBitmap& validity,
                   const SortedRanges& ranges) {
    auto result = ScanPositionRangesUnmasked(positions, count, ranges);
    result &= validity;
    return result;
}

// Valid rows whose positions fall outside every range.
inline TargetBitmap
ScanPositionRangesComplement(const int32_t* positions,
                             size_t count,
                             const TargetBitmap& validity,
                             const SortedRanges& ranges) {
    auto result = ScanPositionRangesUnmasked(positions, count, ranges);
    result.flip();
    result &= validity;
    return result;
}

inline TargetBitmap
ScanPositions(const int32_t* positions,
              size_t count,
              const TargetBitmap& validity,
              size_t lo,
              size_t hi) {
    return ScanPositionRanges(positions, count, validity, {{lo, hi}});
}

}  // namespace milvus::index::detail
