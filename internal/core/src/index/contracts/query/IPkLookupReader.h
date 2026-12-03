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

#include <cstdint>
#include <utility>
#include <vector>

#include "common/Types.h"
#include "index/contracts/query/IScalarPredicateReader.h"

// Primary-key lookup contract (design 20261119). A pure mixin, independent of
// IIndexReaderBase. Every PK lookup implementation — STL_SORT today, OTHER in
// the future — implements this interface, and each implementation must be
// semantically equivalent to a SORTED segment for the operations it exposes:
// point membership (Contain), batch membership (In), single/binary range
// (Range), and PK-ordered order-by (FindFirstN).
//
// The predicate surface is inherited: any PK lookup reader IS a scalar
// predicate reader (In/NotIn/Range), so consumers can use the existing
// predicate operators through this interface. The extra operations complete
// the SORTED equivalence — a user-created INVERTED/Trie reader also satisfies
// IScalarPredicateReader but not IPkLookupReader, so cross-casting to this
// interface never selects a user scalar index as the PK lookup path.

namespace milvus::index {

// String families use std::string_view for borrowed inputs. Implementations
// must not retain input views beyond the call.
template <typename T>
class IPkLookupReader : public IScalarPredicateReader<T> {
 public:
    ~IPkLookupReader() override = default;

    // Point membership. Implementations must not materialize a full-row
    // bitmap: SORTED-equivalent lookup is O(log n) on the PK-ordered data.
    virtual bool
    Contain(const T& value) const = 0;

    // PK-ordered order-by. Returns the row offsets of the first `limit` rows
    // that pass `bitset` (1 = filtered out, 0 = passes the filter), in PK
    // order, plus whether more passing rows exist beyond the limit. This is
    // the SORTED-segment find_first_n contract: with DataSorted the row order
    // IS the PK order, and every implementation must produce the same
    // PK-ordered offsets.
    virtual std::pair<std::vector<int64_t>, bool>
    FindFirstN(int64_t limit, const BitsetTypeView& bitset) const = 0;
};

}  // namespace milvus::index
