// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include "avocet/inverted_index.h"
#include "context.h"

namespace avocet {

// Persistent format inspection arrives with the dictionary components.
inverted::InvertedIndexInfo
InspectInvertedIndex(const inverted::ComponentSource&,
                     milvus::OpContext* context) {
    detail::CheckCancelled(context);
    throw milvus::SegcoreError(milvus::NotImplemented,
                               "Avocet format inspection is not implemented");
}

folly::coro::Task<inverted::InvertedIndexInfo>
InspectInvertedIndexAsync(inverted::ComponentSource source,
                          milvus::OpContext* context) {
    co_return InspectInvertedIndex(source, context);
}

}  // namespace avocet
