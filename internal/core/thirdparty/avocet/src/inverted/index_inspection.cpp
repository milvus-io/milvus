// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include "avocet/inverted_index.h"
#include "avocet/cancellation.h"

#include "inverted/read_info.h"

namespace avocet {

// Persistent format inspection arrives with the dictionary components.
inverted::InvertedIndexInfo
inverted::detail::ReadInfo(const inverted::IndexSource&,
                           milvus::OpContext* context) {
    avocet::CheckCancelled(context);
    throw milvus::SegcoreError(milvus::NotImplemented,
                               "Avocet format inspection is not implemented");
}

folly::coro::Task<inverted::InvertedIndexInfo>
inverted::detail::ReadInfoAsync(inverted::IndexSource source,
                                milvus::OpContext* context) {
    co_return ReadInfo(source, context);
}

}  // namespace avocet
