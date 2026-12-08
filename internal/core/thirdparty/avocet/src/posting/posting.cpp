// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include "posting/posting.h"
#include "base/context.h"

#include <algorithm>

#include "common/EasyAssert.h"

namespace avocet::detail {
std::vector<uint32_t>
NormalizePosting(std::vector<uint32_t> documents,
                 uint64_t document_count,
                 milvus::OpContext* context) {
    CheckCancelled(context);
    size_t visited = 0;
    if (document_count > (uint64_t{1} << 32)) {
        throw milvus::SegcoreError(milvus::Unsupported,
                                   "Avocet supports at most 2^32 documents");
    }

    for (const auto document : documents) {
        if (visited++ % 4096 == 0)
            CheckCancelled(context);
        if (document >= document_count) {
            throw milvus::SegcoreError(milvus::UnexpectedError,
                                       "Avocet builder produced a document "
                                       "outside its coordinate domain");
        }
    }

    std::sort(documents.begin(), documents.end(), [&](uint32_t a, uint32_t b) {
        if (++visited % 4096 == 0)
            CheckCancelled(context);
        return a < b;
    });
    documents.erase(std::unique(documents.begin(),
                                documents.end(),
                                [&](uint32_t a, uint32_t b) {
                                    if (++visited % 4096 == 0)
                                        CheckCancelled(context);
                                    return a == b;
                                }),
                    documents.end());

    CheckCancelled(context);
    return documents;
}
}  // namespace avocet::detail
