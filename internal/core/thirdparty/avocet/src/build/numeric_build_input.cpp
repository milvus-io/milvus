// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "build/numeric_build_input.h"
#include "base/error.h"
#include "posting/posting.h"

namespace avocet::detail {
int64_t
DecodeNumericBuildKey(std::string_view key) {
    if (key.size() != sizeof(int64_t))
        ThrowError(milvus::UnexpectedError,
                   "Avocet numeric build key has invalid width");

    EncodedInt64 encoded;
    std::copy(key.begin(), key.end(), encoded.begin());
    return DecodeInt64(encoded);
}

size_t
PrepareNumericBuildInput(RunByteBuildInput& input,
                         uint64_t documents,
                         NumericKeyType type,
                         milvus::OpContext* context) {
    CheckCancelled(context);
    (void)NormalizePosting({}, documents, context);
    if (!KnownKeyType(type))
        ThrowError(milvus::UnexpectedError, "Avocet build key type is unknown");

    size_t terms = 0;
    std::optional<int64_t> previous;
    input.ForEachTerm(
        false,
        context,
        [&](std::string_view key, const ByteBuildTermStats& stats, auto) {
            const auto value = DecodeNumericBuildKey(key);
            if (!KeyInDomain(value, type) || (previous && value <= *previous))
                ThrowError(
                    milvus::UnexpectedError,
                    "Avocet numeric build key is outside its ordered domain");
            if (stats.nonzero_position || stats.last_document >= documents ||
                stats.documents > documents)
                ThrowError(milvus::UnexpectedError,
                           "Avocet numeric build record is outside its domain");

            input.RecordKey(key, stats, context);
            previous = value;
            ++terms;
        });

    input.BeginEncoding(context);
    return terms;
}
}  // namespace avocet::detail
