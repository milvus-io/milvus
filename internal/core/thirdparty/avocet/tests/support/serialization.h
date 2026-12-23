// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "../../src/capture.h"
#include "../../src/inverted/build_serializer.h"

namespace avocet::test {

// Inspect individual components without packaging them into an index file.
template <ScalarKey Key>
Result<void>
EmitComponents(const IndexWriter<InvertedIndex<Key>>& source,
               const inverted::ComponentWriter& writer,
               milvus::OpContext* context) {
    return avocet::internal::Capture([&] {
        inverted::BuildSerializer<Key> serializer(
            dynamic_cast<const inverted::Writer<Key>&>(source), context);
        serializer.Write(writer);
    });
}

template <ScalarKey Key>
Result<Properties>
DescribeBuild(const IndexWriter<InvertedIndex<Key>>& source) {
    return avocet::internal::Capture([&] {
        inverted::BuildSerializer<Key> serializer(
            dynamic_cast<const inverted::Writer<Key>&>(source), nullptr);
        return serializer.Metadata(false);
    });
}

}  // namespace avocet::test
