// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "../../src/capture.h"
#include "../../src/inverted/build_serializer.h"

namespace avocet::test {

// Inspect individual components without packaging them into an index file.
template <ScalarKey Key>
Result<void>
EmitComponents(const BuildResult<Key>& built,
               const inverted::ComponentWriter& writer,
               milvus::OpContext* context) {
    return avocet::internal::Capture([&] {
        inverted::internal::BuildSerializer<Key> serializer(
            dynamic_cast<const InvertedIndexBuildResult<Key>&>(built), context);
        serializer.Write(writer);
    });
}

template <ScalarKey Key>
Result<Properties>
DescribeBuild(const BuildResult<Key>& built) {
    return avocet::internal::Capture([&] {
        inverted::internal::BuildSerializer<Key> serializer(
            dynamic_cast<const InvertedIndexBuildResult<Key>&>(built), nullptr);
        return serializer.Metadata(false);
    });
}

}  // namespace avocet::test
