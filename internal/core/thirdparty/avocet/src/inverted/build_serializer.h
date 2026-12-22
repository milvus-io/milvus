// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "avocet/inverted/backend.h"

namespace avocet::inverted::internal {

// One attempt owns the build's write guard until the file and metadata are
// complete. Unwinding releases it so a fresh stream can be used for a retry.
template <ScalarKey Key>
class BuildSerializer {
 public:
    BuildSerializer(const InvertedIndexBuildResult<Key>& built,
                    milvus::OpContext* context);
    ~BuildSerializer();
    BuildSerializer(const BuildSerializer&) = delete;
    BuildSerializer&
    operator=(const BuildSerializer&) = delete;

    void
    Write(const ComponentWriter& writer) const;
    Properties
    Metadata(bool encrypted) const;

 private:
    const InvertedIndexBuildResult<Key>& built_;
    milvus::OpContext* context_;
};

}  // namespace avocet::inverted::internal
