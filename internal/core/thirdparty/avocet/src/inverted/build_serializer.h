// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "inverted/writer.h"

namespace avocet::inverted {

// One attempt owns the build's write guard until the file and metadata are
// complete. Unwinding releases it so a fresh stream can be used for a retry.
template <ScalarKey Key>
class BuildSerializer {
 public:
    BuildSerializer(const Writer<Key>& writer, milvus::OpContext* context);
    ~BuildSerializer();
    BuildSerializer(const BuildSerializer&) = delete;
    BuildSerializer&
    operator=(const BuildSerializer&) = delete;

    void
    Write(const ComponentWriter& writer) const;
    Properties
    Metadata(bool encrypted) const;

 private:
    const Writer<Key>& writer_;
    milvus::OpContext* context_;
};

}  // namespace avocet::inverted
