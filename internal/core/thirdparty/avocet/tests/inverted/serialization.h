// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <optional>
#include <span>

#include "capture.h"
#include "inverted/writer.h"

namespace avocet::test {

// Inspect individual components without packaging them into an index file.
template <ScalarKey Key>
Result<void>
EmitComponents(const InvertedIndexWriter<Key>& source,
               const inverted::ComponentSink& sink,
               milvus::OpContext* context) {
    return avocet::internal::Capture([&] {
        const auto& impl = InvertedIndexWriter<Key>::Impl::Get(source);
        auto guard = impl.BeginWrite(context);
        impl.WriteComponents(sink, context);
    });
}

template <ScalarKey Key>
Result<Properties>
DescribeBuild(
    const InvertedIndexWriter<Key>& source,
    std::optional<std::span<const WrittenFile>> files = std::nullopt) {
    return avocet::internal::Capture([&] {
        const auto& impl = InvertedIndexWriter<Key>::Impl::Get(source);
        auto guard = impl.BeginWrite(nullptr);
        return files ? impl.MakeMetadata(*files) : impl.MakeMetadata(false);
    });
}

}  // namespace avocet::test
