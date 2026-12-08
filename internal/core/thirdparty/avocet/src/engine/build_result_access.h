// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "avocet/inverted_build.h"
#include "engine/built_dictionary.h"

namespace avocet::detail {
struct BuildResultAccess {
    template <EngineKey Key, class Result, class MakeIndex>
    static Result
    Consume(BuildResult& result,
            milvus::OpContext* context,
            MakeIndex make_index) {
        return BuiltDictionaryAccess::Consume<Key, Result>(
            result.dictionary_, context, std::move(make_index));
    }
};
}  // namespace avocet::detail
