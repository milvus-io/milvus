// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "index/test_utils/AvocetTestBackends.h"
#include <gtest/gtest.h>
#include "avocet/inverted_types.h"
#include "filemanager/impl/MemoryOutputStream.h"

namespace milvus::index::test {
inline std::vector<avocet::BuildSpec>
AvocetByteBuildSpecs() {
    avocet::BuildSpec fst{avocet::ReadPolicy::Pinned, 0};
    fst.resident_byte_dictionary = avocet::ResidentByteDictionary::Fst;
    fst.max_inline_dictionary_bytes = 0;
    std::vector<avocet::BuildSpec> specs;
    for (const auto policy : AvocetTestReadPolicies())
        specs.push_back({policy, 0});
    specs.push_back(std::move(fst));
    return specs;
}
template <typename BuildResult>
void
VerifyFstReaderFixture(const BuildResult& result,
                       const avocet::BuildSpec& spec) {
    if (spec.resident_byte_dictionary != avocet::ResidentByteDictionary::Fst)
        return;
    bool directory_seen = false;
    result.WriteComponents(
        [&](avocet::ComponentKind kind,
            const avocet::ComponentProducer& produce) {
            // Every producer must run once, even when only inspecting the directory.
            MemoryOutputStream output;
            produce(output);
            if (kind == avocet::ComponentKind::IndexDirectory) {
                directory_seen = true;
                const auto bytes = output.GetData();
                ASSERT_GT(bytes.size(), 12);
                ASSERT_EQ(static_cast<uint8_t>(bytes[12]), 6);
            }
        },
        nullptr);
    ASSERT_TRUE(directory_seen);
}
}  // namespace milvus::index::test
