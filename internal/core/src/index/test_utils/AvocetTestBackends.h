// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <string_view>
#include <vector>
#include "avocet/inverted_types.h"

#ifndef AVOCET_TEST_BACKEND_ID
#define AVOCET_TEST_BACKEND_ID ""
#endif

namespace milvus::index::test {
inline constexpr bool kHasAdditionalAvocetBackend =
    !std::string_view(AVOCET_TEST_BACKEND_ID).empty();

// The optional build integration supplies its ID; absence is not a runtime skip.
inline std::vector<const char*>
AvocetTestBackendIds(const char* legacy = nullptr) {
    std::vector<const char*> ids;
    if (legacy)
        ids.push_back(legacy);
    ids.push_back("resident");
    if (kHasAdditionalAvocetBackend)
        ids.push_back(AVOCET_TEST_BACKEND_ID);
    return ids;
}

inline std::vector<avocet::ReadPolicy>
AvocetTestReadPolicies() {
    std::vector<avocet::ReadPolicy> policies{avocet::ReadPolicy::Pinned};
    if (kHasAdditionalAvocetBackend)
        policies.push_back(avocet::ReadPolicy::OnDemand);
    return policies;
}
}  // namespace milvus::index::test
