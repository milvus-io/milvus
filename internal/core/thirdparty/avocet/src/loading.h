// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "avocet/config.h"
#include "capture.h"
#include "common/EasyAssert.h"

namespace avocet::internal {

inline void
CheckUsage(const LoadingResourceUsage& usage) {
    const auto check = [](int64_t resident, int64_t local, int64_t shared) {
        if (resident < 0 || local < 0 || shared < 0 ||
            local > INT64_MAX - resident ||
            shared > INT64_MAX - resident - local)
            InvalidState("Invalid Avocet backend resource estimate");
    };
    check(usage.resident.memory_bytes,
          usage.private_overhead.memory_bytes,
          usage.shared_overhead.memory_bytes);
    check(usage.resident.file_bytes,
          usage.private_overhead.file_bytes,
          usage.shared_overhead.file_bytes);
}

// An invalid estimate is a backend error. Two valid estimates that cannot
// fit together exhaust the resource domain. Check both before adding fields.
inline void
AddOverhead(LoadingResourceUsage& usage, const LoadingResourceUsage& extra) {
    CheckUsage(usage);
    CheckUsage(extra);
    const auto check = [&](auto field) {
        const auto total = [field](const LoadingResourceUsage& value) {
            return value.resident.*field + value.private_overhead.*field +
                   value.shared_overhead.*field;
        };
        if (total(usage) > INT64_MAX - total(extra))
            throw milvus::SegcoreError(milvus::InsufficientResource,
                                       "Avocet load estimate overflows");
    };
    using Resource = decltype(usage.resident);
    check(&Resource::memory_bytes);
    check(&Resource::file_bytes);
    usage.resident.memory_bytes += extra.resident.memory_bytes;
    usage.resident.file_bytes += extra.resident.file_bytes;
    usage.private_overhead.memory_bytes += extra.private_overhead.memory_bytes;
    usage.private_overhead.file_bytes += extra.private_overhead.file_bytes;
    usage.shared_overhead.memory_bytes += extra.shared_overhead.memory_bytes;
    usage.shared_overhead.file_bytes += extra.shared_overhead.file_bytes;
}

}  // namespace avocet::internal
