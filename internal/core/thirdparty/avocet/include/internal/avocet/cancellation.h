// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "common/EasyAssert.h"
#include "common/OpContext.h"
#include <folly/CPortability.h>

namespace avocet::internal {

// Keep exception construction out of callers' hot cancellation checks.
[[noreturn]] FOLLY_NOINLINE inline void
ThrowCancelled() {
    throw milvus::SegcoreError(milvus::FollyCancel,
                               "Avocet operation cancelled");
}

}  // namespace avocet::internal

namespace avocet {

/** @brief Preserve common's typed cancellation; nullptr means context-free work. */
inline void
CheckCancelled(const milvus::OpContext* context) {
    if (context && context->cancellation_token.isCancellationRequested()) {
        internal::ThrowCancelled();
    }
}

}  // namespace avocet
