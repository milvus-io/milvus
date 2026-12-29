// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "common/EasyAssert.h"
#include "common/OpContext.h"
#include <folly/CPortability.h>
#include <folly/CancellationToken.h>

namespace avocet::internal {

// Keep exception construction out of callers' hot cancellation checks.
[[noreturn]] FOLLY_NOINLINE inline void
ThrowCancelled() {
    throw milvus::SegcoreError(milvus::FollyCancel,
                               "Avocet operation cancelled");
}

/** @brief Preserve common's typed cancellation; nullptr means context-free work. */
inline void
CheckCancelled(const milvus::OpContext* context) {
    if (context && context->cancellation_token.isCancellationRequested()) {
        ThrowCancelled();
    }
}

inline void
CheckCancelled(const milvus::OpContext* context,
               const folly::CancellationToken& token) {
    CheckCancelled(context);
    if (token.isCancellationRequested())
        ThrowCancelled();
}

}  // namespace avocet::internal
