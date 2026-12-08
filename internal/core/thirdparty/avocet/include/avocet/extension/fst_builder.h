// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "avocet/extension/build_payload.h"
#include "avocet/extension/byte_range.h"
#include "avocet/extension/fst_map.h"
#include <folly/Function.h>

namespace avocet::extension {
/** @brief Append an FST from strictly sorted, distinct entries supplied once.
 * Requires an appendable payload. next returns nullopt at EOF; its key remains valid until the next callback.
 * Borrows payload exclusively and callback/context through this call. Does not
 * Seal; returns a payload-relative range. Any failure aborts the payload; typed
 * exceptions propagate, and bad_alloc becomes InsufficientResource. Discard the
 * consumed source after failure. The callback must not mutate the payload.
 * Output buffering is bounded; registry and unfinished key paths use memory too.
 */
ByteRange
AppendFstMap(BuildPayload& payload,
             folly::FunctionRef<std::optional<FstMapEntry>()> next,
             milvus::OpContext* context = nullptr);
}  // namespace avocet::extension
