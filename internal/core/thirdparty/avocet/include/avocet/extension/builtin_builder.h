// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "avocet/extension/inverted_backend.h"

namespace avocet::extension {
/** @brief Build the existing Avocet formats without private dictionary types.
 * The backend selects the mode and dictionary in spec before calling this
 * factory. The returned builder owns its state and copies spec; it does not
 * retain the caller's spec or register a backend. Calls on one builder/result
 * must be serialized. AddDocuments copies borrowed input; failed batches leave
 * prior batches intact. Missing documents or pre-cancellation leave Finish
 * retryable; any failure after encoding starts consumes the builder.
 * Finish returns a result that can write components repeatedly or transfer
 * its dictionary into an Index. Failed writes leave the result reusable, but
 * their outputs must be discarded. Pre-cancelled IntoIndex leaves the result
 * intact; allocation failures during transfer may consume it. A null context
 * disables cancellation. Opening persisted components remains the
 * backend's responsibility. Custom formats use their own Builder instead.
 */
template <EngineKey Key>
std::unique_ptr<Builder<Key>>
CreateBuiltinBuilder(const BuildSpec& spec);
}  // namespace avocet::extension
