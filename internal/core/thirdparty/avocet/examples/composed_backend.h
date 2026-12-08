// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "avocet/extension/inverted_backend.h"

namespace avocet::examples {
// Explicitly registered Resident Bytes example, not a built-in or Milvus format.
std::shared_ptr<const extension::InvertedBackend<Bytes>>
MakeComposedBackend();
}  // namespace avocet::examples
