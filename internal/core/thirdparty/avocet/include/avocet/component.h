// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <functional>
#include <string_view>

namespace milvus {
class OutputStream;
}

namespace avocet {

using ComponentProducer = std::function<void(milvus::OutputStream&)>;

// Names identify components within one index family. Invoke the producer
// synchronously exactly once. Neither argument may escape the callback.
// Throw on failure and publish only after the entire write succeeds.
using ComponentWriter =
    std::function<void(std::string_view name, const ComponentProducer&)>;

}  // namespace avocet
