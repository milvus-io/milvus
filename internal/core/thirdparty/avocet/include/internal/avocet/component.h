// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstdint>
#include <exception>
#include <functional>
#include <string>
#include <type_traits>

#include "avocet/storage/file_range.h"

namespace milvus {
struct OpContext;
class OutputStream;
}  // namespace milvus

namespace avocet::internal {

/** @brief One complete plaintext component and its expected CRC32C. */
struct ComponentSource {
    storage::FileRange range;
    uint32_t crc32c = 0;
};

/** @brief Owned component format identifier. Versions start at one. */
struct ComponentFormat {
    std::string id;
    uint32_t version = 0;

    bool
    Valid() const noexcept {
        return !id.empty() && version != 0;
    }

    bool
    operator==(const ComponentFormat&) const = default;
};

/** @brief Write one component. Do not close or retain the borrowed stream. */
using ComponentProducer = std::function<void(milvus::OutputStream&)>;

/** @brief Select the output for a family-specific kind. Invoke the producer
 * exactly once, synchronously, without retaining it.
 */
template <typename Kind>
    requires std::is_enum_v<Kind>
using ComponentSink = std::function<void(Kind, const ComponentProducer&)>;

// One synchronous dispatch. Copies of the callback share this state even
// when a sink catches a producer exception and returns normally.
class CheckedComponentProducer {
 public:
    CheckedComponentProducer(const ComponentProducer& produce,
                             milvus::OpContext* context,
                             bool has_sink);

    void
    operator()(milvus::OutputStream& output);

    void
    Finish() const;

 private:
    const ComponentProducer& produce_;
    milvus::OpContext* context_;
    unsigned calls_ = 0;
    std::exception_ptr failure_;
};

template <typename Kind>
void
WriteComponent(const ComponentSink<Kind>& sink,
               Kind kind,
               const ComponentProducer& produce,
               milvus::OpContext* context) {
    CheckedComponentProducer checked(produce, context, static_cast<bool>(sink));
    sink(kind, std::ref(checked));
    checked.Finish();
}

}  // namespace avocet::internal
