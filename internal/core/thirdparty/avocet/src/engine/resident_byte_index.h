// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "engine/byte_index_components.h"
#include "dictionary/byte_dictionary_view.h"

namespace avocet::detail {
/** @brief Keep all immutable resident components pinned for direct queries.
 * The full lease retains backing/slots after the loading storage owner is released.
 * Opening retains neither context nor temporary scratch. No source I/O during queries.
 */
class ResidentByteIndex {
 public:
    ResidentByteIndex(PreparedByteComponents components,
                      const LoadConfig& config,
                      milvus::OpContext* context);

    const ByteDictionaryView&
    View() const noexcept {
        return dictionary_;
    }

    ByteKeyType
    KeyType() const noexcept {
        return dictionary_.KeyType();
    }

    uint64_t
    DocumentCount() const noexcept {
        return dictionary_.DocumentCount();
    }

    uint64_t
    TermCount() const noexcept {
        return dictionary_.TermCount();
    }

    bool
    HasPositions() const noexcept {
        return dictionary_.HasPositions();
    }

 private:
    ReadLease components_;
    ByteDictionaryView dictionary_;
};
}  // namespace avocet::detail
