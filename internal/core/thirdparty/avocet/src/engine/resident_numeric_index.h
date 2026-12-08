// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "engine/numeric_index_components.h"
#include "engine/legacy/numeric_block_tree_view.h"

namespace avocet::detail {
class ResidentNumericIndex {
 public:
    ResidentNumericIndex(PreparedNumericComponents components,
                         const LoadConfig& config,
                         milvus::OpContext* context);

    const NumericBlockTreeView&
    View() const noexcept {
        return dictionary_;
    }

    uint64_t
    DocumentCount() const noexcept {
        return dictionary_.DocumentCount();
    }

    uint64_t
    TermCount() const noexcept {
        return dictionary_.TermCount();
    }

 private:
    // Keep all backing/slots alive after the loading storage owner is released.
    ReadLease components_;
    NumericBlockTreeView dictionary_;
};
}  // namespace avocet::detail
