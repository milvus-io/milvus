// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "avocet/extension/shared_positions.h"
#include "avocet/extension/detail/builtin/base/region.h"
#include <memory_resource>
#include <folly/Memory.h>

namespace avocet::detail {
using extension::EncodeSharedPositionGroup;
using extension::SharedPositionHeaderSize;
using extension::SharedPositionDocument;
using extension::SharedPositionBlock;
using extension::SharedPositionGroupView;
using extension::SharedPositionReader;

// Allocate shared-format scratch only when encountered, against the query's resource.
using SharedPositionReaderOwner =
    std::unique_ptr<SharedPositionReader,
                    folly::allocator_delete<
                        std::pmr::polymorphic_allocator<SharedPositionReader>>>;
}  // namespace avocet::detail
