// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "avocet/extension/position_group_builder.h"
#include <vector>
#include <span>
#include "avocet/extension/document_positions.h"
#include "avocet/extension/detail/builtin/base/region.h"
#include "avocet/extension/detail/error.h"
#include "avocet/extension/detail/builtin/position/position_list.h"
#include <folly/Function.h>

namespace milvus {
struct OpContext;
}

namespace avocet::detail {
using extension::EncodeDocumentPositionGroup;
using extension::DocumentPositionHeaderSize;
using extension::DocumentPositionHeaderSizeFromPrefix;
using extension::DocumentPositionGroupSize;
using extension::DocumentPositions;
using extension::DocumentPositionGroupView;

}  // namespace avocet::detail
