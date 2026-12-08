// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "avocet/extension/position_builder.h"
#include "avocet/extension/position.h"
#include "avocet/extension/detail/builtin/base/region.h"
#include "avocet/extension/detail/builtin/position/shared_positions.h"

namespace avocet::detail {
class BuildPayload;
using extension::EncodePositionList;
using extension::PositionEncoding;
using extension::PositionGroup;
using extension::PositionListHeaderSize;
using extension::PositionListLayout;
using extension::PositionCursor;

}  // namespace avocet::detail
