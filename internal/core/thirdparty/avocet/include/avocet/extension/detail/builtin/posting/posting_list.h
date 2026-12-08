// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "avocet/extension/posting_builder.h"
#include "avocet/extension/posting.h"
#include "avocet/extension/detail/builtin/base/region.h"

namespace avocet::detail {
class BuildPayload;
using extension::EncodePostingList;
using extension::InspectPostingList;
using extension::PostingListInfo;
using extension::PostingGroup;
using extension::PostingListHeaderSize;
using extension::PostingListLayout;
using extension::PostingCursor;

}  // namespace avocet::detail
