// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "avocet/extension/byte_query_source.h"

namespace avocet::detail {
class ByteDictionaryView;
template <>
ByteQuerySource
ByteQuerySource::Bind(const ByteDictionaryView& reader);
}  // namespace avocet::detail
