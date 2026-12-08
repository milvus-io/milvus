// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "avocet/extension/detail/builtin/query/cached_postings.h"
#include "avocet/extension/detail/builtin/query/and_query.h"
#include "avocet/extension/detail/builtin/query/phrase_query.h"
#include "avocet/extension/detail/builtin/query/query_bitmap.h"
#include "avocet/extension/detail/builtin/query/inline_numeric_query.h"
#include "avocet/extension/detail/builtin/posting/posting_reads.h"
#include "avocet/extension/detail/builtin/position/position_reads.h"
#include "avocet/extension/detail/builtin/storage/query_batch.h"
#include "avocet/extension/detail/builtin/storage/cache_metadata.h"

// Shared bounded reads and query primitives for the built-in payload formats.
// Storage and scratch are borrowed; retain read leases through all decoded views.
// Backend readers own scheduling and dictionary traversal. No backend is registered.
namespace avocet::extension {
using detail::CachedPostings;
using detail::PostingReference;
using detail::WeightedPostingReference;
}  // namespace avocet::extension
