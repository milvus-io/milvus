// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "avocet/extension/build_payload.h"
#include "avocet/extension/byte_range.h"
#include "avocet/extension/fst_dictionary.h"

namespace avocet::extension {
/** @brief Locate an appended dictionary and its leading metadata section.
 * bytes is payload-relative; metadata_bytes is a length within that range.
 * FST record offsets remain relative to the dictionary, excluding any prefix.
 */
struct FstDictionaryRegion {
    ByteRange bytes;
    uint64_t metadata_bytes;
};

/** @brief Append sorted terms to a caller-owned heap or file payload without Seal.
 * Borrows terms/keys/context through this synchronous call and payload exclusively.
 * Requires an appendable payload. Failure aborts it; discard all partial output.
 * Typed errors propagate; bad_alloc becomes InsufficientResource. An already
 * sealed payload is rejected without changing its previously sealed bytes.
 * Input terms and FST registry/path memory are outside output-buffer limits.
 */
FstDictionaryRegion
AppendFstDictionary(BuildPayload& payload,
                    std::span<const DictionaryTerm> terms,
                    DictionaryDomain domain,
                    milvus::OpContext* context = nullptr);
}  // namespace avocet::extension
