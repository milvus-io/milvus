// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <re2/re2.h>
#include "base/byte_key.h"

namespace milvus {
struct OpContext;
}

namespace avocet::detail {
// Owns the compiled pattern; borrows context for its lifetime and keys per call.
// Utf8 keys must already be validated by the builder or dictionary decoder.
class LikeMatcher {
 public:
    LikeMatcher(std::string_view pattern,
                ByteKeyType key_type,
                milvus::OpContext* context,
                int64_t max_regex_memory_bytes = 8 * 1024 * 1024);
    bool
    Matches(std::string_view key) const;

 private:
    milvus::OpContext* const context_;
    re2::RE2 regex_;
};
}  // namespace avocet::detail
