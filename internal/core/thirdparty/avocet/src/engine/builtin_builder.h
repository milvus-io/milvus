// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "engine/built_dictionary.h"

namespace avocet::detail {
// Shared input validation and encoding for built-in backends and the legacy API.
template <EngineKey Key>
class BuiltinBuilder {
 public:
    explicit BuiltinBuilder(const BuildSpec& spec);
    ~BuiltinBuilder();
    BuiltinBuilder(BuiltinBuilder&&) noexcept;
    BuiltinBuilder&
    operator=(BuiltinBuilder&&) noexcept;
    BuiltinBuilder(const BuiltinBuilder&) = delete;
    BuiltinBuilder&
    operator=(const BuiltinBuilder&) = delete;
    void
    AddDocuments(const DocumentBatch<Key>& batch, milvus::OpContext* context);
    BuiltDictionary
    Finish(milvus::OpContext* context) &&;

 private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
}  // namespace avocet::detail
