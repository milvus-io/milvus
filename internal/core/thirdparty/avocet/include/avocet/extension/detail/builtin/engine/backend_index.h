// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "avocet/extension/inverted_backend.h"
#include "avocet/extension/detail/builtin/engine/inverted_query.h"
#include "avocet/extension/query_memory.h"

namespace avocet::detail {
template <EngineKey Key, class Reader>
class BackendIndex final : public extension::Index<Key> {
    class View final : public extension::IndexView<Key> {
     public:
        View(const Reader& reader,
             milvus::OpContext* context,
             const QueryConfig& config)
            : memory_(config.max_scratch_bytes),
              executor_(BindInvertedQuery<Key>(reader, context, &memory_)) {
        }
        void
        Execute(const Query<Key>& query,
                BitmapView output,
                ResultMode mode) override {
            ExecuteInvertedQuery<Key>(executor_, query, output, mode);
        }

     private:
        // The facade retains the Index; destroy executor before its scratch resource.
        QueryMemoryResource memory_;
        InvertedQueryExecutor<Key> executor_;
    };

 public:
    explicit BackendIndex(std::unique_ptr<Reader> reader)
        : reader_(std::move(reader)) {
    }
    int64_t
    Count() const noexcept override {
        return reader_->DocumentCount();
    }
    uint64_t
    TermCount() const noexcept override {
        return reader_->TermCount();
    }
    std::unique_ptr<extension::IndexView<Key>>
    CreateView(milvus::OpContext* context,
               const Properties& search_options,
               const QueryConfig& config) const override {
        for (const auto& [key, value] : search_options) {
            if (key == "avocet_backend" || key == "avocet_resident_dictionary")
                throw milvus::SegcoreError(
                    milvus::DataTypeInvalid,
                    "avocet_backend and avocet_resident_dictionary are "
                    "build-only options");
        }
        return std::make_unique<View>(*reader_, context, config);
    }

 private:
    std::unique_ptr<Reader> reader_;
};

}  // namespace avocet::detail
