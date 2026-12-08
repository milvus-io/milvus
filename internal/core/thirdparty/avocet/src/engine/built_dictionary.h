// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "avocet/inverted_types.h"
#include "base/context.h"
#include "engine/built/int64_dictionary.h"
#include "engine/built/numeric_block_tree_dictionary.h"
#include "engine/built/byte_dictionary.h"

namespace avocet::detail {
using BuiltDictionary =
    std::variant<std::unique_ptr<Int64Dictionary>,
                 std::unique_ptr<NumericBlockTreeDictionary>,
                 std::unique_ptr<ByteDictionary>>;
struct BuiltDictionaryAccess {
    static size_t
    MemoryUsage(const BuiltDictionary& dictionaries) noexcept {
        return std::visit(
            [](const auto& dictionary) -> size_t {
                return dictionary ? dictionary->MemoryUsage() : 0;
            },
            dictionaries);
    }
    template <class Output>
    static void
    Write(const BuiltDictionary& dictionaries,
          Output& output,
          milvus::OpContext* context) {
        std::visit(
            [&](const auto& dictionary) {
                if (!dictionary)
                    Invalid("Avocet build result has already been consumed");
                dictionary->WriteComponents(output, context);
            },
            dictionaries);
    }
    template <EngineKey Key, class Result, class MakeIndex>
    static Result
    Consume(BuiltDictionary& dictionaries,
            milvus::OpContext* context,
            MakeIndex make_index) {
        return std::visit(
            [&](auto& dictionary) -> Result {
                using Dictionary =
                    typename std::decay_t<decltype(dictionary)>::element_type;
                if constexpr ((NumericKey<Key> &&
                               (std::same_as<Dictionary, Int64Dictionary> ||
                                std::same_as<Dictionary,
                                             NumericBlockTreeDictionary>)) ||
                              (ByteStringKey<Key> &&
                               std::same_as<Dictionary, ByteDictionary>)) {
                    if (!dictionary)
                        Invalid(
                            "Avocet build result has already been consumed");
                    CheckCancelled(context);
                    if constexpr (NumericKey<Key>) {
                        if (dictionary->KeyType() != KeyTypeFor<Key>())
                            Invalid(
                                "Avocet build result key type differs from "
                                "requested engine type");
                    } else if (dictionary->KeyType() != ByteKeyTypeFor<Key>())
                        Invalid(
                            "Avocet build result key type differs from "
                            "requested "
                            "engine type");
                    return make_index(std::move(dictionary));
                } else
                    Invalid(
                        "Avocet build result key type differs from requested "
                        "engine "
                        "type");
            },
            dictionaries);
    }

 private:
    [[noreturn]] static void
    Invalid(const char* message) {
        throw milvus::SegcoreError(milvus::UnexpectedError, message);
    }
};
}  // namespace avocet::detail
