// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <cassert>
#include <span>
#include "nlohmann/json.hpp"

namespace milvus::storage::detail {
using Json = nlohmann::json;
// Match the existing std::map node estimate; allocator bookkeeping is excluded.
inline constexpr size_t kJsonMapNodeBytes =
    sizeof(Json::object_t::value_type) + 4 * sizeof(void*);

inline size_t
JsonLeafStorageBytes(const Json& value) noexcept {
    if (value.is_string())
        return sizeof(Json::string_t) +
               value.get_ref<const Json::string_t&>().size() + 1;
    if (value.is_array())
        return sizeof(Json::array_t) +
               value.get_ref<const Json::array_t&>().capacity() * sizeof(Json);
    if (value.is_object())
        return sizeof(Json::object_t);
    return 0;
}

/** @brief Clear parsed JSON without allocating, returning its storage estimate.
 * Scratch must have at least one slot per nesting level. Only JSON values
 * produced by the text parser are accepted; binary values are not supported.
 */
inline size_t
ClearParsedJson(Json& root, std::span<Json*> scratch) noexcept {
    if (root.is_null())
        return 0;
    assert(!scratch.empty());
    size_t depth = 1, bytes = 0;
    scratch[0] = &root;
    while (depth) {
        Json& node = *scratch[depth - 1];
        Json* child = nullptr;
        if (node.is_array() && !node.empty()) {
            auto& array = node.get_ref<Json::array_t&>();
            child = &array.back();
            if (!child->is_structured() || child->empty()) {
                bytes += JsonLeafStorageBytes(*child);
                array.pop_back();
                continue;
            }
        } else if (node.is_object() && !node.empty()) {
            auto& object = node.get_ref<Json::object_t&>();
            const auto first = object.begin();
            child = &first->second;
            if (!child->is_structured() || child->empty()) {
                bytes += JsonLeafStorageBytes(*child) + kJsonMapNodeBytes +
                         first->first.size() + 1;
                object.erase(first);
                continue;
            }
        }
        if (child) {
            assert(depth < scratch.size());
            scratch[depth++] = child;
        } else {
            bytes += JsonLeafStorageBytes(node);
            node = nullptr;
            --depth;
        }
    }
    return bytes;
}
}  // namespace milvus::storage::detail
