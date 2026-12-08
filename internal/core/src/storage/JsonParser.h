// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <algorithm>
#include <cstddef>
#include <cstring>
#include <memory>
#include <limits>
#include <memory_resource>
#include <span>
#include <string_view>
#include "rapidjson/reader.h"
#include "rapidjson/error/en.h"
#include "rapidjson/memorystream.h"
#include "storage/EntryStreamUtils.h"

namespace milvus::storage::detail {
// RapidJSON's static Free needs the borrowed resource and allocation extent in each block.
class JsonAllocator {
 public:
    static constexpr bool kNeedFree = true;
    explicit JsonAllocator(
        std::pmr::memory_resource* resource = std::pmr::get_default_resource())
        : resource_(resource) {
    }
    void*
    Malloc(size_t size) {
        if (size > SIZE_MAX - sizeof(Header))
            ThrowInfo(InsufficientResource, "packed JSON allocation overflows");
        const auto bytes = sizeof(Header) + size;
        auto* header =
            static_cast<Header*>(resource_->allocate(bytes, alignof(Header)));
        std::construct_at(header, Header{resource_, bytes});
        return header + 1;
    }
    void*
    Realloc(void* original, size_t old_size, size_t new_size) {
        if (!new_size) {
            Free(original);
            return nullptr;
        }
        auto* result = Malloc(new_size);
        if (original)
            std::memcpy(result, original, std::min(old_size, new_size));
        Free(original);
        return result;
    }
    static void
    Free(void* pointer) noexcept {
        if (!pointer)
            return;
        auto* header = static_cast<Header*>(pointer) - 1;
        header->resource->deallocate(header, header->bytes, alignof(Header));
    }

 private:
    struct alignas(std::max_align_t) Header {
        std::pmr::memory_resource* resource;
        size_t bytes;
    };
    std::pmr::memory_resource* resource_;
};
// Check long tokens and whitespace without retaining the cancellation token in returned owners.
class JsonInput : public rapidjson::MemoryStream {
 public:
    JsonInput(std::string_view bytes, const folly::CancellationToken& token)
        : rapidjson::MemoryStream(bytes.data(), bytes.size()), token_(token) {
    }
    char
    Take() {
        if ((Tell() & 4095) == 0)
            ThrowIfCancelled(token_, "parse packed JSON");
        return rapidjson::MemoryStream::Take();
    }

 private:
    const folly::CancellationToken& token_;
};

// Handler storage and returned values remain the caller's responsibility.
template <typename Handler>
void
ReadJson(std::span<const uint8_t> bytes,
         std::pmr::memory_resource& scratch,
         const folly::CancellationToken& token,
         Handler& handler) {
    ThrowIfCancelled(token, "parse packed JSON");
    if (bytes.size() > std::numeric_limits<rapidjson::SizeType>::max())
        ThrowInfo(Unsupported, "packed input exceeds JSON reader size limit");
    JsonAllocator allocator(&scratch);
    rapidjson::
        GenericReader<rapidjson::UTF8<>, rapidjson::UTF8<>, JsonAllocator>
            reader(&allocator);
    std::string_view text(reinterpret_cast<const char*>(bytes.data()),
                          bytes.size());
    if (text.starts_with("\xef\xbb\xbf"))
        text.remove_prefix(3);
    JsonInput input(text, token);
    constexpr auto flags = rapidjson::kParseIterativeFlag |
                           rapidjson::kParseValidateEncodingFlag |
                           rapidjson::kParseFullPrecisionFlag;
    reader.template Parse<flags>(input, handler);
    ThrowIfCancelled(token, "parse packed JSON");
    if (reader.HasParseError())
        ThrowInfo(DataFormatBroken,
                  "invalid packed JSON at byte {}: {}",
                  reader.GetErrorOffset(),
                  rapidjson::GetParseError_En(reader.GetParseErrorCode()));
}
}  // namespace milvus::storage::detail
