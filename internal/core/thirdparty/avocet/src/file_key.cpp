// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include "avocet/index_file.h"

#include <cstring>
#include "capture.h"
#include "common/EasyAssert.h"
#include <openssl/crypto.h>

namespace avocet {

Result<std::shared_ptr<const FileKey>>
FileKey::FromBytes(std::string_view bytes) noexcept {
    return internal::Capture([&] {
        if (bytes.size() != 16 && bytes.size() != 24 && bytes.size() != 32)
            throw milvus::SegcoreError(milvus::ConfigInvalid,
                                       "Invalid Avocet file key length");
        return std::shared_ptr<const FileKey>(new FileKey(bytes));
    });
}

FileKey::FileKey(std::string_view bytes) noexcept : size_(bytes.size()) {
    std::memcpy(bytes_.data(), bytes.data(), size_);
}

FileKey::~FileKey() {
    OPENSSL_cleanse(bytes_.data(), bytes_.size());
}

}  // namespace avocet
