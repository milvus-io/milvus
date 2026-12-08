// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "dictionary/inline/inline_numeric_directory.h"
#include "base/byte_codec.h"
#include "base/error.h"
#include "base/context.h"

namespace avocet::detail {
namespace {

using byte_codec::Read;

std::span<const uint8_t>
Payload(std::span<const uint8_t> bytes) {
    if (InlineNumericDirectoryEncodedSize(bytes) != bytes.size())
        ThrowError(milvus::DataFormatBroken,
                   "Avocet inline directory length differs from its header");
    return bytes.subspan(kDirectoryBaseHeaderBytes);
}
}  // namespace

uint64_t
InlineNumericDirectoryEncodedSize(std::span<const uint8_t> bytes) {
    const auto kind = ValidateDirectoryHeader(bytes, 1, std::nullopt);
    if (!IsInlineDictionary(kind) ||
        !KnownKeyType(static_cast<NumericKeyType>(Read(bytes, 13, 1))))
        ThrowError(milvus::Unsupported,
                   "Avocet inline directory kind or key type is unsupported");
    if (Read(bytes, 32, 8) != 0)
        ThrowError(
            milvus::DataFormatBroken,
            "Avocet inline directory cannot reference dictionary blocks");
    return kDirectoryBaseHeaderBytes + Read(bytes, 48, 4);
}

std::vector<uint8_t>
EncodeInlineNumericDirectory(std::span<const TermDescriptor> terms,
                             uint64_t documents,
                             uint64_t posting_bytes,
                             NumericKeyType type,
                             DictionaryKind kind,
                             milvus::OpContext* context) {
    CheckCancelled(context);
    if (!IsInlineDictionary(kind) || !KnownKeyType(type))
        ThrowError(milvus::UnexpectedError,
                   "Avocet inline directory build type or mode is invalid");

    const auto payload = EncodeInlineNumericTerms(
        terms, documents, posting_bytes, type, context);
    if (payload.size() > UINT32_MAX)
        ThrowError(milvus::InsufficientResource,
                   "Avocet inline directory payload exceeds its length field");

    struct Fields {
        uint64_t document_count, term_count, dictionary_bytes, posting_bytes;
    };

    std::vector<uint8_t> bytes;
    bytes.reserve(kDirectoryBaseHeaderBytes + payload.size());
    AppendDirectoryPrefix(bytes,
                          Fields{documents, terms.size(), 0, posting_bytes},
                          static_cast<uint8_t>(type),
                          1,
                          kind);
    byte_codec::Append(bytes, payload.size(), 4);
    bytes.insert(bytes.end(), payload.begin(), payload.end());
    CheckCancelled(context);
    return bytes;
}

InlineNumericDirectoryView::InlineNumericDirectoryView(
    std::span<const uint8_t> bytes, milvus::OpContext* context)
    : bytes_(bytes),
      terms_(Payload(bytes),
             Read(bytes, 24, 8),
             Read(bytes, 16, 8),
             Read(bytes, 40, 8),
             static_cast<NumericKeyType>(Read(bytes, 13, 1)),
             context) {
}
}  // namespace avocet::detail
