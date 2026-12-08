// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "position/document_positions.h"
#include "base/byte_build_record.h"
#include "storage/build_payload.h"
#include "position/shared_positions.h"
#include <algorithm>
#include <atomic>
using Documents = std::span<const std::span<const uint32_t>>;

namespace {
template <class Input>
bool
UseShared(Input documents) {
    return std::all_of(documents.begin(),
                       documents.end(),
                       [](auto d) { return !d.empty() && d.size() <= 256; }) &&
           std::any_of(documents.begin(), documents.end(), [](auto d) {
               return d.size() > 1;
           });
}
}  // namespace

extern "C" std::vector<uint8_t>
RealGroup(Documents, milvus::OpContext*) asm(
    "__real__ZN6avocet9extension27EncodeDocumentPositionGroupESt4spanIKS1_"
    "IKjLm18446744073709551615EELm18446744073709551615EEPN6milvus9OpContextE");
extern "C" std::vector<uint8_t>
WrapGroup(Documents, milvus::OpContext*) asm(
    "__wrap__ZN6avocet9extension27EncodeDocumentPositionGroupESt4spanIKS1_"
    "IKjLm18446744073709551615EELm18446744073709551615EEPN6milvus9OpContextE");

// Exercise actual Builder/engine paths while production format selection is unchanged.
extern "C" std::vector<uint8_t>
WrapGroup(Documents documents, milvus::OpContext* context) {
    if (UseShared(documents))
        return avocet::detail::EncodeSharedPositionGroup(documents, context);
    return RealGroup(documents, context);
}

extern "C" avocet::detail::Region
RealAppend(avocet::detail::BuildPayload&, Documents, milvus::OpContext*) asm(
    "__real__ZN6avocet6detail27AppendDocumentPositionGroupERNS0_"
    "12BuildPayloadESt4spanIKS3_"
    "IKjLm18446744073709551615EELm18446744073709551615EEPN6milvus9OpContextE");
extern "C" avocet::detail::Region
WrapAppend(avocet::detail::BuildPayload&, Documents, milvus::OpContext*) asm(
    "__wrap__ZN6avocet6detail27AppendDocumentPositionGroupERNS0_"
    "12BuildPayloadESt4spanIKS3_"
    "IKjLm18446744073709551615EELm18446744073709551615EEPN6milvus9OpContextE");

extern "C" avocet::detail::Region
WrapAppend(avocet::detail::BuildPayload& payload,
           Documents documents,
           milvus::OpContext* context) {
    if (!UseShared(documents))
        return RealAppend(payload, documents, context);

    const auto bytes =
        avocet::detail::EncodeSharedPositionGroup(documents, context);
    const auto start = payload.Size();
    payload.Append(bytes, context);
    return {start, bytes.size()};
}

namespace {
// Test-only shared-format selection materializes short lists from either record representation.
template <class Record>
avocet::detail::Region
AppendSharedRecords(avocet::detail::BuildPayload& payload,
                    std::span<const std::span<const Record>> documents,
                    milvus::OpContext* context) {
    try {
        size_t count = 0;
        for (const auto document : documents) count += document.size();

        std::vector<uint32_t> positions;
        positions.reserve(count);
        std::vector<std::span<const uint32_t>> converted;
        converted.reserve(documents.size());
        for (const auto document : documents) {
            const auto begin = positions.size();
            for (const auto& record : document)
                positions.push_back(record.position);
            converted.push_back(std::span<const uint32_t>(positions).subspan(
                begin, document.size()));
        }

        return WrapAppend(payload, converted, context);
    } catch (...) {
        payload.Abort();
        throw;
    }
}
}  // namespace

extern "C" avocet::detail::Region
RealAppendRecord(avocet::detail::BuildPayload&, std::span<const std::span<const avocet::detail::ByteKeyDocument>>, milvus::OpContext*) asm(
    "__real__ZN6avocet6detail27AppendDocumentPositionGroupERNS0_"
    "12BuildPayloadESt4spanIKS3_IKNS0_"
    "15ByteKeyDocumentELm18446744073709551615EELm18446744073709551615EEPN6milvu"
    "s9OpContextE");
extern "C" avocet::detail::Region
WrapAppendRecord(avocet::detail::BuildPayload&, std::span<const std::span<const avocet::detail::ByteKeyDocument>>, milvus::OpContext*) asm(
    "__wrap__ZN6avocet6detail27AppendDocumentPositionGroupERNS0_"
    "12BuildPayloadESt4spanIKS3_IKNS0_"
    "15ByteKeyDocumentELm18446744073709551615EELm18446744073709551615EEPN6milvu"
    "s9OpContextE");

extern "C" avocet::detail::Region
WrapAppendRecord(
    avocet::detail::BuildPayload& payload,
    std::span<const std::span<const avocet::detail::ByteKeyDocument>> documents,
    milvus::OpContext* context) {
    if (!UseShared(documents))
        return RealAppendRecord(payload, documents, context);
    return AppendSharedRecords(payload, documents, context);
}

extern "C" avocet::detail::Region
RealAppendOffset(avocet::detail::BuildPayload&, std::span<const std::span<const avocet::detail::ByteKeyOffsetDocument>>, milvus::OpContext*) asm(
    "__real__ZN6avocet6detail27AppendDocumentPositionGroupERNS0_"
    "12BuildPayloadESt4spanIKS3_IKNS0_"
    "21ByteKeyOffsetDocumentELm18446744073709551615EELm18446744073709551615EEPN"
    "6milvus9OpContextE");
extern "C" avocet::detail::Region
WrapAppendOffset(avocet::detail::BuildPayload&, std::span<const std::span<const avocet::detail::ByteKeyOffsetDocument>>, milvus::OpContext*) asm(
    "__wrap__ZN6avocet6detail27AppendDocumentPositionGroupERNS0_"
    "12BuildPayloadESt4spanIKS3_IKNS0_"
    "21ByteKeyOffsetDocumentELm18446744073709551615EELm18446744073709551615EEPN"
    "6milvus9OpContextE");

extern "C" avocet::detail::Region
WrapAppendOffset(
    avocet::detail::BuildPayload& payload,
    std::span<const std::span<const avocet::detail::ByteKeyOffsetDocument>>
        documents,
    milvus::OpContext* context) {
    if (!UseShared(documents))
        return RealAppendOffset(payload, documents, context);
    return AppendSharedRecords(payload, documents, context);
}

namespace {
std::atomic<size_t> shared_decodes{0};
}

// Count real codec invocations without changing the engine's query interface.
size_t
ExchangeSharedPositionDecodes() {
    return shared_decodes.exchange(0);
}

extern "C" void
RealDeltas(std::span<const uint8_t>, unsigned, std::span<uint32_t, 128>) asm(
    "__real__"
    "ZN6avocet6detail23DecodePositionDeltas128ESt4spanIKhLm18446744073709551615"
    "EEjS1_IjLm128EE");
extern "C" void
WrapDeltas(std::span<const uint8_t>, unsigned, std::span<uint32_t, 128>) asm(
    "__wrap__"
    "ZN6avocet6detail23DecodePositionDeltas128ESt4spanIKhLm18446744073709551615"
    "EEjS1_IjLm128EE");

extern "C" void
WrapDeltas(std::span<const uint8_t> bytes,
           unsigned width,
           std::span<uint32_t, 128> output) {
    ++shared_decodes;
    RealDeltas(bytes, width, output);
}
