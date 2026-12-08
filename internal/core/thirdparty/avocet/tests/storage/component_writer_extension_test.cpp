// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "avocet/extension/component_writer.h"
#include <gtest/gtest.h>
#include <array>
#include <vector>

namespace {
using namespace avocet;
using namespace avocet::extension;
struct Output : milvus::OutputStream {
    std::vector<uint8_t> bytes;
    size_t chunk = SIZE_MAX, largest = 0;
    bool closed = false, overreport = false, fail = false;
    folly::CancellationSource* cancel = nullptr;
    size_t
    Tell() const override {
        return bytes.size();
    }
    size_t
    Write(const void* data, size_t size) override {
        largest = std::max(largest, size);
        if (fail)
            throw milvus::SegcoreError(milvus::FileWriteFailed,
                                       "injected write");
        if (overreport)
            return size + 1;
        const auto count = std::min(size, chunk);
        const auto* begin = static_cast<const uint8_t*>(data);
        bytes.insert(bytes.end(), begin, begin + count);
        if (cancel)
            cancel->requestCancellation();
        return count;
    }
    size_t
    Write(int, size_t) override {
        throw std::runtime_error("unexpected fd write");
    }
    void
    Close() override {
        closed = true;
    }
};
template <class F>
void
Fails(F action, milvus::ErrorCode code) {
    try {
        action();
        FAIL() << "expected failure";
    } catch (const milvus::SegcoreError& e) {
        EXPECT_EQ(e.get_error_code(), code);
    }
}
TEST(ComponentWriterExtension, BoundedShortWritesPreserveContainerPrefixes) {
    for (bool positions : {false, true}) {
        std::array<Output, 4> output;
        for (auto& stream : output) {
            stream.bytes = {7, 8, 9};
            stream.chunk = 17;
        }
        ComponentSink sink{
            output[0], output[1], output[2], positions ? &output[3] : nullptr};
        ValidateComponentSink(sink, positions);
        auto writer = ComponentSinkWriter(sink);
        const std::vector<uint8_t> data(130003, 42);
        for (auto kind : {ComponentKind::Positions,
                          ComponentKind::Postings,
                          ComponentKind::Dictionary,
                          ComponentKind::IndexDirectory}) {
            if (kind == ComponentKind::Positions && !positions)
                continue;
            WriteComponent(
                writer,
                kind,
                [&](auto& stream) { WriteBytes(stream, data, nullptr); },
                nullptr);
        }
        for (size_t i = 0; i < (positions ? 4 : 3); ++i) {
            EXPECT_EQ(output[i].bytes.size(), data.size() + 3);
            EXPECT_TRUE(std::equal(
                data.begin(), data.end(), output[i].bytes.begin() + 3));
            EXPECT_EQ(output[i].bytes[0], 7);
            EXPECT_LE(output[i].largest, 64 * 1024);
            EXPECT_FALSE(output[i].closed);
        }
    }
}
TEST(ComponentWriterExtension,
     CallbackAndStreamFailuresAreNotPublishedAsSuccess) {
    Output output;
    const std::array<uint8_t, 2> bytes{1, 2};
    const ComponentProducer produce = [&](auto& stream) {
        WriteBytes(stream, bytes, nullptr);
    };
    const auto write = [&](const ComponentWriter& writer) {
        WriteComponent(writer, ComponentKind::Dictionary, produce, nullptr);
    };
    Fails([&] { write({}); }, milvus::UnexpectedError);
    Fails([&] { write([](auto, const auto&) {}); }, milvus::UnexpectedError);
    Fails(
        [&] {
            write([&](auto, const auto& callback) {
                callback(output);
                callback(output);
            });
        },
        milvus::UnexpectedError);
    output.fail = true;
    Fails(
        [&] {
            write([&](auto, const auto& callback) {
                try {
                    callback(output);
                } catch (...) {
                }
            });
        },
        milvus::FileWriteFailed);
    output.fail = false;
    output.chunk = 0;
    Fails([&] { WriteBytes(output, bytes, nullptr); }, milvus::FileWriteFailed);
    output.overreport = true;
    Fails([&] { WriteBytes(output, bytes, nullptr); }, milvus::UnexpectedError);
    Output fresh;
    WriteBytes(fresh, bytes, nullptr);
    EXPECT_EQ(fresh.bytes, (std::vector<uint8_t>{1, 2}));
    folly::CancellationSource cancellation;
    milvus::OpContext context(cancellation.getToken());
    fresh.cancel = &cancellation;
    Fails([&] { WriteBytes(fresh, bytes, &context); }, milvus::FollyCancel);
    Output a, b, c;
    ComponentSink absent{a, b, c};
    Fails([&] { ValidateComponentSink(absent, true); },
          milvus::UnexpectedError);
    ComponentSink aliased{a, a, c};
    Fails([&] { ValidateComponentSink(aliased); }, milvus::UnexpectedError);
}
}  // namespace
