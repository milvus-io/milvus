// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>
#include <array>
#include "avocet/inverted_build.h"
#include "common/OpContext.h"
#include "common/EasyAssert.h"
#include "avocet/extension/builtin_builder.h"
#include "filemanager/impl/MemoryOutputStream.h"

namespace {
using namespace avocet;

template <EngineKey Key>
void
Check(std::span<const KeyValue<Key>> keys, bool positioned = false) {
    const std::array<uint64_t, 4> offsets{0, 2, 2, 3};
    const std::array<uint32_t, 3> positions{0, 1, 0};
    DocumentBatch<Key> batch{keys, offsets};
    if constexpr (std::same_as<Key, Utf8>)
        if (positioned)
            batch.positions = positions;
    for (auto mode : {ReadPolicy::Pinned, ReadPolicy::OnDemand})
        for (bool spill : {false, true})
            for (size_t inline_bytes : {size_t{0}, size_t{4096}}) {
                BuildSpec spec{mode, 3};
                spec.max_inline_dictionary_bytes = inline_bytes;
                spec.with_positions = positioned;
                spec.spill_input = spill;
                if (spill) {
                    spec.max_input_bytes = 8192;
                    spec.payload_directory = "/tmp";
                }
                auto native = extension::CreateBuiltinBuilder<Key>(spec);
                InvertedEngineBuilder<Key> legacy(spec);
                EXPECT_THROW((void)std::move(*native).Finish(nullptr),
                             milvus::SegcoreError);
                EXPECT_THROW((void)std::move(legacy).Finish(nullptr),
                             milvus::SegcoreError);
                folly::CancellationSource cancellation;
                milvus::OpContext context(cancellation.getToken());
                cancellation.requestCancellation();
                EXPECT_THROW(native->AddDocuments(batch, &context),
                             milvus::SegcoreError);
                EXPECT_THROW(legacy.AddDocuments(batch, &context),
                             milvus::SegcoreError);
                native->AddDocuments(batch, nullptr);
                auto moved = std::move(legacy);
                EXPECT_THROW(legacy.AddDocuments(batch, nullptr),
                             milvus::SegcoreError);
                moved.AddDocuments(batch, nullptr);
                auto actual = std::move(*native).Finish(nullptr);
                auto expected = std::move(moved).Finish(nullptr);
                EXPECT_EQ(actual->MemoryUsage(),
                          expected.MemoryUsage());
                EXPECT_THROW((void)std::move(*native).Finish(nullptr),
                             milvus::SegcoreError);
                EXPECT_THROW((void)std::move(moved).Finish(nullptr),
                             milvus::SegcoreError);
                std::array<milvus::MemoryOutputStream, 4> a, b;
                ComponentSink actual_sink{
                    a[0], a[1], a[2], positioned ? &a[3] : nullptr};
                ComponentSink expected_sink{
                    b[0], b[1], b[2], positioned ? &b[3] : nullptr};
                actual->WriteComponents(actual_sink, nullptr);
                expected.WriteComponents(expected_sink, nullptr);
                EXPECT_THROW(actual->WriteComponents(actual_sink, &context),
                             milvus::SegcoreError);
                EXPECT_THROW((void)std::move(*actual).IntoIndex(&context),
                             milvus::SegcoreError);
                auto index = std::move(*actual).IntoIndex(nullptr);
                EXPECT_EQ(index->Count(), 3);
                EXPECT_EQ(index->TermCount(), 2);
                EXPECT_THROW((void)std::move(*actual).IntoIndex(nullptr),
                             milvus::SegcoreError);
                EXPECT_THROW(actual->WriteComponents(actual_sink, nullptr),
                             milvus::SegcoreError);
                for (size_t i = 0; i < a.size(); ++i) {
                    auto actual_bytes = a[i].GetData(),
                         expected_bytes = b[i].GetData();
                    EXPECT_TRUE(std::equal(actual_bytes.begin(),
                                           actual_bytes.end(),
                                           expected_bytes.begin(),
                                           expected_bytes.end()));
                }
            }
}
TEST(BuiltinBuilderCompat, PreservesLegacyBytesAndRetryableValidation) {
    const std::array<bool, 3> booleans{true, false, true};
    Check<bool>(booleans);
    const auto numeric = []<class Key> {
        const std::array<Key, 3> keys{Key{2}, Key{5}, Key{2}};
        Check<Key>(keys);
    };
    numeric.operator()<int8_t>();
    numeric.operator()<int16_t>();
    numeric.operator()<int32_t>();
    numeric.operator()<int64_t>();
    numeric.operator()<float>();
    numeric.operator()<double>();
    const std::array<std::string_view, 3> bytes{"ab", "cd", "ab"};
    Check<Bytes>(bytes);
    const std::array<std::string_view, 3> text{"ab", "cd", "ab"};
    Check<Utf8>(text);
    Check<Utf8>(text, true);
}
}  // namespace
