// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <exception>
#include <functional>
#include <optional>
#include <stdexcept>

#include <arrow/api.h>
#include <gtest/gtest.h>

#include "avocet/inverted/backend.h"
#include "common/EasyAssert.h"
#include "inverted/writer.h"
#include "recording_index.h"

namespace avocet::test {

struct RecordingState : IndexState {
    LoadingResourceUsage estimate{{256, 128}, {64, 8}, {32, 4}};
    Properties build;
    std::shared_ptr<arrow::ArrayData> last_rows;
    std::optional<internal::ComponentFormat> position_format;
    int live_builders = 0;
    int live_payloads = 0;
    std::exception_ptr append_failure;
    bool null_builder = false;
    bool wrong_rows = false;
    bool fail_finish = false;
    bool null_finish = false;
    bool fail_into = false;
    bool null_into = false;
    bool fail_write = false;
    std::function<void()> on_describe;
    std::function<void(const inverted::ComponentSink&)> emit;
    std::function<void(const inverted::Components&)> inspect;
    bool supports = true;
};

template <ScalarKey Key>
class RecordingBuild final : public inverted::BuildResult<Key> {
 public:
    explicit RecordingBuild(RecordingState& state) : state_(state) {
        ++state_.live_payloads;
    }
    ~RecordingBuild() override {
        --state_.live_payloads;
    }

    size_t
    PayloadBytes() const noexcept override {
        return 123;
    }

    inverted::ComponentStats
    Describe() const override {
        if (state_.on_describe)
            state_.on_describe();
        return {{state_.documents,
                 {"test.dict", 1},
                 {"test.post", 1},
                 state_.position_format},
                64,
                128,
                256};
    }

    void
    WritePayload(const inverted::ComponentSink& sink,
                 milvus::OpContext*) const override {
        state_.calls.push_back("write");
        if (state_.emit)
            state_.emit(sink);
        if (state_.fail_write)
            throw milvus::SegcoreError(milvus::FollyCancel,
                                       "injected write cancellation");
    }

    std::shared_ptr<inverted::BackendIndex<Key>>
        OpenBuilt(milvus::OpContext*) && override {
        state_.calls.push_back("index");
        if (state_.fail_into)
            throw milvus::SegcoreError(milvus::FollyCancel,
                                       "injected conversion cancellation");
        if (state_.null_into)
            return nullptr;
        return std::make_shared<RecordingIndex<Key>>(state_);
    }

 private:
    RecordingState& state_;
};

template <ScalarKey Key>
class RecordingBuilder final : public inverted::Builder<Key> {
 public:
    RecordingBuilder(const InvertedBuildConfig& config, RecordingState& state)
        : inverted::Builder<Key>(config.row_count, config.with_positions),
          state_(state) {
        ++state_.live_builders;
    }
    ~RecordingBuilder() override {
        --state_.live_builders;
    }

    void
    AddRows(const arrow::Array& rows, milvus::OpContext*) override {
        state_.calls.push_back("add");
        state_.last_rows = rows.data();
        if constexpr (std::same_as<Key, int64_t>) {
            state_.keys.clear();
            if (rows.type_id() == arrow::Type::INT64) {
                const auto& numbers =
                    static_cast<const arrow::Int64Array&>(rows);
                for (int64_t i = 0; i < rows.length(); ++i)
                    if (rows.IsValid(i)) {
                        state_.keys.push_back(numbers.Value(i));
                        if (state_.append_failure)
                            std::rethrow_exception(state_.append_failure);
                    }
            }
        }
    }

    std::unique_ptr<inverted::BuildResult<Key>>
        Finish(milvus::OpContext*) && override {
        state_.calls.push_back("finish");
        if (state_.fail_finish)
            throw std::runtime_error("injected build failure");
        if (state_.null_finish)
            return nullptr;
        return std::make_unique<RecordingBuild<Key>>(state_);
    }

 private:
    RecordingState& state_;
};

template <ScalarKey Key>
std::unique_ptr<InvertedIndexWriter<Key>>
MakeWriter(const InvertedBuildConfig& config, RecordingState& state) {
    return InvertedIndexWriter<Key>::Impl::Wrap(
        config, std::make_unique<RecordingBuilder<Key>>(config, state));
}

template <ScalarKey Key>
class RecordingBackend final : public inverted::Backend<Key> {
 public:
    explicit RecordingBackend(std::shared_ptr<RecordingState> state)
        : state_(std::move(state)) {
    }

    std::unique_ptr<inverted::Builder<Key>>
    CreateBuilder(const InvertedBuildConfig& config) const override {
        state_->calls.push_back("builder");
        state_->build = config.options;
        state_->documents = config.row_count;
        if (state_->null_builder)
            return nullptr;
        if (state_->wrong_rows)
            return std::make_unique<RecordingBuilder<Key>>(
                InvertedBuildConfig{.row_count = config.row_count + 1},
                *state_);
        return std::make_unique<RecordingBuilder<Key>>(config, *state_);
    }

    bool
    Supports(const inverted::IndexInfo&) const noexcept override {
        return state_->supports;
    }

    LoadingResourceUsage
    EstimateResources(const inverted::ComponentStats& facts,
                      const LoadConfig& config) const override {
        EXPECT_EQ(config.options, state_->build);
        EXPECT_EQ(facts.dictionary_bytes, 128);
        EXPECT_EQ(facts.info.row_count, state_->documents);
        return state_->estimate;
    }

    std::shared_ptr<inverted::BackendIndex<Key>>
    Open(inverted::Components source,
         const LoadConfig&,
         milvus::OpContext*) const override {
        if (!state_->inspect)
            throw std::logic_error("unexpected Open call");
        state_->inspect(source);
        return std::make_shared<RecordingIndex<Key>>(*state_);
    }

    folly::coro::Task<std::shared_ptr<inverted::BackendIndex<Key>>>
    OpenAsync(inverted::Components source,
              LoadConfig config,
              milvus::OpContext* context) const override {
        co_return Open(std::move(source), config, context);
    }

 private:
    std::shared_ptr<RecordingState> state_;
};

inline const Properties kOptions{{"index_type", "INVERTED"},
                                 {"inverted_backend", "recording"},
                                 {"private_key", "value"}};

// The first lookup freezes each key's registry. Register once and clear only
// the observations between tests, after the preceding test's handles expire.
template <ScalarKey Key>
std::shared_ptr<RecordingState>
StartRecording() {
    static const auto state = [] {
        auto record = std::make_shared<RecordingState>();
        auto backend = std::make_shared<RecordingBackend<Key>>(record);
        if constexpr (std::same_as<Key, int64_t> || std::same_as<Key, Utf8>)
            inverted::RegisterBackend<Key>("recording", backend).value();
        else
            inverted::RegisterBackend<Key>("default", backend).value();
        if constexpr (std::same_as<Key, int64_t>)
            inverted::RegisterBackend<Key>(std::string(80, 'x'), backend)
                .value();
        return record;
    }();
    *state = RecordingState{};
    return state;
}

template <class T>
void
ExpectNativeCode(const T& result, milvus::ErrorCode code) {
    ASSERT_FALSE(result);
    EXPECT_EQ(result.error().NativeCode(), code);
}

}  // namespace avocet::test
