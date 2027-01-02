// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include <gtest/gtest.h>

#include "avocet/inverted/backend.h"
#include "inverted/index_impl.h"

namespace avocet::test {

struct IndexState {
    std::vector<std::string> calls;
    SearchConfig search;
    InvertedCapabilities caps{.in = true};
    std::vector<int64_t> keys;
    uint64_t documents = 0;
    int indexes = 0;
    int destroyed_searchers = 0;
    bool null_searcher = false;
};

template <ScalarKey Key>
class RequestState final : public inverted::Searcher<Key> {
 public:
    RequestState(IndexState& state, std::weak_ptr<int> owner_lifetime)
        : state_(state), owner_lifetime_(std::move(owner_lifetime)) {
    }

    ~RequestState() override {
        EXPECT_FALSE(owner_lifetime_.expired());
        ++state_.destroyed_searchers;
    }

    void
    DoSearch(const InvertedQuery<Key>&, BitmapCollector) override {
        EXPECT_EQ(state_.indexes, 1);
        state_.calls.push_back("search");
    }

 private:
    IndexState& state_;
    std::weak_ptr<int> owner_lifetime_;
};

template <ScalarKey Key>
class RecordingIndex final : public inverted::BackendIndex<Key> {
 public:
    explicit RecordingIndex(IndexState& state) : state_(state) {
        ++state_.indexes;
    }

    ~RecordingIndex() override {
        --state_.indexes;
    }

    uint64_t
    Count() const noexcept override {
        return state_.documents;
    }

    InvertedCapabilities
    Caps() const noexcept override {
        return state_.caps;
    }

    uint64_t
    TermCount() const noexcept override {
        return state_.keys.size();
    }

    std::unique_ptr<inverted::Searcher<Key>>
    CreateSearcher(milvus::OpContext*,
                   const SearchConfig& config) const override {
        state_.search = config;
        state_.calls.push_back("searcher");
        if (state_.null_searcher)
            return nullptr;
        return std::make_unique<RequestState<Key>>(state_, lifetime_);
    }

 private:
    IndexState& state_;
    std::shared_ptr<int> lifetime_ = std::make_shared<int>();
};

template <ScalarKey Key>
std::shared_ptr<InvertedIndex<Key>>
WrapRecordingIndex(IndexState& state) {
    return InvertedIndex<Key>::Impl::FromBackend(
        std::make_shared<RecordingIndex<Key>>(state),
        state.documents,
        state.caps.positions,
        nullptr);
}

}  // namespace avocet::test
