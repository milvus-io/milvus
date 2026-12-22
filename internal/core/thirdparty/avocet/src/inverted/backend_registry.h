// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <folly/Indestructible.h>
#include <mutex>
#include <unordered_map>
#include <utility>

#include "avocet/inverted/backend.h"
#include "common/EasyAssert.h"

namespace avocet::inverted::internal {

[[noreturn]] inline void
InvalidBackend(const char* message) {
    throw milvus::SegcoreError(milvus::Unsupported, message);
}

template <ScalarKey Key>
class BackendRegistry {
 public:
    BackendRegistry() = default;

    void
    Register(std::string id,
             std::shared_ptr<const InvertedBackend<Key>> backend);

    std::shared_ptr<const InvertedBackend<Key>>
    Find(const std::string& id) {
        std::lock_guard guard(mutex_);
        frozen_ = true;
        const auto found = backends_.find(id);
        if (found == backends_.end())
            InvalidBackend("Avocet backend is unavailable");
        return found->second;
    }

 private:
    std::mutex mutex_;
    bool frozen_{false};
    std::unordered_map<std::string, std::shared_ptr<const InvertedBackend<Key>>>
        backends_;
};

template <ScalarKey Key>
BackendRegistry<Key>&
Registry() {
    // Host deleters can call back into this registry. Keep registered
    // backends alive for the process lifetime, including static teardown.
    static folly::Indestructible<BackendRegistry<Key>> registry;
    return *registry;
}

}  // namespace avocet::inverted::internal
