// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include "inverted/backend_registry.h"

#include "capture.h"

namespace avocet::inverted {

template <ScalarKey Key>
void
BackendRegistry<Key>::Register(std::string id,
                               std::shared_ptr<const Backend<Key>> backend) {
    if (id.empty() || !backend)
        InvalidBackend("Avocet backend registration is incomplete");
    std::lock_guard guard(mutex_);
    if (frozen_)
        InvalidBackend("Avocet backend registration is already frozen");
    // Keep an owner outside the lock even if insertion throws. A host
    // deleter may reenter this registry.
    if (!backends_.try_emplace(std::move(id), backend).second)
        InvalidBackend("Avocet backend ID is already registered");
}

template <ScalarKey Key>
Result<void>
RegisterBackend(std::string id,
                std::shared_ptr<const Backend<Key>> backend) noexcept {
    return avocet::internal::Capture(
        [&] { Registry<Key>().Register(std::move(id), std::move(backend)); });
}

#define AVOCET_INSTANTIATE_REGISTRATION(Key)               \
    template void BackendRegistry<Key>::Register(          \
        std::string, std::shared_ptr<const Backend<Key>>); \
    template Result<void> RegisterBackend<Key>(            \
        std::string, std::shared_ptr<const Backend<Key>>) noexcept

AVOCET_INSTANTIATE_REGISTRATION(bool);
AVOCET_INSTANTIATE_REGISTRATION(int8_t);
AVOCET_INSTANTIATE_REGISTRATION(int16_t);
AVOCET_INSTANTIATE_REGISTRATION(int32_t);
AVOCET_INSTANTIATE_REGISTRATION(int64_t);
AVOCET_INSTANTIATE_REGISTRATION(float);
AVOCET_INSTANTIATE_REGISTRATION(double);
AVOCET_INSTANTIATE_REGISTRATION(Bytes);
AVOCET_INSTANTIATE_REGISTRATION(Utf8);

#undef AVOCET_INSTANTIATE_REGISTRATION

}  // namespace avocet::inverted
