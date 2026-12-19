// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstddef>
#include <memory>
#include <utility>

#include "avocet/component.h"
#include "avocet/index.h"

namespace avocet {

// Optional row metadata travels with the result independently of its payload.
struct StoredValidity {
    virtual ~StoredValidity() = default;
    virtual ValidityView
    View() const noexcept = 0;
    virtual size_t
    MemoryUsage() const noexcept = 0;
    virtual void
    Write(const ComponentWriter&, milvus::OpContext*) const = 0;
};

// Storage callers can work without knowing the key type or index family.
class BuildResultBase {
 public:
    virtual ~BuildResultBase() = default;

    [[nodiscard]] virtual bool
    IsUsable() const noexcept = 0;

    [[nodiscard]] virtual size_t
    MemoryUsage() const noexcept = 0;

    /** @brief Write all components synchronously without consuming the result.
     * On failure discard partial output and retry with fresh streams.
     */
    [[nodiscard]] virtual Result<void>
    WriteComponents(const ComponentWriter& writer,
                    milvus::OpContext* context) const noexcept = 0;
};

// A move-only handle. The family supplies the completed state directly,
// so returning a result needs no allocation beyond the backend's own state.
template <ScalarKey Key>
class BuildResult final : public BuildResultBase {
 public:
    struct Impl {
        virtual ~Impl() = default;
        virtual size_t
        MemoryUsage() const noexcept = 0;
        virtual void
        WriteComponents(const ComponentWriter&, milvus::OpContext*) const = 0;
        virtual std::shared_ptr<Index<Key>>
        Open(std::unique_ptr<StoredValidity>, milvus::OpContext*) && = 0;
    };

    explicit BuildResult(std::unique_ptr<Impl> impl,
                         std::unique_ptr<StoredValidity> validity = {}) noexcept
        : impl_(std::move(impl)), validity_(std::move(validity)) {
    }

    [[nodiscard]] bool
    IsUsable() const noexcept override {
        return impl_ != nullptr;
    }

    [[nodiscard]] size_t
    MemoryUsage() const noexcept override {
        return impl_ ? impl_->MemoryUsage() +
                           (validity_ ? validity_->MemoryUsage() : 0)
                     : 0;
    }

    [[nodiscard]] Result<void>
    WriteComponents(const ComponentWriter& writer,
                    milvus::OpContext* context) const noexcept override;

    /** @brief Transfer the completed build to a shared immutable index.
     * Write any required components first. Cancellation before dispatch
     * preserves the result. Dispatch consumes it even on failure.
     */
    [[nodiscard]] Result<std::shared_ptr<Index<Key>>>
    IntoIndex(milvus::OpContext* context) && noexcept;

 private:
    std::unique_ptr<Impl> impl_;
    std::unique_ptr<StoredValidity> validity_;
};

}  // namespace avocet
