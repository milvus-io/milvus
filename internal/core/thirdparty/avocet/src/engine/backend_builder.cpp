// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "avocet/extension/builtin_builder.h"
#include "engine/builtin_builder.h"
#include "engine/backend_index.h"

namespace avocet::detail {
namespace {
template <EngineKey Key>
class BuiltinBuiltIndex final : public extension::BuiltIndex<Key> {
 public:
    explicit BuiltinBuiltIndex(BuiltDictionary result)
        : result_(std::move(result)) {
    }

    size_t
    MemoryUsage() const noexcept override {
        return BuiltDictionaryAccess::MemoryUsage(result_);
    }

    void
    WriteComponents(ComponentSink& sink,
                    milvus::OpContext* context) const override {
        BuiltDictionaryAccess::Write(result_, sink, context);
    }

    void
    WriteComponents(const ComponentWriter& writer,
                    milvus::OpContext* context) const override {
        BuiltDictionaryAccess::Write(result_, writer, context);
    }

    std::shared_ptr<extension::Index<Key>>
        IntoIndex(milvus::OpContext* context) && override {
        return BuiltDictionaryAccess::
            Consume<Key, std::shared_ptr<extension::Index<Key>>>(
                result_,
                context,
                []<class Dictionary>(std::unique_ptr<Dictionary> dictionary)
                    -> std::shared_ptr<extension::Index<Key>> {
                    return std::make_shared<BackendIndex<Key, Dictionary>>(
                        std::move(dictionary));
                });
    }

 private:
    BuiltDictionary result_;
};

template <EngineKey Key>
class BuiltinBuilderAdapter final : public extension::Builder<Key> {
 public:
    explicit BuiltinBuilderAdapter(const BuildSpec& spec) : builder_(spec) {
    }

    void
    AddDocuments(const DocumentBatch<Key>& batch,
                 milvus::OpContext* context) override {
        builder_.AddDocuments(batch, context);
    }

    std::unique_ptr<extension::BuiltIndex<Key>>
        Finish(milvus::OpContext* context) && override {
        return std::make_unique<BuiltinBuiltIndex<Key>>(
            std::move(builder_).Finish(context));
    }

 private:
    BuiltinBuilder<Key> builder_;
};

}  // namespace
}  // namespace avocet::detail

namespace avocet::extension {
template <EngineKey Key>
std::unique_ptr<Builder<Key>>
CreateBuiltinBuilder(const BuildSpec& spec) {
    return std::make_unique<detail::BuiltinBuilderAdapter<Key>>(spec);
}
template std::unique_ptr<Builder<bool>>
CreateBuiltinBuilder<bool>(const BuildSpec&);
template std::unique_ptr<Builder<int8_t>>
CreateBuiltinBuilder<int8_t>(const BuildSpec&);
template std::unique_ptr<Builder<int16_t>>
CreateBuiltinBuilder<int16_t>(const BuildSpec&);
template std::unique_ptr<Builder<int32_t>>
CreateBuiltinBuilder<int32_t>(const BuildSpec&);
template std::unique_ptr<Builder<int64_t>>
CreateBuiltinBuilder<int64_t>(const BuildSpec&);
template std::unique_ptr<Builder<float>>
CreateBuiltinBuilder<float>(const BuildSpec&);
template std::unique_ptr<Builder<double>>
CreateBuiltinBuilder<double>(const BuildSpec&);
template std::unique_ptr<Builder<Bytes>>
CreateBuiltinBuilder<Bytes>(const BuildSpec&);
template std::unique_ptr<Builder<Utf8>>
CreateBuiltinBuilder<Utf8>(const BuildSpec&);
}  // namespace avocet::extension
