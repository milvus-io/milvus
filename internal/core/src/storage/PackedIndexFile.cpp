// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "storage/PackedIndexFile.h"
#include "folly/coro/BlockingWait.h"
#include "folly/coro/WithCancellation.h"

#include <cstring>
#include <limits>
#include <memory>
#include <utility>
#include "cachinglayer/Manager.h"
#include "folly/ScopeGuard.h"
#include "storage/Crc32cUtil.h"
#include "storage/EntryStreamUtils.h"
#include "storage/JsonParser.h"
#include "storage/JsonStorage.h"

namespace milvus::storage {
namespace {
// Shared allocations survive object destruction while weak owners still exist.
template <typename T>
class SharedOwnerAllocator {
 public:
    using value_type = T;
    SharedOwnerAllocator() : manager_(&cachinglayer::Manager::GetInstance()) {
    }
    template <typename U>
    SharedOwnerAllocator(const SharedOwnerAllocator<U>& other) noexcept
        : manager_(other.manager_) {
    }
    T*
    allocate(size_t count) {
        if (count > static_cast<size_t>(INT64_MAX) / sizeof(T))
            ThrowInfo(InsufficientResource,
                      "packed shared allocation exceeds resource limits");
        const cachinglayer::ResourceUsage usage{
            static_cast<int64_t>(count * sizeof(T)), 0};
        if (!manager_->ReserveLoadingResourceWithTimeout(
                usage, std::chrono::milliseconds(0)))
            ThrowInfo(InsufficientResource,
                      "packed shared allocation exceeds available memory");
        auto refund =
            folly::makeGuard([&] { manager_->ReleaseLoadingResource(usage); });
        auto* result = std::allocator<T>{}.allocate(count);
        auto release = folly::makeGuard(
            [&] { std::allocator<T>{}.deallocate(result, count); });
        manager_->ChargeLoadedResource(usage);
        release.dismiss();
        return result;
    }
    void
    deallocate(T* pointer, size_t count) noexcept {
        std::allocator<T>{}.deallocate(pointer, count);
        manager_->RefundLoadedResource(
            {static_cast<int64_t>(count * sizeof(T)), 0});
    }
    template <typename U>
    bool
    operator==(const SharedOwnerAllocator<U>& other) const noexcept {
        return manager_ == other.manager_;
    }

 private:
    template <typename>
    friend class SharedOwnerAllocator;
    cachinglayer::Manager* manager_;
};

// Charge temporary read buffers before allocation, including overlapping growth buffers.
class LoadingMemoryResource final : public std::pmr::memory_resource {
 private:
    void*
    do_allocate(size_t bytes, size_t alignment) override {
        if (bytes > static_cast<size_t>(INT64_MAX))
            ThrowInfo(InsufficientResource,
                      "packed read scratch exceeds resource limits");
        const cachinglayer::ResourceUsage usage{static_cast<int64_t>(bytes), 0};
        if (!manager_.ReserveLoadingResourceWithTimeout(
                usage, std::chrono::milliseconds(0)))
            ThrowInfo(InsufficientResource,
                      "packed read scratch exceeds available memory");
        auto refund =
            folly::makeGuard([&] { manager_.ReleaseLoadingResource(usage); });
        auto* result = upstream_->allocate(bytes, alignment);
        refund.dismiss();
        return result;
    }
    void
    do_deallocate(void* p, size_t bytes, size_t alignment) override {
        upstream_->deallocate(p, bytes, alignment);
        manager_.ReleaseLoadingResource({static_cast<int64_t>(bytes), 0});
    }
    bool
    do_is_equal(
        const std::pmr::memory_resource& other) const noexcept override {
        return this == &other;
    }
    cachinglayer::Manager& manager_ = cachinglayer::Manager::GetInstance();
    std::pmr::memory_resource* const upstream_ =
        std::pmr::get_default_resource();
};

// A validation pass records array sizes and the cleanup stack's required depth.
struct MetadataJsonPlan
    : rapidjson::BaseReaderHandler<rapidjson::UTF8<>, MetadataJsonPlan> {
    explicit MetadataJsonPlan(std::pmr::memory_resource& scratch)
        : arrays(&scratch), parents(&scratch) {
    }
    bool
    StartObject() {
        if (parents.empty())
            root_is_object = true;
        parents.push_back(SIZE_MAX);
        max_depth = std::max(max_depth, parents.size());
        return true;
    }
    bool
    StartArray() {
        const auto index = arrays.size();
        arrays.push_back(0);
        parents.push_back(index);
        max_depth = std::max(max_depth, parents.size());
        return true;
    }
    bool
    EndObject(rapidjson::SizeType) {
        parents.pop_back();
        return true;
    }
    bool
    EndArray(rapidjson::SizeType count) {
        arrays[parents.back()] = count;
        parents.pop_back();
        return true;
    }
    std::pmr::vector<size_t> arrays, parents;
    size_t max_depth = 0;
    bool root_is_object = false;
};

// Construct only the existing public JSON representation, after reserving each value.
template <typename Reserve, typename Refund>
class MetadataJsonBuilder : public rapidjson::BaseReaderHandler<
                                rapidjson::UTF8<>,
                                MetadataJsonBuilder<Reserve, Refund>> {
 public:
    using Json = nlohmann::json;
    MetadataJsonBuilder(Json& root,
                        std::span<Json*> cleanup,
                        const MetadataJsonPlan& plan,
                        std::pmr::memory_resource& scratch,
                        const folly::CancellationToken& token,
                        const Reserve& reserve,
                        const Refund& refund)
        : root_(root),
          cleanup_(cleanup),
          plan_(plan),
          parents_(&scratch),
          token_(token),
          reserve_(reserve),
          refund_(refund) {
        parents_.reserve(plan.max_depth);
    }
    bool
    Null() {
        Slot() = nullptr;
        return true;
    }
    bool
    Bool(bool value) {
        Slot() = value;
        return true;
    }
    bool
    Int(int value) {
        Slot() = value;
        return true;
    }
    bool
    Uint(unsigned value) {
        Slot() = value;
        return true;
    }
    bool
    Int64(int64_t value) {
        Slot() = value;
        return true;
    }
    bool
    Uint64(uint64_t value) {
        Slot() = value;
        return true;
    }
    bool
    Double(double value) {
        Slot() = value;
        return true;
    }
    bool
    String(const char* data, rapidjson::SizeType size, bool) {
        auto& value = Slot();
        reserve_(sizeof(Json::string_t) + size + 1);
        value = std::string(data, size);
        return true;
    }
    bool
    Key(const char* data, rapidjson::SizeType size, bool) {
        ThrowIfCancelled(token_, "build packed metadata JSON");
        auto& object =
            parents_.back().value->template get_ref<Json::object_t&>();
        const std::string_view key(data, size);
        if (const auto existing = object.find(key); existing != object.end()) {
            refund_(detail::ClearParsedJson(existing->second, cleanup_));
            object_slot_ = &existing->second;
        } else {
            reserve_(detail::kJsonMapNodeBytes + size + 1);
            object_slot_ =
                &object.try_emplace(std::string(key), nullptr).first->second;
        }
        return true;
    }
    bool
    StartObject() {
        auto& value = Slot();
        reserve_(sizeof(Json::object_t));
        value = Json::object();
        parents_.push_back({&value, 0});
        return true;
    }
    bool
    StartArray() {
        auto& value = Slot();
        const auto size = plan_.arrays[array_++];
        reserve_(sizeof(Json::array_t) + size * sizeof(Json));
        value = Json::array();
        value.template get_ref<Json::array_t&>().resize(size);
        parents_.push_back({&value, 0});
        return true;
    }
    bool
    EndObject(rapidjson::SizeType) {
        parents_.pop_back();
        return true;
    }
    bool
    EndArray(rapidjson::SizeType) {
        parents_.pop_back();
        return true;
    }

 private:
    Json&
    Slot() {
        ThrowIfCancelled(token_, "build packed metadata JSON");
        if (parents_.empty())
            return root_;
        auto& parent = parents_.back();
        if (parent.value->is_object())
            return *object_slot_;
        return parent.value->template get_ref<Json::array_t&>()[parent.next++];
    }
    struct Frame {
        Json* value;
        size_t next;
    };
    Json& root_;
    std::span<Json*> cleanup_;
    const MetadataJsonPlan& plan_;
    std::pmr::vector<Frame> parents_;
    const folly::CancellationToken& token_;
    const Reserve& reserve_;
    const Refund& refund_;
    Json* object_slot_ = nullptr;
    size_t array_ = 0;
};

// Both passes borrow raw input; cleanup storage outlives the finished JSON owner.
template <typename Reserve, typename Refund>
void
ParseMetadataJson(std::span<const uint8_t> bytes,
                  nlohmann::json& output,
                  std::vector<nlohmann::json*>& cleanup,
                  std::pmr::memory_resource& scratch,
                  const folly::CancellationToken& token,
                  const Reserve& reserve,
                  const Refund& refund) {
    MetadataJsonPlan plan(scratch);
    detail::ReadJson(bytes, scratch, token, plan);
    if (!plan.root_is_object)
        ThrowInfo(DataFormatBroken, "packed index metadata must be an object");
    std::pmr::vector<size_t>(&scratch).swap(plan.parents);
    if (plan.max_depth >
        static_cast<size_t>(INT64_MAX) / sizeof(nlohmann::json*))
        ThrowInfo(InsufficientResource,
                  "packed metadata cleanup stack exceeds resource limits");
    reserve(plan.max_depth * sizeof(nlohmann::json*));
    cleanup.resize(plan.max_depth);
    MetadataJsonBuilder builder(
        output, std::span(cleanup), plan, scratch, token, reserve, refund);
    detail::ReadJson(bytes, scratch, token, builder);
}

// Complete a bounded range and drain each source request before releasing scratch.
template <bool Async>
folly::coro::Task<void>
ReadExactly(InputStream& input,
            void* output,
            size_t offset,
            size_t size,
            const folly::CancellationToken& token) {
    auto* bytes = static_cast<uint8_t*>(output);
    while (size != 0) {
        ThrowIfCancelled(token, "read packed index range");
        size_t count;
        if constexpr (Async)
            count = co_await folly::coro::co_withCancellation(
                folly::CancellationToken{},
                input.ReadAtAsync(bytes, offset, size));
        else
            count = input.ReadAt(bytes, offset, size);
        ThrowIfCancelled(token, "read packed index range");
        if (count == 0 || count > size)
            ThrowInfo(FileReadFailed, "invalid packed index read length");
        bytes += count;
        offset += count;
        size -= count;
    }
    co_return;
}
}  // namespace

struct PackedIndexFile::MetadataCharge {
    explicit MetadataCharge(int64_t initial)
        : manager(cachinglayer::Manager::GetInstance()) {
        Add(initial);
    }
    MetadataCharge(const MetadataCharge&) = delete;
    MetadataCharge&
    operator=(const MetadataCharge&) = delete;
    // Transfer the reservation without another admission or refund.
    MetadataCharge(MetadataCharge&& other) noexcept
        : manager(other.manager),
          bytes(std::exchange(other.bytes, 0)),
          loaded(other.loaded) {
    }
    void
    Add(size_t count) {
        if (count > static_cast<uint64_t>(INT64_MAX - bytes))
            ThrowInfo(InsufficientResource,
                      "packed metadata owners exceed resource limits");
        if (count &&
            !manager.ReserveLoadingResourceWithTimeout(
                {static_cast<int64_t>(count), 0}, std::chrono::milliseconds(0)))
            ThrowInfo(InsufficientResource,
                      "packed metadata owners exceed available memory");
        bytes += count;
    }
    void
    Remove(size_t count) {
        if (!count)
            return;
        AssertInfo(count <= static_cast<uint64_t>(bytes),
                   "packed metadata refund exceeds reservation");
        manager.ReleaseLoadingResource({static_cast<int64_t>(count), 0});
        bytes -= count;
    }
    void
    Publish() {
        manager.ChargeLoadedResource({bytes, 0});
        manager.ReleaseLoadingResource({bytes, 0});
        loaded = true;
    }
    ~MetadataCharge() {
        if (!bytes)
            return;
        if (loaded)
            manager.RefundLoadedResource({bytes, 0});
        else
            manager.ReleaseLoadingResource({bytes, 0});
    }
    cachinglayer::Manager& manager;
    int64_t bytes = 0;
    bool loaded = false;
};

PackedIndexFile::~PackedIndexFile() {
    detail::ClearParsedJson(metadata_, metadata_cleanup_);
}

class PackedIndexFile::EntryStream final : public InputStream {
 public:
    EntryStream(std::shared_ptr<const PackedIndexFile> file,
                const EntryMeta& entry)
        : file_(std::move(file)), entry_(entry) {
    }
    size_t
    Size() const override {
        return entry_.plaintext_size;
    }
    bool
    Seek(int64_t offset) override {
        if (offset < 0 || static_cast<uint64_t>(offset) > Size())
            return false;
        position_ = offset;
        return true;
    }
    size_t
    Tell() const override {
        return position_;
    }
    bool
    Eof() const override {
        return position_ == Size();
    }
    size_t
    Read(void* output, size_t size) override {
        const auto count = ReadAt(output, position_, size);
        position_ += count;
        return count;
    }
    size_t
    ReadAt(void* output, size_t offset, size_t size) override {
        return file_->ReadAt(entry_, output, offset, size);
    }
    folly::SemiFuture<size_t>
    ReadAtAsync(void* output, size_t offset, size_t size) override {
        return file_->ReadAtImpl<true>(entry_, output, offset, size, {}).semi();
    }
    size_t
    Read(int, size_t) override {
        ThrowInfo(Unsupported,
                  "packed entry input does not copy to file descriptors");
    }

 private:
    std::shared_ptr<const PackedIndexFile> file_;
    const EntryMeta& entry_;
    size_t position_ = 0;
};

std::shared_ptr<PackedIndexFile>
PackedIndexFile::Open(std::shared_ptr<InputStream> input,
                      int64_t collection_id,
                      std::shared_ptr<plugin::ICipherPlugin> cipher,
                      folly::CancellationToken token) {
    return folly::coro::blockingWait(OpenImpl<false>(
        std::move(input), collection_id, std::move(cipher), std::move(token)));
}

folly::coro::Task<std::shared_ptr<PackedIndexFile>>
PackedIndexFile::OpenAsync(std::shared_ptr<InputStream> input,
                           int64_t collection_id,
                           std::shared_ptr<plugin::ICipherPlugin> cipher,
                           folly::CancellationToken token) {
    return OpenImpl<true>(
        std::move(input), collection_id, std::move(cipher), std::move(token));
}

// Share parsing and ownership; only the input I/O method differs.
template <bool Async>
folly::coro::Task<std::shared_ptr<PackedIndexFile>>
PackedIndexFile::OpenImpl(std::shared_ptr<InputStream> input,
                          int64_t collection_id,
                          std::shared_ptr<plugin::ICipherPlugin> cipher,
                          folly::CancellationToken token) {
    if constexpr (Async)
        token = folly::cancellation_token_merge(
            token, co_await folly::coro::co_current_cancellation_token);
    AssertInfo(input != nullptr, "packed input stream must not be null");
    ThrowIfCancelled(token, "open packed index");
    const auto size = input->Size();
    if (size > static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) ||
        size < MILVUS_V3_MAGIC_SIZE + MILVUS_V3_FOOTER_SIZE)
        ThrowInfo(DataFormatBroken, "invalid packed index size {}", size);
    char magic[MILVUS_V3_MAGIC_SIZE];
    co_await ReadExactly<Async>(*input, magic, 0, sizeof(magic), token);
    if (std::memcmp(magic, MILVUS_V3_MAGIC, sizeof(magic)) != 0)
        ThrowInfo(DataFormatBroken, "invalid packed index magic");
    struct SharedFile : PackedIndexFile {
        SharedFile() : PackedIndexFile() {
        }
    };
    std::shared_ptr<PackedIndexFile> file =
        std::allocate_shared<SharedFile>(SharedOwnerAllocator<SharedFile>{});
    MetadataCharge charge(sizeof(MetadataCharge));
    file->metadata_charge_ =
        std::make_unique<MetadataCharge>(std::move(charge));
    file->input_ = std::move(input);
    LoadingMemoryResource scratch;
    const auto reserve_directory = [&](size_t bytes) {
        file->metadata_charge_->Add(bytes);
    };
    if constexpr (Async)
        std::tie(file->directory_, file->encryption_) =
            co_await ReadIndexEntryDirectoryAsync(
                file->input_, size, token, scratch, reserve_directory);
    else
        std::tie(file->directory_, file->encryption_) = ReadIndexEntryDirectory(
            file->input_, size, token, scratch, reserve_directory);
    file->collection_id_ = collection_id;
    file->cipher_ = std::move(cipher);
    if (file->encryption_ && !file->cipher_)
        ThrowInfo(ConfigInvalid,
                  "cipher plugin required for encrypted packed index");
    const auto& entry = file->directory_.At(MILVUS_V3_META_ENTRY_NAME);
    if (entry.plaintext_size > std::numeric_limits<rapidjson::SizeType>::max())
        ThrowInfo(Unsupported,
                  "packed metadata exceeds JSON reader size limit");
    std::pmr::vector<uint8_t> bytes(entry.plaintext_size, &scratch);
    size_t done = 0;
    while (done < bytes.size()) {
        const auto count = co_await file->ReadAtImpl<Async>(
            entry, bytes.data() + done, done, bytes.size() - done, token);
        if (count == 0)
            ThrowInfo(FileReadFailed, "short packed index metadata");
        done += count;
    }
    if (Crc32cValue(bytes.data(), bytes.size()) != entry.expected_crc)
        ThrowInfo(DataFormatBroken, "packed index metadata CRC mismatch");
    ParseMetadataJson(
        bytes,
        file->metadata_,
        file->metadata_cleanup_,
        scratch,
        token,
        [&](size_t bytes) { file->metadata_charge_->Add(bytes); },
        [&](size_t bytes) { file->metadata_charge_->Remove(bytes); });
    ThrowIfCancelled(token, "open packed index");
    file->metadata_charge_->Publish();
    co_return file;
}

std::shared_ptr<InputStream>
PackedIndexFile::OpenEntry(std::string_view name) const {
    const auto& entry = directory_.At(name);
    return std::allocate_shared<EntryStream>(
        SharedOwnerAllocator<EntryStream>{}, shared_from_this(), entry);
}

// The format parser has already checked physical bounds and contiguous slice coverage.
size_t
PackedIndexFile::ReadAt(const EntryMeta& entry,
                        void* output,
                        size_t offset,
                        size_t size,
                        const folly::CancellationToken& token) const {
    return folly::coro::blockingWait(
        ReadAtImpl<false>(entry, output, offset, size, token));
}

template <bool Async>
folly::coro::Task<size_t>
PackedIndexFile::ReadAtImpl(const EntryMeta& entry,
                            void* output,
                            size_t offset,
                            size_t size,
                            folly::CancellationToken token) const {
    ThrowIfCancelled(token, "read packed entry");
    if (offset >= entry.plaintext_size || size == 0)
        co_return 0;
    const auto count = std::min(size, entry.plaintext_size - offset);
    AssertInfo(output != nullptr, "packed read destination must not be null");
    if (const auto* plain = std::get_if<PlainEntrySource>(&entry.source)) {
        size_t actual;
        if constexpr (Async)
            actual = co_await folly::coro::co_withCancellation(
                folly::CancellationToken{},
                input_->ReadAtAsync(
                    output, plain->remote_offset + offset, count));
        else
            actual =
                input_->ReadAt(output, plain->remote_offset + offset, count);
        ThrowIfCancelled(token, "read packed entry");
        if (actual > count)
            ThrowInfo(FileReadFailed, "packed input returned too many bytes");
        co_return actual;
    }
    const auto& slices = std::get<EncryptedEntrySource>(entry.source).slices;
    auto it = std::lower_bound(
        slices.begin(),
        slices.end(),
        offset,
        [](const auto& slice, size_t position) {
            return slice.plaintext_offset + slice.plaintext_bytes <= position;
        });
    auto decryptor = cipher_->GetDecryptor(
        encryption_->ez_id, collection_id_, encryption_->edek);
    if (!decryptor)
        ThrowInfo(ConfigInvalid, "cipher plugin returned no decryptor");
    size_t max_ciphertext = 0, max_plaintext = 0;
    for (auto slice = it;
         slice != slices.end() && slice->plaintext_offset < offset + count;
         ++slice) {
        max_ciphertext = std::max(max_ciphertext, slice->remote_bytes);
        max_plaintext = std::max(max_plaintext, slice->plaintext_bytes);
    }
    constexpr auto max = static_cast<size_t>(INT64_MAX);
    if (max_plaintext >= max || max_ciphertext > max - max_plaintext - 1)
        ThrowInfo(InsufficientResource,
                  "encrypted packed scratch exceeds resource limits");
    const cachinglayer::ResourceUsage usage{
        static_cast<int64_t>(max_ciphertext + max_plaintext + 1), 0};
    auto& manager = cachinglayer::Manager::GetInstance();
    // Callers may already hold cache pages; do not wait indefinitely for scratch.
    if (!manager.ReserveLoadingResourceWithTimeout(
            usage, std::chrono::milliseconds(0)))
        ThrowInfo(InsufficientResource,
                  "encrypted packed scratch exceeds available memory");
    auto refund =
        folly::makeGuard([&] { manager.ReleaseLoadingResource(usage); });
    // Allocate the largest buffer once, avoiding old/new capacity overlap on growth.
    std::vector<uint8_t> ciphertext(max_ciphertext);
    size_t copied = 0;
    // shortcut: overlapping reads decrypt again; add shared slices before production use with encrypted on-demand reads.
    while (copied < count) {
        if (it == slices.end())
            ThrowInfo(DataFormatBroken,
                      "packed encrypted slices do not cover read");
        ciphertext.resize(it->remote_bytes);
        co_await ReadExactly<Async>(*input_,
                                    ciphertext.data(),
                                    it->remote_offset,
                                    ciphertext.size(),
                                    token);
        const auto plaintext =
            decryptor->Decrypt(ciphertext.data(), ciphertext.size());
        ThrowIfCancelled(token, "decrypt packed entry");
        if (plaintext.size() != it->plaintext_bytes)
            ThrowInfo(DataFormatBroken, "decrypted packed slice size mismatch");
        const auto begin = offset + copied - it->plaintext_offset;
        const auto length = std::min(count - copied, plaintext.size() - begin);
        std::memcpy(static_cast<uint8_t*>(output) + copied,
                    plaintext.data() + begin,
                    length);
        copied += length;
        ++it;
    }
    co_return count;
}
}  // namespace milvus::storage
