#pragma once

#include <assert.h>
#include <sstream>
#include <fmt/format.h>
#include <set>
#include <iostream>
#include <map>
#include <memory>
#include <vector>
#include <type_traits>

#include "common/EasyAssert.h"
#include "tantivy-error.h"
#include "tantivy-binding.h"
#include "rust-binding.h"
#include "rust-array.h"
#include "rust-hashmap.h"
#include "index/Utils.h"
#include "tantivy-index-view.h"
#include "cachinglayer/Manager.h"
#include "folly/coro/Task.h"

namespace milvus::index {
struct LoaderTestAccess;
}

namespace milvus::tantivy {
using Map = std::map<std::string, std::string>;

static constexpr const char* DEFAULT_ANALYZER_NAME = "milvus_tokenizer";
static const char* DEFAULT_ANALYZER_PARAMS = "{}";
static constexpr uintptr_t DEFAULT_NUM_THREADS =
    1;  // Every field with index writer will generate a thread, make huge thread amount, wait for refactoring.
static constexpr uintptr_t DEFAULT_OVERALL_MEMORY_BUDGET_IN_BYTES =
    500 * 1024 * 1024;
static constexpr uintptr_t GROWING_TEXT_MEMORY_BUDGET_IN_BYTES =
    15 * 1024 * 1024;

template <typename T>
inline TantivyDataType
guess_data_type() {
    if constexpr (std::is_same_v<T, bool>) {
        return TantivyDataType::Bool;
    }

    if constexpr (std::is_integral_v<T>) {
        return TantivyDataType::I64;
    }

    if constexpr (std::is_floating_point_v<T>) {
        return TantivyDataType::F64;
    }

    // NB: throwing a std::string (fmt::format result) put this outside the
    // exception hierarchy entirely -- catch (std::exception&) could not see
    // it, only catch (...). Throw a typed SegcoreError instead.
    ThrowInfo(milvus::ErrorCode::Unsupported,
              "guess_data_type: unsupported data type: {}",
              typeid(T).name());
}

// One loaded reader and its existing cache accounting, independent of its loader.
struct TantivyReaderResource {
    TantivyIndexView view;
    cachinglayer::ResourceUsage usage;

    cachinglayer::ResourceUsage
    CellByteSize() const {
        return usage;
    }
};

// Query methods remain inherited while callers migrate to CreateView().
struct TantivyIndexWrapper : public TantivyIndexView {
    friend struct milvus::index::LoaderTestAccess;
    using IndexWriter = void*;
    using IndexReader = void*;

    NO_COPY_OR_ASSIGN(TantivyIndexWrapper);

    TantivyIndexWrapper() = default;

    explicit TantivyIndexWrapper(
        std::unique_ptr<cachinglayer::Translator<TantivyReaderResource>> loader,
        milvus::OpContext* context = nullptr)
        : cache_(cachinglayer::Manager::GetInstance().CreateCacheSlot(
              std::move(loader), context)) {
    }

    TantivyIndexWrapper(TantivyIndexWrapper&& other) noexcept {
        writer_ = other.writer_;
        reader_ = std::move(other.reader_);
        cache_ = std::move(other.cache_);
        finished_ = other.finished_;
        path_ = std::move(other.path_);
        other.writer_ = nullptr;
        other.reader_ = nullptr;
        load_in_mmap_ = other.load_in_mmap_;
        analyzer_extra_info_ = std::move(other.analyzer_extra_info_);
        other.finished_ = false;
        other.path_ = "";
    }

    TantivyIndexWrapper&
    operator=(TantivyIndexWrapper&& other) noexcept {
        if (this != &other) {
            free();
            writer_ = other.writer_;
            reader_ = std::move(other.reader_);
            cache_ = std::move(other.cache_);
            path_ = std::move(other.path_);
            finished_ = other.finished_;
            load_in_mmap_ = other.load_in_mmap_;
            analyzer_extra_info_ = std::move(other.analyzer_extra_info_);
            other.writer_ = nullptr;
            other.reader_ = nullptr;
            other.finished_ = false;
            other.path_ = "";
        }
        return *this;
    }

    // create index writer for non-text type.
    TantivyIndexWrapper(const char* field_name,
                        TantivyDataType data_type,
                        const char* path,
                        uint32_t tantivy_index_version,
                        bool inverted_single_semgnent = false,
                        bool enable_user_specified_doc_id = true,
                        uintptr_t num_threads = DEFAULT_NUM_THREADS,
                        uintptr_t overall_memory_budget_in_bytes =
                            DEFAULT_OVERALL_MEMORY_BUDGET_IN_BYTES,
                        bool enable_background_merge = false)
        : path_(path) {
        RustResultWrapper res;
        if (inverted_single_semgnent) {
            AssertInfo(tantivy_index_version == 5,
                       "TantivyIndexWrapper: inverted_single_semgnent only "
                       "support tantivy 5");
            res = RustResultWrapper(tantivy_create_index_with_single_segment(
                field_name, data_type, path));
        } else {
            res = RustResultWrapper(
                tantivy_create_index(field_name,
                                     data_type,
                                     path,
                                     tantivy_index_version,
                                     num_threads,
                                     overall_memory_budget_in_bytes,
                                     enable_user_specified_doc_id,
                                     enable_background_merge));
        }
        AssertTantivyOk(res, "failed to create index: {}", res.result_->error);
        writer_ = res.result_->value.ptr._0;
    }

    // Load a reader; mmap views retain backing_owner until the last view dies.
    // Without an owner the caller must retain the backing files itself.
    explicit TantivyIndexWrapper(const char* path,
                                 bool load_in_mmap,
                                 SetBitsetFn set_bitset,
                                 std::shared_ptr<const void> backing_owner = {})
        : path_(path), load_in_mmap_(load_in_mmap) {
        assert(tantivy_index_exist(path));
        auto reader = std::make_shared<ReaderState>();
        if (load_in_mmap)
            reader->backing_owner = std::move(backing_owner);
        auto res = RustResultWrapper(
            tantivy_load_index(path, load_in_mmap_, set_bitset));
        AssertTantivyOk(res, "failed to load index: {}", res.result_->error);
        reader->handle = res.result_->value.ptr._0;
        reader_ = std::move(reader);
    }

    // create index writer for text type with tokenizer.
    // enable_background_merge: growing segments must keep tantivy's default
    // merge policy (periodic commits would otherwise grow the segment count
    // unbounded); sealed index builds pass false to avoid merge write
    // amplification during their bounded build.
    TantivyIndexWrapper(const char* field_name,
                        bool in_ram,
                        const char* path,
                        uint32_t tantivy_index_version,
                        const char* analyzer_name = DEFAULT_ANALYZER_NAME,
                        const char* analyzer_params = DEFAULT_ANALYZER_PARAMS,
                        const char* analyzer_extra_info = "",
                        uintptr_t num_threads = DEFAULT_NUM_THREADS,
                        uintptr_t overall_memory_budget_in_bytes =
                            DEFAULT_OVERALL_MEMORY_BUDGET_IN_BYTES,
                        bool enable_background_merge = false)
        : path_(path) {
        auto res = RustResultWrapper(
            tantivy_create_text_writer(field_name,
                                       path,
                                       tantivy_index_version,
                                       analyzer_name,
                                       analyzer_params,
                                       analyzer_extra_info,
                                       num_threads,
                                       overall_memory_budget_in_bytes,
                                       in_ram,
                                       enable_background_merge));
        AssertTantivyOk(
            res, "failed to create text writer: {}", res.result_->error);
        writer_ = res.result_->value.ptr._0;
    }

    // create index writer for json key stats
    TantivyIndexWrapper(const char* field_name,
                        const char* path,
                        uint32_t tantivy_index_version,
                        bool in_ram = false,
                        uintptr_t num_threads = DEFAULT_NUM_THREADS,
                        uintptr_t overall_memory_budget_in_bytes =
                            DEFAULT_OVERALL_MEMORY_BUDGET_IN_BYTES)
        : path_(path) {
        auto res = RustResultWrapper(
            tantivy_create_json_key_stats_writer(field_name,
                                                 path,
                                                 tantivy_index_version,
                                                 num_threads,
                                                 overall_memory_budget_in_bytes,
                                                 in_ram));
        AssertTantivyOk(
            res, "failed to create text writer: {}", res.result_->error);
        writer_ = res.result_->value.ptr._0;
    }

    // create index writer for ngram
    TantivyIndexWrapper(const char* field_name,
                        const char* path,
                        uintptr_t min_gram,
                        uintptr_t max_gram,
                        uintptr_t num_threads = DEFAULT_NUM_THREADS,
                        uintptr_t overall_memory_budget_in_bytes =
                            DEFAULT_OVERALL_MEMORY_BUDGET_IN_BYTES)
        : path_(path) {
        auto res = RustResultWrapper(
            tantivy_create_ngram_writer(field_name,
                                        path,
                                        min_gram,
                                        max_gram,
                                        num_threads,
                                        overall_memory_budget_in_bytes));

        AssertTantivyOk(
            res, "failed to create ngram writer: {}", res.result_->error);
        writer_ = res.result_->value.ptr._0;
    }

    // create reader.
    void
    create_reader(SetBitsetFn set_bitset,
                  std::shared_ptr<const void> backing_owner = {}) {
        auto reader = std::make_shared<ReaderState>();
        reader->backing_owner = std::move(backing_owner);
        if (!reader->backing_owner && reader_)
            reader->backing_owner = reader_->backing_owner;
        if (writer_ != nullptr) {
            auto res = RustResultWrapper(
                tantivy_create_reader_from_writer(writer_, set_bitset));
            AssertTantivyOk(res,
                            "failed to create reader from writer: {}",
                            res.result_->error);
            reader->handle = res.result_->value.ptr._0;
            reader_ = std::move(reader);
        } else if (!path_.empty()) {
            assert(tantivy_index_exist(path_.c_str()));
            auto res = RustResultWrapper(
                tantivy_load_index(path_.c_str(), load_in_mmap_, set_bitset));
            AssertTantivyOk(
                res, "failed to load index: {}", res.result_->error);
            reader->handle = res.result_->value.ptr._0;
            reader_ = std::move(reader);
        }
    }

    // Capture the writer's currently committed generation in an independent
    // manual-reload reader. This does not commit the writer, and published
    // snapshots must never call reload().
    std::shared_ptr<TantivyIndexWrapper>
    create_snapshot_reader(SetBitsetFn set_bitset) const {
        AssertInfo(writer_ != nullptr,
                   "snapshot reader requires a live Tantivy writer");
        AssertInfo(reader_ == nullptr,
                   "snapshot reader requires a writer-only wrapper");

        // Allocate before exporting the Rust reader so a C++ allocation
        // failure cannot leak the returned binding.
        auto snapshot = std::make_shared<TantivyIndexWrapper>();
        snapshot->reader_ = std::make_shared<ReaderState>();
        auto res = RustResultWrapper(
            tantivy_create_snapshot_reader_from_writer(writer_, set_bitset));
        AssertTantivyOk(res,
                        "failed to create snapshot reader from writer: {}",
                        res.result_->error);
        snapshot->reader_->handle = res.result_->value.ptr._0;
        AssertInfo(snapshot->ReaderHandle() != nullptr,
                   "snapshot reader creation returned a null reader");
        return snapshot;
    }

    // No I/O: cached Views pin on first query. Context must outlive the View;
    // operations on one View must be serialized.
    TantivyIndexView
    CreateView(milvus::OpContext* context = nullptr) const {
        if (cache_) {
            return TantivyIndexView([cache = cache_, context] {
                if (const auto* cell = cache->TryBorrowCell(0)) {
                    AssertInfo(cell->view.reader_ != nullptr,
                               "cached Tantivy reader is not initialized");
                    return std::shared_ptr<ReaderState>(
                        cache, cell->view.reader_.get());
                }
                auto pin =
                    cachinglayer::SemiInlineGet(cache->PinCells(context, {0}));
                auto* reader = pin->get_ith_cell(0)->view.reader_.get();
                AssertInfo(reader != nullptr,
                           "cached Tantivy reader is not initialized");
                return std::shared_ptr<ReaderState>(std::move(pin), reader);
            });
        }
        AssertInfo(ReaderHandle() != nullptr,
                   "Tantivy view requires an initialized reader");
        return TantivyIndexView(reader_);
    }

    // Retains the resource before suspension; context is borrowed until completion.
    folly::coro::Task<TantivyIndexView>
    PinViewAsync(milvus::OpContext* context = nullptr) const {
        if (!cache_) {
            AssertInfo(ReaderHandle() != nullptr,
                       "Tantivy view requires an initialized reader");
        }
        return PinView(cache_, reader_, context);
    }

    void
    CancelWarmup() const {
        if (cache_) {
            cache_->CancelWarmup();
        }
    }

    ~TantivyIndexWrapper() {
        free();
    }

    void
    set_analyzer_extra_info(std::string analyzer_extra_info) {
        analyzer_extra_info_ = analyzer_extra_info;
    }

    void
    register_tokenizer(const char* tokenizer_name,
                       const char* analyzer_params) {
        if (reader_ != nullptr) {
            auto res = RustResultWrapper(
                tantivy_register_tokenizer(ReaderHandle(),
                                           tokenizer_name,
                                           analyzer_params,
                                           analyzer_extra_info_.c_str()));
            AssertTantivyOk(
                res, "failed to register tokenizer: {}", res.result_->error);
        }
    }

    template <typename T>
    void
    add_data(const T* array, uintptr_t len, int64_t offset_begin) {
        assert(!finished_);

        if constexpr (std::is_same_v<T, bool>) {
            auto res = RustResultWrapper(
                tantivy_index_add_bools(writer_, array, len, offset_begin));
            AssertTantivyOk(res, "failed to add bools: {}", res.result_->error);
            return;
        }

        if constexpr (std::is_same_v<T, int8_t>) {
            auto res = RustResultWrapper(
                tantivy_index_add_int8s(writer_, array, len, offset_begin));
            AssertTantivyOk(res, "failed to add int8s: {}", res.result_->error);
            return;
        }

        if constexpr (std::is_same_v<T, int16_t>) {
            auto res = RustResultWrapper(
                tantivy_index_add_int16s(writer_, array, len, offset_begin));
            AssertTantivyOk(
                res, "failed to add int16s: {}", res.result_->error);
            return;
        }

        if constexpr (std::is_same_v<T, int32_t>) {
            auto res = RustResultWrapper(
                tantivy_index_add_int32s(writer_, array, len, offset_begin));
            AssertTantivyOk(
                res, "failed to add int32s: {}", res.result_->error);
            return;
        }

        if constexpr (std::is_same_v<T, int64_t>) {
            auto res = RustResultWrapper(
                tantivy_index_add_int64s(writer_, array, len, offset_begin));
            AssertTantivyOk(
                res, "failed to add int64s: {}", res.result_->error);
            return;
        }

        if constexpr (std::is_same_v<T, float>) {
            auto res = RustResultWrapper(
                tantivy_index_add_f32s(writer_, array, len, offset_begin));
            AssertTantivyOk(res, "failed to add f32s: {}", res.result_->error);
            return;
        }

        if constexpr (std::is_same_v<T, double>) {
            auto res = RustResultWrapper(
                tantivy_index_add_f64s(writer_, array, len, offset_begin));
            AssertTantivyOk(res, "failed to add f64s: {}", res.result_->error);
            return;
        }

        if constexpr (std::is_same_v<T, std::string>) {
            // TODO: not very efficient, a lot of overhead due to rust-ffi call.
            for (uintptr_t i = 0; i < len; i++) {
                const auto& s = static_cast<const std::string*>(array)[i];
                auto res = RustResultWrapper(tantivy_index_add_string(
                    writer_,
                    reinterpret_cast<const uint8_t*>(s.data()),
                    s.size(),
                    offset_begin + i));
                AssertTantivyOk(
                    res, "failed to add string: {}", res.result_->error);
            }
            return;
        }

        // fmt::format returns a std::string; throwing it means catch
        // (std::exception&) cannot see it, only catch (...). Throw a typed
        // SegcoreError instead.
        ThrowInfo(milvus::ErrorCode::Unsupported,
                  "InvertedIndex.add_data: unsupported data type: {}",
                  typeid(T).name());
    }

    void
    add_json_key_stats_data_by_batch(const char* const* keys,
                                     const int64_t* const* json_offsets,
                                     const uintptr_t* json_offsets_lens,
                                     uintptr_t len_of_lens) {
        assert(!finished_);
        auto res =
            RustResultWrapper(tantivy_index_add_json_key_stats_data_by_batch(
                writer_, keys, json_offsets, json_offsets_lens, len_of_lens));
        AssertTantivyOk(
            res, "failed to add json key stats: {}", res.result_->error);
    }

    template <typename T>
    void
    add_array_data(const T* array, uintptr_t len, int64_t offset) {
        assert(!finished_);

        if constexpr (std::is_same_v<T, bool>) {
            auto res = RustResultWrapper(
                tantivy_index_add_array_bools(writer_, array, len, offset));
            AssertTantivyOk(
                res, "failed to add multi bools: {}", res.result_->error);
            return;
        }

        if constexpr (std::is_same_v<T, int8_t>) {
            auto res = RustResultWrapper(
                tantivy_index_add_array_int8s(writer_, array, len, offset));
            AssertTantivyOk(
                res, "failed to add multi int8s: {}", res.result_->error);
            return;
        }

        if constexpr (std::is_same_v<T, int16_t>) {
            auto res = RustResultWrapper(
                tantivy_index_add_array_int16s(writer_, array, len, offset));
            AssertTantivyOk(
                res, "failed to add multi int16s: {}", res.result_->error);
            return;
        }

        if constexpr (std::is_same_v<T, int32_t>) {
            auto res = RustResultWrapper(
                tantivy_index_add_array_int32s(writer_, array, len, offset));
            AssertTantivyOk(
                res, "failed to add multi int32s: {}", res.result_->error);
            return;
        }

        if constexpr (std::is_same_v<T, int64_t>) {
            auto res = RustResultWrapper(
                tantivy_index_add_array_int64s(writer_, array, len, offset));
            AssertTantivyOk(
                res, "failed to add multi int64s: {}", res.result_->error);
            return;
        }

        if constexpr (std::is_same_v<T, float>) {
            auto res = RustResultWrapper(
                tantivy_index_add_array_f32s(writer_, array, len, offset));
            AssertTantivyOk(
                res, "failed to add multi f32s: {}", res.result_->error);
            return;
        }

        if constexpr (std::is_same_v<T, double>) {
            auto res = RustResultWrapper(
                tantivy_index_add_array_f64s(writer_, array, len, offset));
            AssertTantivyOk(
                res, "failed to add multi f64s: {}", res.result_->error);
            return;
        }

        if constexpr (std::is_same_v<T, std::string>) {
            std::vector<const uint8_t*> ptrs;
            std::vector<uintptr_t> str_lens;
            ptrs.reserve(len);
            str_lens.reserve(len);
            for (uintptr_t i = 0; i < len; i++) {
                ptrs.push_back(
                    reinterpret_cast<const uint8_t*>(array[i].data()));
                str_lens.push_back(array[i].size());
            }
            auto res = RustResultWrapper(tantivy_index_add_array_keywords(
                writer_, ptrs.data(), str_lens.data(), len, offset));
            AssertTantivyOk(
                res, "failed to add multi keywords: {}", res.result_->error);
            return;
        }

        // fmt::format returns a std::string; throwing it means catch
        // (std::exception&) cannot see it, only catch (...). Throw a typed
        // SegcoreError instead.
        ThrowInfo(milvus::ErrorCode::Unsupported,
                  "InvertedIndex.add_array_data: unsupported data type: {}",
                  typeid(T).name());
    }

    template <typename T>
    void
    add_data_by_single_segment_writer(const T* array, uintptr_t len) {
        assert(!finished_);

        if constexpr (std::is_same_v<T, bool>) {
            auto res = RustResultWrapper(
                tantivy_index_add_bools_by_single_segment_writer(
                    writer_, array, len));
            AssertTantivyOk(res, "failed to add bools: {}", res.result_->error);
            return;
        }

        if constexpr (std::is_same_v<T, int8_t>) {
            auto res = RustResultWrapper(
                tantivy_index_add_int8s_by_single_segment_writer(
                    writer_, array, len));
            AssertTantivyOk(res, "failed to add int8s: {}", res.result_->error);
            return;
        }

        if constexpr (std::is_same_v<T, int16_t>) {
            auto res = RustResultWrapper(
                tantivy_index_add_int16s_by_single_segment_writer(
                    writer_, array, len));
            AssertTantivyOk(
                res, "failed to add int16s: {}", res.result_->error);
            return;
        }

        if constexpr (std::is_same_v<T, int32_t>) {
            auto res = RustResultWrapper(
                tantivy_index_add_int32s_by_single_segment_writer(
                    writer_, array, len));
            AssertTantivyOk(
                res, "failed to add int32s: {}", res.result_->error);
            return;
        }

        if constexpr (std::is_same_v<T, int64_t>) {
            auto res = RustResultWrapper(
                tantivy_index_add_int64s_by_single_segment_writer(
                    writer_, array, len));
            AssertTantivyOk(
                res, "failed to add int64s: {}", res.result_->error);
            return;
        }

        if constexpr (std::is_same_v<T, float>) {
            auto res = RustResultWrapper(
                tantivy_index_add_f32s_by_single_segment_writer(
                    writer_, array, len));
            AssertTantivyOk(res, "failed to add f32s: {}", res.result_->error);
            return;
        }

        if constexpr (std::is_same_v<T, double>) {
            auto res = RustResultWrapper(
                tantivy_index_add_f64s_by_single_segment_writer(
                    writer_, array, len));
            AssertTantivyOk(res, "failed to add f64s: {}", res.result_->error);
            return;
        }

        if constexpr (std::is_same_v<T, std::string>) {
            // TODO: not very efficient, a lot of overhead due to rust-ffi call.
            for (uintptr_t i = 0; i < len; i++) {
                const auto& s = static_cast<const std::string*>(array)[i];
                auto res = RustResultWrapper(
                    tantivy_index_add_string_by_single_segment_writer(
                        writer_,
                        reinterpret_cast<const uint8_t*>(s.data()),
                        s.size()));
                AssertTantivyOk(
                    res, "failed to add string: {}", res.result_->error);
            }
            return;
        }

        // fmt::format returns a std::string; throwing it means catch
        // (std::exception&) cannot see it, only catch (...). Throw a typed
        // SegcoreError instead.
        ThrowInfo(milvus::ErrorCode::Unsupported,
                  "InvertedIndex.add_data: unsupported data type: {}",
                  typeid(T).name());
    }

    template <typename T>
    void
    add_array_data_by_single_segment_writer(const T* array, uintptr_t len) {
        assert(!finished_);

        if constexpr (std::is_same_v<T, bool>) {
            auto res = RustResultWrapper(
                tantivy_index_add_array_bools_by_single_segment_writer(
                    writer_, array, len));
            AssertTantivyOk(
                res, "failed to add multi bools: {}", res.result_->error);
            return;
        }

        if constexpr (std::is_same_v<T, int8_t>) {
            auto res = RustResultWrapper(
                tantivy_index_add_array_int8s_by_single_segment_writer(
                    writer_, array, len));
            AssertTantivyOk(
                res, "failed to add multi int8s: {}", res.result_->error);
            return;
        }

        if constexpr (std::is_same_v<T, int16_t>) {
            auto res = RustResultWrapper(
                tantivy_index_add_array_int16s_by_single_segment_writer(
                    writer_, array, len));
            AssertTantivyOk(
                res, "failed to add multi int16s: {}", res.result_->error);
            return;
        }

        if constexpr (std::is_same_v<T, int32_t>) {
            auto res = RustResultWrapper(
                tantivy_index_add_array_int32s_by_single_segment_writer(
                    writer_, array, len));
            AssertTantivyOk(
                res, "failed to add multi int32s: {}", res.result_->error);
            return;
        }

        if constexpr (std::is_same_v<T, int64_t>) {
            auto res = RustResultWrapper(
                tantivy_index_add_array_int64s_by_single_segment_writer(
                    writer_, array, len));
            AssertTantivyOk(
                res, "failed to add multi int64s: {}", res.result_->error);
            return;
        }

        if constexpr (std::is_same_v<T, float>) {
            auto res = RustResultWrapper(
                tantivy_index_add_array_f32s_by_single_segment_writer(
                    writer_, array, len));
            AssertTantivyOk(
                res, "failed to add multi f32s: {}", res.result_->error);
            return;
        }

        if constexpr (std::is_same_v<T, double>) {
            auto res = RustResultWrapper(
                tantivy_index_add_array_f64s_by_single_segment_writer(
                    writer_, array, len));
            AssertTantivyOk(
                res, "failed to add multi f64s: {}", res.result_->error);
            return;
        }

        if constexpr (std::is_same_v<T, std::string>) {
            std::vector<const uint8_t*> ptrs;
            std::vector<uintptr_t> str_lens;
            ptrs.reserve(len);
            str_lens.reserve(len);
            for (uintptr_t i = 0; i < len; i++) {
                ptrs.push_back(
                    reinterpret_cast<const uint8_t*>(array[i].data()));
                str_lens.push_back(array[i].size());
            }
            auto res = RustResultWrapper(
                tantivy_index_add_array_keywords_by_single_segment_writer(
                    writer_, ptrs.data(), str_lens.data(), len));
            AssertTantivyOk(
                res, "failed to add multi keywords: {}", res.result_->error);
            return;
        }

        // fmt::format returns a std::string; throwing it means catch
        // (std::exception&) cannot see it, only catch (...). Throw a typed
        // SegcoreError instead.
        ThrowInfo(milvus::ErrorCode::Unsupported,
                  "InvertedIndex.add_array_data: unsupported data type: {}",
                  typeid(T).name());
    }

    inline void
    finish() {
        if (finished_) {
            return;
        }

        // Null writer_ before the FFI call because tantivy_finish_index
        // always consumes (frees) the Rust-side IndexWriterWrapper via
        // Box::from_raw, regardless of success or failure.  If we leave
        // writer_ pointing at the now-freed memory and the AssertInfo
        // below throws, the destructor path will call free() on a
        // dangling pointer (use-after-free / SEGFAULT).
        auto w = writer_;
        writer_ = nullptr;
        auto res = RustResultWrapper(tantivy_finish_index(w));
        AssertTantivyOk(res, "failed to finish index: {}", res.result_->error);
        finished_ = true;
    }

    inline void
    commit() {
        if (writer_ != nullptr) {
            auto res = RustResultWrapper(tantivy_commit_index(writer_));
            AssertTantivyOk(
                res, "failed to commit index: {}", res.result_->error);
        }
    }

    inline void
    rollback() {
        AssertInfo(writer_ != nullptr,
                   "cannot rollback an index without a writer");
        auto res = RustResultWrapper(tantivy_rollback_index(writer_));
        AssertTantivyOk(
            res, "failed to rollback index: {}", res.result_->error);
    }

    inline void
    reload() {
        if (reader_ != nullptr) {
            auto res = RustResultWrapper(tantivy_reload_index(ReaderHandle()));
            AssertTantivyOk(
                res, "failed to reload index: {}", res.result_->error);
        }
    }


 public:
    inline IndexWriter
    get_writer() {
        return writer_;
    }

    inline IndexReader
    get_reader() {
        return ReaderHandle();
    }

    void
    free() {
        if (writer_ != nullptr) {
            tantivy_free_index_writer(writer_);
            writer_ = nullptr;
        }

        reader_.reset();
        cache_.reset();
    }

 private:
    static folly::coro::Task<TantivyIndexView>
    PinView(
        std::shared_ptr<cachinglayer::CacheSlot<TantivyReaderResource>> cache,
        std::shared_ptr<ReaderState> reader,
        milvus::OpContext* context) {
        if (cache) {
            if (const auto* cell = cache->TryBorrowCell(0)) {
                reader = std::shared_ptr<ReaderState>(cache,
                                                      cell->view.reader_.get());
            } else {
                auto pin = co_await cache->PinCells(context, {0});
                auto* state = pin->get_ith_cell(0)->view.reader_.get();
                reader = std::shared_ptr<ReaderState>(std::move(pin), state);
            }
        }
        AssertInfo(reader != nullptr,
                   "cached Tantivy reader is not initialized");
        co_return TantivyIndexView(std::move(reader));
    }

    void
    check_search() {
        // TODO
    }

 private:
    std::shared_ptr<cachinglayer::CacheSlot<TantivyReaderResource>> cache_;
    bool finished_ = false;
    IndexWriter writer_ = nullptr;
    std::string path_;
    bool load_in_mmap_ = true;
    std::string analyzer_extra_info_ = "";
};
}  // namespace milvus::tantivy
