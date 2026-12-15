// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include <cxxabi.h>
#include "common/FastMem.h"
#include <string.h>
#include <unistd.h>
#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <exception>
#include <filesystem>
#include <future>
#include <iosfwd>
#include <memory>
#include <limits>
#include <optional>
#include <stdexcept>
#include <tuple>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "arrow/api.h"
#include "arrow/buffer.h"
#include "arrow/filesystem/filesystem.h"
#include "arrow/io/memory.h"
#include "arrow/util/bitmap_ops.h"
#include "arrow/util/thread_pool.h"
#include "boost/filesystem/path.hpp"
#include "common/Common.h"
#include "common/Consts.h"
#include "common/EasyAssert.h"
#include "common/FieldData.h"
#include "common/FieldDataInterface.h"
#include "common/TypeTraits.h"
#include "common/Types.h"
#include "common/VectorArray.h"
#include "common/VectorTrait.h"
#include "filemanager/FileManager.h"
#include "fmt/core.h"
#include "glog/logging.h"
#include "index/Meta.h"
#include "index/Utils.h"
#include "knowhere/sparse_utils.h"
#include "log/Log.h"
#include "milvus-storage/filesystem/fs.h"
#include "nlohmann/json.hpp"
#include "pb/schema.pb.h"
#include "storage/ChunkManager.h"
#include "storage/DataCodec.h"
#include "storage/DiskFileManagerImpl.h"
#include "storage/FileManager.h"
#include "storage/FileWriter.h"
#include "storage/LocalChunkManager.h"
#include "storage/LocalChunkManagerSingleton.h"
#include "storage/RemoteOutputStream.h"
#include "storage/StatusToErrorCode.h"
#include "storage/ThreadPool.h"
#include "storage/ThreadPools.h"
#include "storage/Types.h"
#include "storage/Util.h"

namespace milvus::storage {

namespace {
std::atomic<uint64_t> g_file_path_generation{0};

// A complete read may contain only the suffix written after a field was added.
// Align valid vector IDs to their segment offsets before persisting the bitmap.
bool
AdmitNullableVectorRows(const Config& config,
                        uint32_t valid_rows,
                        uint64_t& decoded_rows,
                        std::vector<uint8_t>& bitmap) {
    if (!config.contains(MIN_EFFECTIVE_ROWS_KEY)) {
        return true;
    }
    const auto expected_rows = config.at(INDEX_NUM_ROWS_KEY).get<int64_t>();
    if (expected_rows < 0 ||
        decoded_rows > static_cast<uint64_t>(expected_rows)) {
        ThrowInfo(DataFormatBroken,
                  "decoded more than {} vector rows",
                  expected_rows);
    }
    if (valid_rows < config.at(MIN_EFFECTIVE_ROWS_KEY).get<int64_t>()) {
        return false;
    }
    const auto prefix = expected_rows - decoded_rows;
    if (prefix > 0) {
        std::vector<uint8_t> aligned(
            arrow::bit_util::BytesForBits(expected_rows), 0);
        arrow::internal::CopyBitmap(
            bitmap.data(), 0, decoded_rows, aligned.data(), prefix);
        bitmap.swap(aligned);
        decoded_rows = expected_rows;
    }
    return true;
}

// The index ID domain of an element-level VectorArray is its logical
// elements, excluding null parent rows; the staged payload stays compact.
void
AppendVectorArrayElementValidity(const FieldDataPtr& data,
                                 bool element_nullable,
                                 std::vector<uint8_t>& bitmap,
                                 uint64_t& logical_elements) {
    const auto* rows = dynamic_cast<const FieldData<VectorArray>*>(data.get());
    AssertInfo(rows != nullptr, "expected VECTOR_ARRAY field data");
    for (size_t row = 0; row < data->get_valid_rows(); ++row) {
        const auto* value = rows->value_at(row);
        if (value->length() < value->physical_length()) {
            ThrowInfo(ErrorCode::DataFormatBroken,
                      "VECTOR_ARRAY logical length is smaller than payload");
        }
        const auto logical = static_cast<uint64_t>(value->length());
        if (logical >
            std::numeric_limits<size_t>::max() - 7 - logical_elements) {
            ThrowInfo(ErrorCode::DataFormatBroken,
                      "VECTOR_ARRAY element validity byte count overflows");
        }
        const auto next = logical_elements + logical;
        if (!element_nullable) {
            if (value->is_element_nullable() ||
                value->length() != value->physical_length()) {
                ThrowInfo(
                    ErrorCode::DataFormatBroken,
                    "non-element-nullable VECTOR_ARRAY contains null elements");
            }
        } else {
            bitmap.resize((next + 7) / 8, 0);
            const auto validity = value->element_validity_view();
            size_t valid = 0;
            for (size_t i = 0; i < logical; ++i) {
                if (!value->is_element_nullable() || validity[i]) {
                    const auto bit = logical_elements + i;
                    bitmap[bit >> 3] |= uint8_t{1} << (bit & 7);
                    ++valid;
                }
            }
            if (valid != static_cast<size_t>(value->physical_length())) {
                ThrowInfo(
                    ErrorCode::DataFormatBroken,
                    "VECTOR_ARRAY element validity disagrees with payload");
            }
        }
        logical_elements = next;
    }
}

}  // namespace

class DiskFileManagerImpl::BufferedOutput final : public milvus::OutputStream {
 public:
    explicit BufferedOutput(size_t expected_size) {
        AssertInfo(expected_size <= std::numeric_limits<int64_t>::max(),
                   "buffered index output size exceeds int64");
        auto result = arrow::AllocateResizableBuffer(expected_size);
        if (!result.ok()) {
            ThrowInfo(ArrowStatusToErrorCode(result.status()),
                      result.status().ToString());
        }
        buffer_ = std::move(result).ValueOrDie();
        ResetWriter();
    }

    size_t
    Tell() const override {
        return size_;
    }

    size_t
    Write(const void* data, size_t size) override {
        AssertInfo(!closed_, "buffered index output is closed");
        AssertInfo(
            size <= static_cast<size_t>(std::numeric_limits<int64_t>::max()) -
                        size_,
            "buffered index output size overflows");
        if (size == 0) {
            return 0;
        }
        const auto required = size_ + size;
        if (required > static_cast<size_t>(buffer_->size())) {
            const auto capacity = std::max<size_t>(buffer_->size(), 256);
            const auto limit =
                static_cast<size_t>(std::numeric_limits<int64_t>::max());
            const auto grown = capacity <= limit / 2 ? capacity * 2 : limit;
            auto status = buffer_->Resize(std::max(required, grown), false);
            if (!status.ok()) {
                ThrowInfo(ArrowStatusToErrorCode(status), status.ToString());
            }
            ResetWriter();
        }
        auto status = writer_->WriteAt(size_, data, size);
        if (!status.ok()) {
            ThrowInfo(ArrowStatusToErrorCode(status), status.ToString());
        }
        size_ += size;
        return size;
    }

    size_t
    Write(int fd, size_t size) override {
        std::vector<uint8_t> bytes(
            std::min<size_t>(size, DEFAULT_INDEX_FILE_SLICE_SIZE));
        size_t remaining = size;
        while (remaining != 0) {
            auto count =
                ::read(fd, bytes.data(), std::min(remaining, bytes.size()));
            if (count < 0 && errno == EINTR) {
                continue;
            }
            if (count <= 0) {
                ThrowInfo(FileReadFailed,
                          "failed to read buffered index output");
            }
            Write(bytes.data(), count);
            remaining -= count;
        }
        return size;
    }

    void
    Close() override {
        if (!closed_) {
            auto status = buffer_->Resize(size_, false);
            if (!status.ok()) {
                ThrowInfo(ArrowStatusToErrorCode(status), status.ToString());
            }
            writer_.reset();
            buffer_->ZeroPadding();
            closed_ = true;
        }
    }

    std::shared_ptr<arrow::Buffer>
    Buffer() const {
        AssertInfo(closed_, "buffered index output is still open");
        return buffer_;
    }

 private:
    void
    ResetWriter() {
        writer_ = std::make_unique<arrow::io::FixedSizeBufferWriter>(buffer_);
        writer_->set_memcopy_threads(
            std::min(8, arrow::GetCpuThreadPoolCapacity()));
        writer_->set_memcopy_threshold(8 * 1024 * 1024);
    }

    std::shared_ptr<arrow::ResizableBuffer> buffer_;
    std::unique_ptr<arrow::io::FixedSizeBufferWriter> writer_;
    size_t size_ = 0;
    bool closed_ = false;
};

std::shared_ptr<milvus::OutputStream>
DiskFileManagerImpl::OpenOutputStream(const std::string& filename,
                                      milvus::OutputStreamOptions options) {
    if (!options.use_memory) {
        return FileManagerImpl::OpenOutputStream(filename, true);
    }
    auto output = std::make_shared<BufferedOutput>(options.expected_size);
    std::lock_guard lock(buffered_output_mutex_);
    AssertInfo(buffered_outputs_.emplace(filename, output).second,
               "duplicate buffered index output: {}",
               filename);
    return output;
}

void
DiskFileManagerImpl::UploadBufferedFiles() {
    std::map<std::string, std::shared_ptr<BufferedOutput>> outputs;
    {
        std::lock_guard lock(buffered_output_mutex_);
        outputs.swap(buffered_outputs_);
    }
    for (auto& [name, output] : outputs) {
        auto buffer = output->Buffer();
        auto stream = std::static_pointer_cast<RemoteOutputStream>(
            FileManagerImpl::OpenOutputStream(name, true));
        stream->Write(buffer);
        stream->Close();
        AddFileMeta({name, static_cast<size_t>(buffer->size())});
    }
}

struct DiskFileManagerImpl::LocalDirState {
    explicit LocalDirState(std::string dir) : dir(std::move(dir)) {
    }

    std::string dir;
    std::mutex mutex;
    bool closed = false;
    bool delete_on_zero = false;
    uint64_t active_writers = 0;
};

DiskFileManagerImpl::LocalDirWriteLease::LocalDirWriteLease(
    std::shared_ptr<LocalDirState> state)
    : state_(std::move(state)) {
}

DiskFileManagerImpl::LocalDirWriteLease&
DiskFileManagerImpl::LocalDirWriteLease::operator=(
    LocalDirWriteLease&& other) noexcept {
    if (this != &other) {
        Release();
        state_ = std::move(other.state_);
    }
    return *this;
}

DiskFileManagerImpl::LocalDirWriteLease::~LocalDirWriteLease() {
    Release();
}

void
DiskFileManagerImpl::LocalDirWriteLease::Release() noexcept {
    auto state = std::exchange(state_, nullptr);
    if (state == nullptr) {
        return;
    }

    bool remove_dir = false;
    std::string dir;
    {
        std::lock_guard<std::mutex> lock(state->mutex);
        if (state->active_writers == 0) {
            LOG_WARN(
                "local dir write lease released with no active writers, "
                "dir: {}",
                state->dir);
            return;
        }
        --state->active_writers;
        if (state->active_writers == 0 && state->delete_on_zero) {
            remove_dir = true;
            dir = state->dir;
        }
    }

    if (remove_dir) {
        DiskFileManagerImpl::RemoveLocalDirBestEffort(dir);
    }
}

DiskFileManagerImpl::DiskFileManagerImpl(
    const FileManagerContext& fileManagerContext)
    : FileManagerImpl(fileManagerContext.fieldDataMeta,
                      fileManagerContext.indexMeta),
      file_path_generation_(
          g_file_path_generation.fetch_add(1, std::memory_order_relaxed)) {
    rcm_ = fileManagerContext.chunkManagerPtr;
    fs_ = fileManagerContext.fs;
    plugin_context_ = fileManagerContext.plugin_context;
    loon_ffi_properties_ = fileManagerContext.loon_ffi_properties;
    stats_base_path_ = fileManagerContext.stats_base_path;
    storage_column_mappings_ = fileManagerContext.storage_column_mappings;
}

DiskFileManagerImpl::~DiskFileManagerImpl() {
    RemoveIndexFiles();
    RemoveTextLogFiles();
    RemoveJsonStatsFiles();
    RemoveNgramIndexFiles();
    RemoveRawDataFiles();
}

bool
DiskFileManagerImpl::LoadFile(const std::string& file) noexcept {
    return true;
}

std::string
DiskFileManagerImpl::GetRemoteIndexPath(const std::string& file_name,
                                        int64_t slice_num) const {
    std::string remote_prefix;
    remote_prefix = GetRemoteIndexObjectPrefix();
    return remote_prefix + "/" + file_name + "_" + std::to_string(slice_num);
}

std::string
DiskFileManagerImpl::GetRemoteIndexPathV2(const std::string& file_name) const {
    std::string remote_prefix = GetRemoteIndexObjectPrefix();
    return remote_prefix + "/" + file_name;
}

std::string
DiskFileManagerImpl::GetRemoteTextLogPath(const std::string& file_name,
                                          int64_t slice_num) const {
    auto remote_prefix = GetRemoteTextLogPrefix();
    return remote_prefix + "/" + file_name + "_" + std::to_string(slice_num);
}

std::string
DiskFileManagerImpl::GetRemoteJsonStatsSharedIndexPath(
    const std::string& file_name, int64_t slice_num) {
    namespace fs = std::filesystem;
    fs::path prefix = GetRemoteJsonStatsLogPrefix();
    fs::path suffix = JSON_STATS_SHARED_INDEX_PATH;
    fs::path file = file_name + "_" + std::to_string(slice_num);
    return (prefix / suffix / file).string();
}

std::string
DiskFileManagerImpl::GetRemoteJsonStatsShreddingPrefix() {
    namespace fs = std::filesystem;
    fs::path prefix = GetRemoteJsonStatsLogPrefix();
    fs::path suffix = JSON_STATS_SHREDDING_DATA_PATH;
    return (prefix / suffix).string();
}

std::string
DiskFileManagerImpl::GetRemoteJsonStatsMetaPath(const std::string& file_name) {
    namespace fs = std::filesystem;
    fs::path prefix = GetRemoteJsonStatsLogPrefix();
    return (prefix / file_name).string();
}

std::string
DiskFileManagerImpl::GetLocalJsonStatsMetaPrefix() {
    return GetLocalJsonStatsPrefix();
}

std::string
DiskFileManagerImpl::AppendLocalPathGeneration(
    const std::string& prefix) const {
    namespace fs = std::filesystem;
    auto base = prefix;
    auto is_path_separator = [](char c) { return c == '/' || c == '\\'; };
    while (!base.empty() && is_path_separator(base.back())) {
        base.pop_back();
    }

    auto path = fs::path(base);
    auto leaf = path.filename().string();
    auto result =
        leaf.empty()
            ? (fs::path(prefix) / std::to_string(file_path_generation_))
                  .string()
            : (path.parent_path() /
               fmt::format("{}_{}", leaf, file_path_generation_))
                  .string();
    if (!result.empty() && result.back() != fs::path::preferred_separator) {
        result += fs::path::preferred_separator;
    }
    return result;
}

void
DiskFileManagerImpl::RemoveLocalDirBestEffort(const std::string& dir) noexcept {
    try {
        auto local_chunk_manager =
            LocalChunkManagerSingleton::GetInstance().GetChunkManager();
        if (local_chunk_manager != nullptr) {
            local_chunk_manager->RemoveDir(dir);
        }
    } catch (const std::exception& e) {
        LOG_WARN("failed to remove local dir {}, error: {}", dir, e.what());
    } catch (...) {
        LOG_WARN("failed to remove local dir {}, unknown error", dir);
    }
}

std::shared_ptr<DiskFileManagerImpl::LocalDirState>
DiskFileManagerImpl::GetOrCreateLocalDirState(const std::string& dir) {
    std::lock_guard<std::mutex> lock(local_dir_states_mutex_);
    auto it = local_dir_states_.find(dir);
    if (it != local_dir_states_.end()) {
        return it->second;
    }

    auto state = std::make_shared<LocalDirState>(dir);
    local_dir_states_.emplace(dir, state);
    return state;
}

DiskFileManagerImpl::LocalDirWriteLease
DiskFileManagerImpl::AcquireLocalDirWriteLease(const std::string& dir) {
    auto state = GetOrCreateLocalDirState(dir);
    std::lock_guard<std::mutex> lock(state->mutex);
    if (state->closed) {
        ThrowInfo(FileWriteFailed,
                  fmt::format("local dir {} is closed for cleanup", dir));
    }
    ++state->active_writers;
    return LocalDirWriteLease(std::move(state));
}

void
DiskFileManagerImpl::CloseAndRemoveLocalDir(const std::string& dir) noexcept {
    try {
        auto state = GetOrCreateLocalDirState(dir);
        bool remove_dir = false;
        {
            std::lock_guard<std::mutex> lock(state->mutex);
            state->closed = true;
            if (state->active_writers == 0) {
                remove_dir = true;
            } else {
                state->delete_on_zero = true;
            }
        }

        if (remove_dir) {
            RemoveLocalDirBestEffort(dir);
        }
    } catch (const std::exception& e) {
        LOG_WARN("failed to close local dir {}, error: {}", dir, e.what());
    } catch (...) {
        LOG_WARN("failed to close local dir {}, unknown error", dir);
    }
}

void
DiskFileManagerImpl::UploadFileInternal(
    const std::string& file,
    const std::function<std::string(const std::string&, int)>&
        get_remote_path) {
    auto local_chunk_manager =
        LocalChunkManagerSingleton::GetInstance().GetChunkManager();
    if (!local_chunk_manager->Exist(file)) {
        ThrowInfo(ErrorCode::PathNotExist, "local file {} not exists", file);
    }

    // record local file path
    local_paths_.emplace_back(file);

    auto fileName = GetFileName(file);
    auto fileSize = local_chunk_manager->Size(file);
    added_total_file_size_ += fileSize;

    std::vector<std::string> batch_remote_files;
    std::vector<int64_t> remote_file_sizes;
    std::vector<int64_t> local_file_offsets;

    int slice_num = 0;
    auto parallel_degree =
        uint64_t(DEFAULT_FIELD_MAX_MEMORY_LIMIT / FILE_SLICE_SIZE);
    for (int64_t offset = 0; offset < fileSize; slice_num++) {
        if (batch_remote_files.size() >= parallel_degree) {
            AddBatchIndexFiles(file,
                               local_file_offsets,
                               batch_remote_files,
                               remote_file_sizes);
            batch_remote_files.clear();
            remote_file_sizes.clear();
            local_file_offsets.clear();
        }

        auto batch_size =
            std::min(FILE_SLICE_SIZE.load(), int64_t(fileSize) - offset);
        batch_remote_files.emplace_back(get_remote_path(fileName, slice_num));
        remote_file_sizes.emplace_back(batch_size);
        local_file_offsets.emplace_back(offset);
        offset += batch_size;
    }
    if (batch_remote_files.size() > 0) {
        AddBatchIndexFiles(
            file, local_file_offsets, batch_remote_files, remote_file_sizes);
    }
}

bool
DiskFileManagerImpl::AddFileInternal(
    const std::string& file,
    const std::function<std::string(const std::string&, int)>&
        get_remote_path) noexcept {
    FILEMANAGER_TRY
    UploadFileInternal(file, get_remote_path);
    FILEMANAGER_CATCH
    FILEMANAGER_END

    return true;
}

bool
DiskFileManagerImpl::AddFile(const std::string& file) noexcept {
    return AddFileInternal(file,
                           [this](const std::string& file_name, int slice_num) {
                               return GetRemoteIndexPath(file_name, slice_num);
                           });
}

void
DiskFileManagerImpl::AddFileOrThrow(const std::string& file) {
    UploadFileInternal(file,
                       [this](const std::string& file_name, int slice_num) {
                           return GetRemoteIndexPath(file_name, slice_num);
                       });
}

bool
DiskFileManagerImpl::AddFileMeta(const FileMeta& file_meta) {
    std::lock_guard lock(buffered_output_mutex_);
    auto local_file_name = GetFileName(file_meta.file_path);
    auto remote_file_path = GetRemoteIndexPathV2(local_file_name);

    auto& recorded_size = remote_paths_to_size_[remote_file_path];
    added_total_file_size_ -= recorded_size;
    recorded_size = file_meta.file_size;
    added_total_file_size_ += recorded_size;
    return true;
}

void
DiskFileManagerImpl::AddJsonSharedIndexLog(const std::string& file) {
    UploadFileInternal(
        file, [this](const std::string& file_name, int slice_num) {
            return GetRemoteJsonStatsSharedIndexPath(file_name, slice_num);
        });
}

void
DiskFileManagerImpl::AddJsonStatsMetaLog(const std::string& file) {
    auto local_chunk_manager =
        LocalChunkManagerSingleton::GetInstance().GetChunkManager();
    if (!local_chunk_manager->Exist(file)) {
        ThrowInfo(
            ErrorCode::PathNotExist, "local meta file {} not exists", file);
    }

    local_paths_.emplace_back(file);
    auto fileName = GetFileName(file);
    auto fileSize = local_chunk_manager->Size(file);
    added_total_file_size_ += fileSize;

    // Meta file is small, upload directly without slicing
    auto remote_path = GetRemoteJsonStatsMetaPath(fileName);
    auto buf = std::shared_ptr<uint8_t[]>(new uint8_t[fileSize]);
    local_chunk_manager->Read(file, buf.get(), fileSize);
    rcm_->Write(remote_path, buf.get(), fileSize);

    remote_paths_to_size_[remote_path] = fileSize;
    LOG_INFO("upload json stats meta file: {} to remote: {}, size: {}",
             file,
             remote_path,
             fileSize);
}

void
DiskFileManagerImpl::AddTextLog(const std::string& file) {
    UploadFileInternal(file,
                       [this](const std::string& file_name, int slice_num) {
                           return GetRemoteTextLogPath(file_name, slice_num);
                       });
}

void
DiskFileManagerImpl::AddBatchIndexFiles(
    const std::string& local_file_name,
    const std::vector<int64_t>& local_file_offsets,
    const std::vector<std::string>& remote_files,
    const std::vector<int64_t>& remote_file_sizes) {
    auto local_chunk_manager =
        LocalChunkManagerSingleton::GetInstance().GetChunkManager();
    auto& pool = ThreadPools::GetThreadPool(milvus::ThreadPoolPriority::HIGH);

    std::vector<std::future<std::shared_ptr<uint8_t[]>>> futures;
    futures.reserve(remote_file_sizes.size());
    AssertInfo(local_file_offsets.size() == remote_files.size(),
               "inconsistent size of offset slices with file slices");
    AssertInfo(remote_files.size() == remote_file_sizes.size(),
               "inconsistent size of file slices with size slices");

    for (int64_t i = 0; i < remote_files.size(); ++i) {
        futures.push_back(pool.Submit(
            [local_chunk_manager](
                const std::string& file,
                const int64_t offset,
                const int64_t data_size) -> std::shared_ptr<uint8_t[]> {
                auto buf = std::shared_ptr<uint8_t[]>(new uint8_t[data_size]);
                local_chunk_manager->Read(file, offset, buf.get(), data_size);
                return buf;
            },
            local_file_name,
            local_file_offsets[i],
            remote_file_sizes[i]));
    }

    // hold index data util upload index file done.
    // WaitAllFutures drains every task before rethrowing, so a failed read
    // cannot unwind this frame while remaining tasks are still running.
    auto index_datas = WaitAllFutures(std::move(futures));
    std::vector<const uint8_t*> data_slices;
    data_slices.reserve(index_datas.size());
    for (auto& index_data : index_datas) {
        data_slices.emplace_back(index_data.get());
    }

    std::map<std::string, int64_t> res;
    res = PutIndexData(rcm_.get(),
                       data_slices,
                       remote_file_sizes,
                       remote_files,
                       field_meta_,
                       index_meta_,
                       plugin_context_);
    for (auto& re : res) {
        remote_paths_to_size_[re.first] = re.second;
    }
}

void
DiskFileManagerImpl::CacheIndexToDiskInternal(
    const std::vector<std::string>& remote_files,
    const std::string& local_index_prefix,
    milvus::proto::common::LoadPriority priority) {
    auto local_chunk_manager =
        LocalChunkManagerSingleton::GetInstance().GetChunkManager();

    std::map<std::string, std::vector<int>> index_slices;
    for (auto& file_path : remote_files) {
        auto pos = file_path.find_last_of('_');
        AssertInfo(pos > 0, "invalided index file path:{}", file_path);
        try {
            auto idx = std::stoi(file_path.substr(pos + 1));
            index_slices[file_path.substr(0, pos)].emplace_back(idx);
        } catch (const std::logic_error& e) {
            auto err_message = fmt::format(
                "invalided index file path:{}, error:{}", file_path, e.what());
            LOG_ERROR("{}", err_message);
            throw std::logic_error(err_message);
        }
    }

    for (auto& slices : index_slices) {
        std::sort(slices.second.begin(), slices.second.end());
    }

    // TODO: remove this log when #45590 is solved
    LOG_INFO("CacheIndexToDisk: caching {} files to {}",
             index_slices.size(),
             local_index_prefix);

    for (auto& slices : index_slices) {
        auto prefix = slices.first;
        auto local_index_file_name =
            local_index_prefix + prefix.substr(prefix.find_last_of('/') + 1);
        local_chunk_manager->CreateFile(local_index_file_name);

        // Get the remote files
        std::vector<std::string> batch_remote_files;
        batch_remote_files.reserve(slices.second.size());

        uint64_t max_parallel_degree =
            uint64_t(DEFAULT_FIELD_MAX_MEMORY_LIMIT / FILE_SLICE_SIZE.load());

        {
            auto file_writer = storage::FileWriter(
                local_index_file_name,
                storage::io::GetPriorityFromLoadPriority(priority));
            auto appendIndexFiles = [&]() {
                auto index_chunks_futures =
                    GetObjectData(rcm_.get(),
                                  batch_remote_files,
                                  milvus::PriorityForLoad(priority));
                storage::ProcessFuturesInOrder(
                    index_chunks_futures,
                    [&](std::unique_ptr<DataCodec> chunk_codec) {
                        file_writer.Write(chunk_codec->PayloadData(),
                                          chunk_codec->PayloadSize());
                    });
                batch_remote_files.clear();
            };

            for (int& iter : slices.second) {
                auto origin_file = prefix + "_" + std::to_string(iter);
                batch_remote_files.push_back(origin_file);

                if (batch_remote_files.size() == max_parallel_degree) {
                    appendIndexFiles();
                }
            }
            if (batch_remote_files.size() > 0) {
                appendIndexFiles();
            }
            file_writer.Finish();
        }

        local_paths_.emplace_back(local_index_file_name);
        // TODO: remove this log when #45590 is solved
        LOG_INFO("CacheIndexToDisk: cached file {}", local_index_file_name);
    }
}

void
DiskFileManagerImpl::CacheIndexToDisk(
    const std::vector<std::string>& remote_files,
    milvus::proto::common::LoadPriority priority) {
    auto local_prefix = GetLocalIndexObjectPrefix();
    auto lease = AcquireLocalDirWriteLease(local_prefix);
    CacheIndexToDiskInternal(remote_files, local_prefix, priority);
}

void
DiskFileManagerImpl::CacheTextLogToDisk(
    const std::vector<std::string>& remote_files,
    milvus::proto::common::LoadPriority priority) {
    auto local_prefix = GetLocalTextIndexPrefix();
    auto lease = AcquireLocalDirWriteLease(local_prefix);
    CacheIndexToDiskInternal(remote_files, local_prefix, priority);
}

void
DiskFileManagerImpl::CacheNgramIndexToDisk(
    const std::vector<std::string>& remote_files,
    milvus::proto::common::LoadPriority priority) {
    auto local_prefix = GetLocalNgramIndexPrefix();
    auto lease = AcquireLocalDirWriteLease(local_prefix);
    CacheIndexToDiskInternal(remote_files, local_prefix, priority);
}

void
DiskFileManagerImpl::CacheJsonStatsSharedIndexToDisk(
    const std::vector<std::string>& remote_files,
    milvus::proto::common::LoadPriority priority) {
    auto local_prefix = GetLocalJsonStatsSharedIndexPrefix();
    auto lease = AcquireLocalDirWriteLease(GetLocalJsonStatsPrefix());
    CacheIndexToDiskInternal(remote_files, local_prefix, priority);
}

std::string
DiskFileManagerImpl::CacheJsonStatsMetaToDisk(
    const std::string& remote_file,
    milvus::proto::common::LoadPriority priority) {
    auto local_chunk_manager =
        LocalChunkManagerSingleton::GetInstance().GetChunkManager();
    auto local_prefix = GetLocalJsonStatsMetaPrefix();
    auto lease = AcquireLocalDirWriteLease(GetLocalJsonStatsPrefix());

    auto file_name = remote_file.substr(remote_file.find_last_of('/') + 1);
    auto local_file =
        (std::filesystem::path(local_prefix) / file_name).string();

    auto parent_path = std::filesystem::path(local_file).parent_path();
    if (!local_chunk_manager->Exist(parent_path.string())) {
        local_chunk_manager->CreateDir(parent_path.string());
    }

    // remote_file is an absolute remote path (basePath already prepended by caller)
    auto file_size = rcm_->Size(remote_file);
    auto buf = std::shared_ptr<uint8_t[]>(new uint8_t[file_size]);
    rcm_->Read(remote_file, buf.get(), file_size);
    local_chunk_manager->Write(local_file, buf.get(), file_size);

    LOG_INFO("Cached json stats meta file from {} to {}, size: {}",
             remote_file,
             local_file,
             file_size);

    return local_file;
}

template <typename DataType>
CachedRawData
DiskFileManagerImpl::CacheRawDataToDisk(const Config& config) {
    auto raw_data_lease =
        AcquireLocalDirWriteLease(GetLocalRawDataObjectPrefix());
    std::optional<LocalDirWriteLease> valid_data_lease;
    if (index::GetValueFromConfig<std::string>(config,
                                               index::VALID_DATA_PATH_KEY)
            .has_value()) {
        valid_data_lease.emplace(
            AcquireLocalDirWriteLease(GetLocalIndexObjectPrefix()));
    }

    auto storage_version =
        index::GetValueFromConfig<int64_t>(config, STORAGE_VERSION_KEY)
            .value_or(0);
    if (storage_version == STORAGE_V2 || storage_version == STORAGE_V3) {
        return cache_raw_data_to_disk_storage_v2<DataType>(config);
    }
    return cache_raw_data_to_disk_internal<DataType>(config);
}

template <typename DataType>
CachedRawData
DiskFileManagerImpl::cache_raw_data_to_disk_internal(const Config& config) {
    auto insert_files = index::GetValueFromConfig<std::vector<std::string>>(
        config, INSERT_FILES_KEY);
    AssertInfo(insert_files.has_value(),
               "insert file paths is empty when build index");
    auto& remote_files = insert_files.value();
    SortByPath(remote_files);

    auto local_chunk_manager =
        LocalChunkManagerSingleton::GetInstance().GetChunkManager();
    std::string local_data_path;
    bool file_created = false;

    // Check if we're dealing with embedding list (VECTOR_ARRAY)
    auto is_embedding_list =
        index::GetValueFromConfig<bool>(config, index::EMB_LIST);
    const bool embedding_list = is_embedding_list.value_or(false);
    const bool is_vector_array =
        embedding_list ||
        index::GetValueFromConfig<milvus::DataType>(config, DATA_TYPE_KEY)
                .value_or(milvus::DataType::NONE) ==
            milvus::DataType::VECTOR_ARRAY;
    const bool element_level = is_vector_array && !embedding_list;
    const bool element_nullable =
        element_level && field_meta_.field_schema.element_nullable();
    std::vector<size_t> offsets;
    if (is_vector_array) {
        offsets.push_back(0);  // Initialize with 0 for cumulative offsets
    }

    auto valid_data_path = index::GetValueFromConfig<std::string>(
        config, index::VALID_DATA_PATH_KEY);
    std::vector<uint8_t> valid_bitmap;
    uint64_t total_num_rows = 0;
    bool nullable = config.contains(MIN_EFFECTIVE_ROWS_KEY);

    // get batch raw data from s3 and write batch data to disk file
    // TODO: load and write of different batches at the same time
    std::vector<std::string> batch_files;

    // file format
    // num_rows(uint32) | dim(uint32) | index_data ([]uint8_t)
    uint32_t num_rows = 0;
    uint32_t dim = 0;
    int64_t write_offset = sizeof(num_rows) + sizeof(dim);

    auto FetchRawData = [&]() {
        auto field_datas = GetObjectData(rcm_.get(), batch_files);
        storage::ProcessFuturesInOrder(
            field_datas, [&](std::unique_ptr<DataCodec> codec) {
                auto field_data = codec->GetFieldData();
                num_rows += uint32_t(field_data->get_valid_rows());

                if (element_level) {
                    nullable = element_nullable;
                    AppendVectorArrayElementValidity(field_data,
                                                     element_nullable,
                                                     valid_bitmap,
                                                     total_num_rows);
                } else if (valid_data_path.has_value() &&
                           (nullable || field_data->IsNullable())) {
                    nullable = true;
                    auto rows = field_data->get_num_rows();
                    if (rows > 0) {
                        auto new_size = (total_num_rows + rows + 7) / 8;
                        if (new_size >
                            static_cast<int64_t>(valid_bitmap.size())) {
                            valid_bitmap.resize(new_size, 0);
                        }
                        for (int64_t i = 0; i < rows; ++i) {
                            if (!field_data->IsNullable() ||
                                field_data->is_valid(i)) {
                                set_bit(valid_bitmap, total_num_rows + i);
                            }
                        }
                        total_num_rows += rows;
                    }
                }

                cache_raw_data_to_disk_common<DataType>(
                    field_data,
                    local_chunk_manager,
                    local_data_path,
                    file_created,
                    dim,
                    write_offset,
                    is_vector_array ? &offsets : nullptr);
            });
    };

    auto parallel_degree =
        uint64_t(DEFAULT_FIELD_MAX_MEMORY_LIMIT / FILE_SLICE_SIZE);
    for (auto& file : remote_files) {
        if (batch_files.size() >= parallel_degree) {
            FetchRawData();
            batch_files.clear();
        }

        batch_files.emplace_back(file);
    }

    if (batch_files.size() > 0) {
        FetchRawData();
    }

    if (!AdmitNullableVectorRows(
            config, num_rows, total_num_rows, valid_bitmap)) {
        return {};
    }

    // For vector arrays, num_rows should be the total flattened vector count,
    // not the number of emb_lists, because DiskANN reads this from the data file header.
    if (is_vector_array) {
        AssertInfo(
            offsets.back() <= std::numeric_limits<uint32_t>::max(),
            "VECTOR_ARRAY physical element count exceeds disk wire format");
        num_rows = static_cast<uint32_t>(offsets.back());
    }

    // write num_rows and dim value to file header
    write_offset = 0;
    local_chunk_manager->Write(
        local_data_path, write_offset, &num_rows, sizeof(num_rows));
    write_offset += sizeof(num_rows);
    local_chunk_manager->Write(
        local_data_path, write_offset, &dim, sizeof(dim));

    // Persist list offsets only for embedding-list metrics.
    if (embedding_list) {
        AssertInfo(
            !offsets.empty() && offsets.front() == 0,
            "invalid emb_list offsets: size {}, front {}",
            offsets.size(),
            offsets.empty() ? -1 : static_cast<int64_t>(offsets.front()));
        if (offsets.size() == 1) {
            AssertInfo(nullable || total_num_rows == 0,
                       "non-nullable emb_list offsets must include rows");
            AssertInfo(num_rows == 0,
                       "empty emb_list offsets cannot reference raw vectors");
        } else {
            // Get offsets path from config if provided, otherwise use default
            auto offsets_path = index::GetValueFromConfig<std::string>(
                                    config, index::EMB_LIST_OFFSETS_PATH)
                                    .value();
            local_chunk_manager->CreateFile(offsets_path);

            size_t num_offsets = offsets.size();
            int64_t offsets_write_pos = 0;

            local_chunk_manager->Write(
                offsets_path, offsets_write_pos, &num_offsets, sizeof(size_t));
            offsets_write_pos += sizeof(size_t);

            local_chunk_manager->Write(offsets_path,
                                       offsets_write_pos,
                                       offsets.data(),
                                       offsets.size() * sizeof(size_t));
        }
    }

    if (nullable && valid_data_path.has_value() && total_num_rows > 0) {
        write_valid_data_file(local_chunk_manager,
                              valid_data_path.value(),
                              valid_bitmap,
                              total_num_rows);
    }

    return {std::move(local_data_path),
            num_rows,
            dim,
            std::move(offsets),
            nullable && valid_data_path.has_value() ? total_num_rows : 0,
            std::move(valid_bitmap)};
}

template <typename DataType>
void
DiskFileManagerImpl::cache_raw_data_to_disk_common(
    const FieldDataPtr& field_data,
    const std::shared_ptr<LocalChunkManager>& local_chunk_manager,
    std::string& local_data_path,
    bool& file_created,
    uint32_t& dim,
    int64_t& write_offset,
    std::vector<size_t>* offsets) {
    auto data_type = field_data->get_data_type();
    if (!file_created) {
        auto init_file_info = [&](milvus::DataType dt) {
            local_data_path = GetLocalRawDataObjectPrefix() + "raw_data";
            if (dt == milvus::DataType::VECTOR_SPARSE_U32_F32) {
                local_data_path += ".sparse_u32_f32";
            }
            local_chunk_manager->CreateFile(local_data_path);
        };
        init_file_info(data_type);
        file_created = true;
    }
    if (data_type == milvus::DataType::VECTOR_SPARSE_U32_F32) {
        const auto sparse_data =
            std::dynamic_pointer_cast<FieldData<SparseFloatVector>>(field_data);
        dim = std::max(dim, static_cast<uint32_t>(sparse_data->Dim()));
        auto sparse_rows =
            static_cast<knowhere::sparse::SparseRow<SparseValueType>*>(
                field_data->Data());
        for (size_t i = 0; i < field_data->get_valid_rows(); ++i) {
            auto& row = sparse_rows[i];
            uint32_t nnz = row.size();
            local_chunk_manager->Write(
                local_data_path, write_offset, &nnz, sizeof(nnz));
            write_offset += sizeof(nnz);
            if (nnz == 0) {
                continue;
            }
            const auto row_byte_size = row.data_byte_size();
            local_chunk_manager->Write(
                local_data_path, write_offset, row.data(), row_byte_size);
            write_offset += row_byte_size;
        }
    } else if (data_type == milvus::DataType::VECTOR_ARRAY) {
        // Handle VECTOR_ARRAY - need to flatten the array data
        auto vec_array_data =
            dynamic_cast<FieldData<VectorArray>*>(field_data.get());
        AssertInfo(vec_array_data != nullptr,
                   "failed to cast field data to vector array");

        dim = field_data->get_dim();
        auto rows = vec_array_data->get_num_rows();

        // Calculate total data size needed
        int64_t total_size = 0;
        for (auto i = 0; i < vec_array_data->get_valid_rows(); ++i) {
            total_size += vec_array_data->DataSize(i);
        }

        // Allocate buffer and copy data
        auto buf = std::unique_ptr<uint8_t[]>(new uint8_t[total_size]);
        int64_t buf_offset = 0;

        int64_t physical_row = 0;
        for (auto i = 0; i < rows; ++i) {
            if (vec_array_data->IsNullable() && !vec_array_data->is_valid(i)) {
                continue;
            }

            auto vec_array = vec_array_data->value_at(physical_row);
            auto size = vec_array_data->DataSize(physical_row);

            // Collect offsets information if needed (cumulative offsets)
            if (offsets != nullptr) {
                // Add cumulative offset (number of vectors processed so far)
                size_t last_offset = offsets->back();
                offsets->push_back(last_offset + vec_array->physical_length());
            }

            if (size > 0) {
                milvus::fastmem::FastMemcpy(
                    buf.get() + buf_offset, vec_array->data(), size);
            }
            buf_offset += size;
            physical_row++;
        }

        // Write flattened data to disk
        local_chunk_manager->Write(
            local_data_path, write_offset, buf.get(), total_size);
        write_offset += total_size;
    } else {
        dim = field_data->get_dim();
        auto data_size =
            field_data->get_valid_rows() * milvus::GetVecRowSize<DataType>(dim);
        local_chunk_manager->Write(local_data_path,
                                   write_offset,
                                   const_cast<void*>(field_data->Data()),
                                   data_size);
        write_offset += data_size;
    }
}

void
DiskFileManagerImpl::write_valid_data_file(
    const std::shared_ptr<LocalChunkManager>& local_chunk_manager,
    const std::string& valid_data_path,
    std::vector<uint8_t>& valid_bitmap,
    uint64_t total_num_rows) {
    local_chunk_manager->CreateFile(valid_data_path);
    int64_t valid_write_pos = 0;

    local_chunk_manager->Write(
        valid_data_path, valid_write_pos, &total_num_rows, sizeof(uint64_t));
    valid_write_pos += sizeof(uint64_t);

    local_chunk_manager->Write(valid_data_path,
                               valid_write_pos,
                               valid_bitmap.data(),
                               valid_bitmap.size());
}

template <typename T>
CachedRawData
DiskFileManagerImpl::cache_raw_data_to_disk_storage_v2(const Config& config) {
    auto data_type = index::GetValueFromConfig<DataType>(config, DATA_TYPE_KEY);
    auto element_type =
        index::GetValueFromConfig<DataType>(config, ELEMENT_TYPE_KEY);
    AssertInfo(data_type.has_value(), "data type is empty when build index");
    AssertInfo(element_type.has_value(),
               "element type is empty when build index");
    auto dim = index::GetValueFromConfig<int64_t>(config, DIM_KEY).value_or(0);
    auto segment_insert_files =
        index::GetValueFromConfig<std::vector<std::vector<std::string>>>(
            config, SEGMENT_INSERT_FILES_KEY);
    AssertInfo(segment_insert_files.has_value(),
               "segment insert files is empty when build index");
    auto& all_remote_files = segment_insert_files.value();
    for (auto& remote_files : all_remote_files) {
        SortByPath(remote_files);
    }

    auto local_chunk_manager =
        LocalChunkManagerSingleton::GetInstance().GetChunkManager();
    std::string local_data_path;
    bool file_created = false;

    // Check if we're dealing with embedding list (VECTOR_ARRAY)
    auto is_embedding_list =
        index::GetValueFromConfig<bool>(config, index::EMB_LIST);
    const bool embedding_list = is_embedding_list.value_or(false);
    const bool is_vector_array =
        embedding_list ||
        index::GetValueFromConfig<milvus::DataType>(config, DATA_TYPE_KEY)
                .value_or(milvus::DataType::NONE) ==
            milvus::DataType::VECTOR_ARRAY;
    const bool element_level = is_vector_array && !embedding_list;
    const bool element_nullable =
        element_level && field_meta_.field_schema.element_nullable();
    std::vector<size_t> offsets;
    if (is_vector_array) {
        offsets.push_back(0);  // Initialize with 0 for cumulative offsets
    }

    // Check if we need to track validity data for nullable vector fields
    auto valid_data_path = index::GetValueFromConfig<std::string>(
        config, index::VALID_DATA_PATH_KEY);

    // file format
    // num_rows(uint32) | dim(uint32) | index_data ([]uint8_t)
    uint32_t num_rows = 0;
    uint32_t var_dim = 0;
    int64_t write_offset = sizeof(num_rows) + sizeof(var_dim);

    bool nullable = config.contains(MIN_EFFECTIVE_ROWS_KEY);
    uint64_t total_num_rows = 0;
    std::vector<uint8_t> valid_bitmap;

    // Consumes one batch: accumulate row/validity bookkeeping, then append
    // the batch to the local raw-data file. The validity bitmap grows
    // incrementally (mirroring cache_raw_data_to_disk_internal) because in
    // the streaming manifest path the total row count is unknown upfront.
    // Nullability is uniform across batches of one column (it comes from
    // the field schema), so growth from the first batch covers all rows.
    auto consume_field_data = [&](const FieldDataPtr& field_data) {
        num_rows += uint32_t(field_data->get_valid_rows());
        if (element_level) {
            nullable = element_nullable;
            AppendVectorArrayElementValidity(
                field_data, element_nullable, valid_bitmap, total_num_rows);
        } else if (valid_data_path.has_value()) {
            auto rows = field_data->get_num_rows();
            if (field_data->IsNullable()) {
                nullable = true;
            }
            if (nullable && rows > 0) {
                auto new_size = (total_num_rows + rows + 7) / 8;
                if (new_size > static_cast<int64_t>(valid_bitmap.size())) {
                    valid_bitmap.resize(new_size, 0);
                }
                for (int64_t i = 0; i < rows; ++i) {
                    if (!field_data->IsNullable() || field_data->is_valid(i)) {
                        set_bit(valid_bitmap, total_num_rows + i);
                    }
                }
            }
            total_num_rows += rows;
        }

        cache_raw_data_to_disk_common<T>(field_data,
                                         local_chunk_manager,
                                         local_data_path,
                                         file_created,
                                         var_dim,
                                         write_offset,
                                         is_vector_array ? &offsets : nullptr);
    };

    auto manifest =
        index::GetValueFromConfig<std::string>(config, SEGMENT_MANIFEST_KEY);
    auto manifest_path_str = manifest.value_or("");
    if (manifest_path_str != "") {
        AssertInfo(
            loon_ffi_properties_ != nullptr,
            "loon ffi properties is null when build index with manifest");
        // Stream batches straight to the local file instead of
        // materializing the whole column in memory first, so this task's
        // retention drops from the full raw column to the reader's prefetch
        // window plus the bounded decode window, and the disk write
        // overlaps with fetch/decode.
        IterateFieldDataFromManifest(
            manifest_path_str,
            loon_ffi_properties_,
            field_meta_,
            data_type,
            dim,
            element_type,
            GetStorageColumnMapping(field_meta_.field_id),
            consume_field_data);
    } else {
        auto field_datas =
            GetFieldDatasFromStorageV2(all_remote_files,
                                       GetFieldDataMeta().field_id,
                                       data_type.value(),
                                       element_type.value(),
                                       dim,
                                       fs_);
        for (auto& field_data : field_datas) {
            consume_field_data(field_data);
        }
    }

    if (!AdmitNullableVectorRows(
            config, num_rows, total_num_rows, valid_bitmap)) {
        return {};
    }

    // For vector arrays, num_rows should be the total flattened vector count,
    // not the number of emb_lists, because DiskANN reads this from the data file header.
    if (is_vector_array) {
        AssertInfo(
            offsets.back() <= std::numeric_limits<uint32_t>::max(),
            "VECTOR_ARRAY physical element count exceeds disk wire format");
        num_rows = static_cast<uint32_t>(offsets.back());
    }

    // write num_rows and dim value to file header
    write_offset = 0;
    local_chunk_manager->Write(
        local_data_path, write_offset, &num_rows, sizeof(num_rows));
    write_offset += sizeof(num_rows);
    local_chunk_manager->Write(
        local_data_path, write_offset, &var_dim, sizeof(var_dim));

    // Persist list offsets only for embedding-list metrics.
    if (embedding_list) {
        AssertInfo(
            !offsets.empty() && offsets.front() == 0,
            "invalid emb_list offsets: size {}, front {}",
            offsets.size(),
            offsets.empty() ? -1 : static_cast<int64_t>(offsets.front()));
        if (offsets.size() == 1) {
            AssertInfo(nullable || total_num_rows == 0,
                       "non-nullable emb_list offsets must include rows");
            AssertInfo(num_rows == 0,
                       "empty emb_list offsets cannot reference raw vectors");
        } else {
            // Get offsets path from config if provided, otherwise use default
            auto offsets_path = index::GetValueFromConfig<std::string>(
                                    config, index::EMB_LIST_OFFSETS_PATH)
                                    .value();

            local_chunk_manager->CreateFile(offsets_path);

            size_t num_offsets = offsets.size();
            int64_t offsets_write_pos = 0;

            local_chunk_manager->Write(
                offsets_path, offsets_write_pos, &num_offsets, sizeof(size_t));
            offsets_write_pos += sizeof(size_t);

            local_chunk_manager->Write(offsets_path,
                                       offsets_write_pos,
                                       offsets.data(),
                                       offsets.size() * sizeof(size_t));
        }
    }

    if (nullable && valid_data_path.has_value() && total_num_rows > 0) {
        write_valid_data_file(local_chunk_manager,
                              valid_data_path.value(),
                              valid_bitmap,
                              total_num_rows);
    }

    return {std::move(local_data_path),
            num_rows,
            var_dim,
            std::move(offsets),
            nullable && valid_data_path.has_value() ? total_num_rows : 0,
            std::move(valid_bitmap)};
}

void
DiskFileManagerImpl::RemoveIndexFiles() {
    CloseAndRemoveLocalDir(GetLocalIndexObjectPrefix());
}

void
DiskFileManagerImpl::RemoveTextLogFiles() {
    CloseAndRemoveLocalDir(GetLocalTextIndexPrefix());
}

void
DiskFileManagerImpl::RemoveJsonStatsSharedIndexFiles() {
    CloseAndRemoveLocalDir(GetLocalJsonStatsPrefix());
}

void
DiskFileManagerImpl::RemoveJsonStatsFiles() {
    CloseAndRemoveLocalDir(GetLocalJsonStatsPrefix());
}

void
DiskFileManagerImpl::RemoveNgramIndexFiles() {
    CloseAndRemoveLocalDir(GetLocalNgramIndexPrefix());
}

void
DiskFileManagerImpl::RemoveRawDataFiles() {
    CloseAndRemoveLocalDir(GetLocalRawDataObjectPrefix());
}

template <DataType T>
bool
WriteOptFieldIvfDataImpl(
    const int64_t field_id,
    const std::shared_ptr<LocalChunkManager>& local_chunk_manager,
    const std::string& local_data_path,
    const std::vector<FieldDataPtr>& field_datas,
    uint64_t& write_offset) {
    using FieldDataT = DataTypeNativeOrVoid<T>;
    using OffsetT = uint32_t;
    std::unordered_map<FieldDataT, std::vector<OffsetT>> mp;
    OffsetT offset = 0;
    for (const auto& field_data : field_datas) {
        for (int64_t i = 0; i < field_data->get_num_rows(); ++i) {
            auto val =
                *reinterpret_cast<const FieldDataT*>(field_data->RawValue(i));
            mp[val].push_back(offset++);
        }
    }

    // Do not write to disk if there is only one value
    if (mp.size() <= 1) {
        LOG_INFO("There are only one category, skip caching to local disk");
        return false;
    }

    LOG_INFO("Get opt fields with {} categories", mp.size());
    local_chunk_manager->Write(local_data_path,
                               write_offset,
                               const_cast<int64_t*>(&field_id),
                               sizeof(field_id));
    write_offset += sizeof(field_id);
    const uint32_t num_of_unique_field_data = mp.size();
    local_chunk_manager->Write(local_data_path,
                               write_offset,
                               const_cast<uint32_t*>(&num_of_unique_field_data),
                               sizeof(num_of_unique_field_data));
    write_offset += sizeof(num_of_unique_field_data);
    for (const auto& [val, offsets] : mp) {
        const uint32_t offsets_cnt = offsets.size();
        local_chunk_manager->Write(local_data_path,
                                   write_offset,
                                   const_cast<uint32_t*>(&offsets_cnt),
                                   sizeof(offsets_cnt));
        write_offset += sizeof(offsets_cnt);
        const size_t data_size = offsets_cnt * sizeof(OffsetT);
        local_chunk_manager->Write(local_data_path,
                                   write_offset,
                                   const_cast<OffsetT*>(offsets.data()),
                                   data_size);
        write_offset += data_size;
    }
    return true;
}

#define GENERATE_OPT_FIELD_IVF_IMPL(DT)               \
    WriteOptFieldIvfDataImpl<DT>(field_id,            \
                                 local_chunk_manager, \
                                 local_data_path,     \
                                 field_datas,         \
                                 write_offset)
bool
WriteOptFieldIvfData(
    const DataType& dt,
    const int64_t field_id,
    const std::shared_ptr<LocalChunkManager>& local_chunk_manager,
    const std::string& local_data_path,
    const std::vector<FieldDataPtr>& field_datas,
    uint64_t& write_offset) {
    switch (dt) {
        case DataType::BOOL:
            return GENERATE_OPT_FIELD_IVF_IMPL(DataType::BOOL);
        case DataType::INT8:
            return GENERATE_OPT_FIELD_IVF_IMPL(DataType::INT8);
        case DataType::INT16:
            return GENERATE_OPT_FIELD_IVF_IMPL(DataType::INT16);
        case DataType::INT32:
            return GENERATE_OPT_FIELD_IVF_IMPL(DataType::INT32);
        case DataType::TIMESTAMPTZ:
            return GENERATE_OPT_FIELD_IVF_IMPL(DataType::TIMESTAMPTZ);
        case DataType::INT64:
            return GENERATE_OPT_FIELD_IVF_IMPL(DataType::INT64);
        case DataType::FLOAT:
            return GENERATE_OPT_FIELD_IVF_IMPL(DataType::FLOAT);
        case DataType::DOUBLE:
            return GENERATE_OPT_FIELD_IVF_IMPL(DataType::DOUBLE);
        case DataType::STRING:
            return GENERATE_OPT_FIELD_IVF_IMPL(DataType::STRING);
        case DataType::VARCHAR:
            return GENERATE_OPT_FIELD_IVF_IMPL(DataType::VARCHAR);
        default:
            LOG_WARN("Unsupported data type in optional scalar field: ", dt);
            return false;
    }
    return true;
}
#undef GENERATE_OPT_FIELD_IVF_IMPL

void
WriteOptFieldsIvfMeta(
    const std::shared_ptr<LocalChunkManager>& local_chunk_manager,
    const std::string& local_data_path,
    const uint32_t num_of_fields,
    uint64_t& write_offset) {
    const uint8_t kVersion = 0;
    local_chunk_manager->Write(local_data_path,
                               write_offset,
                               const_cast<uint8_t*>(&kVersion),
                               sizeof(kVersion));
    write_offset += sizeof(kVersion);
    local_chunk_manager->Write(local_data_path,
                               write_offset,
                               const_cast<uint32_t*>(&num_of_fields),
                               sizeof(num_of_fields));
    write_offset += sizeof(num_of_fields);
}

std::string
DiskFileManagerImpl::CacheOptFieldToDisk(const Config& config) {
    auto opt_fields =
        index::GetValueFromConfig<OptFieldT>(config, VEC_OPT_FIELDS);
    if (!opt_fields.has_value() || opt_fields->empty()) {
        return "";
    }
    auto lease = AcquireLocalDirWriteLease(GetLocalRawDataObjectPrefix());

    auto storage_version =
        index::GetValueFromConfig<int64_t>(config, STORAGE_VERSION_KEY)
            .value_or(0);
    if (storage_version == STORAGE_V3) {
        return cache_opt_field_to_disk_v3(config);
    }
    if (storage_version == STORAGE_V2) {
        return cache_opt_field_to_disk_v2(config);
    }

    // legacy path
    auto& fields_map = opt_fields.value();
    const uint32_t num_of_fields = fields_map.size();
    if (num_of_fields > 1) {
        ThrowInfo(
            ErrorCode::NotImplemented,
            "vector index build with multiple fields is not supported yet");
    }

    auto local_chunk_manager =
        LocalChunkManagerSingleton::GetInstance().GetChunkManager();
    auto local_data_path =
        GetLocalRawDataObjectPrefix() + std::string(VEC_OPT_FIELDS);
    local_chunk_manager->CreateFile(local_data_path);
    uint64_t write_offset = 0;
    WriteOptFieldsIvfMeta(
        local_chunk_manager, local_data_path, num_of_fields, write_offset);

    std::unordered_set<int64_t> actual_field_ids;
    for (auto& [field_id, tup] : fields_map) {
        const auto& field_type = std::get<1>(tup);

        auto& field_paths = std::get<3>(tup);
        if (0 == field_paths.size()) {
            LOG_WARN("optional field {} has no data", field_id);
            return "";
        }

        SortByPath(field_paths);
        std::vector<FieldDataPtr> field_datas =
            FetchFieldData(rcm_.get(), field_paths);

        if (WriteOptFieldIvfData(field_type,
                                 field_id,
                                 local_chunk_manager,
                                 local_data_path,
                                 field_datas,
                                 write_offset)) {
            actual_field_ids.insert(field_id);
        }
    }

    if (actual_field_ids.size() != num_of_fields) {
        write_offset = 0;
        WriteOptFieldsIvfMeta(local_chunk_manager,
                              local_data_path,
                              actual_field_ids.size(),
                              write_offset);
        if (actual_field_ids.empty()) {
            return "";
        }
    }

    return local_data_path;
}

std::string
DiskFileManagerImpl::cache_opt_field_to_disk_v2(const Config& config) {
    auto opt_fields =
        index::GetValueFromConfig<OptFieldT>(config, VEC_OPT_FIELDS);
    if (!opt_fields.has_value()) {
        return "";
    }

    auto segment_insert_files =
        index::GetValueFromConfig<std::vector<std::vector<std::string>>>(
            config, SEGMENT_INSERT_FILES_KEY);
    AssertInfo(segment_insert_files.has_value(),
               "segment insert files is empty when build index while "
               "caching opt fields");
    auto& remote_files_storage_v2 = segment_insert_files.value();
    for (auto& remote_files : remote_files_storage_v2) {
        SortByPath(remote_files);
    }

    auto& fields_map = opt_fields.value();
    const uint32_t num_of_fields = fields_map.size();
    if (0 == num_of_fields) {
        return "";
    } else if (num_of_fields > 1) {
        ThrowInfo(
            ErrorCode::NotImplemented,
            "vector index build with multiple fields is not supported yet");
    }

    auto local_chunk_manager =
        LocalChunkManagerSingleton::GetInstance().GetChunkManager();
    auto local_data_path =
        GetLocalRawDataObjectPrefix() + std::string(VEC_OPT_FIELDS);
    local_chunk_manager->CreateFile(local_data_path);
    uint64_t write_offset = 0;
    WriteOptFieldsIvfMeta(
        local_chunk_manager, local_data_path, num_of_fields, write_offset);

    std::unordered_set<int64_t> actual_field_ids;
    for (auto& [field_id, tup] : fields_map) {
        const auto& field_type = std::get<1>(tup);
        const auto& element_type = std::get<2>(tup);

        auto field_datas = GetFieldDatasFromStorageV2(remote_files_storage_v2,
                                                      field_id,
                                                      field_type,
                                                      element_type,
                                                      1,
                                                      fs_);

        if (WriteOptFieldIvfData(field_type,
                                 field_id,
                                 local_chunk_manager,
                                 local_data_path,
                                 field_datas,
                                 write_offset)) {
            actual_field_ids.insert(field_id);
        }
    }

    if (actual_field_ids.size() != num_of_fields) {
        write_offset = 0;
        WriteOptFieldsIvfMeta(local_chunk_manager,
                              local_data_path,
                              actual_field_ids.size(),
                              write_offset);
        if (actual_field_ids.empty()) {
            return "";
        }
    }

    return local_data_path;
}

std::string
DiskFileManagerImpl::cache_opt_field_to_disk_v3(const Config& config) {
    auto opt_fields =
        index::GetValueFromConfig<OptFieldT>(config, VEC_OPT_FIELDS);
    if (!opt_fields.has_value()) {
        return "";
    }
    auto& fields_map = opt_fields.value();
    const uint32_t num_of_fields = fields_map.size();
    if (0 == num_of_fields) {
        return "";
    } else if (num_of_fields > 1) {
        ThrowInfo(
            ErrorCode::NotImplemented,
            "vector index build with multiple fields is not supported yet");
    }

    auto manifest =
        index::GetValueFromConfig<std::string>(config, SEGMENT_MANIFEST_KEY);
    AssertInfo(manifest.has_value() && manifest.value() != "",
               "[StorageV3] manifest path is empty when build index");
    auto manifest_path_str = manifest.value();
    AssertInfo(loon_ffi_properties_ != nullptr,
               "[StorageV3] loon ffi properties is null when build index "
               "with manifest");

    auto local_chunk_manager =
        LocalChunkManagerSingleton::GetInstance().GetChunkManager();
    auto local_data_path =
        GetLocalRawDataObjectPrefix() + std::string(VEC_OPT_FIELDS);
    local_chunk_manager->CreateFile(local_data_path);
    uint64_t write_offset = 0;
    WriteOptFieldsIvfMeta(
        local_chunk_manager, local_data_path, num_of_fields, write_offset);

    std::unordered_set<int64_t> actual_field_ids;
    for (auto& [field_id, tup] : fields_map) {
        const auto& field_type = std::get<1>(tup);
        const auto& element_type = std::get<2>(tup);

        // compose field schema for optional field
        proto::schema::FieldSchema field_schema;
        field_schema.set_fieldid(field_id);
        field_schema.set_nullable(true);  // use always nullable
        milvus::storage::FieldDataMeta field_meta{field_meta_.collection_id,
                                                  field_meta_.partition_id,
                                                  field_meta_.segment_id,
                                                  field_id,
                                                  field_schema};
        auto field_datas =
            GetFieldDatasFromManifest(manifest_path_str,
                                      loon_ffi_properties_,
                                      field_meta,
                                      field_type,
                                      1,  // scalar field
                                      element_type,
                                      GetStorageColumnMapping(field_id));

        if (WriteOptFieldIvfData(field_type,
                                 field_id,
                                 local_chunk_manager,
                                 local_data_path,
                                 field_datas,
                                 write_offset)) {
            actual_field_ids.insert(field_id);
        }
    }

    if (actual_field_ids.size() != num_of_fields) {
        write_offset = 0;
        WriteOptFieldsIvfMeta(local_chunk_manager,
                              local_data_path,
                              actual_field_ids.size(),
                              write_offset);
        if (actual_field_ids.empty()) {
            return "";
        }
    }

    return local_data_path;
}

std::string
DiskFileManagerImpl::GetFileName(const std::string& localfile) {
    boost::filesystem::path localPath(localfile);
    return localPath.filename().string();
}

std::string
DiskFileManagerImpl::GetIndexIdentifier() {
    return GenIndexPathIdentifier(index_meta_.build_id,
                                  index_meta_.index_version,
                                  index_meta_.segment_id,
                                  index_meta_.field_id);
}

// path to store pre-built index contents downloaded from remote storage
std::string
DiskFileManagerImpl::GetLocalIndexObjectPrefix() {
    auto local_chunk_manager =
        LocalChunkManagerSingleton::GetInstance().GetChunkManager();
    return AppendLocalPathGeneration(
        GenIndexPathPrefix(local_chunk_manager,
                           index_meta_.build_id,
                           index_meta_.index_version,
                           index_meta_.segment_id,
                           index_meta_.field_id,
                           false));
}

// temporary path used during index building
std::string
DiskFileManagerImpl::GetLocalTempIndexObjectPrefix() {
    auto local_chunk_manager =
        LocalChunkManagerSingleton::GetInstance().GetChunkManager();
    return AppendLocalPathGeneration(
        GenIndexPathPrefix(local_chunk_manager,
                           index_meta_.build_id,
                           index_meta_.index_version,
                           index_meta_.segment_id,
                           index_meta_.field_id,
                           true));
}

// path to store pre-built index contents downloaded from remote storage
std::string
DiskFileManagerImpl::GetLocalTextIndexPrefix() {
    auto local_chunk_manager =
        LocalChunkManagerSingleton::GetInstance().GetChunkManager();
    return AppendLocalPathGeneration(
        GenTextIndexPathPrefix(local_chunk_manager,
                               index_meta_.build_id,
                               index_meta_.index_version,
                               field_meta_.segment_id,
                               field_meta_.field_id,
                               false));
}

// temporary path used during index building
std::string
DiskFileManagerImpl::GetLocalTempTextIndexPrefix() {
    auto local_chunk_manager =
        LocalChunkManagerSingleton::GetInstance().GetChunkManager();
    return AppendLocalPathGeneration(
        GenIndexPathPrefix(local_chunk_manager,
                           index_meta_.build_id,
                           index_meta_.index_version,
                           field_meta_.segment_id,
                           field_meta_.field_id,
                           true));
}

std::string
DiskFileManagerImpl::GetLocalJsonStatsPrefix() {
    auto local_chunk_manager =
        LocalChunkManagerSingleton::GetInstance().GetChunkManager();
    return AppendLocalPathGeneration(
        GenJsonStatsPathPrefix(local_chunk_manager,
                               index_meta_.build_id,
                               index_meta_.index_version,
                               field_meta_.segment_id,
                               field_meta_.field_id,
                               false));
}

std::string
DiskFileManagerImpl::GetLocalTempJsonStatsPrefix() {
    auto local_chunk_manager =
        LocalChunkManagerSingleton::GetInstance().GetChunkManager();
    return AppendLocalPathGeneration(
        GenJsonStatsPathPrefix(local_chunk_manager,
                               index_meta_.build_id,
                               index_meta_.index_version,
                               field_meta_.segment_id,
                               field_meta_.field_id,
                               true));
}

std::string
DiskFileManagerImpl::GetLocalJsonStatsShreddingPrefix() {
    namespace fs = std::filesystem;
    fs::path prefix = GetLocalJsonStatsPrefix();
    fs::path suffix = JSON_STATS_SHREDDING_DATA_PATH;
    return (prefix / suffix).string();
}

std::string
DiskFileManagerImpl::GetLocalJsonStatsSharedIndexPrefix() {
    // make sure the path end with '/'
    namespace fs = std::filesystem;
    fs::path prefix = GetLocalJsonStatsPrefix();
    fs::path suffix = JSON_STATS_SHARED_INDEX_PATH;
    auto result = (prefix / suffix).string();
    if (!result.empty() && result.back() != fs::path::preferred_separator) {
        result += fs::path::preferred_separator;
    }
    return result;
}

std::string
DiskFileManagerImpl::GetLocalNgramIndexPrefix() {
    auto local_chunk_manager =
        LocalChunkManagerSingleton::GetInstance().GetChunkManager();
    return AppendLocalPathGeneration(
        GenNgramIndexPrefix(local_chunk_manager,
                            index_meta_.build_id,
                            index_meta_.index_version,
                            field_meta_.segment_id,
                            field_meta_.field_id,
                            false));
}

std::string
DiskFileManagerImpl::GetLocalTempNgramIndexPrefix() {
    auto local_chunk_manager =
        LocalChunkManagerSingleton::GetInstance().GetChunkManager();
    return AppendLocalPathGeneration(
        GenNgramIndexPrefix(local_chunk_manager,
                            index_meta_.build_id,
                            index_meta_.index_version,
                            field_meta_.segment_id,
                            field_meta_.field_id,
                            true));
}

std::string
DiskFileManagerImpl::GetRemoteJsonStatsLogPrefix() {
    if (!stats_base_path_.empty()) {
        return stats_base_path_;
    }
    return GenRemoteJsonStatsPathPrefix(rcm_,
                                        index_meta_.build_id,
                                        index_meta_.index_version,
                                        field_meta_.collection_id,
                                        field_meta_.partition_id,
                                        field_meta_.segment_id,
                                        field_meta_.field_id);
}

std::string
DiskFileManagerImpl::GetLocalRawDataObjectPrefix() {
    auto local_chunk_manager =
        LocalChunkManagerSingleton::GetInstance().GetChunkManager();
    return AppendLocalPathGeneration(GenFieldRawDataPathPrefix(
        local_chunk_manager, field_meta_.segment_id, field_meta_.field_id));
}

bool
DiskFileManagerImpl::RemoveFile(const std::string& file) noexcept {
    // TODO: implement this interface
    return false;
}

std::optional<bool>
DiskFileManagerImpl::IsExisted(const std::string& file) noexcept {
    bool isExist = false;
    auto local_chunk_manager =
        LocalChunkManagerSingleton::GetInstance().GetChunkManager();
    try {
        isExist = local_chunk_manager->Exist(file);
    } catch (std::exception& e) {
        // LOG_DEBUG("Exception:{}", e).what();
        return std::nullopt;
    }
    return isExist;
}

template CachedRawData
DiskFileManagerImpl::CacheRawDataToDisk<float>(const Config& config);
template CachedRawData
DiskFileManagerImpl::CacheRawDataToDisk<float16>(const Config& config);
template CachedRawData
DiskFileManagerImpl::CacheRawDataToDisk<bfloat16>(const Config& config);
template CachedRawData
DiskFileManagerImpl::CacheRawDataToDisk<bin1>(const Config& config);
template CachedRawData
DiskFileManagerImpl::CacheRawDataToDisk<sparse_u32_f32>(const Config& config);
template CachedRawData
DiskFileManagerImpl::CacheRawDataToDisk<int8_t>(const Config& config);

}  // namespace milvus::storage
