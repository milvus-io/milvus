// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "index/vector/VectorDiskBuilder.h"

#include <algorithm>
#include <cerrno>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <limits>
#include <memory>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include <folly/ScopeGuard.h>

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include "common/Consts.h"
#include "common/EasyAssert.h"
#include "common/Utils.h"
#include "index/IndexTypeAdapter.h"
#include "index/Meta.h"
#include "index/Utils.h"
#include "index/vector/VectorDiskArtifact.h"
#include "index/vector/VectorDiskBuildFileManager.h"
#include "index/vector/VectorBuilderUtils.h"
#include "index/vector/VectorIndexValidDataUtils.h"
#include "index/vector/VectorParamUtils.h"
#include "storage/artifact/LocalDirectory.h"
#include "storage/artifact/LocalFileUtils.h"
#include "storage/Util.h"
#include "knowhere/comp/index_param.h"

namespace milvus::index {
namespace {

struct RawHeader {
    uint32_t rows{0};
    uint32_t dim{0};
};

struct DiskValidity {
    bool present{false};
    size_t total_count{0};
    size_t valid_count{0};
    std::vector<uint8_t> bytes;
};

void
ReadExact(
    int fd, void* data, size_t size, size_t offset, const std::string& path) {
    size_t read_bytes = 0;
    while (read_bytes < size) {
        const auto result = ::pread(fd,
                                    static_cast<uint8_t*>(data) + read_bytes,
                                    size - read_bytes,
                                    static_cast<off_t>(offset + read_bytes));
        if (result < 0 && errno == EINTR) {
            continue;
        }
        if (result <= 0) {
            ThrowInfo(FileReadFailed,
                      "failed to read vector build input {}: {}",
                      path,
                      result == 0 ? "unexpected EOF" : std::strerror(errno));
        }
        read_bytes += static_cast<size_t>(result);
    }
}

std::vector<uint8_t>
ReadFile(const std::string& path) {
    const auto fd = ::open(path.c_str(), O_RDONLY);
    if (fd < 0) {
        ThrowInfo(FileOpenFailed,
                  "failed to open vector build input {}: {}",
                  path,
                  std::strerror(errno));
    }
    storage::FileDescriptorGuard descriptor(fd);
    struct stat stat {};
    if (::fstat(descriptor.Get(), &stat) != 0 || stat.st_size < 0 ||
        static_cast<uint64_t>(stat.st_size) >
            static_cast<uint64_t>(std::numeric_limits<size_t>::max())) {
        ThrowInfo(FileReadFailed,
                  "failed to stat vector build input {}: {}",
                  path,
                  std::strerror(errno));
    }
    std::vector<uint8_t> bytes(static_cast<size_t>(stat.st_size));
    if (!bytes.empty()) {
        ReadExact(descriptor.Get(), bytes.data(), bytes.size(), 0, path);
    }
    return bytes;
}

RawHeader
ReadRawHeader(const std::string& path) {
    const auto fd = ::open(path.c_str(), O_RDONLY);
    if (fd < 0) {
        ThrowInfo(FileOpenFailed,
                  "failed to open vector raw data {}: {}",
                  path,
                  std::strerror(errno));
    }
    storage::FileDescriptorGuard descriptor(fd);
    RawHeader header;
    ReadExact(descriptor.Get(), &header, sizeof(header), 0, path);
    return header;
}

// Owns a staging-file descriptor and closes it best-effort on unwind.
// storage::FileDescriptorGuard is not used because its checked close reports
// FileReadFailed; a close failure on this written file is a write failure.
class StagingFileDescriptor {
 public:
    explicit StagingFileDescriptor(int fd) : fd_(fd) {
    }

    ~StagingFileDescriptor() {
        if (fd_ != -1) {
            ::close(fd_);
        }
    }

    StagingFileDescriptor(const StagingFileDescriptor&) = delete;
    StagingFileDescriptor&
    operator=(const StagingFileDescriptor&) = delete;

    int
    Get() const {
        return fd_;
    }

    // close releases the descriptor even when it fails, so it is never
    // retried.
    void
    CloseChecked(const std::string& path) {
        if (::close(std::exchange(fd_, -1)) != 0) {
            ThrowInfo(FileWriteFailed,
                      "failed to close vector staging file {}: {}",
                      path,
                      std::strerror(errno));
        }
    }

 private:
    int fd_{-1};
};

void
WriteFile(const std::string& path, const void* data, size_t size) {
    const auto fd =
        ::open(path.c_str(), O_CREAT | O_EXCL | O_WRONLY, S_IRUSR | S_IWUSR);
    if (fd < 0) {
        ThrowInfo(FileCreateFailed,
                  "failed to create vector staging file {}: {}",
                  path,
                  std::strerror(errno));
    }
    // O_EXCL makes this call the file's creator, so only a file created here
    // is removed when a later step fails.
    StagingFileDescriptor descriptor(fd);
    storage::LocalEntryGuard staged(path);
    storage::WriteAll(descriptor.Get(),
                      data,
                      size,
                      path,
                      "failed to write vector staging file");
    if (::fsync(descriptor.Get()) != 0) {
        ThrowInfo(FileWriteFailed,
                  "failed to flush vector staging file {}: {}",
                  path,
                  std::strerror(errno));
    }
    descriptor.CloseChecked(path);
    static_cast<void>(staged.Release());
}

DiskValidity
ReadValidity(const std::string& path) {
    DiskValidity result;
    if (path.empty()) {
        return result;
    }
    result.bytes = ReadFile(path);
    if (result.bytes.size() < sizeof(uint64_t)) {
        ThrowInfo(DataFormatBroken,
                  "nullable vector disk valid_data file is too small");
    }
    uint64_t wire_count = 0;
    std::memcpy(&wire_count, result.bytes.data(), sizeof(wire_count));
    result.total_count = FromValidDataCount(wire_count);
    const auto bitmap_size = GetValidDataBitmapSize(result.total_count);
    if (result.bytes.size() < sizeof(uint64_t) + bitmap_size) {
        ThrowInfo(DataFormatBroken,
                  "nullable vector disk valid_data bitmap is truncated");
    }
    result.valid_count = CountValidDataBitmap(
        result.total_count, result.bytes.data() + sizeof(uint64_t));
    result.present = true;
    return result;
}

std::vector<size_t>
ReadEmbeddingOffsets(const std::string& path) {
    auto bytes = ReadFile(path);
    if (bytes.size() < sizeof(size_t)) {
        ThrowInfo(DataFormatBroken, "embedding-list offset file is too small");
    }
    size_t count = 0;
    std::memcpy(&count, bytes.data(), sizeof(count));
    if (count == 0 ||
        count > (std::numeric_limits<size_t>::max() - sizeof(size_t)) /
                    sizeof(size_t)) {
        ThrowInfo(DataFormatBroken, "embedding-list offset count is invalid");
    }
    const auto required = sizeof(size_t) + count * sizeof(size_t);
    if (bytes.size() < required) {
        ThrowInfo(DataFormatBroken, "embedding-list offset file is truncated");
    }
    std::vector<size_t> offsets(count);
    std::memcpy(
        offsets.data(), bytes.data() + sizeof(size_t), count * sizeof(size_t));
    if (offsets.front() != 0 ||
        !std::is_sorted(offsets.begin(), offsets.end())) {
        ThrowInfo(DataFormatBroken,
                  "embedding-list offsets are not a monotonic prefix sum");
    }
    return offsets;
}

std::vector<uint8_t>
EncodeEmptyEmbeddingOffsets(int64_t dim, const std::vector<size_t>& offsets) {
    AssertInfo(detail::IsValidEmptyEmbeddingListDimension(dim),
               "empty embedding-list dimension must be positive");
    AssertInfo(detail::HasValidEmptyEmbeddingListBounds(offsets),
               "empty embedding-list offsets are invalid");
    std::vector<uint8_t> bytes(
        detail::GetEmptyEmbeddingListPayloadSize(offsets.size()));
    const auto wire_count = ToValidDataCount(offsets.size());
    detail::EncodeEmptyEmbeddingListPayload(
        bytes.data(), dim, wire_count, offsets);
    return bytes;
}

void
NormalizeDiskAnnBuildThreads(Config& config, const IndexType& index_type) {
    if (index_type != knowhere::IndexEnum::INDEX_DISKANN) {
        return;
    }
    if (!config.contains(DISK_ANN_BUILD_THREAD_NUM)) {
        ThrowInfo(ConfigInvalid,
                  "DiskANN build requires {}",
                  DISK_ANN_BUILD_THREAD_NUM);
    }
    config[DISK_ANN_THREADS_NUM] = vector_params::ParsePositiveInt32(
        config.at(DISK_ANN_BUILD_THREAD_NUM), DISK_ANN_BUILD_THREAD_NUM);
}

}  // namespace

template <typename T>
VectorDiskBuilder<T>::VectorDiskBuilder(DataType elem_type,
                                        IndexType index_type,
                                        MetricType metric_type,
                                        IndexVersion version,
                                        int64_t dim,
                                        knowhere::Json build_params,
                                        std::string local_dir)
    : local_files_(storage::LocalDirectory::CreateOwned(
          local_dir, "vector_disk_XXXXXX", "vector disk")),
      file_manager_(std::make_shared<VectorDiskBuildFileManager>(local_files_)),
      build_params_(std::move(build_params)) {
    auto manager = std::static_pointer_cast<milvus::FileManager>(file_manager_);
    auto pack = knowhere::Pack(std::move(manager));
    engine_ = std::make_unique<KnowhereEngine>(PhysicalVectorDataType<T>(),
                                               elem_type,
                                               std::move(index_type),
                                               std::move(metric_type),
                                               version,
                                               file_manager_,
                                               pack,
                                               true);
    if (dim < 0 || (dim == 0 && PhysicalVectorDataType<T>() !=
                                    DataType::VECTOR_SPARSE_U32_F32)) {
        ThrowInfo(ConfigInvalid,
                  "disk vector dimension {} is invalid for type {}",
                  dim,
                  PhysicalVectorDataType<T>());
    }
    engine_->SetDim(dim);
    ConfigureMRL(*engine_, dim, build_params_);
}

template <typename T>
void
VectorDiskBuilder<T>::EnsureOpen(const char* operation) const {
    AssertInfo(!failed_, "cannot {} a failed vector disk builder", operation);
    AssertInfo(!sealed_, "cannot {} a sealed vector disk builder", operation);
    AssertInfo(engine_ != nullptr,
               "vector disk builder engine is missing during {}",
               operation);
}

template <typename T>
BuilderInputSpec
VectorDiskBuilder<T>::InputSpec() const {
    return vector_builder::DeriveInputSpec(build_params_,
                                           engine_->native_index);
}

template <typename T>
bool
VectorDiskBuilder<T>::TryReserveBuild(const BuildInputShape& shape) {
    EnsureOpen("reserve");
    return vector_builder::TryReserveBuild(
        engine_->native_index, build_params_, shape);
}

template <typename T>
storage::ArtifactPtr
VectorDiskBuilder<T>::Build(const PreparedVectorBuildFiles<T>& input) && {
    EnsureOpen("build");
    sealed_ = true;
    try {
        AssertInfo(!input.raw_path.empty(),
                   "vector disk build raw input path is empty");
        AssertInfo(
            !input.validity_path.has_value() || !input.validity_path->empty(),
            "vector disk validity input path is empty");
        AssertInfo(!input.embedding_offsets_path.has_value() ||
                       !input.embedding_offsets_path->empty(),
                   "vector disk embedding offsets input path is empty");
        const auto raw = ReadRawHeader(input.raw_path);
        if constexpr (std::is_same_v<T, sparse_u32_f32>) {
            AssertInfo(engine_->Dim() == 0 ||
                           raw.dim <= static_cast<uint64_t>(engine_->Dim()),
                       "sparse vector raw-data dimension {} exceeds build "
                       "dimension {}",
                       raw.dim,
                       engine_->Dim());
            if (raw.dim != 0) {
                engine_->SetDim(static_cast<int64_t>(raw.dim));
            }
            build_params_[DIM_KEY] = engine_->Dim();
        } else {
            AssertInfo(raw.dim == static_cast<uint64_t>(engine_->Dim()),
                       "vector raw-data dimension {} disagrees with build "
                       "dimension {}",
                       raw.dim,
                       engine_->Dim());
        }

        auto validity = ReadValidity(input.validity_path.value_or(""));

        const bool all_null = validity.present && validity.total_count > 0 &&
                              validity.valid_count == 0;
        const bool embedding_list = engine_->IsEmbeddingList();
        std::vector<size_t> offsets;
        if (embedding_list && !all_null) {
            AssertInfo(input.embedding_offsets_path.has_value(),
                       "embedding-list disk build is missing offsets");
            offsets = ReadEmbeddingOffsets(*input.embedding_offsets_path);
            if (offsets.back() != raw.rows) {
                ThrowInfo(DataFormatBroken,
                          "embedding-list terminal offset {} disagrees with "
                          "raw vector count {}",
                          offsets.back(),
                          raw.rows);
            }
            if (validity.present &&
                validity.valid_count + 1 != offsets.size()) {
                ThrowInfo(DataFormatBroken,
                          "embedding-list offset count disagrees with valid "
                          "parent row count");
            }
        } else if (!embedding_list) {
            AssertInfo(!input.embedding_offsets_path.has_value(),
                       "ordinary vector disk build has embedding-list "
                       "offsets");
            if (validity.present && validity.valid_count != raw.rows) {
                ThrowInfo(DataFormatBroken,
                          "nullable valid vector count {} disagrees with raw "
                          "vector count {}",
                          validity.valid_count,
                          raw.rows);
            }
        }

        if (validity.present) {
            const auto path =
                (std::filesystem::path(file_manager_->Directory()) /
                 VALID_DATA_KEY)
                    .string();
            WriteFile(path, validity.bytes.data(), validity.bytes.size());
            file_manager_->RegisterOwnedFile(path);
        }

        const bool empty_embedding_list =
            embedding_list && !offsets.empty() && offsets.back() == 0;
        const bool publish_empty_embedding_list =
            !all_null && empty_embedding_list;

        if (all_null) {
            AssertInfo(raw.rows == 0,
                       "all-null vector build contains {} raw vectors",
                       raw.rows);
        } else if (publish_empty_embedding_list) {
            auto bytes = EncodeEmptyEmbeddingOffsets(engine_->Dim(), offsets);
            const auto path =
                (std::filesystem::path(file_manager_->Directory()) /
                 EMPTY_EMB_LIST_OFFSETS_KEY)
                    .string();
            WriteFile(path, bytes.data(), bytes.size());
            file_manager_->RegisterOwnedFile(path);
            engine_->SetEmptyEmbListOffsets(offsets);
        } else {
            const auto required_side_inputs = InputSpec().side_inputs;
            AssertInfo(required_side_inputs.empty() ||
                           input.scalar_info_path.has_value(),
                       "vector disk build requires declared scalar input "
                       "delivery");
            auto config = build_params_;
            EraseNormalizedBuildContract(config);
            config[EMB_LIST] = embedding_list;
            config[DISK_ANN_RAW_DATA_PATH] = input.raw_path;
            config[DISK_ANN_PREFIX_PATH] = file_manager_->IndexPrefix();
            config.erase(VALID_DATA_PATH_KEY);
            config.erase(INSERT_FILES_KEY);
            config.erase(VEC_OPT_FIELDS);
            config.erase(VEC_OPT_FIELDS_PATH);
            if (input.scalar_info_path.has_value() &&
                !input.scalar_info_path->empty()) {
                config[VEC_OPT_FIELDS_PATH] = *input.scalar_info_path;
            }
            if (embedding_list) {
                config[EMB_LIST_OFFSETS_PATH] = *input.embedding_offsets_path;
            } else {
                config.erase(EMB_LIST_OFFSETS_PATH);
            }
            NormalizeDiskAnnBuildThreads(config, engine_->KnowhereIndexType());

            std::vector<std::string> input_paths;
            input_paths.reserve(3);
            input_paths.push_back(input.raw_path);
            if (embedding_list) {
                input_paths.push_back(*input.embedding_offsets_path);
            }
            if (input.scalar_info_path && !input.scalar_info_path->empty()) {
                input_paths.push_back(*input.scalar_info_path);
            }
            file_manager_->SetInputFiles(std::move(input_paths));
            const bool has_resident_tensor = input.dataset != nullptr;
            knowhere::DataSetPtr dataset;
            if (has_resident_tensor) {
                AssertInfo(input.dataset->GetRows() == raw.rows &&
                               input.dataset->GetDim() == raw.dim &&
                               input.dataset->GetTensor() != nullptr,
                           "resident tensor disagrees with raw header");
                // Validity belongs to this Build call. Never attach its borrowed
                // bitmap to a DataSet that the caller can retain or reuse.
                auto tensor = input.dataset->TakeBuildTensor();
                dataset =
                    tensor ? knowhere::GenDataSet(
                                 raw.rows, raw.dim, std::move(tensor))
                           : GenDataset(
                                 raw.rows, raw.dim, input.dataset->GetTensor());
            }
            AssertInfo(input.raw_file_complete || has_resident_tensor,
                       "incomplete raw file requires a resident tensor");
            if (validity.present) {
                // Pass the original row/list validity to Knowhere, which builds
                // its own ID mapping. Keep any resident vector tensor.
                if (!dataset) {
                    dataset = GenDataset(raw.rows, engine_->Dim(), nullptr);
                }
                dataset->SetIdMapData(knowhere::IdMapData::FromValidBitmap(
                    validity.bytes.data() + sizeof(uint64_t),
                    validity.total_count));
            }
            if constexpr (!std::is_same_v<T, sparse_u32_f32>) {
                if (has_resident_tensor && !input.raw_file_complete) {
                    // File-only engines request the payload through LoadFile.
                    // Tensor consumers leave the prepared header untouched.
                    file_manager_->SetFileLoader(
                        [path = input.raw_path,
                         weak_dataset =
                             std::weak_ptr<knowhere::DataSet>(dataset),
                         size = raw.rows *
                                vector_bytes_per_element(
                                    PhysicalVectorDataType<T>(), raw.dim)](
                            const std::string& filename) mutable {
                            if (filename != path || size == 0) {
                                return;
                            }
                            auto live = weak_dataset.lock();
                            const auto* data =
                                live ? live->GetTensor() : nullptr;
                            AssertInfo(
                                data != nullptr,
                                "raw file requested after tensor transfer");
                            storage::WriteRawData(path, data, size);
                            size = 0;
                        });
                }
            }
            auto input_guard = folly::makeGuard(
                [manager = file_manager_] { manager->SetFileLoader({}); });
            const auto status = engine_->native_index.Build(
                std::move(dataset), config, true, {}, input.op_context);
            file_manager_->RethrowFirstFailure();
            if (status != knowhere::Status::success) {
                ThrowInfo(KnowhereBuildStatusToErrorCode(status),
                          "failed to build disk vector index: status {} ({})",
                          static_cast<int>(status),
                          knowhere::Status2String(status));
            }
            knowhere::BinarySet entries;
            const auto serialize_status =
                engine_->native_index.Serialize(entries);
            file_manager_->RethrowFirstFailure();
            if (serialize_status != knowhere::Status::success) {
                ThrowInfo(KnowhereStatusToErrorCode(serialize_status),
                          "failed to serialize disk vector index: status {} "
                          "({})",
                          static_cast<int>(serialize_status),
                          knowhere::Status2String(serialize_status));
            }
            for (const auto& [name, binary] : entries.binary_map_) {
                AssertInfo(!name.empty() &&
                               std::filesystem::path(name).filename() == name,
                           "disk vector index returned invalid sidecar name {}",
                           name);
                AssertInfo(binary != nullptr && binary->size >= 0,
                           "disk vector index returned invalid sidecar {}",
                           name);
                const auto path =
                    (std::filesystem::path(file_manager_->Directory()) / name)
                        .string();
                WriteFile(path,
                          binary->data.get(),
                          static_cast<size_t>(binary->size));
                file_manager_->RegisterOwnedFile(path);
            }
        }

        file_manager_->RethrowFirstFailure();
        auto artifact = std::make_unique<VectorDiskArtifact>(
            all_null || publish_empty_embedding_list ? nullptr
                                                     : std::move(engine_),
            std::move(file_manager_));
        engine_.reset();
        file_manager_.reset();
        local_files_.reset();
        build_params_.clear();
        return artifact;
    } catch (...) {
        failed_ = true;
        // Knowhere may have retained paths in its build configuration while
        // unwinding. Destroy every engine-side borrower before the caller is
        // allowed to release the prepared input generation.
        engine_.reset();
        file_manager_.reset();
        local_files_.reset();
        throw;
    }
}

template class VectorDiskBuilder<float>;
template class VectorDiskBuilder<float16>;
template class VectorDiskBuilder<bfloat16>;
template class VectorDiskBuilder<bin1>;
template class VectorDiskBuilder<sparse_u32_f32>;
template class VectorDiskBuilder<int8>;

}  // namespace milvus::index
