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

#include "clustering/KmeansClustering.h"

#include <algorithm>
#include <cstdint>
#include <ctime>
#include <limits>
#include <numeric>
#include <random>
#include <unordered_map>
#include <unordered_set>
#include <utility>

#include <cctype>
#include <cmath>
#include <fstream>
#include <istream>
#include <optional>
#include <sstream>

#include "clustering/TrainingSample.h"
#include "clustering/file_utils.h"
#include "common/FastMem.h"
#include "common/Common.h"
#include "common/Consts.h"
#include "common/Types.h"
#include "common/Utils.h"
#include "fmt/core.h"
#include "folly/ScopeGuard.h"
#include "folly/executors/CPUThreadPoolExecutor.h"
#include "folly/futures/Future.h"

#include "knowhere/cluster/cluster.h"
#include "knowhere/cluster/cluster_factory.h"
#include "knowhere/cluster/cluster_node.h"
#include "knowhere/comp/time_recorder.h"
#include "knowhere/config.h"
#include "knowhere/expected.h"
#include "log/Log.h"
#include "pb/schema.pb.h"
#include "storage/ThreadPools.h"
#include "storage/Util.h"

namespace milvus::clustering {

KmeansClustering::KmeansClustering(
    const storage::FileManagerContext& file_manager_context)
    : file_manager_context_(file_manager_context) {
    file_manager_ =
        std::make_unique<storage::MemFileManagerImpl>(file_manager_context);
    AssertInfo(file_manager_ != nullptr, "create file manager failed!");
    int64_t collection_id = file_manager_context.fieldDataMeta.collection_id;
    int64_t partition_id = file_manager_context.fieldDataMeta.partition_id;
    msg_header_ = fmt::format(
        "collection: {}, partition: {} ", collection_id, partition_id);
}

// Training reads a prefix and assignment reads the remaining rows. Validate
// each batch before passing a view to either consumer.
template <typename T, typename Consumer>
void
KmeansClustering::ReadSegment(const Segment& segment,
                              int64_t dim,
                              int64_t offset,
                              int64_t rows,
                              Consumer&& consume) {
    if (rows == 0 && segment.rows > 0) {
        // A fully sampled segment was already checked during training.
        return;
    }
    const int64_t row_bytes = dim * sizeof(T);
    const bool read_to_end = offset + rows == segment.rows;
    int64_t delivered = 0;
    int64_t skip = segment.manifest.empty() ? offset : 0;
    auto visit = [&](FieldDataPtr field) {
        const int64_t bytes = field->DataSize();
        AssertInfo(bytes % row_bytes == 0 && field->get_dim() == dim,
                   "Invalid vector shape in segment {}",
                   segment.id);
        const auto available = bytes / row_bytes;
        const auto start = std::min(skip, available);
        skip -= start;
        if (read_to_end && available - start > rows - delivered) {
            ThrowInfo(ErrorCode::FileReadFailed,
                      "Analyze segment {} contains more than {} rows",
                      segment.id,
                      segment.rows);
        }
        const auto count = std::min(rows - delivered, available - start);
        if (count > 0) {
            const auto* data = reinterpret_cast<const T*>(field->Data());
            consume(data + start * dim, count);
            delivered += count;
        }
    };

    if (!segment.manifest.empty()) {
        const auto& meta = file_manager_context_.fieldDataMeta;
        storage::IterateFieldDataFromManifest(
            segment.manifest,
            file_manager_context_.loon_ffi_properties,
            meta,
            static_cast<DataType>(meta.field_schema.data_type()),
            dim,
            static_cast<DataType>(meta.field_schema.element_type()),
            std::nullopt,
            visit,
            read_batch_bytes_,
            // The range reader truncates batches at max_rows. Probe one
            // extra row at the declared end, including an empty segment.
            read_to_end ? rows + 1 : rows,
            offset);
    } else {
        // V1 has no row-range API. Skip the sampled prefix across binlogs.
        const auto slice_size = std::max<int64_t>(1, FILE_SLICE_SIZE.load());
        const auto batch = std::max<size_t>(1, read_batch_bytes_ / slice_size);
        const auto& files = segment.files;
        for (size_t i = 0;
             i < files.size() && (read_to_end || delivered < rows);
             i += batch) {
            Config config;
            config[INSERT_FILES_KEY] = std::vector<std::string>(
                files.begin() + i,
                files.begin() + std::min(files.size(), i + batch));
            auto fields = file_manager_->CacheRawDataToMemory(config);
            for (auto& field : fields) {
                visit(std::move(field));
                if (!read_to_end && delivered == rows) {
                    break;
                }
            }
        }
    }
    if (delivered != rows) {
        ThrowInfo(ErrorCode::FileReadFailed,
                  "Analyze segment {} expected {} rows at offset {}, got {}",
                  segment.id,
                  rows,
                  offset,
                  delivered);
    }
}

template <typename T>
milvus::proto::clustering::ClusteringCentroidsStats
KmeansClustering::CentroidsToPB(const T* centroids,
                                const int64_t num_clusters,
                                const int64_t dim) {
    milvus::proto::clustering::ClusteringCentroidsStats stats;
    for (auto i = 0; i < num_clusters; i++) {
        milvus::proto::schema::VectorField* vector_field =
            stats.add_centroids();
        vector_field->set_dim(dim);
        milvus::proto::schema::FloatArray* float_array =
            vector_field->mutable_float_vector();
        for (auto j = 0; j < dim; j++) {
            float_array->add_data(float(centroids[i * dim + j]));
        }
    }
    return stats;
}

template <typename T>
bool
KmeansClustering::IsDataSkew(
    const milvus::proto::clustering::AnalyzeInfo& config,
    const int64_t dim,
    std::vector<int64_t>& num_in_each_centroid) {
    auto min_cluster_ratio = config.min_cluster_ratio();
    auto max_cluster_ratio = config.max_cluster_ratio();
    auto max_cluster_size = config.max_cluster_size();
    std::sort(num_in_each_centroid.begin(), num_in_each_centroid.end());
    const auto avg_size = std::accumulate(num_in_each_centroid.begin(),
                                          num_in_each_centroid.end(),
                                          int64_t{0}) /
                          (num_in_each_centroid.size());
    if (num_in_each_centroid.front() <= min_cluster_ratio * avg_size) {
        LOG_INFO(msg_header_ + "minimum cluster too small: {}, avg: {}",
                 num_in_each_centroid.front(),
                 avg_size);
        return true;
    }
    if (num_in_each_centroid.back() >= max_cluster_ratio * avg_size) {
        LOG_INFO(msg_header_ + "maximum cluster too large: {}, avg: {}",
                 num_in_each_centroid.back(),
                 avg_size);
        return true;
    }
    if (num_in_each_centroid.back() * dim * sizeof(T) >= max_cluster_size) {
        LOG_INFO(msg_header_ + "maximum cluster size too large: {}B",
                 num_in_each_centroid.back() * dim * sizeof(T));
        return true;
    }
    return false;
}

template <typename T>
void
KmeansClustering::AssignAndUpload(
    knowhere::Cluster<knowhere::ClusterNode>& cluster_node,
    const milvus::proto::clustering::AnalyzeInfo& config,
    const std::vector<Segment>& segments,
    std::span<const uint32_t> sample_mapping) {
    const auto dim = config.dim();
    const auto num_clusters = config.num_clusters();
    auto& pool =
        milvus::ThreadPools::GetExecutor(milvus::ThreadPoolPriority::MIDDLE);
    auto manager = file_manager_->GetChunkManager();
    struct Upload {
        std::string path;
        folly::SemiFuture<folly::Unit> future;
        bool written = false;
    };
    std::vector<Upload> uploads;
    uploads.reserve(segments.size() + 1);
    // Drain outstanding writes on any read, assignment or upload failure.
    // Only remove objects whose writes completed successfully.
    auto rollback = folly::makeGuard([&] {
        for (auto& upload : uploads) {
            try {
                if (upload.future.valid()) {
                    upload.written =
                        std::move(upload.future).getTry().hasValue();
                }
                if (upload.written) {
                    manager->Remove(upload.path);
                }
            } catch (const std::exception& e) {
                LOG_WARN(msg_header_ + "failed to roll back {}: {}",
                         upload.path,
                         e.what());
            }
        }
    });
    auto submit = [&](const std::string& path, const auto& message) {
        std::string encoded;
        AssertInfo(message.SerializeToString(&encoded),
                   "Cannot serialize clustering result {}",
                   path);
        const int64_t size = encoded.size();
        uploads.push_back(
            {path,
             folly::via(&pool,
                        [manager, path, data = std::move(encoded)]() mutable {
                            manager->Write(
                                path,
                                reinterpret_cast<uint8_t*>(data.data()),
                                data.size());
                        })
                 .semi()});
        return size;
    };
    ClusteringResultMeta result;
    result.centroid_path =
        GetRemoteCentroidsObjectPrefix() + "/" + std::string(CENTROIDS_NAME);
    {
        auto centroids = cluster_node.GetCentroids();
        if (!centroids.has_value()) {
            ThrowInfo(KnowhereStatusToErrorCode(centroids.error()),
                      "failed to get centroids: {}: {}",
                      KnowhereStatusString(centroids.error()),
                      centroids.what());
        }
        // Knowhere returns an owning copy. Release it after serialization.
        result.centroid_file_size =
            submit(result.centroid_path,
                   CentroidsToPB<T>(
                       static_cast<const T*>(centroids.value()->GetTensor()),
                       num_clusters,
                       dim));
    }

    std::vector<int64_t> totals(num_clusters, 0);
    for (const auto& segment : segments) {
        milvus::proto::clustering::ClusteringCentroidIdMappingStats stats;
        auto* mapping = stats.mutable_centroid_id_mapping();
        mapping->Resize(static_cast<int>(segment.rows), 0);
        if (segment.sample_rows > 0) {
            std::copy_n(sample_mapping.data(),
                        segment.sample_rows,
                        mapping->mutable_data());
            sample_mapping = sample_mapping.subspan(segment.sample_rows);
        }
        auto offset = segment.sample_rows;
        ReadSegment<T>(
            segment,
            dim,
            offset,
            segment.rows - offset,
            [&](const T* vectors, int64_t rows) {
                auto dataset = GenDataset(rows, dim, vectors);
                auto assigned = cluster_node.Assign(*dataset);
                if (!assigned.has_value()) {
                    ThrowInfo(KnowhereStatusToErrorCode(assigned.error()),
                              "failed to kmeans assign: {}: {}",
                              KnowhereStatusString(assigned.error()),
                              assigned.what());
                }
                AssertInfo(assigned.value()->GetRows() == rows,
                           "Analyze assignment size mismatch for segment {}",
                           segment.id);
                const auto* ids =
                    static_cast<const uint32_t*>(assigned.value()->GetTensor());
                std::copy_n(ids, rows, mapping->mutable_data() + offset);
                offset += rows;
            });
        auto* counts = stats.mutable_num_in_centroid();
        counts->Resize(static_cast<int>(num_clusters), 0);
        for (const auto id : *mapping) {
            AssertInfo(id < num_clusters, "Invalid centroid id {}", id);
            ++(*counts)[id];
            ++totals[id];
        }
        auto path = GetRemoteCentroidIdMappingObjectPrefix(segment.id) + "/" +
                    std::string(OFFSET_MAPPING_NAME);
        result.id_mappings[path] = submit(path, stats);
    }
    for (auto& upload : uploads) {
        std::move(upload.future).get();
        upload.written = true;
    }
    if (IsDataSkew<T>(config, dim, totals)) {
        throw SegcoreError(ErrorCode::ClusterSkip,
                           "data skew! skip clustering");
    }
    cluster_result_ = std::move(result);
    is_runned_ = true;
    rollback.dismiss();
}

template <typename T>
void
KmeansClustering::Run(const milvus::proto::clustering::AnalyzeInfo& config) {
    is_runned_ = false;
    auto num_clusters = config.num_clusters();
    AssertInfo(
        num_clusters > 0 && num_clusters <= std::numeric_limits<int>::max(),
        "invalid number of clusters: {}",
        num_clusters);
    auto train_size = config.train_size();
    AssertInfo(train_size > 0, "train size must larger than 0");
    auto dim = config.dim();
    AssertInfo(dim > 0 && dim <= std::numeric_limits<int>::max(),
               "invalid dimension: {}",
               dim);
    auto min_cluster_ratio = config.min_cluster_ratio();
    AssertInfo(min_cluster_ratio > 0 && min_cluster_ratio < 1,
               "min cluster ratio must larger than 0, less than 1");
    auto max_cluster_ratio = config.max_cluster_ratio();
    AssertInfo(max_cluster_ratio > 1, "max cluster ratio must larger than 1");
    auto max_cluster_size = config.max_cluster_size();
    AssertInfo(max_cluster_size > 0, "max cluster size must larger than 0");

    auto cluster_node_obj =
        knowhere::ClusterFactory::Instance().Create<T>(KMEANS_CLUSTER);
    knowhere::Cluster<knowhere::ClusterNode> cluster_node;
    if (cluster_node_obj.has_value()) {
        cluster_node = std::move(cluster_node_obj.value());
    } else {
        auto err = cluster_node_obj.error();
        if (err == knowhere::Status::invalid_cluster_error) {
            throw SegcoreError(ErrorCode::ClusterSkip, cluster_node_obj.what());
        }
        throw SegcoreError(ErrorCode::KnowhereError, cluster_node_obj.what());
    }

    // Protobuf can populate the maps in a different shared library with a
    // different hash seed. Iterate them once and join by ID in a local map.
    std::unordered_map<int64_t, Segment> sources;
    sources.reserve(config.num_rows().size());
    for (const auto& [id, path] : config.manifest_paths()) {
        if (!path.empty()) {
            sources[id].manifest = path;
        }
    }
    for (const auto& [id, logs] : config.insert_files()) {
        auto& segment = sources[id];
        if (segment.manifest.empty()) {
            const auto& paths = logs.insert_files();
            segment.files.assign(paths.begin(), paths.end());
            storage::SortBinlogPaths(segment.files);
        }
    }

    int64_t data_num = 0;
    std::vector<Segment> segments;
    segments.reserve(config.num_rows().size());
    for (const auto& [id, rows] : config.num_rows()) {
        AssertInfo(rows >= 0 && rows <= std::numeric_limits<int>::max(),
                   "invalid row count {} for segment {}",
                   rows,
                   id);
        auto source = sources.find(id);
        AssertInfo(source != sources.end(),
                   "segment id {} has neither insert files nor manifest",
                   id);
        auto& segment = source->second;
        segment.id = id;
        segment.rows = rows;
        data_num += rows;
        segments.emplace_back(std::move(segment));
    }
    const int64_t row_bytes = dim * sizeof(T);
    const auto train_num = std::min(data_num, train_size / row_bytes);
    if (train_num < num_clusters) {
        LOG_WARN(msg_header_ +
                     "kmeans train num: {} less than num_clusters: {}, skip "
                     "clustering",
                 train_num,
                 num_clusters);
        throw SegcoreError(ErrorCode::ClusterSkip,
                           "sample data num less than num clusters");
    }

    const auto train_size_final = train_num * row_bytes;
    const auto read_basis =
        std::max(train_size_final, config.min_task_memory());
    read_batch_bytes_ = std::max<int64_t>(
        1, read_basis / std::max<int64_t>(1, config.read_batch_count()));
    knowhere::TimeRecorder rc(msg_header_ + "kmeans clustering",
                              2 /* log level: info */);
    LOG_INFO(msg_header_ + "pull and sample {}GB data out of {}GB data",
             train_size_final / 1024.0 / 1024.0 / 1024.0,
             data_num / 1024.0 / 1024.0 / 1024.0 * row_bytes);
    auto buf = std::make_unique<uint8_t[]>(train_size_final);
    // Keep both passes in the same order so sampled ids can be consumed
    // sequentially, including a partial final training segment.
    if (train_num < data_num) {
        std::mt19937 rng(static_cast<unsigned int>(std::time(nullptr)));
        std::shuffle(segments.begin(), segments.end(), rng);
    } else {
        std::sort(
            segments.begin(),
            segments.end(),
            [](const Segment& a, const Segment& b) { return a.id < b.id; });
    }
    int64_t sampled = 0;
    for (auto& segment : segments) {
        if (segment.rows == 0) {
            continue;  // Assignment checks empty segments too.
        }
        segment.sample_rows = std::min(segment.rows, train_num - sampled);
        ReadSegment<T>(
            segment,
            dim,
            0,
            segment.sample_rows,
            [&](const T* vectors, int64_t rows) {
                milvus::fastmem::FastMemcpy(
                    buf.get() + sampled * row_bytes, vectors, rows * row_bytes);
                sampled += rows;
            });
        if (sampled == train_num) {
            break;
        }
    }
    rc.RecordSection("sample done");

    auto dataset = GenDataset(train_num, dim, buf.get());

    LOG_INFO(msg_header_ + "train data num: {}, dim: {}, num_clusters: {}",
             train_num,
             dim,
             num_clusters);
    knowhere::Json train_conf;
    train_conf[NUM_CLUSTERS] = num_clusters;
    auto res = cluster_node.Train(*dataset, train_conf);
    if (!res.has_value()) {
        ThrowInfo(KnowhereStatusToErrorCode(res.error()),
                  "failed to kmeans train: {}: {}",
                  KnowhereStatusString(res.error()),
                  res.what());
    }
    AssertInfo(res.value()->GetRows() == train_num,
               "Analyze training mapping size mismatch");
    rc.RecordSection("clustering train done");
    dataset.reset();
    buf.reset();

    AssignAndUpload<T>(cluster_node,
                       config,
                       segments,
                       {static_cast<const uint32_t*>(res.value()->GetTensor()),
                        static_cast<size_t>(train_num)});
    rc.RecordSection("clustering result upload done");
    rc.ElapseFromBegin("clustering done");
}

template void
KmeansClustering::Run<float>(
    const milvus::proto::clustering::AnalyzeInfo& config);

namespace {
constexpr const char* kStorageV2SegmentsParamKey = "__storage_v2_segments";

bool
IsSupportedInitMetricName(const std::string& metric) {
    if (metric.empty()) {
        return false;
    }
    std::string upper = metric;
    for (char& ch : upper) {
        ch = static_cast<char>(std::toupper(static_cast<unsigned char>(ch)));
    }
    return upper == "L2" || upper == "IP" || upper == "COSINE";
}

bool
IsCosineMetricName(const std::string& metric) {
    if (metric.size() != 6) {
        return false;
    }
    std::string upper = metric;
    for (char& ch : upper) {
        ch = static_cast<char>(std::toupper(static_cast<unsigned char>(ch)));
    }
    return upper == "COSINE";
}

std::optional<uint64_t>
ReadCgroupUint64File(const char* path) {
    std::ifstream f(path);
    if (!f.is_open()) {
        return std::nullopt;
    }
    std::string token;
    if (!(f >> token) || token.empty() || token == "max") {
        return std::nullopt;
    }
    size_t pos = 0;
    try {
        const uint64_t v = std::stoull(token, &pos, 10);
        if (pos == token.size()) {
            return v;
        }
    } catch (...) {
    }
    return std::nullopt;
}

uint64_t
QueryHostAvailableMemoryBytes() {
    std::ifstream meminfo("/proc/meminfo");
    const uint64_t host_avail = ParseProcMeminfoAvailableBytes(meminfo);
    return IntersectHostAndCgroupAvailableBytes(
        host_avail,
        ReadCgroupUint64File("/sys/fs/cgroup/memory.max"),
        ReadCgroupUint64File("/sys/fs/cgroup/memory.current"),
        ReadCgroupUint64File("/sys/fs/cgroup/memory/memory.limit_in_bytes"),
        ReadCgroupUint64File("/sys/fs/cgroup/memory/memory.usage_in_bytes"));
}
}  // namespace

uint64_t
ParseProcMeminfoAvailableBytes(std::istream& meminfo) {
    std::string line;
    while (std::getline(meminfo, line)) {
        std::istringstream iss(line);
        std::string key;
        uint64_t kb = 0;
        if ((iss >> key >> kb) && key == "MemAvailable:") {
            return kb <= (std::numeric_limits<uint64_t>::max() / 1024ULL)
                       ? (kb * 1024ULL)
                       : std::numeric_limits<uint64_t>::max();
        }
    }
    return 0;
}

uint64_t
IntersectHostAndCgroupAvailableBytes(uint64_t host_avail_bytes,
                                     std::optional<uint64_t> cgroup_v2_max,
                                     std::optional<uint64_t> cgroup_v2_current,
                                     std::optional<uint64_t> cgroup_v1_limit,
                                     std::optional<uint64_t> cgroup_v1_usage) {
    constexpr uint64_t kCgroupUnlimitedThreshold = 1ULL << 62;
    uint64_t avail = host_avail_bytes;
    const auto apply_cgroup = [&](std::optional<uint64_t> limit,
                                  std::optional<uint64_t> usage) {
        if (!limit.has_value() || *limit == 0 ||
            *limit >= kCgroupUnlimitedThreshold) {
            return;
        }
        const uint64_t used = usage.value_or(0ULL);
        const uint64_t cg_avail = (used < *limit) ? (*limit - used) : 1ULL;
        avail = (avail > 0) ? std::min(avail, cg_avail) : cg_avail;
    };
    apply_cgroup(cgroup_v2_max, cgroup_v2_current);
    apply_cgroup(cgroup_v1_limit, cgroup_v1_usage);
    return avail;
}

uint64_t
ComputeAnalyzeMemoryWatermarkBytes(uint64_t avail_bytes) {
    if (avail_bytes == 0) {
        return 0;
    }
    // 60% of DataNode available memory (host MemAvailable intersected with cgroup limit)
    // without uint64_t multiplication overflow.
    return std::max<uint64_t>(
        1ULL,
        (avail_bytes / 5ULL) * 3ULL + ((avail_bytes % 5ULL) * 3ULL) / 5ULL);
}

AnalyzeMemoryBudgetPlan
ComputeAnalyzeMemoryBudget(uint64_t mem_budget_bytes,
                           int64_t dim,
                           size_t elem_bytes,
                           int64_t requested_clusters,
                           int64_t desired_samples) {
    requested_clusters = std::max<int64_t>(1, requested_clusters);
    desired_samples = std::max<int64_t>(1, desired_samples);
    if (mem_budget_bytes == 0 || dim <= 0) {
        return {0, requested_clusters, desired_samples};
    }
    const uint64_t usable_budget_bytes = mem_budget_bytes;
    // Knowhere FaissKmeansClusterNode::Train simultaneously holds up to 3 FP32 centroid
    // buffers (`clustering.centroids`, `assign_index`, `best_centroids`).
    const uint64_t per_centroid_bytes =
        3ULL * static_cast<uint64_t>(dim) * sizeof(float);
    int64_t capped_clusters = requested_clusters;
    if (per_centroid_bytes > 0) {
        const uint64_t max_k_u64 = std::max<uint64_t>(
            1ULL, (usable_budget_bytes / 2ULL) / per_centroid_bytes);
        const int64_t k_cap =
            max_k_u64 >
                    static_cast<uint64_t>(std::numeric_limits<int64_t>::max())
                ? std::numeric_limits<int64_t>::max()
                : static_cast<int64_t>(max_k_u64);
        capped_clusters =
            std::max<int64_t>(1, std::min<int64_t>(requested_clusters, k_cap));
    }
    const uint64_t k_u64 = static_cast<uint64_t>(capped_clusters);
    const uint64_t centroid_workspace_bytes =
        (per_centroid_bytes > 0 &&
         k_u64 > std::numeric_limits<uint64_t>::max() / per_centroid_bytes)
            ? std::numeric_limits<uint64_t>::max()
            : (k_u64 * per_centroid_bytes);
    const uint64_t sample_budget_bytes =
        (usable_budget_bytes > centroid_workspace_bytes)
            ? (usable_budget_bytes - centroid_workspace_bytes)
            : 1ULL;
    const uint64_t live_row_bytes =
        static_cast<uint64_t>(dim) *
            (static_cast<uint64_t>(elem_bytes) + sizeof(float)) +
        2ULL * sizeof(uint32_t);
    const uint64_t mem_cap_u64 = std::max<uint64_t>(
        1ULL, sample_budget_bytes / std::max<uint64_t>(1ULL, live_row_bytes));
    const int64_t mem_cap_rows =
        mem_cap_u64 > static_cast<uint64_t>(std::numeric_limits<int64_t>::max())
            ? std::numeric_limits<int64_t>::max()
            : static_cast<int64_t>(mem_cap_u64);
    const int64_t capped_samples =
        std::max<int64_t>(1, std::min<int64_t>(desired_samples, mem_cap_rows));
    return {usable_budget_bytes, capped_clusters, capped_samples};
}

void
KmeansClustering::CheckInitCanceled(
    const folly::CancellationToken& canceled) const {
    if (canceled.isCancellationRequested()) {
        ThrowInfo(FollyCancel, "Analyze canceled");
    }
}

void
KmeansClustering::PrepareInitInputs(
    const milvus::proto::clustering::AnalyzeInfo& info,
    const folly::CancellationToken& canceled) {
    init_inputs_.clear();
    int64_t total_rows = 0;
    for (const auto& [id, rows] : info.num_rows()) {
        CheckInitCanceled(canceled);
        if (id <= 0 || rows < 0 || rows > INT64_MAX - total_rows) {
            ThrowInfo(DataFormatBroken, "invalid Analyze segment row count");
        }
        if (!init_inputs_.emplace(id, InitSegmentInput{rows}).second) {
            ThrowInfo(DataFormatBroken,
                      "duplicate Analyze segment row count for {}",
                      id);
        }
        total_rows += rows;
    }
    auto claim = [&](int64_t id,
                     InitSegmentInput::Source source) -> InitSegmentInput& {
        CheckInitCanceled(canceled);
        const auto found = init_inputs_.find(id);
        if (found == init_inputs_.end() ||
            found->second.source != InitSegmentInput::Source::Missing) {
            ThrowInfo(DataFormatBroken,
                      "orphan or duplicate Analyze source for segment {}",
                      id);
        }
        found->second.source = source;
        return found->second;
    };
    std::unordered_set<int64_t> packed_segment_ids;
    auto packed_it = info.cluster_params().find(kStorageV2SegmentsParamKey);
    if (packed_it != info.cluster_params().end() &&
        !packed_it->second.empty()) {
        std::stringstream ss(packed_it->second);
        std::string tok;
        while (std::getline(ss, tok, ',')) {
            if (tok.empty()) {
                continue;
            }
            size_t pos = 0;
            int64_t seg_id = 0;
            try {
                seg_id = std::stoll(tok, &pos, 10);
            } catch (...) {
                ThrowInfo(DataFormatBroken,
                          "invalid packed segment id list in AnalyzeInfo");
            }
            if (pos != tok.size() || seg_id <= 0) {
                ThrowInfo(DataFormatBroken,
                          "invalid packed segment id '{}' in AnalyzeInfo",
                          tok);
            }
            packed_segment_ids.insert(seg_id);
        }
    }
    for (const auto& [id, files] : info.insert_files()) {
        const auto src = packed_segment_ids.count(id) > 0
                             ? InitSegmentInput::Source::Packed
                             : InitSegmentInput::Source::Binlog;
        auto& input = claim(id, src);
        input.paths.assign(files.insert_files().begin(),
                           files.insert_files().end());
    }
    for (const auto& [id, path] : info.manifest_paths()) {
        auto& input = claim(id, InitSegmentInput::Source::Manifest);
        input.manifest = path;
    }
    const bool allow_nullable = info.field_schema().nullable();
    for (auto& [id, input] : init_inputs_) {
        if (input.source == InitSegmentInput::Source::Manifest) {
            if (input.manifest.empty()) {
                ThrowInfo(DataFormatBroken,
                          "missing Analyze manifest for segment {}",
                          id);
            }
            continue;
        }
        if (input.source == InitSegmentInput::Source::Missing ||
            (input.rows > 0 && input.paths.empty())) {
            if (allow_nullable) {
                // Historical segment written before AddCollectionField added a
                // nullable vector clustering key: all rows are logically NULL.
                input.source = InitSegmentInput::Source::NullOnly;
                input.paths.clear();
                continue;
            }
            ThrowInfo(
                DataFormatBroken, "missing Analyze source for segment {}", id);
        }
    }
    if (init_inputs_.empty()) {
        ThrowInfo(DataFormatBroken, "Analyze has no input segments");
    }
}

void
KmeansClustering::VisitInitSegment(
    const milvus::proto::clustering::AnalyzeInfo& info,
    int64_t segment_id,
    const folly::CancellationToken& canceled,
    const std::function<void(const FieldDataPtr&)>& consume) {
    CheckInitCanceled(canceled);
    int64_t seen = 0;
    const auto& input = init_inputs_.at(segment_id);
    const auto expected = input.rows;
    const bool allow_nullable = info.field_schema().nullable();
    auto visitor = [&](FieldDataPtr data) {
        CheckInitCanceled(canceled);
        if (!data || (!allow_nullable && data->IsNullable()) ||
            data->get_data_type() !=
                static_cast<DataType>(info.field_schema().data_type()) ||
            data->get_dim() != info.dim() ||
            data->get_num_rows() > expected - seen) {
            ThrowInfo(DataFormatBroken, "invalid Analyze source row batch");
        }
        seen += data->get_num_rows();
        consume(data);
    };
    AssertInfo(input.source == InitSegmentInput::Source::Binlog,
               "VisitInitSegment expects raw binlog source");
    auto paths = input.paths;
    storage::SortByPath(paths);
    for (const auto& path : paths) {
        CheckInitCanceled(canceled);
        Config read;
        read[INSERT_FILES_KEY] = std::vector<std::string>{path};
        auto data = file_manager_->CacheRawDataToMemory(read);
        for (auto& field : data) {
            visitor(std::move(field));
        }
    }
    if (seen != expected) {
        ThrowInfo(DataFormatBroken,
                  "Analyze segment {} has {} rows, expected {}",
                  segment_id,
                  seen,
                  expected);
    }
}

void
KmeansClustering::RunClusterStatsInit(
    const milvus::proto::clustering::AnalyzeInfo& info,
    folly::CancellationToken canceled) {
    init_num_centroids_ = 0;
    init_dim_ = 0;
    init_centroids_fp32_.clear();
    init_group_offsets_.clear();
    CheckInitCanceled(canceled);
    if (info.dim() <= 0 || info.dim() > INT32_MAX || info.num_clusters() <= 0 ||
        info.num_clusters() > INT32_MAX || info.cluster_type().empty() ||
        info.max_normal_groups() <= 0) {
        ThrowInfo(DataFormatBroken, "invalid Analyze shape or cluster backend");
    }
    if (!IsSupportedInitMetricName(info.metric_type())) {
        ThrowInfo(Unsupported,
                  "invalid or missing Analyze metric_type '{}'",
                  info.metric_type());
    }
    const auto dtype = static_cast<DataType>(info.field_schema().data_type());
    if (dtype != DataType::VECTOR_FLOAT && dtype != DataType::VECTOR_FLOAT16 &&
        dtype != DataType::VECTOR_BFLOAT16) {
        ThrowInfo(Unsupported, "unsupported Analyze vector type");
    }
    PrepareInitInputs(info, canceled);
    switch (dtype) {
        case DataType::VECTOR_FLOAT:
            RunClusterStatsInitTyped<float>(info, canceled);
            break;
        case DataType::VECTOR_FLOAT16:
            RunClusterStatsInitTyped<knowhere::fp16>(info, canceled);
            break;
        case DataType::VECTOR_BFLOAT16:
            RunClusterStatsInitTyped<knowhere::bf16>(info, canceled);
            break;
        default:
            ThrowInfo(Unsupported, "unsupported Analyze vector type");
    }
}

template <typename T>
void
KmeansClustering::RunClusterStatsInitTyped(
    const milvus::proto::clustering::AnalyzeInfo& info,
    const folly::CancellationToken& canceled) {
    const auto dim = info.dim();
    init_dim_ = dim;
    constexpr int64_t batch_rows = kAnalyzeBatchRows;
    auto created =
        knowhere::ClusterFactory::Instance().Create<T>(info.cluster_type());
    if (!created.has_value()) {
        const auto code =
            created.error() == knowhere::Status::invalid_cluster_error
                ? Unsupported
                : KnowhereStatusToErrorCode(created.error());
        ThrowInfo(code, "cannot create Analyze cluster: {}", created.what());
    }
    auto node = std::move(created.value());
    knowhere::Json params;
    for (const auto& [key, value] : info.cluster_params()) {
        if (key == kStorageV2SegmentsParamKey) {
            continue;
        }
        params[key] = value;
    }

    int64_t rows = 0;
    for (const auto& [id, input] : init_inputs_) {
        rows += input.rows;
    }
    if (rows == 0) {
        return;
    }
    const int64_t requested_clusters =
        std::min<int64_t>(info.num_clusters(), rows);
    constexpr int64_t kDefaultClusterTrainSizeLimitBytes =
        4096LL * 1024LL * 1024LL;
    const int64_t train_limit_bytes = info.train_size() > 0
                                          ? info.train_size()
                                          : kDefaultClusterTrainSizeLimitBytes;
    const int64_t raw_row_bytes = static_cast<int64_t>(
        std::max<uint64_t>(1ULL, static_cast<uint64_t>(dim) * sizeof(T)));
    const double base_sample_ratio =
        (info.train_sample_ratio() > 0.0 && info.train_sample_ratio() <= 1.0)
            ? info.train_sample_ratio()
            : 0.10;
    const int64_t samples = TrainingSampleRows(
        rows, base_sample_ratio, train_limit_bytes, raw_row_bytes);
    const double sample_ratio =
        static_cast<double>(samples) / static_cast<double>(rows);
    const int64_t effective_requested_clusters = requested_clusters;

    if (static_cast<uint64_t>(samples) >
        std::vector<T>().max_size() / static_cast<uint64_t>(dim)) {
        ThrowInfo(DataFormatBroken,
                  "Analyze sample shape exceeds addressable vector size");
    }

    // Fail-fast with MemAllocateFailed when host/cgroup available memory cannot hold
    // the sampled training working set (never silently down-sample by node memory).
    const uint64_t sample_buf_bytes =
        static_cast<uint64_t>(samples) * static_cast<uint64_t>(dim) * sizeof(T);
    const uint64_t fp32_conv_bytes =
        sizeof(T) < sizeof(float) ? (static_cast<uint64_t>(samples) *
                                     static_cast<uint64_t>(dim) * sizeof(float))
                                  : 0ULL;
    const uint64_t k_upper =
        static_cast<uint64_t>(std::min<int64_t>(requested_clusters, samples));
    const uint64_t centroid_buf_bytes =
        3ULL * k_upper * static_cast<uint64_t>(dim) * sizeof(float);
    const uint64_t required_live_bytes =
        sample_buf_bytes + fp32_conv_bytes + centroid_buf_bytes;
    const uint64_t avail_bytes = QueryHostAvailableMemoryBytes();
    if (avail_bytes > 0 && required_live_bytes > avail_bytes) {
        ThrowInfo(MemAllocateFailed,
                  "insufficient memory for Analyze training: required {} bytes "
                  "(samples={}, dim={}, clusters={}), available {} bytes",
                  required_live_bytes,
                  samples,
                  dim,
                  k_upper,
                  avail_bytes);
    }

    std::vector<T> training;
    try {
        training.resize(static_cast<size_t>(samples * dim));
    } catch (const std::bad_alloc&) {
        ThrowInfo(MemAllocateFailed,
                  "failed to allocate Analyze sample buffer of {} bytes",
                  sample_buf_bytes);
    }
    std::mt19937_64 rng(0);
    auto seed = params.find("random_state");
    if (seed != params.end()) {
        try {
            rng.seed(std::stoull(seed->get<std::string>()));
        } catch (const std::exception&) {
            ThrowInfo(DataFormatBroken, "invalid frozen Analyze random seed");
        }
    }
    std::vector<TrainingSegment> segments;
    segments.reserve(init_inputs_.size());
    for (const auto& [id, input] : init_inputs_) {
        segments.push_back(
            TrainingSegment{id,
                            input.rows,
                            input.source == InitSegmentInput::Source::Packed
                                ? input.paths
                                : std::vector<std::string>{},
                            input.manifest});
    }

    const auto dtype = static_cast<DataType>(info.field_schema().data_type());
    const int64_t row_bytes = GetDataTypeSize(dtype, static_cast<int>(dim));
    const auto io = ReadTrainingBlocks(
        file_manager_context_,
        info.field_schema().fieldid(),
        dtype,
        static_cast<int>(dim),
        info.field_schema().nullable(),
        segments,
        samples,
        rng,
        reinterpret_cast<uint8_t*>(training.data()),
        [&] { CheckInitCanceled(canceled); },
        [&](int64_t id, const TrainingBatchVisitor& consume) {
            const auto& in = init_inputs_.at(id);
            if (in.source == InitSegmentInput::Source::NullOnly) {
                consume(in.rows,
                        [](int64_t) -> const uint8_t* { return nullptr; });
                return;
            }
            VisitInitSegment(info, id, canceled, [&](const FieldDataPtr& data) {
                const int64_t logical_n = data->get_num_rows();
                const auto* raw = static_cast<const uint8_t*>(data->Data());
                if (!data->IsNullable()) {
                    consume(logical_n, [&](int64_t r) -> const uint8_t* {
                        return raw + r * row_bytes;
                    });
                    return;
                }
                std::vector<int64_t> logical_to_phys(logical_n, -1);
                int64_t phys_cursor = 0;
                for (int64_t r = 0; r < logical_n; ++r) {
                    if (data->is_valid(r)) {
                        logical_to_phys[r] = phys_cursor++;
                    }
                }
                consume(logical_n, [&](int64_t r) -> const uint8_t* {
                    const int64_t p = logical_to_phys[r];
                    return p < 0 ? nullptr : (raw + p * row_bytes);
                });
            });
        });

    // Enforce std::isfinite across ALL metrics (L2 / IP / COSINE) and skip COSINE exact-zero vectors.
    const bool is_cosine = IsCosineMetricName(info.metric_type());
    int64_t valid_samples = io.valid_rows_sampled;
    int64_t write_idx = 0;
    for (int64_t r = 0; r < valid_samples; ++r) {
        const T* vec = training.data() + r * dim;
        float max_abs = 0.0f;
        for (int64_t d = 0; d < dim; ++d) {
            const float fv = static_cast<float>(vec[d]);
            if (!std::isfinite(fv)) {
                ThrowInfo(DataFormatBroken,
                          "nonfinite vector coordinate in Analyze sample");
            }
            const float av = std::fabs(fv);
            if (av > max_abs) {
                max_abs = av;
            }
        }
        if (is_cosine && max_abs == 0.0f) {
            continue;
        }
        T* dst = training.data() + write_idx * dim;
        if (is_cosine && max_abs < 1e-12f) {
            // Rescale tiny/subnormal nonzero vectors via max_abs in double precision
            // so single-precision FP32 squaring inside FAISS never underflows ||v||_2 to 0.
            double scaled_sq = 0.0;
            const double inv_max = 1.0 / static_cast<double>(max_abs);
            for (int64_t d = 0; d < dim; ++d) {
                const double sv =
                    static_cast<double>(static_cast<float>(vec[d])) * inv_max;
                scaled_sq += sv * sv;
            }
            const double scale_to_unit = inv_max / std::sqrt(scaled_sq);
            for (int64_t d = 0; d < dim; ++d) {
                const float unit_v = static_cast<float>(
                    static_cast<double>(static_cast<float>(vec[d])) *
                    scale_to_unit);
                dst[d] = static_cast<T>(unit_v);
            }
        } else if (write_idx != r) {
            std::copy_n(vec, dim, dst);
        }
        ++write_idx;
    }
    valid_samples = write_idx;

    LOG_INFO(
        "Analyze {} training: {} input rows, {} sampled ({} valid geometric "
        "vectors, ratio={}); "
        "read {} of {} blocks ({} physical rows)",
        info.buildid(),
        rows,
        samples,
        valid_samples,
        sample_ratio,
        io.blocks_read,
        io.blocks,
        io.rows_read);

    if (valid_samples == 0) {
        return;
    }

    const int64_t k_eff =
        std::min<int64_t>(effective_requested_clusters, valid_samples);
    params["metric_type"] = info.metric_type();
    params["dim"] = dim;
    params["num_clusters"] = k_eff;

    auto dataset = knowhere::GenDataSet(valid_samples, dim, training.data());
    CheckInitCanceled(canceled);
    auto trained = node.Train(*dataset, params);
    CheckInitCanceled(canceled);
    if (!trained.has_value()) {
        ThrowInfo(KnowhereStatusToErrorCode(trained.error()),
                  "Analyze training failed: {}",
                  trained.what());
    }
    auto result = node.GetCentroids();
    if (!result.has_value()) {
        ThrowInfo(KnowhereStatusToErrorCode(result.error()),
                  "Analyze keys unavailable: {}",
                  result.what());
    }
    auto keys = std::move(result.value());
    if (!(keys && keys->GetRows() == k_eff && keys->GetDim() == dim &&
          keys->GetTensor())) {
        ThrowInfo(DataFormatBroken, "invalid Analyze trained key shape");
    }
    std::vector<int64_t> counts(static_cast<size_t>(k_eff), 0);
    const auto& trained_ds = trained.value();
    if (trained_ds && trained_ds->GetRows() == valid_samples &&
        trained_ds->GetTensor() != nullptr) {
        const auto* train_ids =
            static_cast<const uint32_t*>(trained_ds->GetTensor());
        for (int64_t r = 0; r < valid_samples; ++r) {
            const uint32_t key = train_ids[r];
            if (static_cast<int64_t>(key) >= k_eff) {
                ThrowInfo(DataFormatBroken,
                          "Analyze training assignment key out of range");
            }
            ++counts[static_cast<size_t>(key)];
        }
    } else {
        for (int64_t cursor = 0; cursor < valid_samples; cursor += batch_rows) {
            CheckInitCanceled(canceled);
            const int64_t n = std::min(batch_rows, valid_samples - cursor);
            auto assign_ds =
                knowhere::GenDataSet(n, dim, training.data() + cursor * dim);
            auto assigned = node.Assign(*assign_ds, params);
            if (!assigned.has_value()) {
                ThrowInfo(KnowhereStatusToErrorCode(assigned.error()),
                          "Analyze sample assignment failed: {}",
                          assigned.what());
            }
            const auto& res = assigned.value();
            if (!(res && res->GetRows() == n && res->GetTensor() != nullptr)) {
                ThrowInfo(DataFormatBroken, "invalid Analyze assignment shape");
            }
            const auto* assign_ids =
                static_cast<const uint32_t*>(res->GetTensor());
            for (int64_t r = 0; r < n; ++r) {
                const uint32_t key = assign_ids[r];
                if (static_cast<int64_t>(key) >= k_eff) {
                    ThrowInfo(DataFormatBroken,
                              "Analyze assignment key out of range");
                }
                ++counts[static_cast<size_t>(key)];
            }
        }
    }
    trained.value().reset();

    // Release sample buffer before BuildCompactionPlan.
    std::vector<T>().swap(training);

    const double scale =
        (samples > 0 && rows > samples)
            ? static_cast<double>(rows) / static_cast<double>(samples)
            : 1.0;
    std::vector<uint64_t> plan_counts(static_cast<size_t>(k_eff), 0ULL);
    uint64_t total_scaled = 0;
    int64_t non_empty_clusters = 0;
    for (int64_t k = 0; k < k_eff; ++k) {
        uint64_t c = 0ULL;
        if (counts[static_cast<size_t>(k)] > 0) {
            ++non_empty_clusters;
            c = static_cast<uint64_t>(std::max<int64_t>(
                1,
                static_cast<int64_t>(
                    std::llround(counts[static_cast<size_t>(k)] * scale))));
        }
        plan_counts[static_cast<size_t>(k)] = c;
        total_scaled += c;
    }
    AssertInfo(non_empty_clusters > 0,
               "Analyze produced zero non-empty clusters");

    const uint64_t normal_cap =
        static_cast<uint64_t>(std::max<int32_t>(1, info.max_normal_groups()));
    const uint64_t base_max_rows =
        static_cast<uint64_t>(std::max<int64_t>(1, info.compaction_max_rows()));
    const uint64_t ceil_per_group =
        (total_scaled + normal_cap - 1ULL) / normal_cap;
    const uint64_t effective_max_rows = std::max<uint64_t>(
        1ULL,
        std::min<uint64_t>(static_cast<uint64_t>(INT32_MAX),
                           std::max(base_max_rows, ceil_per_group)));

    knowhere::Json plan_params = params;
    plan_params.erase("max_groups");
    plan_params["dim"] = dim;
    plan_params["num_clusters"] = plan_counts.size();
    plan_params["compaction_max_rows"] = effective_max_rows;

    CheckInitCanceled(canceled);
    auto planned = node.BuildCompactionPlan(plan_counts, plan_params);
    if (!planned.has_value()) {
        ThrowInfo(KnowhereStatusToErrorCode(planned.error()),
                  "Analyze BuildCompactionPlan failed: {}",
                  planned.what());
    }

    struct GroupBucket {
        uint64_t rows = 0;
        uint32_t min_cid = UINT32_MAX;
        std::vector<uint32_t> centroids;
    };
    std::vector<GroupBucket> buckets;
    buckets.reserve(planned.value().centroid_groups.size());
    std::vector<bool> seen_centroid(static_cast<size_t>(k_eff), false);
    for (const auto& g : planned.value().centroid_groups) {
        AssertInfo(!g.centroids.empty(),
                   "empty group returned by BuildCompactionPlan");
        GroupBucket b;
        b.centroids.reserve(g.centroids.size());
        for (uint32_t cid : g.centroids) {
            AssertInfo(
                cid < static_cast<uint32_t>(k_eff) && !seen_centroid[cid],
                "invalid or duplicate centroid in BuildCompactionPlan");
            seen_centroid[cid] = true;
            if (counts[cid] > 0) {
                b.centroids.push_back(cid);
                b.rows += plan_counts[cid];
                b.min_cid = std::min(b.min_cid, cid);
            }
        }
        if (!b.centroids.empty()) {
            buckets.push_back(std::move(b));
        }
    }
    for (int64_t k = 0; k < k_eff; ++k) {
        if (counts[static_cast<size_t>(k)] > 0) {
            AssertInfo(seen_centroid[static_cast<size_t>(k)],
                       "BuildCompactionPlan omitted non-empty centroid {}",
                       k);
        }
    }
    AssertInfo(!buckets.empty(),
               "BuildCompactionPlan returned zero non-empty groups");

    // Deterministically merge smallest-row groups if indivisible oversized buckets pushed count > normal_cap.
    while (buckets.size() > normal_cap && buckets.size() >= 2) {
        auto cmp = [](const GroupBucket& a, const GroupBucket& b) {
            if (a.rows != b.rows) {
                return a.rows < b.rows;
            }
            return a.min_cid < b.min_cid;
        };
        std::sort(buckets.begin(), buckets.end(), cmp);
        buckets[0].rows += buckets[1].rows;
        buckets[0].min_cid = std::min(buckets[0].min_cid, buckets[1].min_cid);
        buckets[0].centroids.insert(buckets[0].centroids.end(),
                                    buckets[1].centroids.begin(),
                                    buckets[1].centroids.end());
        buckets.erase(buckets.begin() + 1);
    }
    std::sort(buckets.begin(),
              buckets.end(),
              [](const GroupBucket& a, const GroupBucket& b) {
                  return a.min_cid < b.min_cid;
              });

    // Compact surviving non-empty clusters to dense [0, surviving_k).
    std::vector<int64_t> surviving_cids;
    surviving_cids.reserve(static_cast<size_t>(non_empty_clusters));
    std::vector<int32_t> old_to_new(static_cast<size_t>(k_eff), -1);
    for (int64_t k = 0; k < k_eff; ++k) {
        if (counts[static_cast<size_t>(k)] > 0) {
            old_to_new[static_cast<size_t>(k)] =
                static_cast<int32_t>(surviving_cids.size());
            surviving_cids.push_back(k);
        }
    }
    const int64_t surviving_k = static_cast<int64_t>(surviving_cids.size());

    init_group_offsets_.assign(static_cast<size_t>(surviving_k), -1);
    for (size_t gi = 0; gi < buckets.size(); ++gi) {
        for (uint32_t old_cid : buckets[gi].centroids) {
            const int32_t new_cid = old_to_new[old_cid];
            AssertInfo(
                new_cid >= 0 && static_cast<int64_t>(new_cid) < surviving_k,
                "unmapped surviving centroid {}",
                old_cid);
            init_group_offsets_[static_cast<size_t>(new_cid)] =
                static_cast<int32_t>(gi);
        }
    }
    for (int64_t nk = 0; nk < surviving_k; ++nk) {
        AssertInfo(init_group_offsets_[static_cast<size_t>(nk)] >= 0,
                   "surviving centroid {} missing group offset",
                   nk);
    }

    const auto* raw_keys = static_cast<const T*>(keys->GetTensor());
    init_centroids_fp32_.resize(static_cast<size_t>(surviving_k * dim));
    for (int64_t nk = 0; nk < surviving_k; ++nk) {
        const int64_t old_k = surviving_cids[static_cast<size_t>(nk)];
        for (int64_t d = 0; d < dim; ++d) {
            const float fv = static_cast<float>(raw_keys[old_k * dim + d]);
            if (!std::isfinite(fv)) {
                ThrowInfo(DataFormatBroken,
                          "nonfinite trained centroid coordinate");
            }
            init_centroids_fp32_[static_cast<size_t>(nk * dim + d)] = fv;
        }
    }
    init_num_centroids_ = surviving_k;
}

}  // namespace milvus::clustering
