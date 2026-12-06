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

// Copyright (C) 2019-2026 Zilliz. All rights reserved.

#include "clustering/ClusterAnalyze.h"

#include <algorithm>
#include <cmath>
#include <limits>
#include <map>
#include <random>
#include <vector>

#include "clustering/CentroidDataset.h"
#include "clustering/TrainingSample.h"
#include "log/Log.h"
#include "common/Consts.h"
#include "common/Utils.h"
#include "knowhere/cluster/cluster_factory.h"
#include "storage/Util.h"

namespace milvus::clustering {
namespace {
using proto::clustering::AnalyzeInfo;
}  // namespace

ClusterAnalyze::ClusterAnalyze(const storage::FileManagerContext& context,
                               folly::CancellationToken canceled)
    : context_(context), files_(context), canceled_(canceled) {
}

void
ClusterAnalyze::CheckCanceled() const {
    if (canceled_.isCancellationRequested()) {
        ThrowInfo(FollyCancel, "Analyze canceled");
    }
}

std::string
ClusterAnalyze::Prefix(const AnalyzeInfo& info) const {
    // ChunkManager owns complete keys. In particular, local storage uses its
    // absolute root, never the remote minio root supplied to another backend.
    auto root = context_.chunkManagerPtr->GetRootPath();
    if (!root.empty() && root.back() != '/') {
        root += '/';
    }
    return root + ANALYZE_ROOT_PATH + "/" + std::to_string(info.buildid()) +
           "/" + std::to_string(info.version()) + "/" +
           std::to_string(info.collectionid()) + "/" +
           std::to_string(info.partitionid()) + "/" +
           std::to_string(info.field_schema().fieldid());
}

void
ClusterAnalyze::PrepareInputs(const AnalyzeInfo& info) {
    inputs_.clear();
    // The runtime parser and inline Protobuf Map lookup can live in different
    // DSOs with different Abseil hash seeds. Iterate the wire maps once and
    // use a native inventory for every subsequent lookup, including reads.
    int64_t total_rows = 0;
    for (const auto& [id, rows] : info.num_rows()) {
        CheckCanceled();
        if (id <= 0 || rows < 0 || rows > INT64_MAX - total_rows) {
            ThrowInfo(DataFormatBroken, "invalid Analyze segment row count");
        }
        if (!inputs_.emplace(id, SegmentInput{rows}).second) {
            ThrowInfo(DataFormatBroken,
                      "duplicate Analyze segment row count for {}",
                      id);
        }
        total_rows += rows;
    }
    auto claim = [&](int64_t id, SegmentInput::Source source) -> SegmentInput& {
        CheckCanceled();
        const auto found = inputs_.find(id);
        if (found == inputs_.end() ||
            found->second.source != SegmentInput::Source::Missing) {
            ThrowInfo(DataFormatBroken,
                      "orphan or duplicate Analyze source for segment {}",
                      id);
        }
        found->second.source = source;
        return found->second;
    };
    for (const auto& [id, files] : info.insert_files()) {
        auto& input = claim(id, SegmentInput::Source::Binlog);
        input.paths.assign(files.insert_files().begin(),
                           files.insert_files().end());
    }
    for (const auto& [id, files] : info.packed_insert_files()) {
        auto& input = claim(id, SegmentInput::Source::Packed);
        input.paths.assign(files.insert_files().begin(),
                           files.insert_files().end());
    }
    for (const auto& [id, path] : info.manifest_paths()) {
        auto& input = claim(id, SegmentInput::Source::Manifest);
        input.manifest = path;
    }
    for (const auto& [id, input] : inputs_) {
        if (input.source == SegmentInput::Source::Missing ||
            (input.source == SegmentInput::Source::Manifest
                 ? input.manifest.empty()
                 : input.rows > 0 && input.paths.empty())) {
            ThrowInfo(
                DataFormatBroken, "missing Analyze source for segment {}", id);
        }
    }
    if (inputs_.empty()) {
        ThrowInfo(DataFormatBroken, "Analyze has no input segments");
    }
}

void
ClusterAnalyze::VisitSample(
    const AnalyzeInfo& info,
    int64_t count,
    uint64_t seed,
    const std::function<void(int64_t, const uint8_t*, int64_t)>& visit) {
    if (info.field_schema().nullable()) {
        ThrowInfo(DataFormatBroken,
                  "nullable fields do not support vector cluster index");
    }
    const auto dtype = static_cast<DataType>(info.field_schema().data_type());
    if (dtype != DataType::VECTOR_FLOAT && dtype != DataType::VECTOR_FLOAT16 &&
        dtype != DataType::VECTOR_BFLOAT16) {
        ThrowInfo(Unsupported, "unsupported Analyze vector type");
    }
    PrepareInputs(info);
    if (inputs_.size() != 1 || count < 1 ||
        count > inputs_.begin()->second.rows || info.dim() <= 0 ||
        info.dim() > INT32_MAX)
        ThrowInfo(DataFormatBroken, "invalid group score sampling input");
    const auto& [id, input] = *inputs_.begin();
    TrainingSegment seg{id, input.rows, {}, input.manifest};
    if (input.source == SegmentInput::Source::Packed) {
        seg.packed_files = input.paths;
        storage::SortBinlogPaths(seg.packed_files);
    }
    std::mt19937_64 rng(seed);
    ReadTrainingBlocks(
        context_,
        info.field_schema().fieldid(),
        static_cast<DataType>(info.field_schema().data_type()),
        static_cast<int>(info.dim()),
        {seg},
        count,
        rng,
        nullptr,
        [&] { CheckCanceled(); },
        [&](int64_t segment, const TrainingBatchVisitor& consume) {
            VisitSegment(info, segment, [&](const FieldDataPtr& data) {
                consume(static_cast<const uint8_t*>(data->Data()),
                        data->Length());
            });
        },
        visit);
}

void
ClusterAnalyze::VisitSegment(
    const AnalyzeInfo& info,
    int64_t segment_id,
    const std::function<void(const FieldDataPtr&)>& consume) {
    CheckCanceled();
    int64_t seen = 0;
    const auto& input = inputs_.at(segment_id);
    const auto expected = input.rows;
    auto visitor = [&](FieldDataPtr data) {
        CheckCanceled();
        if (!data || data->IsNullable() ||
            data->get_data_type() !=
                static_cast<DataType>(info.field_schema().data_type()) ||
            data->get_dim() != info.dim() ||
            data->Length() > static_cast<uint64_t>(expected - seen)) {
            ThrowInfo(DataFormatBroken, "invalid Analyze source row batch");
        }
        seen += data->Length();
        consume(data);
    };
    if (input.source == SegmentInput::Source::Manifest) {
        AssertInfo(context_.loon_ffi_properties,
                   "missing Analyze manifest reader properties");
        storage::IterateFieldDataFromManifest(
            input.manifest,
            context_.loon_ffi_properties,
            context_.fieldDataMeta,
            static_cast<DataType>(info.field_schema().data_type()),
            info.dim(),
            static_cast<DataType>(info.field_schema().element_type()),
            std::nullopt,
            visitor);
    } else if (input.source == SegmentInput::Source::Packed) {
        const auto& declared = input.paths;
        if (expected == 0 && declared.empty()) {
            return;
        }
        const auto dtype =
            static_cast<DataType>(info.field_schema().data_type());
        const auto outcome = storage::detail::VisitFieldDataFromStorageV2Paged(
            {std::vector<std::string>(declared.begin(), declared.end())},
            info.field_schema().fieldid(),
            dtype,
            static_cast<DataType>(info.field_schema().element_type()),
            info.dim(),
            context_.fs,
            [&](FieldDataPtr data) {
                visitor(std::move(data));
                return storage::VisitControl::Continue;
            },
            /*max_rows=*/0,
            /*offset=*/0);
        if (outcome != storage::VisitOutcome::Exhausted) {
            ThrowInfo(DataFormatBroken, "missing Analyze packed vector field");
        }
    } else {
        auto paths = input.paths;
        storage::SortByPath(paths);
        // A V1 log is the indivisible decoder unit. Do not retain a segment's
        // logs or issue an unbounded group of asynchronous reads.
        for (const auto& path : paths) {
            CheckCanceled();
            Config read;
            read[INSERT_FILES_KEY] = std::vector<std::string>{path};
            auto data = files_.CacheRawDataToMemory(read);
            for (auto& field : data) {
                visitor(std::move(field));
            }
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
ClusterAnalyze::Run(const AnalyzeInfo& info) {
    centroids_path_.clear();
    centroids_size_ = 0;
    CheckCanceled();
    if (info.mode() != proto::clustering::VectorClusterTrain) {
        ThrowInfo(Unsupported, "unsupported Analyze mode {}", int(info.mode()));
    }
    if (info.dim() <= 0 || info.dim() > INT32_MAX || info.num_clusters() <= 0 ||
        info.num_clusters() > INT32_MAX || info.cluster_type().empty()) {
        ThrowInfo(DataFormatBroken, "invalid Analyze shape or cluster backend");
    }
    if (info.field_schema().nullable()) {
        ThrowInfo(DataFormatBroken,
                  "nullable fields do not support vector cluster index");
    }
    PrepareInputs(info);
    switch (static_cast<DataType>(info.field_schema().data_type())) {
        case DataType::VECTOR_FLOAT:
            RunTyped<float>(info);
            break;
        case DataType::VECTOR_FLOAT16:
            RunTyped<knowhere::fp16>(info);
            break;
        case DataType::VECTOR_BFLOAT16:
            RunTyped<knowhere::bf16>(info);
            break;
        default:
            ThrowInfo(Unsupported, "unsupported Analyze vector type");
    }
}

template <typename T>
void
ClusterAnalyze::RunTyped(const AnalyzeInfo& info) {
    const auto dim = info.dim();
    const auto count = info.num_clusters();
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
        params[key] = value;
    }
    // The cluster node owns metric validation, working-space transforms and
    // assignment distances. Storage keeps its canonical centroid bytes.
    params["metric_type"] = info.metric_type();
    params["dim"] = dim;
    params["num_clusters"] = count;
    knowhere::DataSetPtr keys;
    int64_t rows = 0;
    for (const auto& [id, input] : inputs_) rows += input.rows;
    const double sample_ratio =
        info.train_sample_ratio() > 0.0 ? info.train_sample_ratio() : 0.10;
    const int64_t samples = TrainingSampleRows(rows, count, sample_ratio);
    if (static_cast<uint64_t>(samples) >
        std::vector<T>().max_size() / dim) {
        ThrowInfo(DataFormatBroken,
                  "Analyze sample shape exceeds addressable vector size");
    }
    std::vector<T> training(samples * dim);
    std::mt19937_64 rng(0);
    // Use the owned JSON map. Protobuf string-map hashes may come from
    // another shared library's Abseil seed after parsing across the C API.
    auto seed = params.find("random_state");
    if (seed != params.end()) {
        try {
            rng.seed(std::stoull(seed->get<std::string>()));
        } catch (const std::exception&) {
            ThrowInfo(DataFormatBroken,
                      "invalid frozen Analyze random seed");
        }
    }
    std::vector<TrainingSegment> segments;
    segments.reserve(inputs_.size());
    for (const auto& [id, input] : inputs_) {
        TrainingSegment source{id, input.rows, {}, input.manifest};
        if (input.source == SegmentInput::Source::Packed) {
            source.packed_files = input.paths;
            storage::SortBinlogPaths(source.packed_files);
        }
        segments.push_back(std::move(source));
    }
    const auto io = ReadTrainingBlocks(
        context_,
        info.field_schema().fieldid(),
        static_cast<DataType>(info.field_schema().data_type()),
        static_cast<int>(dim),
        segments,
        samples,
        rng,
        reinterpret_cast<uint8_t*>(training.data()),
        [&] { CheckCanceled(); },
        [&](int64_t id, const TrainingBatchVisitor& consume) {
            VisitSegment(info, id, [&](const FieldDataPtr& data) {
                consume(static_cast<const uint8_t*>(data->Data()),
                        data->Length());
            });
        });
    LOG_INFO(
        "Analyze {} training: {} input rows, {} sampled (ratio={}); read {} of {} "
        "blocks ({} physical rows)",
        info.buildid(),
        rows,
        samples,
        sample_ratio,
        io.blocks_read,
        io.blocks,
        io.rows_read);
    auto dataset = knowhere::GenDataSet(samples, dim, training.data());
    CheckCanceled();
    auto trained = node.Train(*dataset, params);
    CheckCanceled();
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
    keys = std::move(result.value());
    if (!(keys && keys->GetRows() == count && keys->GetDim() == dim &&
          keys->GetTensor())) {
        ThrowInfo(DataFormatBroken, "invalid Analyze trained key shape");
    }
    CheckCanceled();
    auto status = node.SetCentroids(*keys);
    if (status != knowhere::Status::success) {
        ThrowInfo(KnowhereStatusToErrorCode(status),
                  "Analyze SetCentroids failed");
    }
    // Estimate per-centroid counts directly on the in-memory training sample
    // (exact when samples == rows; scaled proportionally otherwise) for
    // BuildCompactionPlan group packing. Compactor computes exact post-TTL
    // live counts via ClusterAssigner without writing intermediate parquet files.
    std::vector<int64_t> counts(count, 0);
    for (int64_t cursor = 0; cursor < samples; cursor += batch_rows) {
        CheckCanceled();
        const int64_t n = std::min(batch_rows, samples - cursor);
        auto assign_ds =
            knowhere::GenDataSet(n, dim, training.data() + cursor * dim);
        auto assigned = node.AssignWithDistance(*assign_ds, params);
        if (!assigned.has_value()) {
            ThrowInfo(KnowhereStatusToErrorCode(assigned.error()),
                      "Analyze sample assignment failed: {}",
                      assigned.what());
        }
        const auto& res = assigned.value();
        if (!(res && res->GetRows() == n && res->GetIds() &&
              res->GetDistance())) {
            ThrowInfo(DataFormatBroken, "invalid Analyze assignment shape");
        }
        for (int64_t r = 0; r < n; ++r) {
            const auto key = res->GetIds()[r];
            if (key < 0 || key >= count) {
                ThrowInfo(DataFormatBroken,
                          "Analyze assignment key out of range");
            }
            const auto distance = res->GetDistance()[r];
            if (!std::isfinite(distance) || distance < 0) {
                ThrowInfo(DataFormatBroken,
                          "invalid Analyze assignment distance");
            }
            ++counts[key];
        }
    }
    // Scale sample cluster counts to total input rows so BuildCompactionPlan sizes groups
    // proportionally without a full-dataset assignment pass; R0 compaction writes exact MCCC counts.
    if (samples > 0 && rows > samples) {
        const double scale =
            static_cast<double>(rows) / static_cast<double>(samples);
        for (auto& c : counts) {
            if (c > 0) {
                c = std::max<int64_t>(
                    1, static_cast<int64_t>(std::llround(c * scale)));
            }
        }
    }
    centroids_path_ = Prefix(info) + "/" + CENTROIDS_NAME;
    auto mccn_bytes = EncodeCentroidsMCCN(
        static_cast<const T*>(keys->GetTensor()),
        count,
        dim,
        info.metric_type());
    CheckCanceled();
    context_.chunkManagerPtr->Write(
        centroids_path_, mccn_bytes.data(), mccn_bytes.size());
    centroids_size_ = static_cast<int64_t>(mccn_bytes.size());

    const auto counts_path = Prefix(info) + "/" + CLUSTER_COUNTS_NAME;
    auto mccc_bytes = EncodeClusterCountsMCCC(counts);
    CheckCanceled();
    context_.chunkManagerPtr->Write(
        counts_path, mccc_bytes.data(), mccc_bytes.size());
    CheckCanceled();
}
}  // namespace milvus::clustering
