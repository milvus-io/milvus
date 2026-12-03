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

#pragma once

#include "folly/CancellationToken.h"
#include <functional>
#include <map>
#include <string>

#include "pb/clustering.pb.h"
#include "storage/FileManager.h"
#include "storage/MemFileManagerImpl.h"

namespace milvus::clustering {

// Vector Analyze produces row-aligned assignment files for each input segment.
// Scalar clustering computes its keys separately in the compactor.
class ClusterAnalyze {
 public:
    explicit ClusterAnalyze(const storage::FileManagerContext& context,
                            folly::CancellationToken canceled = {});

    void
    Run(const proto::clustering::AnalyzeInfo& info);

    void
    VisitSample(
        const proto::clustering::AnalyzeInfo& info,
        int64_t count,
        uint64_t seed,
        const std::function<void(int64_t, const uint8_t*, int64_t)>& visit);

    const std::string&
    CentroidsPath() const {
        return centroids_path_;
    }

    int64_t
    CentroidsSize() const {
        return centroids_size_;
    }

 private:
    struct SegmentInput {
        enum class Source { Missing, Binlog, Packed, Manifest };
        int64_t rows = 0;
        Source source = Source::Missing;
        std::vector<std::string> paths;
        std::string manifest;
    };

    void
    PrepareInputs(const proto::clustering::AnalyzeInfo& info);

    void
    CheckCanceled() const;

    void
    VisitSegment(const proto::clustering::AnalyzeInfo& info,
                 int64_t segment_id,
                 const std::function<void(const FieldDataPtr&)>& consume);

    template <typename T>
    void
    RunTyped(const proto::clustering::AnalyzeInfo& info);

    int64_t
    WriteProto(const std::string& path,
               const google::protobuf::Message& message);

    std::string
    Prefix(const proto::clustering::AnalyzeInfo& info) const;

    storage::FileManagerContext context_;
    storage::MemFileManagerImpl files_;
    folly::CancellationToken canceled_;
    std::string centroids_path_;
    int64_t centroids_size_ = 0;
    std::map<int64_t, SegmentInput> inputs_;
};
}  // namespace milvus::clustering
