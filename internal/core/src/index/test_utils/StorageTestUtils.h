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

#pragma once

#include "index/PackedIndexLoad.h"
#include "index/test_utils/ArtifactTestUtils.h"
#include "index/test_utils/LoaderTestAccess.h"

namespace milvus::index::test {

// Run the real packed load transaction of `Loader`, finishing it with `finish`.
// Mmap files go to `mmap_dir`, or to the system temporary directory.
template <typename Loader, typename Finish>
auto
OpenV3StorageWith(const ReaderBackend& backend,
                  const TestArtifactData& artifact,
                  const BackendCaseMetadata& metadata,
                  const std::string& mmap_dir,
                  Finish finish) {
    auto input = std::make_shared<storage::RemoteInputStream>(
        std::make_shared<arrow::io::BufferReader>(
            MakePackedArtifactBuffer(artifact)));
    PackedIndexSource source{std::shared_ptr<storage::IndexEntryReader>(
        storage::IndexEntryReader::Open(input, input->Size()))};
    storage::LoadOptions options;
    options.enable_mmap = backend.MmapRequested();
    if (options.enable_mmap) {
        options.mmap_dir_path =
            mmap_dir.empty() ? std::filesystem::temp_directory_path().string()
                             : mmap_dir;
    }
    options.params = backend.LoadParams(metadata);
    using Result = decltype(folly::coro::blockingWait(
        finish(std::declval<IndexLoadPlan&>(), options, false)));
    return folly::coro::blockingWait(RunPackedIndexLoad<Result>(
        source, options, &LoaderTestAccess::Plan<Loader>, finish, nullptr));
}

// Use the real packed load transaction to inspect the cell's resource charge.
// Mmap files go to `mmap_dir`, or to the system temporary directory.
template <typename Loader, typename... Types>
auto
OpenV3Storage(const ReaderBackend& backend,
              const TestArtifactData& artifact,
              const BackendCaseMetadata& metadata = {},
              const std::string& mmap_dir = {}) {
    return OpenV3StorageWith<Loader>(
        backend,
        artifact,
        metadata,
        mmap_dir,
        LoaderTestAccess::StorageFinisher<Loader, Types...>());
}

}  // namespace milvus::index::test
