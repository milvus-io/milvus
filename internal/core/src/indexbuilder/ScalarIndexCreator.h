// Copyright (C) 2019-2020 Zilliz. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied. See the License for the specific language governing permissions and limitations under the License

#pragma once

#include <stdint.h>
#include <memory>
#include <string>

#include "common/Types.h"
#include "common/protobuf_utils.h"
#include "index/Index.h"
#include "index/IndexStats.h"
#include "indexbuilder/IndexCreatorBase.h"
#include "storage/FileManager.h"

namespace milvus::indexbuilder {

class ScalarIndexCreator : public IndexCreatorBase {
 public:
    ScalarIndexCreator(DataType data_type,
                       Config& config,
                       const storage::FileManagerContext& file_manager_context);

    void
    Build(const milvus::DatasetPtr& dataset,
          const bool* valid_data = nullptr,
          const int64_t valid_data_len = 0) override;

    void
    Build() override;

    void
    BuildText(arrow::RecordBatchReader& reader);

    milvus::BinarySet
    Serialize() override;

    void
    Load(const milvus::BinarySet&) override;

    index::IndexStatsPtr
    Upload() override;

 private:
    std::string
    index_type();

 private:
    index::IndexBasePtr index_ = nullptr;
    Config config_;
    DataType dtype_;
    IndexType index_type_;
    bool skip_empty_ = false;
};

using ScalarIndexCreatorPtr = std::unique_ptr<ScalarIndexCreator>;

inline ScalarIndexCreatorPtr
CreateScalarIndex(DataType dtype,
                  Config& config,
                  const storage::FileManagerContext& file_manager_context) {
    return std::make_unique<ScalarIndexCreator>(
        dtype, config, file_manager_context);
}
}  // namespace milvus::indexbuilder
