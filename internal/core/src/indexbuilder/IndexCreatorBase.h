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

#include <folly/CancellationToken.h>
#include <memory>
#include "common/EasyAssert.h"
#include "common/OpContext.h"
#include "common/Types.h"
#include "index/Index.h"
#include "storage/FileManager.h"

namespace milvus::indexbuilder {
class IndexCreatorBase {
 public:
    virtual ~IndexCreatorBase() = default;

    void
    Cancel() noexcept {
        cancel_source_.requestCancellation();
    }

    void
    CheckCancellation() const {
        if (op_context_.cancellation_token.isCancellationRequested()) {
            ThrowInfo(FollyCancel,
                      "index build cancelled, build_id={}",
                      op_context_.build_id);
        }
    }

    milvus::OpContext*
    GetOpContext() noexcept {
        return &op_context_;
    }

    virtual void
    Build(const milvus::DatasetPtr& dataset,
          const bool* valid_data = nullptr,
          const int64_t valid_data_len = 0) = 0;

    virtual void
    Build() = 0;

    virtual void
    LoadData() {
        CheckCancellation();
        input_prepared_ = true;
    }

    virtual bool
    TryReserveBuild() {
        return true;
    }

    bool
    InputPrepared() const {
        return input_prepared_;
    }

    virtual milvus::BinarySet
    Serialize() = 0;

    // used for test.
    virtual void
    Load(const milvus::BinarySet&) = 0;

    virtual index::IndexStatsPtr
    Upload() = 0;

 protected:
    bool input_prepared_ = false;
    folly::CancellationSource cancel_source_;
    milvus::OpContext op_context_{cancel_source_.getToken()};
};

using IndexCreatorBasePtr = std::unique_ptr<IndexCreatorBase>;

}  // namespace milvus::indexbuilder
