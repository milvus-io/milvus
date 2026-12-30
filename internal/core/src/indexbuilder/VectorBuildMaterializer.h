// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may not use this file
// except in compliance with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <unordered_map>
#include <variant>
#include <vector>

#include "common/FieldData.h"
#include "common/Types_fwd.h"
#include "common/ValidityView.h"
#include "index/contracts/Registry.h"
#include "index/contracts/build/IArtifactBuilder.h"
#include "index/contracts/build/VectorBuildInput.h"
#include "indexbuilder/BuildInputMaterializer.h"
#include "storage/artifact/Artifact.h"

namespace milvus::indexbuilder {

using VectorScalarInfo =
    std::unordered_map<int64_t, std::vector<std::vector<uint32_t>>>;

// Both builders append physical vectors and transfer only the used bytes.
class VectorBuildBuffer {
 public:
    void
    Allocate(DataType field_type,
             int64_t dim,
             bool nullable,
             int64_t rows,
             int64_t field_size);

    void
    Append(const void* data, size_t bytes, size_t offset);

    uint8_t*
    Data() const {
        return data_.get();
    }

    index::OwnedVectorTensor
    Take(size_t used);

 private:
    uint8_t*
    Reserve(size_t capacity, size_t used = 0);

    index::OwnedVectorTensor data_;
    size_t capacity_{0};
};

class VectorPrimaryLayout {
 public:
    struct Row {
        bool valid{false};
        size_t physical_id{0};
    };

    class Cursor {
     public:
        bool
        Done() const;

        Row
        Next();

     private:
        friend class VectorPrimaryLayout;
        explicit Cursor(const VectorPrimaryLayout* layout) : layout_(layout) {
        }

        const VectorPrimaryLayout* layout_{nullptr};
        size_t logical_row_{0};
        size_t physical_row_{0};
    };

    void
    Append(size_t logical_rows, ValidityView validity);

    size_t
    LogicalRows() const {
        return logical_rows_;
    }

    size_t
    PhysicalRows() const {
        return physical_rows_;
    }

    ValidityView
    Validity() const {
        return nullable_ ? ValidityView::FromPacked(validity_.data())
                         : ValidityView{};
    }

    Cursor
    NewCursor() const {
        return Cursor(this);
    }

 private:
    bool
    IsValid(size_t logical_row) const;

    std::vector<uint8_t> validity_;
    size_t logical_rows_{0};
    size_t physical_rows_{0};
    bool nullable_{false};
};

bool
IsSupportedVectorScalarInfoType(DataType type);

// A VECTOR_ARRAY field builds an embedding-list index only under an
// embedding-list metric. Any other metric indexes each element as an ordinary
// vector in the logical element domain.
bool
IsEmbeddingListBuild(DataType field_type, const index::BuildParams& params);

class VectorScalarInfoAccumulator {
 public:
    struct Impl;

    VectorScalarInfoAccumulator(FieldId field_id,
                                DataType field_type,
                                const VectorPrimaryLayout& layout);
    ~VectorScalarInfoAccumulator();

    VectorScalarInfoAccumulator(VectorScalarInfoAccumulator&&) noexcept;
    VectorScalarInfoAccumulator&
    operator=(VectorScalarInfoAccumulator&&) noexcept;

    VectorScalarInfoAccumulator(const VectorScalarInfoAccumulator&) = delete;
    VectorScalarInfoAccumulator&
    operator=(const VectorScalarInfoAccumulator&) = delete;

    void
    Add(const FieldDataPtr& batch);

    VectorScalarInfo
    Finish() &&;

 private:
    std::unique_ptr<Impl> impl_;
};

// Owns one complete compact resident tensor and every side view consumed by one
// typed vector builder. FieldData batches are released after Add.
class VectorBuildMaterializer final : public BuildInputMaterializer {
 public:
    VectorBuildMaterializer(DataType field_type,
                            DataType value_type,
                            int64_t dim,
                            bool element_nullable,
                            int64_t expected_rows,
                            const index::IndexFamily& family,
                            const index::BuildParams& params,
                            milvus::OpContext* op_context = nullptr,
                            int64_t field_size = 0);
    ~VectorBuildMaterializer() override;

    VectorBuildMaterializer(VectorBuildMaterializer&&) noexcept;
    VectorBuildMaterializer&
    operator=(VectorBuildMaterializer&&) noexcept;

    VectorBuildMaterializer(const VectorBuildMaterializer&) = delete;
    VectorBuildMaterializer&
    operator=(const VectorBuildMaterializer&) = delete;

    const index::BuilderInputSpec&
    InputSpec() const override;

    void
    Add(const FieldDataPtr& batch) override;

    const VectorPrimaryLayout&
    PrimaryLayout() const;

    void
    SetScalarInfo(VectorScalarInfo scalar_info);

    bool
    TryReserveBuild() override;

    // The caller fills the complete non-null dense tensor before FinishInput.
    uint8_t*
    MutableInput();

    void
    FinishInput(size_t rows);
    void
    SetClusterData(std::shared_ptr<const knowhere::ClusterData> data) {
        AssertOpen("set cluster data");
        cluster_data_ = std::move(data);
    }

    storage::ArtifactPtr
        Build() &&
        override;

 private:
    template <typename T>
    struct TypedState {
        using Input = index::VectorBuildInput<T>;
        using ValueType = typename Input::value_type;

        std::unique_ptr<index::IArtifactBuilder<Input>> builder;
        std::vector<ValueType> values;
    };

    using State = std::variant<std::monostate,
                               TypedState<float>,
                               TypedState<bin1>,
                               TypedState<float16>,
                               TypedState<bfloat16>,
                               TypedState<int8>,
                               TypedState<sparse_u32_f32>>;

    void
    AssertPresent(const char* operation) const;

    void
    AssertOpen(const char* operation) const;

    void
    ValidateBatch(const FieldDataPtr& batch) const;

    template <typename T>
    void
    InitializeTyped(const index::IndexFamily& family,
                    const index::BuildParams& params);

    template <typename T>
    size_t
    BatchElementCount(const FieldDataBase& batch, size_t physical_rows) const;

    template <typename T>
    void
    AppendBatch(TypedState<T>& state, const FieldDataPtr& batch);

    void
    AppendElementValidity(const VectorArray& value, size_t row);

    template <typename T>
    storage::ArtifactPtr
    BuildTyped(TypedState<T>& state,
               std::span<const index::VectorScalarFieldGroups> field_views);

    DataType field_type_{DataType::NONE};
    DataType value_type_{DataType::NONE};
    int64_t dim_{0};
    int64_t observed_dim_{0};
    int64_t expected_rows_{0};
    index::BuilderInputSpec spec_;
    VectorPrimaryLayout layout_;
    // VECTOR_ARRAY only: offsets for an embedding-list build; otherwise the
    // logical element count, the physical (non-null) element count and, for
    // an element-nullable field, the element-domain validity bitmap.
    bool embedding_list_{false};
    bool element_nullable_{false};
    std::vector<size_t> embedding_offsets_;
    size_t logical_elements_{0};
    size_t physical_elements_{0};
    std::vector<uint8_t> element_validity_;
    std::optional<VectorScalarInfo> scalar_info_;
    std::shared_ptr<const knowhere::ClusterData> cluster_data_;
    bool consumed_{false};
    State state_;
    milvus::OpContext* op_context_{nullptr};
    VectorBuildBuffer input_;
};

}  // namespace milvus::indexbuilder
