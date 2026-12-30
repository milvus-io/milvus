// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may not use this file
// except in compliance with the License. You may obtain a copy of the License
// at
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
#include <string>
#include <variant>
#include <vector>

#include "common/FieldData.h"
#include "common/Types_fwd.h"
#include "index/contracts/Registry.h"
#include "index/contracts/build/VectorBuildInput.h"
#include "indexbuilder/VectorBuildMaterializer.h"
#include "storage/artifact/Artifact.h"
#include "storage/artifact/LocalDirectory.h"

namespace milvus::indexbuilder {

// Complete, immutable input staging handed to the family-local disk driver.
// scalar_info_path distinguishes three states: nullopt means no side input was
// delivered, an empty string means delivery completed but the old format needs
// no file, and a non-empty path names the v0 optional-field file.
struct VectorDiskBuildInputs {
    std::shared_ptr<storage::LocalDirectory> owner;
    std::string raw_path;
    std::optional<std::string> valid_path;
    std::optional<std::string> offsets_path;
    std::optional<std::string> scalar_info_path;
};

// Prepares a disk-vector primary column and its sidecars, streaming to files by
// default. Builders may opt into resident dense input, retained through Build.
// FieldData is borrowed only during Add.
class VectorDiskBuildMaterializer final : public BuildInputMaterializer {
 public:
    VectorDiskBuildMaterializer(std::string staging_parent,
                                DataType field_type,
                                DataType value_type,
                                int64_t dim,
                                bool nullable,
                                bool element_nullable,
                                int64_t expected_rows,
                                const index::IndexFamily& family,
                                const index::BuildParams& params,
                                milvus::OpContext* op_context = nullptr,
                                int64_t field_size = 0);
    ~VectorDiskBuildMaterializer() override;

    VectorDiskBuildMaterializer(VectorDiskBuildMaterializer&&) noexcept;
    VectorDiskBuildMaterializer&
    operator=(VectorDiskBuildMaterializer&&) noexcept;

    VectorDiskBuildMaterializer(const VectorDiskBuildMaterializer&) = delete;
    VectorDiskBuildMaterializer&
    operator=(const VectorDiskBuildMaterializer&) = delete;

    void
    Add(const FieldDataPtr& batch) override;

    // Ends primary input exactly once. No Add is valid after this transition.
    void
    FinishPrimary();

    bool
    TryReserveBuild() override;

    uint8_t*
    MutableInput();

    void
    FinishInput(size_t rows);

    bool
    RequiresEngineBuild() const;

    size_t
    ValidParentRows() const {
        return physical_valid_parents_;
    }

    const VectorPrimaryLayout&
    PrimaryLayout() const;

    void
    SetScalarInfo(VectorScalarInfo scalar_info);

    void
    SetClusterData(std::shared_ptr<const knowhere::ClusterData> data) {
        AssertState(State::PrimaryFinished, "set cluster data");
        cluster_data_ = std::move(data);
    }

    const index::BuilderInputSpec&
    InputSpec() const override;

    storage::ArtifactPtr
        Build() &&
        override;

 private:
    class OutputFile;

    enum class State { MovedFrom, Feeding, PrimaryFinished, Consumed, Failed };

    template <typename T>
    using TypedBuilder = std::unique_ptr<
        index::IArtifactBuilder<index::PreparedVectorBuildFiles<T>>>;
    using Builder = std::variant<std::monostate,
                                 TypedBuilder<float>,
                                 TypedBuilder<bin1>,
                                 TypedBuilder<float16>,
                                 TypedBuilder<bfloat16>,
                                 TypedBuilder<int8>,
                                 TypedBuilder<sparse_u32_f32>>;

    void
    InitializeStaging(std::string staging_parent,
                      DataType field_type,
                      DataType value_type,
                      int64_t dim,
                      bool nullable,
                      bool element_nullable,
                      bool embedding_list,
                      int64_t expected_rows,
                      bool side_input_declared);

    static void
    WriteWholeFile(const std::string& path,
                   const void* header,
                   size_t header_size,
                   const void* payload,
                   size_t payload_size);

    VectorDiskBuildInputs
    TakeInputs();

    void
    AssertState(State expected, const char* operation) const;

    const bool*
    UnpackValidity(FieldDataBase& batch, size_t logical_rows);

    void
    AppendValidity(size_t logical_rows, const bool* valid);

    void
    ValidateDense(FieldDataBase& batch, size_t physical_rows) const;

    int64_t
    ValidateSparse(FieldDataBase& batch, size_t physical_rows) const;

    size_t
    ValidateEmbeddingList(FieldDataBase& batch, size_t physical_parents) const;

    void
    WriteSparse(FieldDataBase& batch, size_t physical_rows);

    void
    WriteEmbeddingList(FieldDataBase& batch, size_t physical_parents);

    void
    AppendElementValidity(const VectorArray& value, size_t row);

    bool
    ElementLevel() const {
        return vector_array_ && !embedding_list_;
    }

    void
    Swap(VectorDiskBuildMaterializer& other) noexcept;

    // The generation owner is declared before open files and the typed builder
    // so both are destroyed before the uniquely owned directory is removed.
    std::shared_ptr<storage::LocalDirectory> owner_;
    std::unique_ptr<OutputFile> raw_file_;
    DataType field_type_{DataType::NONE};
    DataType value_type_{DataType::NONE};
    int64_t dim_{0};
    int64_t raw_dim_{0};
    bool nullable_{false};
    int64_t expected_rows_{0};
    bool side_input_declared_{false};
    // VECTOR_ARRAY builds embedding lists only under an embedding-list
    // metric; otherwise its elements form an ordinary vector input whose
    // validity file, if any, is element-domain (element-nullable fields).
    bool vector_array_{false};
    bool embedding_list_{false};
    bool element_nullable_{false};
    bool all_null_{false};
    bool empty_embedding_list_{false};
    State state_{State::MovedFrom};
    size_t logical_rows_{0};
    size_t physical_valid_parents_{0};
    size_t physical_rows_{0};
    size_t logical_elements_{0};
    std::optional<VectorPrimaryLayout> primary_layout_;
    std::unique_ptr<bool[]> validity_scratch_;
    size_t validity_scratch_capacity_{0};
    std::vector<uint8_t> validity_;
    std::vector<size_t> offsets_;
    std::string raw_path_;
    std::string valid_path_;
    std::string offsets_path_;
    std::optional<std::string> scalar_info_path_;
    std::shared_ptr<const knowhere::ClusterData> cluster_data_;
    index::BuilderInputSpec input_spec_;
    Builder builder_;
    milvus::OpContext* op_context_{nullptr};
    VectorBuildBuffer input_;
};

}  // namespace milvus::indexbuilder
