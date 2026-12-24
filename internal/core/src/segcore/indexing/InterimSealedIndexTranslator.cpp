#include "segcore/indexing/InterimSealedIndexTranslator.h"

#include <algorithm>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <type_traits>
#include <utility>
#include <vector>

#include "common/Chunk.h"
#include "common/Consts.h"
#include "common/EasyAssert.h"
#include "common/OffsetMapping.h"
#include "common/Utils.h"
#include "fmt/core.h"
#include "index/Families.h"
#include "index/IndexTypeAdapter.h"
#include "index/Meta.h"
#include "index/Utils.h"
#include "index/vector/KnowhereEngine.h"
#include "index/vector/VectorIndexValidDataUtils.h"
#include "index/vector/VectorMemBuilder.h"
#include "index/vector/VectorTypeUtils.h"
#include "knowhere/operands.h"
#include "mmap/ChunkStorage.h"
#include "segcore/Utils.h"
#include "segcore/indexing/ChunkedColumnDataView.h"

namespace milvus::segcore {
namespace {

template <typename T>
std::span<const typename index::VectorBuildInput<T>::value_type>
ChunkValues(const cachinglayer::PinWrapper<Chunk*>& pin,
            int64_t rows,
            int64_t dim) {
    using ValueType = typename index::VectorBuildInput<T>::value_type;
    AssertInfo(rows >= 0, "interim vector chunk row count is negative");
    const auto* chunk = pin.get();
    AssertInfo(chunk != nullptr, "interim vector chunk is null");
    AssertInfo(rows == 0 || chunk->Data() != nullptr,
               "non-empty interim vector chunk has no data");
    if constexpr (std::is_same_v<T, sparse_u32_f32>) {
        return {reinterpret_cast<const ValueType*>(chunk->Data()),
                static_cast<size_t>(rows)};
    } else {
        AssertInfo(dim > 0, "dense interim vector dimension is invalid");
        AssertInfo(rows <= std::numeric_limits<int64_t>::max() / dim,
                   "interim vector chunk value count overflows int64");
        return {reinterpret_cast<const ValueType*>(chunk->Data()),
                static_cast<size_t>(rows * dim)};
    }
}

template <typename T>
std::unique_ptr<index::KnowhereEngine>
BuildInterimEngine(
    const std::shared_ptr<std::vector<cachinglayer::PinWrapper<Chunk*>>>&
        pinned_chunks,
    int64_t logical_rows,
    int64_t physical_rows,
    int64_t dim,
    ValidityView validity,
    const std::vector<int64_t>& physical_rows_per_chunk,
    DataType value_type,
    const IndexType& index_type,
    const MetricType& metric_type,
    IndexVersion index_version,
    const Config& build_config,
    int64_t build_threshold,
    std::optional<knowhere::ViewDataOp> view_data,
    knowhere::ViewDataScopeOp mrl_view_data_scope) {
    AssertInfo(pinned_chunks->size() == physical_rows_per_chunk.size(),
               "interim vector chunk metadata size mismatch");
    using ValueType = typename index::VectorBuildInput<T>::value_type;
    std::vector<std::span<const ValueType>> chunks;
    chunks.reserve(pinned_chunks->size());
    for (size_t chunk_id = 0; chunk_id < pinned_chunks->size(); ++chunk_id) {
        chunks.emplace_back(ChunkValues<T>((*pinned_chunks)[chunk_id],
                                           physical_rows_per_chunk[chunk_id],
                                           dim));
    }

    index::VectorMemBuilder<T> builder(DataType::NONE,
                                       index_type,
                                       metric_type,
                                       index_version,
                                       dim,
                                       build_config,
                                       std::move(view_data),
                                       std::move(mrl_view_data_scope),
                                       false);
    index::InterimVectorBuildInput<T> input{
        .physical_chunks = chunks,
        .logical_rows = logical_rows,
        .physical_rows = physical_rows,
        .dim = dim,
        .parent_validity = validity,
        .build_threshold = build_threshold,
    };
    auto artifact = std::move(builder).Build(input);
    auto engine = std::make_unique<index::KnowhereEngine>(
        std::move(*artifact).IntoEngine());
    AssertInfo(engine->PhysicalType() == value_type,
               "interim vector engine type {} disagrees with field type {}",
               engine->PhysicalType(),
               value_type);
    return engine;
}

}  // namespace

InterimSealedIndexTranslator::InterimSealedIndexTranslator(
    std::shared_ptr<ChunkStorage> vec_data,
    int64_t segment_id,
    int64_t field_id,
    knowhere::IndexType index_type,
    knowhere::MetricType metric_type,
    IndexVersion index_version,
    knowhere::Json build_config,
    int64_t dim,
    bool is_sparse,
    DataType vec_data_type,
    int64_t build_threshold,
    const std::string& warmup_policy)
    : vec_data_(vec_data),
      segment_id_(segment_id),
      index_type_(index_type),
      metric_type_(metric_type),
      index_version_(index_version),
      build_config_(build_config),
      dim_(dim),
      is_sparse_(is_sparse),
      vec_data_type_(vec_data_type),
      build_threshold_(build_threshold),
      index_key_(fmt::format("seg_{}_ii_{}", segment_id, field_id)),
      meta_(milvus::cachinglayer::StorageType::MEMORY,
            milvus::cachinglayer::CellIdMappingMode::ALWAYS_ZERO,
            milvus::segcore::getCellDataType(
                /* is_vector */ true,
                /* is_index */ true),
            milvus::segcore::getCacheWarmupPolicy(warmup_policy,
                                                  /* is_vector */ true,
                                                  /* is_index */ true),
            /* support_eviction */ false) {
    AssertInfo(vec_data_ != nullptr, "interim vector column is null");
    AssertInfo(vec_data_->NumRows() <=
                   static_cast<size_t>(std::numeric_limits<int64_t>::max()),
               "interim vector logical row count exceeds int64");
    AssertInfo(is_sparse_ == IsSparseFloatVectorDataType(vec_data_type_),
               "interim sparse flag disagrees with vector field type {}",
               vec_data_type_);
    AssertInfo(is_sparse_ || vec_data_type_ == DataType::VECTOR_FLOAT ||
                   vec_data_type_ == DataType::VECTOR_FLOAT16 ||
                   vec_data_type_ == DataType::VECTOR_BFLOAT16,
               "unsupported interim vector field type {}",
               vec_data_type_);

    build_config_[index::METRIC_TYPE] = metric_type_;
    build_config_[DIM_KEY] = dim_;
    build_config_[INDEX_NUM_ROWS_KEY] =
        static_cast<int64_t>(vec_data_->NumRows());
    auto adapted = index::AdaptIndexType({
        .index_type = index_type_,
        .field_type = vec_data_type_,
        .element_type = DataType::NONE,
        // #52361: the interim index is built at the configured target engine
        // version, so the adapter must classify it at the same version.
        .index_engine_version = index_version_,
        .params = std::move(build_config_),
        .is_nested = false,
        .is_text_match = false,
    });
    AssertInfo(adapted.family == index::families::kVectorMem,
               "interim vector index {} is not an in-memory family",
               index_type_);
    build_config_ = std::move(adapted.params);
    auto family = std::move(adapted.family);
    const auto loader_entry = index::LoaderRegistry::Instance().Lookup(family);
    AssertInfo(static_cast<bool>(loader_entry),
               "no index loader is registered for family {}",
               family);
    (void)loader_entry.derive_caps(build_config_);
}

size_t
InterimSealedIndexTranslator::num_cells() const {
    return 1;
}

milvus::cachinglayer::cid_t
InterimSealedIndexTranslator::cell_id_of(
    milvus::cachinglayer::uid_t uid) const {
    return 0;
}

milvus::cachinglayer::LoadingResourceUsage
InterimSealedIndexTranslator::estimated_loading_usage(
    const std::vector<milvus::cachinglayer::cid_t>& cids) const {
    if (cids.empty()) {
        return {};
    }
    const bool scann =
        index_type_ == knowhere::IndexEnum::INDEX_FAISS_SCANN_DVR;
    if (!scann && index_type_ != knowhere::IndexEnum::INDEX_FAISS_IVFFLAT_CC) {
        const int64_t size = vec_data_->DataByteSize();
        return {{size, 0}, {size * 2, 0}};
    }

    // generate_interim_index prepares valid counts before cache admission.
    // Read only metadata here, without pinning any chunks.
    const auto& mapping = vec_data_->GetOffsetMapping();
    AssertInfo(
        !vec_data_->IsNullable() || mapping.IsEnabled(),
        "BuildValidRowIds must precede nullable interim index admission");
    const auto logical_rows = static_cast<int64_t>(vec_data_->NumRows());
    const int64_t rows =
        mapping.IsEnabled() ? mapping.GetValidCount() : logical_rows;
    const auto count = vec_data_->num_chunks();
    AssertInfo(count >= 0 && dim_ > 0, "invalid interim vector shape");
    auto rows_at = [&](size_t i) { return vec_data_->GetValidCountInChunk(i); };
    const auto batch =
        index::PlanInterimBuild(count, build_threshold_, rows_at);
    const int64_t row_bytes = vector_bytes_per_element(vec_data_type_, dim_);
    const int64_t merge = batch.NeedsMerge() ? batch.rows * row_bytes : 0;
    const bool fp32 = vec_data_type_ == DataType::VECTOR_FLOAT;
    const int64_t fp32_bytes = dim_ * sizeof(float);
    const bool cosine = IsMetricType(metric_type_, knowhere::metric::COSINE);

    // TODO: Use Knowhere's build resource estimator when available for
    // resident memory and Build/Add workspace. Milvus owns the merge
    // buffer and the temporary validity bitmap.
    const int64_t bitmap =
        mapping.IsEnabled() ? index::GetValidDataBitmapSize(logical_rows) : 0;
    // Estimate both ID maps as dense int32 arrays. All-null columns
    // keep only the bitmap, and sparse reverse maps may use less memory.
    const int64_t maps = mapping.IsEnabled() && rows > 0
                             ? (logical_rows + rows) * sizeof(int32_t)
                             : 0;
    int64_t resident = rows * fp32_bytes;
    int64_t scratch = (fp32 ? 0 : fp32_bytes) + (cosine ? fp32_bytes : 0);
    if (scann) {
        // Two 4-bit codes per byte, including a possible padded subvector.
        const auto sub_dim = index::GetValueFromConfig<int64_t>(
                                 build_config_, knowhere::indexparam::SUB_DIM)
                                 .value();
        AssertInfo(sub_dim > 0, "invalid interim ScaNN sub_dim");
        const auto parts = upper_div(dim_, sub_dim);
        const auto refine =
            index::GetValueFromConfig<int>(build_config_,
                                           knowhere::indexparam::REFINE_TYPE)
                .value_or(knowhere::RefineType::DATA_VIEW);
        int64_t refine_bytes = 0;
        if (refine == knowhere::RefineType::UINT8_QUANT) {
            refine_bytes = dim_;
        } else if (refine == knowhere::RefineType::FLOAT16_QUANT ||
                   refine == knowhere::RefineType::BFLOAT16_QUANT) {
            refine_bytes = dim_ * 2;
        }
        const auto encoded = upper_div(parts, 2) + refine_bytes;
        resident =
            rows * (encoded + sizeof(int64_t) + (cosine ? sizeof(float) : 0));
        scratch = 2 * fp32_bytes;
    }

    // Budget a full Add chunk without relying on backend batching.
    // The merged prefix is released before any trailing Add.
    int64_t add = 0;
    if (scratch > 0) {
        for (size_t i = batch.end; i < static_cast<size_t>(count); ++i) {
            add = std::max(add, rows_at(i) * scratch);
        }
    }
    const auto build = merge + batch.rows * scratch;
    const auto allowance = rows * fp32_bytes / 2;
    const auto peak = std::max({allowance, build, add});
    // Knowhere retains a copy of the builder's packed bitmap.
    return {{resident + maps + bitmap, 0}, {bitmap + peak, 0}};
}

const std::string&
InterimSealedIndexTranslator::key() const {
    return index_key_;
}

std::vector<std::pair<milvus::cachinglayer::cid_t,
                      std::unique_ptr<milvus::index::KnowhereEngine>>>
InterimSealedIndexTranslator::get_cells(
    milvus::OpContext* ctx,
    const std::vector<milvus::cachinglayer::cid_t>& cids) {
    // Check for cancellation before building interim index
    CheckCancellation(
        ctx, segment_id_, "InterimSealedIndexTranslator::get_cells()");

    const auto num_chunks = vec_data_->num_chunks();
    AssertInfo(num_chunks >= 0,
               "interim vector column has a negative chunk count");
    if (vec_data_->IsNullable()) {
        vec_data_->BuildValidRowIds(ctx);
    }
    const auto& offset_mapping = vec_data_->GetOffsetMapping();
    const bool nullable = offset_mapping.IsEnabled();
    AssertInfo(vec_data_->NumRows() <=
                   static_cast<size_t>(std::numeric_limits<int64_t>::max()),
               "interim vector logical row count exceeds int64");
    const auto logical_rows = static_cast<int64_t>(vec_data_->NumRows());
    const auto physical_rows =
        nullable ? offset_mapping.GetValidCount() : logical_rows;

    auto pinned_chunks =
        std::make_shared<std::vector<cachinglayer::PinWrapper<Chunk*>>>(
            vec_data_->GetAllChunks(ctx));
    AssertInfo(pinned_chunks->size() == static_cast<size_t>(num_chunks),
               "interim vector column returned {} pins for {} chunks",
               pinned_chunks->size(),
               num_chunks);
    std::vector<int64_t> physical_rows_per_chunk;
    physical_rows_per_chunk.reserve(num_chunks);
    auto rows_until_chunk = std::make_shared<std::vector<int64_t>>();
    rows_until_chunk->reserve(num_chunks + 1);
    rows_until_chunk->push_back(0);
    for (int64_t chunk_id = 0; chunk_id < num_chunks; ++chunk_id) {
        const auto chunk_rows = vec_data_->GetValidCountInChunk(chunk_id);
        AssertInfo(chunk_rows >= 0 &&
                       chunk_rows <= std::numeric_limits<int64_t>::max() -
                                         rows_until_chunk->back(),
                   "interim vector chunk row count overflows int64");
        physical_rows_per_chunk.push_back(chunk_rows);
        rows_until_chunk->push_back(rows_until_chunk->back() + chunk_rows);
    }
    AssertInfo(rows_until_chunk->back() == physical_rows,
               "interim vector chunks contain {} physical rows, expected {}",
               rows_until_chunk->back(),
               physical_rows);

    ValidityView validity;
    if (nullable) {
        validity = ValidityView::FromExpanded(vec_data_->GetValidData().data());
    }

    std::unique_ptr<index::KnowhereEngine> engine;
    if (is_sparse_) {
        engine = BuildInterimEngine<sparse_u32_f32>(pinned_chunks,
                                                    logical_rows,
                                                    physical_rows,
                                                    dim_,
                                                    validity,
                                                    physical_rows_per_chunk,
                                                    vec_data_type_,
                                                    index_type_,
                                                    metric_type_,
                                                    index_version_,
                                                    build_config_,
                                                    build_threshold_,
                                                    std::nullopt,
                                                    {});
    } else {
        std::optional<knowhere::ViewDataOp> base_view_data;
        if (index_type_ == knowhere::IndexEnum::INDEX_FAISS_SCANN_DVR) {
            base_view_data = [pinned_chunks, rows_until_chunk, num_chunks](
                                 size_t id) {
                AssertInfo(id <= static_cast<size_t>(
                                     std::numeric_limits<int64_t>::max()),
                           "compact interim vector offset {} exceeds int64",
                           id);
                auto compact_offset = static_cast<int64_t>(id);
                AssertInfo(compact_offset < rows_until_chunk->back(),
                           "compact interim vector offset {} is out of range",
                           id);
                auto it = std::upper_bound(rows_until_chunk->begin(),
                                           rows_until_chunk->end(),
                                           compact_offset);
                AssertInfo(it != rows_until_chunk->begin(),
                           "compact interim vector offset {} is out of range",
                           id);
                const auto chunk_id =
                    std::distance(rows_until_chunk->begin(), it) - 1;
                AssertInfo(chunk_id < num_chunks,
                           "compact interim vector offset {} is out of range",
                           id);
                compact_offset -= (*rows_until_chunk)[chunk_id];
                const auto* chunk = (*pinned_chunks)[chunk_id].get();
                AssertInfo(chunk != nullptr,
                           "interim vector chunk {} is null",
                           chunk_id);
                return static_cast<const void*>(chunk->ValueAt(compact_offset));
            };
        }

        const auto mrl = index::ResolveMRLConfig(build_config_, dim_);
        knowhere::ViewDataScopeOp mrl_view_data_scope;
        if (mrl.with_refine) {
            mrl_view_data_scope = CreateChunkedColumnDataViewScope(
                [vec_data = vec_data_] { return vec_data; });
        }

        engine = index::DispatchPhysicalVectorDataType(
            vec_data_type_,
            [&]<typename T>() -> std::unique_ptr<index::KnowhereEngine> {
                if constexpr (std::is_same_v<T, float> ||
                              std::is_same_v<T, float16> ||
                              std::is_same_v<T, bfloat16>) {
                    return BuildInterimEngine<T>(
                        pinned_chunks,
                        logical_rows,
                        physical_rows,
                        dim_,
                        validity,
                        physical_rows_per_chunk,
                        vec_data_type_,
                        index_type_,
                        metric_type_,
                        index_version_,
                        build_config_,
                        build_threshold_,
                        std::move(base_view_data),
                        std::move(mrl_view_data_scope));
                } else {
                    ThrowInfo(DataTypeInvalid,
                              "unsupported interim vector field type {}",
                              vec_data_type_);
                }
            },
            [&]() -> std::unique_ptr<index::KnowhereEngine> {
                ThrowInfo(DataTypeInvalid,
                          "unsupported interim vector field type {}",
                          vec_data_type_);
            });
    }

    AssertInfo(engine != nullptr, "interim vector builder returned no engine");
    std::vector<std::pair<cid_t, std::unique_ptr<index::KnowhereEngine>>>
        result;
    result.emplace_back(std::make_pair(0, std::move(engine)));
    return result;
}

milvus::cachinglayer::Meta*
InterimSealedIndexTranslator::meta() {
    return &meta_;
}

}  // namespace milvus::segcore
