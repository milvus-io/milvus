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

#include "mmap/VortexColumnGroup.h"

#include <algorithm>
#include <atomic>
#include <filesystem>
#include <limits>
#include <map>
#include <memory>
#include <string_view>
#include <unordered_map>
#include <utility>

#include <fmt/format.h>

#include "arrow/filesystem/filesystem.h"
#include "cachinglayer/Manager.h"
#include "cachinglayer/Translator.h"
#include "cachinglayer/Utils.h"
#include "common/EasyAssert.h"
#include "common/OpContext.h"
#include "common/Utils.h"
#include "mmap/SparseVortexFileSystem.h"
#include "mmap/VortexColumn.h"
#include "segcore/load_resource/LoadResourceFormulas.h"
#include "milvus-storage/column_groups.h"
#include "milvus-storage/filesystem/fs.h"
#include "milvus-storage/format/vortex/vortex_footer_reader.h"
#include "milvus-storage/format/vortex/vortex_planner.h"
#include "milvus-storage/format/vortex/vortex_translater.h"

namespace milvus {

namespace {

std::atomic<uint64_t> g_vortex_sparse_path_generation{0};

std::string
MakeFileBackedSparsePath(const VortexColumnGroup::Options& options,
                         size_t file_index) {
    AssertInfo(!options.mmap_dir_path.empty(),
               "vortex file-backed sparse file requires mmap dir path");
    const auto generation =
        g_vortex_sparse_path_generation.fetch_add(1, std::memory_order_relaxed);
    return (std::filesystem::path(options.mmap_dir_path) / "vortex" /
            fmt::format("seg_{}_cg_{}_file_{}_{}.vortex",
                        options.segment_id,
                        options.column_group_index,
                        file_index,
                        generation))
        .string();
}

[[noreturn]] void
ThrowVortexStatus(const arrow::Status& status,
                  ErrorCode fallback_code,
                  std::string_view action) {
    auto code = fallback_code;
    // TODO(local-format): Preserve structured milvus-storage errors after the
    // storage translator stops stringifying Cell-load failures. This requires
    // the cross-repository construction-site audit; a local IOError mapping
    // would also misclassify Vortex decode failures.
    // The Vortex bridge also uses IOError for decode failures, so the caller
    // owns the fallback classification instead of mapping IOError globally.
    if (status.IsOutOfMemory()) {
        code = ErrorCode::MemAllocateFailed;
    } else if (status.IsCancelled()) {
        code = ErrorCode::FollyCancel;
    }
    ThrowInfo(code, "{}: {}", action, status.ToString());
}

}  // namespace

uint64_t
VortexLoadEstimate::EstimatePayloadBytes(uint64_t fallback) const {
    if (rows == 0) {
        return std::max(file_bytes, fallback);
    }
    if (unsized_rows == 0) {
        return file_bytes;
    }
    // Only extrapolate the part of the projection with missing file sizes.
    const auto missing = segcore::load_resource::ExpandBytes(
        fallback, double(unsized_rows) / rows);
    return std::max(fallback, SaturatingAdd(file_bytes, missing));
}

VortexLoadEstimate
VortexColumnGroup::EstimateLoadCost(
    const milvus_storage::api::ColumnGroup* group,
    size_t field_count,
    std::optional<size_t> reused_files) {
    VortexLoadEstimate physical;
    const auto file_tables =
        SaturatingMultiply(field_count, VortexColumn::FileStateSize());
    physical.metadata_bytes =
        SaturatingAdd(sizeof(VortexColumnGroup),
                      SaturatingMultiply(field_count, sizeof(VortexColumn)));
    if (reused_files) {
        physical.metadata_bytes =
            SaturatingAdd(physical.metadata_bytes,
                          SaturatingMultiply(*reused_files, file_tables));
        return physical;
    }
    if (!group) {
        return physical;
    }
    const auto& files = group->files;
    // Each file owns a planner per distinct physical column. Variable
    // cell metadata is approximated by the serialized footer size.
    using Planner = milvus_storage::vortex::VortexPlanner;
    using Entry =
        decltype(VortexColumnGroup::FileState::field_plans)::value_type;
    // Slices contribute logical rows but share one file, footer and
    // set of planners per physical path within this projection.
    struct Source {
        uint64_t rows = 0;
        uint64_t size = 0;
        uint64_t footer = 0;
    };
    std::unordered_map<std::string_view, Source> sources;
    sources.reserve(files.size());
    for (const auto& file : files) {
        auto [it, inserted] = sources.try_emplace(file.path);
        auto& source = it->second;
        // The first slice opens the file, even with a zero hint.
        if (inserted) {
            source.footer =
                file.Get<uint64_t>(milvus_storage::api::kPropertyFooterSize, 0);
        }
        const auto size =
            file.Get<uint64_t>(milvus_storage::api::kPropertyFileSize, 0);
        source.size = std::max(source.size, size);
        const auto rows =
            file.start_index >= 0 && file.end_index > file.start_index
                ? static_cast<uint64_t>(file.end_index - file.start_index)
                : 0;
        source.rows = SaturatingAdd(source.rows, rows);
    }
    physical.metadata_bytes = SaturatingAdd(
        physical.metadata_bytes,
        SaturatingMultiply(files.size(),
                           sizeof(VortexColumnGroup::Slice) + sizeof(int64_t)));
    // A disjoint slice contributes two live row_deltas nodes until
    // the sweep. Allow three links and a padded color per tree node.
    constexpr auto endpoint_bytes =
        sizeof(std::pair<const uint64_t, int64_t>) + 4 * sizeof(void*);
    physical.coverage_scratch =
        SaturatingAdd(physical.coverage_scratch,
                      SaturatingMultiply(files.size(), 2 * endpoint_bytes));
    const auto columns = group->columns.size();
    physical.metadata_bytes =
        SaturatingAdd(physical.metadata_bytes,
                      SaturatingMultiply(sources.size(), file_tables));
    const auto planners =
        SaturatingMultiply(sources.size(), columns ? columns : field_count);
    physical.metadata_bytes = SaturatingAdd(
        physical.metadata_bytes,
        SaturatingMultiply(planners, sizeof(Planner) + sizeof(Entry)));
    for (const auto& [_, source] : sources) {
        auto [rows, size, footer] = source;
        physical.rows = SaturatingAdd(physical.rows, rows);
        if (!size) {
            physical.unsized_rows = SaturatingAdd(physical.unsized_rows, rows);
        }
        physical.file_bytes = SaturatingAdd(physical.file_bytes, size);
        if (!footer) {
            // Mirror VortexFooterReader's initial tail read. Retries
            // can grow it if the manifest omits a larger footer.
            constexpr uint64_t initial_tail = 256 * 1024;
            footer = size ? std::min(size, initial_tail) : initial_tail;
        }
        physical.metadata_bytes = SaturatingAdd(
            physical.metadata_bytes,
            SaturatingAdd(
                sizeof(VortexColumnGroup::FileState) +
                    sizeof(milvus_storage::vortex::VortexFooterReader) +
                    sizeof(milvus_storage::vortex::VortexPlanner),
                footer));
    }
    return physical;
}

VortexColumnGroup::VortexColumnGroup(
    const std::vector<FileInfo>& files,
    std::shared_ptr<const milvus_storage::api::Properties> properties,
    const std::vector<std::string>& field_names,
    size_t logical_field_count,
    CacheWarmupPolicy cache_warmup_policy,
    milvus::OpContext* op_ctx)
    : VortexColumnGroup(files,
                        std::move(properties),
                        field_names,
                        logical_field_count,
                        cache_warmup_policy,
                        op_ctx,
                        Options{}) {
}

VortexColumnGroup::VortexColumnGroup(
    const std::vector<FileInfo>& files,
    std::shared_ptr<const milvus_storage::api::Properties> properties,
    const std::vector<std::string>& field_names,
    size_t logical_field_count,
    CacheWarmupPolicy cache_warmup_policy,
    milvus::OpContext* op_ctx,
    Options options)
    : physical_(std::make_shared<PhysicalGroup>()),
      num_fields_(logical_field_count) {
    physical_->options = options;
    physical_->warmup = cache_warmup_policy;
    AssertInfo(properties != nullptr, "vortex properties is null");
    AssertInfo(!files.empty(), "vortex column group has no files");
    AssertInfo(!field_names.empty(), "vortex column group has no fields");
    AssertInfo(logical_field_count > 0,
               "vortex column group has no logical fields");
    size_t work = 0;
    const auto check_cancelled = [&](bool force = false) {
        if (op_ctx && (force || ++work % 4096 == 0) &&
            op_ctx->cancellation_token.isCancellationRequested()) {
            ThrowInfo(ErrorCode::FollyCancel,
                      "Vortex group load cancelled for segment {}",
                      options.segment_id);
        }
    };
    check_cancelled(true);
    auto reader_properties =
        std::make_shared<milvus_storage::api::Properties>(*properties);
    (*reader_properties)[PROPERTY_READER_VORTEX_SPLIT_ROW_INDICES] =
        std::string("true");
    physical_->slices.reserve(files.size());
    physical_->boundaries.reserve(files.size() + 1);
    physical_->boundaries.push_back(0);
    int64_t row_prefix = 0;
    struct Source {
        size_t index;
        uint64_t selected_rows = 0;
        std::map<uint64_t, int64_t> row_deltas{};
    };
    std::unordered_map<std::string_view, Source> sources;

    for (size_t file_index = 0; file_index < files.size(); ++file_index) {
        const auto& file = files[file_index];
        if (file.start_index < 0 || file.end_index <= file.start_index) {
            ThrowInfo(ErrorCode::DataFormatBroken,
                      "vortex file {} has invalid row range [{}, {})",
                      file.path,
                      file.start_index,
                      file.end_index);
        }
        const auto rows = file.end_index - file.start_index;
        if (rows > std::numeric_limits<int64_t>::max() - row_prefix) {
            ThrowInfo(ErrorCode::DataFormatBroken,
                      "vortex manifest row count overflows at file {}",
                      file.path);
        }
        const auto [it, inserted] =
            sources.try_emplace(file.path, Source{physical_->files.size()});
        check_cancelled(inserted);
        auto& source = it->second;
        const auto add_slice = [&](const auto& planner) {
            const auto file_rows = planner.rows();
            if (static_cast<uint64_t>(file.end_index) > file_rows) {
                ThrowInfo(
                    ErrorCode::DataFormatBroken,
                    "vortex file {} row range [{}, {}) exceeds {} file rows",
                    file.path,
                    file.start_index,
                    file.end_index,
                    file_rows);
            }
            // Adjacent slices cancel at their shared endpoint, even for
            // partial coverage and out-of-order manifest entries.
            const auto add_delta = [&](uint64_t row, int64_t delta) {
                auto it = source.row_deltas.try_emplace(row, 0).first;
                if ((it->second += delta) == 0) {
                    source.row_deltas.erase(it);
                }
            };
            add_delta(file.start_index, 1);
            add_delta(file.end_index, -1);
            source.selected_rows += rows;
        };
        physical_->slices.push_back({source.index, file.start_index});
        row_prefix += rows;
        physical_->boundaries.push_back(row_prefix);
        const auto file_size =
            file.Get<uint64_t>(milvus_storage::api::kPropertyFileSize, 0);
        if (!inserted) {
            // footer_size is a tail-read hint and may include V2 ZoneMaps.
            const auto bytes =
                physical_->files[source.index].footer_reader->file_size();
            if (file_size != 0 && file_size != bytes) {
                ThrowInfo(ErrorCode::DataFormatBroken,
                          "vortex file {} has conflicting sizes {} and {}",
                          file.path,
                          bytes,
                          file_size);
            }
            add_slice(*physical_->files[source.index]
                           .field_plans.begin()
                           ->second.planner);
            continue;
        }

        auto fs_result = milvus_storage::FilesystemCache::getInstance().get(
            properties, file.path);
        if (!fs_result.ok()) {
            ThrowVortexStatus(fs_result.status(),
                              ErrorCode::FileOpenFailed,
                              fmt::format("failed to get filesystem for vortex "
                                          "file {}",
                                          file.path));
        }
        auto uri_result = milvus_storage::StorageUri::Parse(file.path);
        if (!uri_result.ok()) {
            ThrowVortexStatus(
                uri_result.status(),
                ErrorCode::PathInvalid,
                fmt::format("failed to parse vortex file uri {}", file.path));
        }

        FileState state;
        state.reader_properties = reader_properties;
        state.path = file.path;
        const auto resolved_path = uri_result.ValueOrDie().key;
        auto source_fs = fs_result.ValueOrDie();
        state.sparse_path = MakeSparseVortexPath(resolved_path);
        // TODO(local-format): Each source file currently retains its sparse
        // backing for the ColumnGroup lifetime because footer planning and
        // later Cell fills share it. Add pooling and resource accounting before
        // targeting segments with very large file counts.
        SparseVortexFileSystemOptions sparse_options;
        sparse_options.backing = options.sparse_file_backing;
        sparse_options.mmap_populate = options.mmap_populate;
        if (options.sparse_file_backing != SparseVortexFileBacking::Memory) {
            sparse_options.file_path =
                MakeFileBackedSparsePath(options, file_index);
        }
        state.sparse_fs = MakeSparseVortexFileSystem(state.sparse_path,
                                                     std::move(sparse_options));
        state.footer_reader =
            std::make_shared<milvus_storage::vortex::VortexFooterReader>(
                state.sparse_fs,
                state.sparse_path,
                resolved_path,
                file_size,
                file.Get<uint64_t>(milvus_storage::api::kPropertyFooterSize,
                                   0));
        // TODO(local-format): Thread OpContext into footer and later remote
        // range reads after milvus-storage exposes context-aware APIs. The
        // current API only permits cancellation checks around, not during, IO.
        check_cancelled(true);
        auto open_status = state.footer_reader->Open(source_fs);
        if (!open_status.ok()) {
            ThrowVortexStatus(
                open_status,
                ErrorCode::DataFormatBroken,
                fmt::format("failed to open vortex file {}", file.path));
        }

        // The footer source handle ends with Open. The translator below opens
        // its data handle on the same FS and disables Talon for load_open.

        check_cancelled(true);
        auto cell_metas_result =
            milvus_storage::vortex::BuildVortexGroupCellMetas(
                state.footer_reader, field_names);
        if (!cell_metas_result.ok()) {
            ThrowVortexStatus(
                cell_metas_result.status(),
                ErrorCode::DataFormatBroken,
                fmt::format("failed to build vortex group cell metas for file "
                            "{}",
                            file.path));
        }
        auto cell_metas = std::move(cell_metas_result).ValueOrDie();

        auto planner_result = milvus_storage::vortex::VortexPlanner::MakeGroup(
            state.footer_reader, cell_metas);
        if (!planner_result.ok()) {
            ThrowVortexStatus(
                planner_result.status(),
                ErrorCode::DataFormatBroken,
                fmt::format("failed to create vortex group planner for file {}",
                            file.path));
        }
        auto planner = std::move(planner_result).ValueOrDie();
        add_slice(*planner);

        state.field_plans.reserve(field_names.size());
        for (const auto& field_name : field_names) {
            check_cancelled(true);
            if (state.field_plans.contains(field_name)) {
                continue;
            }
            auto field_cell_metas_result =
                milvus_storage::vortex::BuildVortexCellMetas(
                    state.footer_reader, field_name);
            if (!field_cell_metas_result.ok()) {
                ThrowVortexStatus(field_cell_metas_result.status(),
                                  ErrorCode::DataFormatBroken,
                                  fmt::format("failed to build vortex cell "
                                              "metas for field {} file {}",
                                              field_name,
                                              file.path));
            }
            auto field_planner_result =
                milvus_storage::vortex::VortexPlanner::Make(
                    state.footer_reader,
                    field_name,
                    std::move(field_cell_metas_result).ValueOrDie());
            if (!field_planner_result.ok()) {
                ThrowVortexStatus(
                    field_planner_result.status(),
                    ErrorCode::DataFormatBroken,
                    fmt::format(
                        "failed to create vortex planner for field {} file {}",
                        field_name,
                        file.path));
            }
            auto field_planner = std::move(field_planner_result).ValueOrDie();
            if (field_planner->rows() != planner->rows()) {
                ThrowInfo(ErrorCode::DataFormatBroken,
                          "vortex field {} rows {} does not match column "
                          "group rows {} for file {}",
                          field_name,
                          field_planner->rows(),
                          planner->rows(),
                          file.path);
            }
            const auto& field_cells = field_planner->cell_metas();
            const auto& group_cells = planner->cell_metas();
            if (field_cells.size() != group_cells.size()) {
                ThrowInfo(ErrorCode::DataFormatBroken,
                          "vortex field {} cells {} does not match column "
                          "group cells {} for file {}",
                          field_name,
                          field_cells.size(),
                          group_cells.size(),
                          file.path);
            }
            // Make and MakeGroup already validate cell_id == index in storage.
            // Matching row ranges makes those indexes interchangeable here.
            for (size_t cell_id = 0; cell_id < field_cells.size(); ++cell_id) {
                check_cancelled();
                if (field_cells[cell_id].row_offset !=
                        group_cells[cell_id].row_offset ||
                    field_cells[cell_id].row_count !=
                        group_cells[cell_id].row_count) {
                    ThrowInfo(ErrorCode::DataFormatBroken,
                              "vortex field {} cell {} row range [{}, {}) "
                              "does not match column group [{}, {}) for "
                              "file {}",
                              field_name,
                              cell_id,
                              field_cells[cell_id].row_offset,
                              field_cells[cell_id].row_offset +
                                  field_cells[cell_id].row_count,
                              group_cells[cell_id].row_offset,
                              group_cells[cell_id].row_offset +
                                  group_cells[cell_id].row_count,
                              file.path);
                }
            }
            state.field_plans[field_name].planner = std::move(field_planner);
        }

        // TODO(local-format): Pass backing to storage when its translator can
        // account mmap Cells as disk usage; it currently reports memory only.
        auto translater_result = milvus_storage::vortex::VortexTranslater::Make(
            std::move(cell_metas),
            source_fs,
            resolved_path,
            state.sparse_fs,
            state.sparse_path,
            cache_warmup_policy);
        if (!translater_result.ok()) {
            ThrowVortexStatus(
                translater_result.status(),
                ErrorCode::FileOpenFailed,
                fmt::format(
                    "failed to create vortex group translator for file {}",
                    file.path));
        }
        std::unique_ptr<
            cachinglayer::Translator<milvus_storage::vortex::VortexCellGuard>>
            translater = std::move(translater_result).ValueOrDie();
        state.slot = cachinglayer::Manager::GetInstance().CreateCacheSlot(
            std::move(translater), op_ctx);
        physical_->files.emplace_back(std::move(state));
    }
    // Charge each file once, but estimate output only for its logical rows.
    // Sum slices before rounding so splitting a file cannot change the estimate.
    for (auto& [_, source] : sources) {
        check_cancelled(true);
        auto& state = physical_->files[source.index];
        // Sweep slice endpoints once. Overlap counts for output rows, but each
        // Cell must be pinned once even when the file occurs repeatedly.
        physical_->file_size += state.footer_reader->file_size();
        state.selected_rows = source.selected_rows;
        const auto& planner = *state.field_plans.begin()->second.planner;
        const auto& cells = planner.cell_metas();
        if (source.row_deltas.size() == 2 &&
            source.row_deltas.begin()->second == 1 &&
            source.selected_rows == planner.rows()) {
            continue;
        }
        auto cell = cells.begin();
        uint64_t row = 0;
        int64_t copies = 0;
        for (const auto& [end, delta] : source.row_deltas) {
            check_cancelled();
            // Seek across unselected gaps; adjacent Cells advance sequentially.
            if (copies && cell->row_offset + cell->row_count < row) {
                cell = std::ranges::upper_bound(
                    cell, cells.end(), row, {}, [](const auto& meta) {
                        return meta.row_offset + meta.row_count;
                    });
            }
            while (copies && row < end) {
                check_cancelled();
                while (cell->row_offset + cell->row_count <= row) {
                    check_cancelled();
                    ++cell;
                }
                if (state.selected_cells.empty() ||
                    state.selected_cells.back() != cell->cell_id) {
                    state.selected_cells.push_back(cell->cell_id);
                    state.rows_per_cell.push_back(0);
                }
                const auto next =
                    std::min(end, cell->row_offset + cell->row_count);
                state.rows_per_cell.back() += (next - row) * copies;
                row = next;
            }
            row = end;
            copies += delta;
        }
    }
    check_cancelled(true);
}

__int128
VortexColumnGroup::FileState::FieldPlan::SelectedBytes(
    const FileState& file, const OpContext* op_ctx) const {
    if (file.rows_per_cell.empty()) {
        return planner->memory_bytes();
    }
    // Only projected variable-width fields need this. Aliases and concurrent
    // reopen generations can share the same physical file.
    std::call_once(estimate_once_, [&] {
        // A cancelled call_once attempt must leave no partial estimate.
        __int128 selected = 0;
        for (size_t i = 0; i < file.rows_per_cell.size(); ++i) {
            if (op_ctx && i % 4096 == 0 &&
                op_ctx->cancellation_token.isCancellationRequested()) {
                ThrowInfo(ErrorCode::FollyCancel,
                          "Vortex size estimate cancelled for file {}",
                          file.path);
            }
            const auto& meta = planner->cell_metas()[file.selected_cells[i]];
            const auto bytes = std::max(meta.memory_bytes, meta.storage_bytes);
            selected += static_cast<__int128>(bytes) * file.rows_per_cell[i] /
                        meta.row_count;
        }
        selected_bytes_ = selected;
    });
    return selected_bytes_;
}

const VortexColumnGroup::FileState::FieldPlan&
VortexColumnGroup::FileState::PlanFor(const std::string& field_name) const {
    const auto it = field_plans.find(field_name);
    AssertInfo(it != field_plans.end(),
               "vortex field {} has no planner in file {}",
               field_name,
               path);
    return it->second;
}

VortexColumnGroup::PhysicalGroup::~PhysicalGroup() {
    // A staged drop can share even the same proxy with a live read state.
    for (const auto& file : files) {
        file.slot->CancelWarmup();
    }
}

bool
VortexColumnGroup::CanReproject(CacheWarmupPolicy warmup,
                                const Options& options) const {
    // The group index names a newly created file; a reorder does not move it.
    const auto& current = physical_->options;
    return physical_->warmup == warmup &&
           current.sparse_file_backing == options.sparse_file_backing &&
           current.mmap_populate == options.mmap_populate &&
           current.mmap_dir_path == options.mmap_dir_path &&
           current.segment_id == options.segment_id;
}

std::shared_ptr<VortexColumnGroup>
VortexColumnGroup::Reproject(size_t logical_field_count) const {
    auto projection = std::make_shared<VortexColumnGroup>(*this);
    projection->num_fields_ = logical_field_count;
    return projection;
}

void
VortexColumnGroup::ManualEvictCache() const {
    for (const auto& file : physical_->files) {
        file.slot->ManualEvictAll();
    }
}

const VortexColumnGroup::FileState&
VortexColumnGroup::FileForSlice(size_t slice_index) const {
    AssertInfo(slice_index < physical_->slices.size(),
               "vortex slice index {} out of range {}",
               slice_index,
               physical_->slices.size());
    return physical_->files[physical_->slices[slice_index].file_index];
}

std::shared_ptr<
    cachinglayer::CellAccessor<milvus_storage::vortex::VortexCellGuard>>
VortexColumnGroup::FileState::PinCells(
    milvus::OpContext* op_ctx, const std::vector<uint64_t>& cell_ids) const {
    std::vector<cachinglayer::cid_t> cids;
    cids.reserve(cell_ids.size());
    for (auto cell_id : cell_ids) {
        cids.emplace_back(static_cast<cachinglayer::cid_t>(cell_id));
    }
    return cachinglayer::SemiInlineGet(slot->PinCells(op_ctx, cids));
}

const std::vector<VortexColumnGroup::FileState>&
VortexColumnGroup::files() const {
    return physical_->files;
}

const std::vector<int64_t>&
VortexColumnGroup::num_rows_until_chunk() const {
    return physical_->boundaries;
}

int64_t
VortexColumnGroup::num_rows() const {
    return physical_->boundaries.back();
}

size_t
VortexColumnGroup::file_size() const {
    return physical_->file_size;
}

size_t
VortexColumnGroup::num_fields() const {
    return num_fields_;
}

}  // namespace milvus
