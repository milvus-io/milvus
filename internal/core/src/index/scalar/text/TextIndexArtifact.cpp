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

#include "index/scalar/text/TextIndexArtifact.h"

#include <type_traits>
#include <algorithm>
#include <cctype>
#include <filesystem>
#include <limits>
#include <utility>
#include <vector>
#include <arrow/io/file.h>

#include "common/EasyAssert.h"
#include "common/OpContext.h"
#include "index/Meta.h"
#include "index/scalar/AvocetArtifact.h"
#include "index/scalar/text/TextIndexReader.h"
#include "nlohmann/json.hpp"
#include "storage/artifact/LocalDirectory.h"
#include "storage/artifact/LocalFileUtils.h"
#include "storage/EntryStreamUtils.h"
#include "storage/IndexEntryDirectStreamWriter.h"
#include "storage/PackedIndexFile.h"
#include "storage/RemoteInputStream.h"
#include "storage/RemoteOutputStream.h"
#include "storage/StatusToErrorCode.h"
#include "tantivy-wrapper.h"
#include "tantivy/tokenizer.h"

namespace milvus::index {
namespace {

std::string
SafePrefix(std::string_view unique_id) {
    std::string prefix;
    prefix.reserve(std::min<size_t>(unique_id.size(), 40));
    for (const auto value : unique_id) {
        if (prefix.size() == 40) {
            break;
        }
        const auto byte = static_cast<unsigned char>(value);
        prefix.push_back(
            std::isalnum(byte) || value == '-' || value == '_' ? value : '_');
    }
    return prefix.empty() ? "index" : prefix;
}

std::vector<std::filesystem::path>
IndexFiles(const std::string& directory) {
    auto files = storage::ListLocalFiles(
        directory, storage::LocalEntrySelection::RegularFiles, "text index");
    return files;
}

void
ValidateNullOffsets(const std::vector<size_t>& offsets, int64_t count) {
    size_t previous = 0;
    bool first = true;
    for (const auto offset : offsets) {
        if ((!first && offset <= previous) ||
            offset >= static_cast<size_t>(count)) {
            ThrowInfo(DataFormatBroken,
                      "invalid text null offset {} for count {}",
                      offset,
                      count);
        }
        previous = offset;
        first = false;
    }
}

void
ValidateArtifactState(
    const std::shared_ptr<storage::LocalDirectory>& directory,
    const std::shared_ptr<milvus::tantivy::TantivyIndexWrapper>& engine,
    int64_t count,
    bool reader_file_backed) {
    AssertInfo(engine != nullptr, "text artifact requires a reader engine");
    AssertInfo(count >= 0, "text artifact count must be non-negative");
    AssertInfo(!reader_file_backed || directory != nullptr,
               "file-backed text artifact reader requires a directory owner");
}

}  // namespace

size_t
TextIndexRamPayloadBytes(milvus::tantivy::TantivyIndexWrapper& engine) {
    const auto bytes = engine.index_size_bytes();
    if (bytes > std::numeric_limits<size_t>::max()) {
        ThrowInfo(DataFormatBroken,
                  "RAM text index payload exceeds size_t domain");
    }
    return static_cast<size_t>(bytes);
}

std::shared_ptr<storage::LocalDirectory>
CreateTextIndexDirectory(const std::string& parent,
                         std::string_view unique_id) {
    std::error_code error;
    auto root = parent.empty() ? std::filesystem::temp_directory_path(error)
                               : std::filesystem::path(parent);
    if (error) {
        ThrowInfo(FileCreateFailed,
                  "failed to locate temporary directory for text index: {}",
                  error.message());
    }
    const auto pattern = "text_" + SafePrefix(unique_id) + "_XXXXXX";
    return storage::LocalDirectory::CreateOwned(
        root.string(), pattern.c_str(), "text index");
}

size_t
TextIndexDirectoryBytes(const storage::LocalDirectory& directory) {
    size_t total = 0;
    for (const auto& file : IndexFiles(directory.Path())) {
        std::error_code error;
        const auto bytes = std::filesystem::file_size(file, error);
        if (error) {
            ThrowInfo(FileReadFailed,
                      "failed to inspect text index entry {}: {}",
                      file.string(),
                      error.message());
        }
        if (bytes > std::numeric_limits<size_t>::max() - total) {
            ThrowInfo(DataFormatBroken,
                      "text index directory byte size overflows size_t");
        }
        total += static_cast<size_t>(bytes);
    }
    return total;
}

TextIndexArtifact::TextIndexArtifact(
    std::shared_ptr<storage::LocalDirectory> directory,
    std::shared_ptr<milvus::tantivy::TantivyIndexWrapper> engine,
    std::vector<size_t> null_offsets,
    int64_t count,
    DataType value_type,
    bool reader_file_backed,
    size_t payload_bytes)
    : directory_(std::move(directory)),
      engine_(std::move(engine)),
      null_offsets_(std::move(null_offsets)),
      count_(count),
      value_type_(value_type),
      reader_file_backed_(reader_file_backed),
      payload_bytes_(payload_bytes) {
    ValidateArtifactState(directory_, engine_, count_, reader_file_backed_);
    ValidateNullOffsets(null_offsets_, count_);
}

TextIndexArtifact::TextIndexArtifact(NativeBuild native,
                                     std::vector<size_t> null_offsets,
                                     int64_t count,
                                     DataType value_type)
    : native_(std::move(native)),
      null_offsets_(std::move(null_offsets)),
      count_(count),
      value_type_(value_type) {
    AssertInfo(count >= 0, "text artifact count must be non-negative");
    AssertInfo(native_->scalar_version >= AVOCET_MINIMUM_SCALAR_INDEX_VERSION,
               "native text artifact requires scalar version >= {}",
               AVOCET_MINIMUM_SCALAR_INDEX_VERSION);
    ValidateNullOffsets(null_offsets_, count_);
}

TextIndexArtifact::~TextIndexArtifact() = default;

std::unique_ptr<TextIndexStorage>
TextIndexArtifact::IntoStorage() && {
    if (native_) {
        const auto payload_bytes = native_->result.MemoryUsage();
        auto analyzer = std::make_shared<tantivy::Tokenizer>(
            native_->analyzer_params.empty() ? "{}" : std::string(native_->analyzer_params),
            std::string(native_->analyzer_extra_info));
        auto engine = std::move(native_->result).IntoIndex<avocet::Utf8>(nullptr);
        return std::make_unique<TextIndexStorage>(
            nullptr,
            TextIndexStorage::Native{std::move(engine), std::move(analyzer)},
            std::make_shared<const std::vector<size_t>>(std::move(null_offsets_)),
            count_,
            value_type_,
            false,
            payload_bytes);
    }
    return std::make_unique<TextIndexStorage>(
        std::move(directory_),
        std::move(engine_),
        std::make_shared<const std::vector<size_t>>(std::move(null_offsets_)),
        count_,
        value_type_,
        reader_file_backed_,
        payload_bytes_);
}

std::unique_ptr<TextIndexStorage>
TextIndexArtifact::MaterializeLocalStorage(avocet::LoadConfig config,
                                           milvus::OpContext* context) && {
    const auto token =
        context ? context->cancellation_token : folly::CancellationToken{};
    storage::ThrowIfCancelled(token, "materialize local text index");
    AssertInfo(native_.has_value(),
               "local native text storage requires a native artifact");
    auto directory = CreateTextIndexDirectory(config.local_directory, "native");
    const auto path = directory->Path() + "/index.v3";
    auto opened_output = arrow::io::FileOutputStream::Open(path);
    if (!opened_output.ok())
        ThrowInfo(storage::ArrowStatusToErrorCode(opened_output),
                  "failed to create local text index {}: {}",
                  path,
                  opened_output.status().ToString());
    auto output = std::make_shared<storage::RemoteOutputStream>(
        std::move(opened_output).ValueOrDie());
    storage::IndexEntryDirectStreamWriter writer(output,
                                                 storage::kMinStreamSliceSize);
    SerializeNative(writer, context);
    storage::ThrowIfCancelled(token, "finish local text index");
    writer.Finish();
    const auto file_bytes = writer.GetTotalBytesWritten();
    auto opened_input = arrow::io::ReadableFile::Open(path);
    if (!opened_input.ok())
        ThrowInfo(storage::ArrowStatusToErrorCode(opened_input),
                  "failed to open local text index {}: {}",
                  path,
                  opened_input.status().ToString());
    auto file = storage::PackedIndexFile::Open(
        std::make_shared<storage::RemoteInputStream>(
            std::move(opened_input).ValueOrDie()),
        0,
        {},
        token);
    auto components = OpenAvocetComponents(*file, native_->scalar_version);
    if (!config.local_file_io)
        config.local_file_io = MakeAvocetLocalFileIO(context);
    config.local_directory = config.backing == avocet::CacheBacking::LocalFile
                                 ? directory->Path()
                                 : std::string{};
    auto engine = avocet::OpenInvertedIndex<avocet::Utf8>(
        std::move(components), config, context);
    auto analyzer = std::make_shared<tantivy::Tokenizer>(
        native_->analyzer_params.empty()
            ? "{}"
            : std::string(native_->analyzer_params),
        std::string(native_->analyzer_extra_info));
    storage::ThrowIfCancelled(token, "publish local text storage");
    auto result = std::make_unique<TextIndexStorage>(
        std::move(directory),
        TextIndexStorage::Native{std::move(engine), std::move(analyzer)},
        SharedValidityBitmap::FromValidatedNullOffsets(count_, null_offsets_),
        count_,
        value_type_,
        true,
        file_bytes);
    native_.reset();
    std::vector<size_t>{}.swap(null_offsets_);
    return result;
}

void
TextIndexArtifact::Serialize(storage::FileSink& sink) const {
    if (native_) {
        ThrowInfo(Unsupported, "Avocet text artifacts require a V3 writer");
    }
    SerializeImpl(sink);
}

void
TextIndexArtifact::Serialize(storage::IndexEntryWriter& sink) const {
    if (native_) {
        SerializeNative(sink, nullptr);
        return;
    }
    SerializeImpl(sink);
}

void
TextIndexArtifact::SerializeNative(storage::IndexEntryWriter& sink,
                                   milvus::OpContext* context) const {
    sink.PutMeta(TEXT_ANALYZER,
                 nlohmann::json{{"name", native_->analyzer_name},
                                {"params", native_->analyzer_params},
                                {"extra_info", native_->analyzer_extra_info}});
    WriteAvocetArtifact(
        native_->result, null_offsets_, native_->scalar_version, sink, context);
}

template <typename Output>
void
TextIndexArtifact::SerializeImpl(Output& sink) const {
    // Sealed RAM interim indexes are not exported; the wrapper exposes no
    // RAM-directory serialization API.
    AssertInfo(directory_ != nullptr,
               "sealed RAM text artifacts cannot be serialized");

    const auto files = IndexFiles(directory_->Path());
    AssertInfo(!files.empty(), "text artifact has no Tantivy engine files");
    if constexpr (std::is_same_v<Output, storage::IndexEntryWriter>) {
        std::vector<std::string> file_names;
        file_names.reserve(files.size());
        for (const auto& file : files) {
            file_names.push_back(file.filename().string());
        }
        // V3 text metadata has no family, type, or count markers of its own.
        sink.PutMeta(std::string(FILE_NAMES), nlohmann::json(file_names));
        sink.PutMeta(std::string(HAS_NULL),
                     nlohmann::json(!null_offsets_.empty()));
    }

    storage::WriteEntriesFromLocalFiles(sink, files);
    if (!null_offsets_.empty()) {
        AssertInfo(null_offsets_.size() <=
                       std::numeric_limits<size_t>::max() / sizeof(size_t),
                   "text null-offset byte size overflows size_t");
        sink.WriteEntry(std::string(INDEX_NULL_OFFSET),
                        null_offsets_.data(),
                        null_offsets_.size() * sizeof(size_t));
    }
}

}  // namespace milvus::index
