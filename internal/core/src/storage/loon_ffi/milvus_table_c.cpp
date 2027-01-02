// Copyright 2023 Zilliz
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <limits>
#include <map>
#include <nlohmann/json.hpp>
#include <stdexcept>
#include <string>
#include <unordered_set>
#include <utility>
#include <vector>

#include "milvus-storage/common/config.h"
#include "milvus-storage/ffi_c.h"
#include "milvus-storage/ffi_internal/bridge.h"
#include "milvus-storage/ffi_internal/ffi_error_code.h"
#include "milvus-storage/ffi_internal/result.h"
#include "milvus-storage/filesystem/fs.h"
#include "storage/loon_ffi/loon_error_code.h"
#include "storage/loon_ffi/util.h"
#include "storage/StatusToErrorCode.h"
#include "common/CGoCatch.h"
#include "common/EasyAssert.h"

namespace {

// This adapter builds milvus-table target manifests from source StorageV3
// manifests. It intentionally talks to milvus-storage only through the public C
// FFI so URI-aware transaction open and manifest serialization stay owned by
// milvus-storage.

constexpr const char* kMilvusTableSourceManifestPathProperty =
    "milvus_table.source_manifest_path";
constexpr const char* kMilvusTableSourceRowCountProperty =
    "milvus_table.source_row_count";

struct TransactionGuard {
    LoonTransactionHandle handle = 0;

    TransactionGuard() = default;
    TransactionGuard(const TransactionGuard&) = delete;
    TransactionGuard&
    operator=(const TransactionGuard&) = delete;

    ~TransactionGuard() {
        if (handle != 0) {
            loon_transaction_destroy(handle);
        }
    }
};

struct ManifestGuard {
    LoonManifest* manifest = nullptr;

    ManifestGuard() = default;
    ManifestGuard(const ManifestGuard&) = delete;
    ManifestGuard&
    operator=(const ManifestGuard&) = delete;

    ManifestGuard(ManifestGuard&& other) noexcept : manifest(other.manifest) {
        other.manifest = nullptr;
    }

    ManifestGuard&
    operator=(ManifestGuard&& other) noexcept {
        if (this != &other) {
            if (manifest != nullptr) {
                loon_manifest_destroy(manifest);
            }
            manifest = other.manifest;
            other.manifest = nullptr;
        }
        return *this;
    }

    ~ManifestGuard() {
        if (manifest != nullptr) {
            loon_manifest_destroy(manifest);
        }
    }
};

void
FreeOwnedColumnGroups(LoonColumnGroups* groups) {
    if (groups == nullptr) {
        return;
    }
    if (groups->column_group_array != nullptr) {
        for (uint32_t i = 0; i < groups->num_of_column_groups; ++i) {
            auto& group = groups->column_group_array[i];
            if (group.columns != nullptr) {
                for (uint32_t j = 0; j < group.num_of_columns; ++j) {
                    free(const_cast<char*>(group.columns[j]));
                }
                free(const_cast<char**>(group.columns));
            }
            free(const_cast<char*>(group.format));
            if (group.files != nullptr) {
                for (uint32_t j = 0; j < group.num_of_files; ++j) {
                    auto& file = group.files[j];
                    free(const_cast<char*>(file.path));
                    if (file.property_keys != nullptr) {
                        for (uint32_t k = 0; k < file.num_properties; ++k) {
                            free(const_cast<char*>(file.property_keys[k]));
                        }
                        free(const_cast<char**>(file.property_keys));
                    }
                    if (file.property_values != nullptr) {
                        for (uint32_t k = 0; k < file.num_properties; ++k) {
                            free(const_cast<char*>(file.property_values[k]));
                        }
                        free(const_cast<char**>(file.property_values));
                    }
                }
                free(group.files);
            }
        }
        free(groups->column_group_array);
    }
    free(groups);
}

struct OwnedColumnGroups {
    LoonColumnGroups* groups = nullptr;

    OwnedColumnGroups() = default;
    OwnedColumnGroups(const OwnedColumnGroups&) = delete;
    OwnedColumnGroups&
    operator=(const OwnedColumnGroups&) = delete;

    OwnedColumnGroups(OwnedColumnGroups&& other) noexcept
        : groups(other.groups) {
        other.groups = nullptr;
    }

    ~OwnedColumnGroups() {
        FreeOwnedColumnGroups(groups);
    }
};

// Carries the ORIGINAL loon err_code alongside the classified segcore code.
// This file is itself a C-ABI export layer whose tail returns a LoonFFIResult,
// and RETURN_EXCEPTION is hardcoded to LOON_GOT_EXCEPTION(5) -- so a plain
// SegcoreError would still reach Go as 5 (non-retryable) no matter what code
// it carried. Keeping the raw code lets the tail hand it back unchanged.
class LoonFFIError : public milvus::SegcoreError {
 public:
    LoonFFIError(int loon_code, milvus::ErrorCode code, const std::string& msg)
        : milvus::SegcoreError(code, msg), loon_code_(loon_code) {
    }

    int
    loon_code() const {
        return loon_code_;
    }

 private:
    int loon_code_;
};

// Empty input is the legacy physical-column contract. Bound imports validate
// the complete mapping once and use the inverse for projection and stat keys.
std::map<std::string, std::string>
ParseFieldIDMapping(const char* encoded,
                    const std::unordered_set<std::string>& source_columns) {
    if (encoded == nullptr || encoded[0] == '\0') {
        return {};
    }
    auto invalid = [](const std::string& message) {
        throw LoonFFIError(
            LOON_INVALID_ARGS,
            milvus::storage::LoonErrCodeToErrorCode(LOON_INVALID_ARGS),
            "milvus-table field ID mapping: " + message);
    };
    MilvusTableFieldIdMapping mapping;
    try {
        mapping = ParseMilvusTableFieldIdMapping(encoded);
    } catch (const milvus::SegcoreError& error) {
        if (error.get_error_code() != milvus::ErrorCode::DataFormatBroken) {
            throw;
        }
        invalid(error.what());
    }
    std::map<std::string, std::string> physical_to_target;
    for (const auto& [physical, target] : mapping.target_fields) {
        physical_to_target.emplace(physical, std::to_string(target));
    }
    for (const auto& column : source_columns) {
        if (physical_to_target.find(column) == physical_to_target.end()) {
            invalid("missing source column " + column);
        }
    }
    return physical_to_target;
}

void
ThrowIfFFIError(LoonFFIResult result, const std::string& context) {
    if (loon_ffi_is_success(&result) != 0) {
        loon_ffi_free_result(&result);
        return;
    }

    const char* msg = loon_ffi_get_errmsg(&result);
    std::string detail = msg != nullptr ? msg : "unknown error";
    const int err_code = result.err_code;
    loon_ffi_free_result(&result);
    throw LoonFFIError(err_code,
                       milvus::storage::LoonErrCodeToErrorCode(err_code),
                       fmt::format("{}: {}", context, detail));
}

char*
DupString(const std::string& value) {
    auto* copied = strdup(value.c_str());
    if (copied == nullptr) {
        ThrowInfo(milvus::ErrorCode::MemAllocateFailed, "allocation failed");
    }
    return copied;
}

std::string
TrimSlashes(std::string value) {
    while (!value.empty() && value.front() == '/') {
        value.erase(value.begin());
    }
    while (!value.empty() && value.back() == '/') {
        value.pop_back();
    }
    return value;
}

std::string
FindExtfsProperty(const LoonProperties* properties, const std::string& suffix) {
    if (properties == nullptr || properties->properties == nullptr) {
        return "";
    }
    for (size_t i = 0; i < properties->count; ++i) {
        const auto& property = properties->properties[i];
        if (property.key == nullptr || property.value == nullptr) {
            continue;
        }
        std::string key(property.key);
        if (key.rfind("extfs.", 0) == 0 && key.size() >= suffix.size() &&
            key.compare(key.size() - suffix.size(), suffix.size(), suffix) ==
                0) {
            return property.value;
        }
    }
    return "";
}

std::string
MakeStorageUri(const milvus_storage::StorageUri& uri, bool include_address) {
    auto result = milvus_storage::StorageUri::Make(uri, include_address);
    if (!result.ok()) {
        ThrowInfo(milvus::storage::ArrowStatusToErrorCode(result),
                  "make storage URI: {}",
                  result.status().ToString());
    }
    return result.ValueOrDie();
}

milvus_storage::StorageUri
ParseStorageUri(const std::string& uri, bool include_address) {
    auto result = milvus_storage::StorageUri::Parse(uri, include_address);
    if (!result.ok()) {
        ThrowInfo(milvus::storage::ArrowStatusToErrorCode(result),
                  "parse storage URI {}: {}",
                  uri,
                  result.status().ToString());
    }
    return result.ValueOrDie();
}

bool
TryParseStorageUri(const std::string& uri,
                   bool include_address,
                   milvus_storage::StorageUri& parsed) {
    auto result = milvus_storage::StorageUri::Parse(uri, include_address);
    if (!result.ok()) {
        return false;
    }
    parsed = result.ValueOrDie();
    return true;
}

std::string
NormalizeExtfsAddress(const std::string& address) {
    if (address.empty()) {
        return "";
    }
    // StorageUri normalizes HTTP(S) addresses while building a URI; dummy
    // bucket/key let us reuse that behavior for the endpoint-only extfs address.
    milvus_storage::StorageUri uri;
    uri.scheme = "s3";
    uri.address = address;
    uri.bucket_name = "__bucket__";
    uri.key = "__key__";
    auto normalized_uri = ParseStorageUri(MakeStorageUri(uri, true), true);
    return normalized_uri.address;
}

std::string
NormalizeExternalPathForStorage(const std::string& source_path,
                                const LoonProperties* properties) {
    if (properties == nullptr) {
        return source_path;
    }

    auto uri = ParseStorageUri(source_path, false);
    if (uri.IsRelativeUri()) {
        return source_path;
    }
    auto bucket_name = FindExtfsProperty(properties, ".bucket_name");
    auto address_host =
        NormalizeExtfsAddress(FindExtfsProperty(properties, ".address"));
    if (bucket_name.empty() || address_host.empty() ||
        uri.bucket_name != bucket_name || address_host == uri.bucket_name) {
        return source_path;
    }

    uri.address = address_host;
    return MakeStorageUri(uri, true);
}

bool
HasExternalSource(const char* external_source) {
    return external_source != nullptr && external_source[0] != '\0';
}

// milvus-storage reads a path without a URI scheme through this cluster's own
// storage (the fs.* properties), and a URI only through the extfs.*
// filesystems; see FilesystemCache::resolve_config. A string that
// StorageUri::Parse rejects cannot be opened; it is not a URI either.
bool
IsExternalStorageUri(const std::string& path) {
    auto parsed = milvus_storage::StorageUri::Parse(path);
    return parsed.ok() && parsed.ValueOrDie().IsAbsoluteUri();
}

// A path named by an external source must never be read through this cluster's
// own storage, and must not turn into a path without a scheme in a later
// reader:
// - a string that StorageUri::Parse rejects cannot be opened as it is, but a
//   manifest reader joins a path it does not see as a URI under the manifest
//   base path, and the joined path has no scheme;
// - a URI whose key starts with '/' (an empty segment after the bucket, or an
//   encoded '/') becomes an absolute path without a scheme when a Go reader
//   strips the extfs bucket from it.
bool
RoutesToClusterStorage(const std::string& path) {
    auto parsed = milvus_storage::StorageUri::Parse(path);
    if (!parsed.ok()) {
        return true;
    }
    const auto& uri = parsed.ValueOrDie();
    return uri.IsRelativeUri() || (!uri.key.empty() && uri.key.front() == '/');
}

bool
IsLexicallyNormalPath(const std::string& path) {
    return !path.empty() &&
           std::filesystem::path(path).lexically_normal().generic_string() ==
               path;
}

// Reports whether path names a file under <base>/_data/, where base is the
// base path of a segment manifest in this cluster's storage. Milvus writes the
// files there for that segment only: column groups of function output fields,
// which a refresh of a milvus-table collection wrote before such fields were
// rejected, and column groups that a backfill commits. DataCoord accepts the
// same paths from a backfill, subdirectories of _data/ included. Both strings
// must already be in lexical normal form, so that the prefix comparison sees
// the exact path that milvus-storage opens; a path whose meaning depends on
// how a filesystem resolves empty, "." or ".." segments is rejected rather
// than normalized.
bool
IsSegmentOwnDataFile(const std::string& path, const std::string& base) {
    if (!RoutesToClusterStorage(path) || !RoutesToClusterStorage(base) ||
        !IsLexicallyNormalPath(base) || !IsLexicallyNormalPath(path)) {
        return false;
    }
    const std::string prefix = base + "/_data/";
    return path.compare(0, prefix.size(), prefix) == 0 && path.back() != '/';
}

// A milvus-table source is a Milvus snapshot, whose column groups Milvus wrote
// in one of these formats. Readers of some formats, such as Iceberg, open
// more files that a file's properties name, and choose a filesystem for each
// of those paths again.
bool
IsMilvusTableSourceFormat(const std::string& format) {
    return format == LOON_FORMAT_PARQUET || format == LOON_FORMAT_VORTEX;
}

void
CheckMilvusTableSourceFormat(const std::string& format) {
    if (!IsMilvusTableSourceFormat(format)) {
        throw LoonFFIError(
            LOON_INVALID_ARGS,
            milvus::storage::LoonErrCodeToErrorCode(LOON_INVALID_ARGS),
            "milvus-table source column group format must be " +
                std::string(LOON_FORMAT_PARQUET) + " or " +
                std::string(LOON_FORMAT_VORTEX) + ": " + format);
    }
}

void
CheckExternalSourcePath(const std::string& resolved_path,
                        const std::string& source_path) {
    if (RoutesToClusterStorage(resolved_path)) {
        throw LoonFFIError(
            LOON_INVALID_ARGS,
            milvus::storage::LoonErrCodeToErrorCode(LOON_INVALID_ARGS),
            "milvus-table source path must be stored in the external "
            "source storage: " +
                source_path);
    }
}

std::string
ResolveRelativeSourcePath(const std::string& source_path,
                          const char* external_source,
                          const LoonProperties* properties) {
    if (!HasExternalSource(external_source) || properties == nullptr) {
        ThrowInfo(
            milvus::ErrorCode::UnexpectedError,
            "{}",
            std::string(
                "milvus-table relative source path requires external_source: " +
                source_path));
    }

    auto source = ParseStorageUri(external_source, false);
    if (source.IsRelativeUri()) {
        ThrowInfo(
            milvus::ErrorCode::UnexpectedError,
            "{}",
            std::string("milvus-table external_source must be a storage URI: " +
                        std::string(external_source)));
    }
    auto bucket_name = FindExtfsProperty(properties, ".bucket_name");
    if (bucket_name.empty()) {
        ThrowInfo(milvus::ErrorCode::UnexpectedError,
                  "{}",
                  std::string("milvus-table relative source path requires "
                              "extfs bucket_name: " +
                              source_path));
    }
    auto address_host =
        NormalizeExtfsAddress(FindExtfsProperty(properties, ".address"));

    milvus_storage::StorageUri resolved;
    resolved.scheme = source.scheme;
    resolved.bucket_name = bucket_name;
    resolved.key = TrimSlashes(source_path);
    if (!address_host.empty()) {
        resolved.address = address_host;
        return MakeStorageUri(resolved, true);
    }

    if (source.bucket_name == bucket_name) {
        return MakeStorageUri(resolved, false);
    }

    milvus_storage::StorageUri source_with_address;
    if (TryParseStorageUri(external_source, true, source_with_address) &&
        source_with_address.IsAbsoluteUri() &&
        source_with_address.bucket_name == bucket_name &&
        !source_with_address.address.empty()) {
        resolved.address = source_with_address.address;
        return MakeStorageUri(resolved, true);
    }

    resolved.bucket_name = source.bucket_name;
    return MakeStorageUri(resolved, false);
}

// Resolves a path recorded by a milvus-table source to the path the target
// manifest records. With an external source, the result is always a URI of
// the external source storage.
std::string
MakeExternalUriForSourcePath(const std::string& source_path,
                             const char* external_source,
                             const LoonProperties* properties) {
    if (source_path.empty()) {
        return source_path;
    }
    std::string resolved;
    auto path_uri = ParseStorageUri(source_path, false);
    if (path_uri.IsAbsoluteUri()) {
        resolved = NormalizeExternalPathForStorage(source_path, properties);
    } else if (std::filesystem::path(source_path).is_absolute()) {
        // Only a source without external storage, whose manifests are in this
        // cluster's own storage, may name a local path.
        resolved = source_path;
    } else {
        resolved =
            ResolveRelativeSourcePath(source_path, external_source, properties);
    }
    if (HasExternalSource(external_source)) {
        CheckExternalSourcePath(resolved, source_path);
    }
    return resolved;
}

// Resolves the path of a file that a reader opens. A zero-entry deltalog
// marker may have no path, but a file must: milvus-storage would open an empty
// path through this cluster's own storage.
std::string
MakeExternalUriForSourceFile(const std::string& source_path,
                             const char* external_source,
                             const LoonProperties* properties) {
    if (source_path.empty()) {
        throw LoonFFIError(
            LOON_INVALID_ARGS,
            milvus::storage::LoonErrCodeToErrorCode(LOON_INVALID_ARGS),
            "milvus-table source file path is empty");
    }
    return MakeExternalUriForSourcePath(
        source_path, external_source, properties);
}

uint32_t
CheckedUint32(size_t value, const char* field_name) {
    if (value > std::numeric_limits<uint32_t>::max()) {
        ThrowInfo(
            milvus::ErrorCode::UnexpectedError,
            "{}",
            std::string(std::string(field_name) + " exceeds uint32_t range"));
    }
    return static_cast<uint32_t>(value);
}

struct FileData {
    std::string path;
    int64_t start_index = 0;
    int64_t end_index = 0;
    std::vector<std::pair<std::string, std::string>> properties;
};

struct ColumnGroupData {
    std::vector<std::string> columns;
    std::string format;
    std::vector<FileData> files;
};

void
SetProperty(std::vector<std::pair<std::string, std::string>>& properties,
            const std::string& key,
            const std::string& value) {
    for (auto& property : properties) {
        if (property.first == key) {
            property.second = value;
            return;
        }
    }
    properties.emplace_back(key, value);
}

std::vector<std::pair<std::string, std::string>>
CopyProperties(const LoonColumnGroupFile& file) {
    std::vector<std::pair<std::string, std::string>> properties;
    if (file.num_properties == 0) {
        return properties;
    }
    if (file.property_keys == nullptr || file.property_values == nullptr) {
        ThrowInfo(milvus::ErrorCode::UnexpectedError,
                  "{}",
                  std::string("column group file has malformed properties"));
    }
    properties.reserve(file.num_properties);
    for (uint32_t i = 0; i < file.num_properties; ++i) {
        if (file.property_keys[i] == nullptr ||
            file.property_values[i] == nullptr) {
            ThrowInfo(milvus::ErrorCode::UnexpectedError,
                      "{}",
                      std::string("column group file has null property entry"));
        }
        // A source file cannot supply a target collection's binding.
        if (std::strcmp(file.property_keys[i],
                        kMilvusTableFieldIdMappingProperty) != 0) {
            properties.emplace_back(file.property_keys[i],
                                    file.property_values[i]);
        }
    }
    return properties;
}

std::vector<ColumnGroupData>
BuildTargetColumnGroups(
    const LoonColumnGroups& source_groups,
    const std::unordered_set<std::string>& target_columns,
    const std::string& source_manifest_path,
    int64_t source_row_count,
    const std::map<std::string, std::string>& physical_to_target,
    const char* external_source,
    const LoonProperties* properties) {
    std::vector<ColumnGroupData> result;
    if (source_groups.num_of_column_groups == 0) {
        return result;
    }
    if (source_groups.column_group_array == nullptr) {
        ThrowInfo(
            milvus::ErrorCode::UnexpectedError,
            "{}",
            std::string(
                "source manifest has column group count but no column groups"));
    }

    const std::string source_row_count_text = std::to_string(source_row_count);
    for (uint32_t i = 0; i < source_groups.num_of_column_groups; ++i) {
        const auto& source_group = source_groups.column_group_array[i];
        if (source_group.columns == nullptr &&
            source_group.num_of_columns > 0) {
            ThrowInfo(
                milvus::ErrorCode::UnexpectedError,
                "{}",
                std::string(
                    "source column group has column count but no columns"));
        }

        ColumnGroupData target_group;
        std::unordered_set<std::string> seen_columns;
        for (uint32_t j = 0; j < source_group.num_of_columns; ++j) {
            if (source_group.columns[j] == nullptr) {
                ThrowInfo(
                    milvus::ErrorCode::UnexpectedError,
                    "{}",
                    std::string("source column group has null column name"));
            }
            std::string column(source_group.columns[j]);
            if (target_columns.find(column) != target_columns.end() &&
                seen_columns.insert(column).second) {
                target_group.columns.push_back(std::move(column));
            }
        }
        if (target_group.columns.empty()) {
            continue;
        }

        std::string group_mapping;
        if (!physical_to_target.empty()) {
            auto projected = nlohmann::json::object();
            for (const auto& column : target_group.columns) {
                projected[physical_to_target.at(column)] = column;
            }
            group_mapping = projected.dump();
        }

        if (source_group.format == nullptr) {
            ThrowInfo(milvus::ErrorCode::UnexpectedError,
                      "{}",
                      std::string("source column group has null format"));
        }
        CheckMilvusTableSourceFormat(source_group.format);
        target_group.format = source_group.format;
        if (source_group.files == nullptr && source_group.num_of_files > 0) {
            ThrowInfo(
                milvus::ErrorCode::UnexpectedError,
                "{}",
                std::string("source column group has file count but no files"));
        }
        target_group.files.reserve(source_group.num_of_files);
        for (uint32_t j = 0; j < source_group.num_of_files; ++j) {
            const auto& source_file = source_group.files[j];
            if (source_file.path == nullptr) {
                ThrowInfo(milvus::ErrorCode::UnexpectedError,
                          "{}",
                          std::string("source column group has null path"));
            }
            FileData target_file;
            target_file.path = MakeExternalUriForSourceFile(
                source_file.path, external_source, properties);
            target_file.start_index = source_file.start_index;
            target_file.end_index = source_file.end_index;
            target_file.properties = CopyProperties(source_file);
            SetProperty(target_file.properties,
                        kMilvusTableSourceManifestPathProperty,
                        source_manifest_path);
            SetProperty(target_file.properties,
                        kMilvusTableSourceRowCountProperty,
                        source_row_count_text);
            if (!physical_to_target.empty()) {
                SetProperty(target_file.properties,
                            kMilvusTableFieldIdMappingProperty,
                            group_mapping);
            }
            target_group.files.push_back(std::move(target_file));
        }

        result.push_back(std::move(target_group));
    }
    return result;
}

OwnedColumnGroups
MaterializeColumnGroups(const std::vector<ColumnGroupData>& groups) {
    OwnedColumnGroups owned;
    owned.groups =
        static_cast<LoonColumnGroups*>(calloc(1, sizeof(LoonColumnGroups)));
    if (owned.groups == nullptr) {
        ThrowInfo(milvus::ErrorCode::MemAllocateFailed, "allocation failed");
    }

    owned.groups->num_of_column_groups =
        CheckedUint32(groups.size(), "num_of_column_groups");
    if (groups.empty()) {
        return owned;
    }
    owned.groups->column_group_array = static_cast<LoonColumnGroup*>(
        calloc(groups.size(), sizeof(LoonColumnGroup)));
    if (owned.groups->column_group_array == nullptr) {
        ThrowInfo(milvus::ErrorCode::MemAllocateFailed, "allocation failed");
    }

    for (size_t i = 0; i < groups.size(); ++i) {
        const auto& group_data = groups[i];
        auto& group = owned.groups->column_group_array[i];
        group.num_of_columns =
            CheckedUint32(group_data.columns.size(), "num_of_columns");
        group.columns = static_cast<const char**>(
            calloc(group_data.columns.size(), sizeof(char*)));
        if (group.columns == nullptr && !group_data.columns.empty()) {
            ThrowInfo(milvus::ErrorCode::MemAllocateFailed,
                      "allocation failed");
        }
        for (size_t j = 0; j < group_data.columns.size(); ++j) {
            group.columns[j] = DupString(group_data.columns[j]);
        }

        group.format = DupString(group_data.format);
        group.num_of_files =
            CheckedUint32(group_data.files.size(), "num_of_files");
        group.files = static_cast<LoonColumnGroupFile*>(
            calloc(group_data.files.size(), sizeof(LoonColumnGroupFile)));
        if (group.files == nullptr && !group_data.files.empty()) {
            ThrowInfo(milvus::ErrorCode::MemAllocateFailed,
                      "allocation failed");
        }
        for (size_t j = 0; j < group_data.files.size(); ++j) {
            const auto& file_data = group_data.files[j];
            auto& file = group.files[j];
            file.path = DupString(file_data.path);
            file.start_index = file_data.start_index;
            file.end_index = file_data.end_index;
            file.num_properties =
                CheckedUint32(file_data.properties.size(), "num_properties");
            file.property_keys = static_cast<const char**>(
                calloc(file_data.properties.size(), sizeof(char*)));
            file.property_values = static_cast<const char**>(
                calloc(file_data.properties.size(), sizeof(char*)));
            if ((file.property_keys == nullptr ||
                 file.property_values == nullptr) &&
                !file_data.properties.empty()) {
                ThrowInfo(milvus::ErrorCode::MemAllocateFailed,
                          "allocation failed");
            }
            for (size_t k = 0; k < file_data.properties.size(); ++k) {
                file.property_keys[k] =
                    DupString(file_data.properties[k].first);
                file.property_values[k] =
                    DupString(file_data.properties[k].second);
            }
        }
    }
    return owned;
}

ManifestGuard
ReadManifestWithFFI(const std::string& manifest_path,
                    const char* external_source,
                    const LoonProperties* properties) {
    auto parsed = ParseLoonManifestPath(manifest_path);
    if (!parsed.has_value()) {
        ThrowInfo(milvus::ErrorCode::DataFormatBroken,
                  "Invalid source manifest path: {}",
                  manifest_path);
    }
    if (HasExternalSource(external_source)) {
        CheckExternalSourcePath(parsed->base_path, parsed->base_path);
    }

    ManifestGuard manifest;
    ThrowIfFFIError(ReadLoonManifest(*parsed, properties, &manifest.manifest),
                    "read source manifest " + manifest_path);
    if (manifest.manifest == nullptr) {
        ThrowInfo(milvus::ErrorCode::UnexpectedError,
                  "{}",
                  std::string("source manifest is nil: " + manifest_path));
    }
    return manifest;
}

bool
IsBloomFilterStatKey(const std::string& key) {
    return key.rfind("bloom_filter.", 0) == 0;
}

struct StatData {
    int64_t file_size = 0;
    int64_t memory_size = 0;
    std::vector<std::string> paths;
    std::map<std::string, std::string> metadata;
};

void
MergeStatMetadata(std::map<std::string, std::string>& target,
                  const std::map<std::string, std::string>& source) {
    for (const auto& [key, value] : source) {
        if (key == "memory_size") {
            auto existing = target.find(key);
            if (existing == target.end()) {
                target.emplace(key, value);
                continue;
            }
            try {
                existing->second = std::to_string(std::stoll(existing->second) +
                                                  std::stoll(value));
            } catch (const std::exception&) {
                existing->second = value;
            }
            continue;
        }
        target.emplace(key, value);
    }
}

std::map<std::string, std::string>
ReadStatMetadata(const LoonStatsLog& stats, uint32_t index) {
    std::map<std::string, std::string> metadata;
    auto metadata_count = stats.stat_metadata_counts[index];
    if (metadata_count == 0) {
        return metadata;
    }
    if (stats.stat_metadata_keys == nullptr ||
        stats.stat_metadata_values == nullptr ||
        stats.stat_metadata_keys[index] == nullptr ||
        stats.stat_metadata_values[index] == nullptr) {
        ThrowInfo(milvus::ErrorCode::UnexpectedError,
                  "{}",
                  std::string("manifest stat has malformed metadata"));
    }

    for (uint32_t i = 0; i < metadata_count; ++i) {
        const char* key = stats.stat_metadata_keys[index][i];
        const char* value = stats.stat_metadata_values[index][i];
        if (key == nullptr || value == nullptr) {
            ThrowInfo(milvus::ErrorCode::UnexpectedError,
                      "{}",
                      std::string("manifest stat has null metadata entry"));
        }
        metadata.emplace(key, value);
    }
    return metadata;
}

void
CollectBloomFilterStats(
    const LoonStatsLog& source_stats,
    const std::map<std::string, std::string>& physical_to_target,
    const std::unordered_set<std::string>& source_columns,
    const char* external_source,
    const LoonProperties* properties,
    std::unordered_set<std::string>& added_stat_paths,
    std::map<std::string, StatData>& imported_stats) {
    if (source_stats.num_stats == 0) {
        return;
    }
    if (source_stats.stat_keys == nullptr ||
        source_stats.stat_files == nullptr ||
        source_stats.stat_file_counts == nullptr ||
        source_stats.file_sizes == nullptr ||
        source_stats.memory_sizes == nullptr ||
        source_stats.stat_metadata_counts == nullptr) {
        ThrowInfo(milvus::ErrorCode::UnexpectedError,
                  "{}",
                  std::string("manifest has malformed stats"));
    }

    for (uint32_t i = 0; i < source_stats.num_stats; ++i) {
        if (source_stats.stat_keys[i] == nullptr) {
            ThrowInfo(milvus::ErrorCode::UnexpectedError,
                      "{}",
                      std::string("manifest stat has null key"));
        }
        std::string key(source_stats.stat_keys[i]);
        auto file_count = source_stats.stat_file_counts[i];
        if (!IsBloomFilterStatKey(key) || file_count == 0) {
            continue;
        }
        if (!physical_to_target.empty()) {
            const auto source_id = key.substr(std::strlen("bloom_filter."));
            auto binding = physical_to_target.find(source_id);
            if (binding == physical_to_target.end() ||
                source_columns.find(source_id) == source_columns.end()) {
                continue;
            }
            key = "bloom_filter." + binding->second;
        }
        if (source_stats.stat_files[i] == nullptr) {
            ThrowInfo(milvus::ErrorCode::UnexpectedError,
                      "{}",
                      std::string("manifest stat has file count but no files"));
        }

        auto metadata = ReadStatMetadata(source_stats, i);
        auto& target = imported_stats[key];
        const auto previous_count = target.paths.size();
        for (uint32_t j = 0; j < file_count; ++j) {
            if (source_stats.stat_files[i][j] == nullptr) {
                ThrowInfo(milvus::ErrorCode::UnexpectedError,
                          "{}",
                          std::string("manifest stat has null file path"));
            }
            auto normalized_path = MakeExternalUriForSourceFile(
                source_stats.stat_files[i][j], external_source, properties);
            auto dedupe_key = key + "\n" + normalized_path;
            if (added_stat_paths.insert(dedupe_key).second) {
                target.paths.push_back(std::move(normalized_path));
            }
        }
        const auto added = target.paths.size() - previous_count;
        if (added == 0) {
            continue;
        }
        // Source sizes cover a whole key. A partial overlap cannot be
        // apportioned across individual files, so keep that total unknown.
        const auto merge_size = [&](int64_t& total, int64_t bytes) {
            if (added != file_count || bytes == 0 ||
                (previous_count != 0 && total == 0)) {
                total = 0;
            } else {
                AssertInfo(bytes <= std::numeric_limits<int64_t>::max() - total,
                           "Overflow merging stat sizes for {}",
                           key);
                total += bytes;
            }
        };
        merge_size(target.file_size, source_stats.file_sizes[i]);
        merge_size(target.memory_size, source_stats.memory_sizes[i]);
        MergeStatMetadata(target.metadata, metadata);
    }
}

void
AppendImportedStats(LoonTransactionHandle transaction,
                    const std::map<std::string, StatData>& imported_stats) {
    for (const auto& [key, stat] : imported_stats) {
        if (stat.paths.empty()) {
            continue;
        }

        std::vector<const char*> files;
        files.reserve(stat.paths.size());
        for (const auto& path : stat.paths) {
            files.push_back(path.c_str());
        }

        std::vector<const char*> metadata_keys;
        std::vector<const char*> metadata_values;
        metadata_keys.reserve(stat.metadata.size());
        metadata_values.reserve(stat.metadata.size());
        for (const auto& [meta_key, meta_value] : stat.metadata) {
            metadata_keys.push_back(meta_key.c_str());
            metadata_values.push_back(meta_value.c_str());
        }

        ThrowIfFFIError(
            loon_transaction_update_stat(
                transaction,
                key.c_str(),
                files.empty() ? nullptr : files.data(),
                files.size(),
                stat.file_size,
                stat.memory_size,
                metadata_keys.empty() ? nullptr : metadata_keys.data(),
                metadata_values.empty() ? nullptr : metadata_values.data(),
                metadata_keys.size()),
            "update milvus-table bloom-filter stat " + key);
    }
}

void
AppendSourceDeltalogs(LoonTransactionHandle transaction,
                      const LoonDeltaLogs& delta_logs,
                      const char* external_source,
                      const LoonProperties* properties,
                      std::unordered_set<std::string>& added_delta_paths) {
    if (delta_logs.num_delta_logs == 0) {
        return;
    }
    if (delta_logs.delta_log_paths == nullptr ||
        delta_logs.delta_log_num_entries == nullptr ||
        delta_logs.file_sizes == nullptr ||
        delta_logs.memory_sizes == nullptr) {
        ThrowInfo(milvus::ErrorCode::UnexpectedError,
                  "{}",
                  std::string("manifest has malformed delta logs"));
    }
    for (uint32_t i = 0; i < delta_logs.num_delta_logs; ++i) {
        if (delta_logs.delta_log_paths[i] == nullptr) {
            ThrowInfo(milvus::ErrorCode::UnexpectedError,
                      "{}",
                      std::string("manifest has null delta log path"));
        }
        auto normalized_path = MakeExternalUriForSourcePath(
            delta_logs.delta_log_paths[i], external_source, properties);
        if (!added_delta_paths.insert(normalized_path).second) {
            continue;
        }
        ThrowIfFFIError(
            loon_transaction_add_delta_log(
                transaction,
                normalized_path.c_str(),
                static_cast<int64_t>(delta_logs.delta_log_num_entries[i]),
                delta_logs.file_sizes[i],
                delta_logs.memory_sizes[i],
                delta_logs.properties ? &delta_logs.properties[i] : nullptr),
            "add milvus-table source deltalog " + normalized_path);
    }
}

}  // namespace

// Stage source column groups on a caller-owned transaction without committing.
// DataNode can add translated deletes and retained Function output/stats before
// the single commit, so refresh never needs an incomplete intermediate manifest.
// Only bloom-filter stats are imported from the source; text/JSON stats remain
// target-owned and are supplied by the caller.
extern "C" LoonFFIResult
loon_milvus_table_append_source_manifests(LoonTransactionHandle transaction,
                                          char** source_manifest_paths,
                                          const int64_t* source_row_counts,
                                          size_t num_source_manifests,
                                          char** target_columns,
                                          size_t num_target_columns,
                                          const char* external_source,
                                          const LoonProperties* properties,
                                          int has_external_primary_key,
                                          const char* field_id_mapping) {
    if (transaction == 0 || source_manifest_paths == nullptr ||
        source_row_counts == nullptr || num_source_manifests == 0 ||
        target_columns == nullptr || num_target_columns == 0) {
        RETURN_ERROR(LOON_INVALID_ARGS,
                     "transaction, source_manifest_paths, source_row_counts, "
                     "and target_columns must not be empty");
    }

    try {
        std::unordered_set<std::string> target_column_set;
        target_column_set.reserve(num_target_columns);
        for (size_t i = 0; i < num_target_columns; ++i) {
            if (target_columns[i] == nullptr) {
                RETURN_ERROR(LOON_INVALID_ARGS,
                             "target_columns contains null entry");
            }
            target_column_set.emplace(target_columns[i]);
        }

        const auto mapping =
            ParseFieldIDMapping(field_id_mapping, target_column_set);

        std::unordered_set<std::string> added_delta_paths;
        std::unordered_set<std::string> added_stat_paths;
        std::map<std::string, StatData> imported_stats;

        for (size_t i = 0; i < num_source_manifests; ++i) {
            if (source_manifest_paths[i] == nullptr) {
                RETURN_ERROR(LOON_INVALID_ARGS,
                             "source_manifest_paths contains null entry");
            }
            if (source_row_counts[i] <= 0) {
                RETURN_ERROR(LOON_INVALID_ARGS,
                             "source_row_counts contains non-positive entry");
            }

            std::string source_manifest_path(source_manifest_paths[i]);
            auto source_manifest = ReadManifestWithFFI(
                source_manifest_path, external_source, properties);
            auto target_groups_data =
                BuildTargetColumnGroups(source_manifest.manifest->column_groups,
                                        target_column_set,
                                        source_manifest_path,
                                        source_row_counts[i],
                                        mapping,
                                        external_source,
                                        properties);
            // Validate the complete projection from the manifest already read
            // for import. A partial match must not produce an incomplete target.
            std::unordered_set<std::string> imported_columns;
            for (const auto& group : target_groups_data) {
                imported_columns.insert(group.columns.begin(),
                                        group.columns.end());
            }
            for (size_t j = 0; j < num_target_columns; ++j) {
                if (imported_columns.find(target_columns[j]) ==
                    imported_columns.end()) {
                    RETURN_ERROR(
                        LOON_NOT_SUPPORT,
                        "cannot refresh milvus-table: source manifest " +
                            source_manifest_path +
                            " is missing required column field_id=" +
                            target_columns[j] +
                            "; historical missing columns are not supported, "
                            "including nullable fields and fields with "
                            "defaults. "
                            "Complete physical backfill on the source "
                            "collection, create a new snapshot, and refresh "
                            "using that snapshot");
                }
            }

            auto target_groups = MaterializeColumnGroups(target_groups_data);
            ThrowIfFFIError(loon_transaction_append_files(transaction,
                                                          target_groups.groups),
                            "append milvus-table source column groups");

            if (has_external_primary_key) {
                AppendSourceDeltalogs(transaction,
                                      source_manifest.manifest->delta_logs,
                                      external_source,
                                      properties,
                                      added_delta_paths);
                CollectBloomFilterStats(source_manifest.manifest->stats,
                                        mapping,
                                        target_column_set,
                                        external_source,
                                        properties,
                                        added_stat_paths,
                                        imported_stats);
            }
        }

        AppendImportedStats(transaction, imported_stats);
        RETURN_SUCCESS();
    } catch (const LoonFFIError& e) {
        // Preserve the producer's own err_code instead of collapsing to
        // LOON_GOT_EXCEPTION: Go classifies on it via
        // loon_ffi_is_retryable_errcode, so a transient object-storage
        // failure must not arrive as a permanent one.
        RETURN_ERROR(e.loon_code(), e.what());
    } catch (const std::exception& e) {
        RETURN_EXCEPTION(e.what());
    } catch (...) {
        RETURN_EXCEPTION("unknown exception");
    }

    RETURN_UNREACHABLE();
}

// Reports whether milvus-storage would read path through this cluster's own
// storage instead of an external filesystem. Go readers of a milvus-table
// source use it to keep source paths on the external source storage.
extern "C" int
MilvusTablePathRoutesToClusterStorage(const char* path) {
    try {
        return path != nullptr && RoutesToClusterStorage(path) ? 1 : 0;
    } catch (...) {
        // Treat a path that cannot be checked as one to reject.
        return 1;
    }
}

// Reports whether milvus-storage reads path through an external filesystem.
// It differs from MilvusTablePathRoutesToClusterStorage in accepting a URI
// whose key starts with '/': the caller must read path itself, by its URI.
extern "C" int
MilvusTablePathIsExternalStorageUri(const char* path) {
    try {
        return path != nullptr && IsExternalStorageUri(path) ? 1 : 0;
    } catch (...) {
        return 0;
    }
}

// Reports whether path names a file under the _data/ directory of the segment
// whose manifest base path is base; see IsSegmentOwnDataFile.
// QueryNode uses it to load such column groups of a milvus-table target from
// this cluster's storage.
extern "C" int
MilvusTablePathIsSegmentOwnDataFile(const char* path, const char* base) {
    try {
        return path != nullptr && base != nullptr &&
                       IsSegmentOwnDataFile(path, base)
                   ? 1
                   : 0;
    } catch (...) {
        return 0;
    }
}

// Reports whether a milvus-table source may store column groups in format.
// QueryNode uses it for targets imported before the import checked formats.
extern "C" int
MilvusTableSourceFormatSupported(const char* format) {
    try {
        return format != nullptr && IsMilvusTableSourceFormat(format) ? 1 : 0;
    } catch (...) {
        return 0;
    }
}

// Resolves source column-group files as the target manifest records them, so
// a Go reader of a milvus-table source reads the files the import references.
// Release out_groups with loon_column_groups_destroy.
extern "C" LoonFFIResult
loon_milvus_table_resolve_source_column_groups(
    const LoonColumnGroups* source_groups,
    const char* external_source,
    const LoonProperties* properties,
    LoonColumnGroups** out_groups) {
    if (source_groups == nullptr || out_groups == nullptr) {
        RETURN_ERROR(LOON_INVALID_ARGS,
                     "source_groups and out_groups must not be null");
    }
    *out_groups = nullptr;

    try {
        milvus_storage::api::ColumnGroups groups;
        auto status =
            milvus_storage::column_groups_import(source_groups, &groups);
        if (!status.ok()) {
            RETURN_ERROR(LOON_ARROW_ERROR,
                         "import source column groups: " + status.ToString());
        }
        for (auto& group : groups) {
            if (group == nullptr) {
                continue;
            }
            CheckMilvusTableSourceFormat(group->format);
            for (auto& file : group->files) {
                file.path = MakeExternalUriForSourceFile(
                    file.path, external_source, properties);
            }
        }
        status = milvus_storage::column_groups_export(groups, out_groups);
        if (!status.ok()) {
            RETURN_ERROR(LOON_ARROW_ERROR,
                         "export source column groups: " + status.ToString());
        }
        RETURN_SUCCESS();
    } catch (const LoonFFIError& e) {
        RETURN_ERROR(e.loon_code(), e.what());
    } catch (const std::exception& e) {
        RETURN_EXCEPTION(e.what());
    } catch (...) {
        RETURN_EXCEPTION("unknown exception");
    }

    RETURN_UNREACHABLE();
}

// Share explicit-binding and legacy-identity validation with QueryNode.
extern "C" CStatus
ReadMilvusTableManifestFieldMapping(const LoonColumnGroups* groups,
                                    char** output) {
    if (output != nullptr) {
        *output = nullptr;
    }
    if (groups == nullptr || output == nullptr) {
        return milvus::FailureCStatus(
            milvus::ErrorCode::UnexpectedError,
            "ReadMilvusTableManifestFieldMapping: groups and output must not "
            "be null");
    }
    try {
        milvus_storage::api::ColumnGroups imported;
        auto status = milvus_storage::column_groups_import(groups, &imported);
        if (!status.ok()) {
            auto error = milvus_storage::ToSegcoreError(status);
            return milvus::FailureCStatus(&error);
        }
        auto mapping = ResolveMilvusTableFieldIdMapping(imported);
        nlohmann::json encoded = nlohmann::json::object();
        for (const auto& [id, physical] : mapping->physical_columns) {
            encoded[std::to_string(id)] = physical;
        }
        *output = DupString(encoded.dump());
        return milvus::SuccessCStatus();
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}
