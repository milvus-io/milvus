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

#include <atomic>
#include <mutex>
#include <regex>
#include <cctype>
#include <charconv>
#include <arpa/inet.h>
#include "arrow/util/uri.h"
#include "arrow/util/string.h"
#include <nlohmann/json.hpp>
#include <stdint.h>
#include <algorithm>
#include <charconv>
#include <initializer_list>
#include <map>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <unordered_set>
#include <utility>
#include <variant>
#include <vector>

#include "arrow/result.h"
#include "arrow/status.h"
#include "simdjson.h"
#include "common/EasyAssert.h"
#include "log/Log.h"
#include "common/type_c.h"
#include "milvus-storage/common/extend_status.h"
#include "milvus-storage/ffi_c.h"
#include "milvus-storage/ffi_internal/ffi_error_code.h"
#include "milvus-storage/ffi_internal/result.h"
#include "milvus-storage/filesystem/fs.h"
#include "milvus-storage/properties.h"
#include "milvus-storage/transaction/transaction.h"
#include "nlohmann/json_fwd.hpp"
#include "storage/Types.h"
#include "storage/loon_ffi/external_spec_c.h"
#include "storage/loon_ffi/property_singleton.h"
#include "storage/loon_ffi/util.h"
#include "storage/Util.h"
#include "storage/loon_ffi/loon_error_code.h"

using json = nlohmann::json;

namespace {
std::mutex broker_policy_mutex;
std::optional<std::unordered_set<std::string>> broker_allowed_endpoints;
std::atomic<bool> server_identity_allowed{false};
}  // namespace

std::optional<int64_t>
TryParseCanonicalFieldID(std::string_view value) {
    if (value.empty()) {
        return std::nullopt;
    }
    int64_t field_id = -1;
    const auto parsed =
        std::from_chars(value.data(), value.data() + value.size(), field_id);
    if (parsed.ec != std::errc{} || parsed.ptr != value.data() + value.size() ||
        field_id < 0 || std::to_string(field_id) != value) {
        return std::nullopt;
    }
    return field_id;
}

namespace {
int64_t
ParseCanonicalFieldID(const std::string& value) {
    const auto field_id = TryParseCanonicalFieldID(value);
    if (!field_id.has_value()) {
        ThrowInfo(milvus::ErrorCode::DataFormatBroken,
                  "Invalid field ID mapping value '{}': expected canonical "
                  "nonnegative int64",
                  value);
    }
    return *field_id;
}

json
ParseFieldIDMappingJSON(const std::string& text) {
    std::unordered_set<std::string> keys;
    auto callback = [&keys](
                        int depth, json::parse_event_t event, json& parsed) {
        if (depth == 1 && event == json::parse_event_t::key &&
            !keys.insert(parsed.get<std::string>()).second) {
            ThrowInfo(milvus::ErrorCode::DataFormatBroken,
                      "Duplicate field ID mapping key");
        }
        return true;
    };
    try {
        auto result = json::parse(text, callback);
        if (!result.is_object()) {
            ThrowInfo(milvus::ErrorCode::DataFormatBroken,
                      "Field ID mapping must be an object");
        }
        return result;
    } catch (const nlohmann::json::exception& e) {
        ThrowInfo(milvus::ErrorCode::DataFormatBroken,
                  "Invalid field ID mapping JSON: {}",
                  e.what());
    }
}
}  // namespace

namespace {
void
AddExternalStructBinding(ExternalStructBindings& bindings,
                         const std::string& key,
                         const std::string& path) {
    const auto id = ParseCanonicalFieldID(key);
    if (path.empty() || !bindings.field_bindings.emplace(id, path).second) {
        ThrowInfo(milvus::ErrorCode::DataFormatBroken,
                  "Invalid external Struct binding for field {}",
                  id);
    }
}
}  // namespace

std::shared_ptr<const ExternalStructBindings>
ReadExternalStructBindings(const milvus_storage::api::Manifest& manifest) {
    const auto& stats = manifest.stats();
    const auto it = stats.find(kExternalStructBindingsStatKey);
    if (it == stats.end()) {
        return nullptr;
    }
    auto bindings = std::make_shared<ExternalStructBindings>();
    for (const auto& [key, path] : it->second.metadata) {
        AddExternalStructBinding(*bindings, key, path);
    }
    return bindings;
}

std::shared_ptr<const ExternalStructBindings>
ReadExternalStructBindings(const LoonManifest& manifest) {
    const auto& stats = manifest.stats;
    for (size_t i = 0; i < stats.num_stats; ++i) {
        if (!stats.stat_keys || !stats.stat_keys[i]) {
            ThrowInfo(milvus::ErrorCode::DataFormatBroken,
                      "Missing manifest stat key");
        }
        if (std::string_view(stats.stat_keys[i]) !=
            kExternalStructBindingsStatKey) {
            continue;
        }
        if (!stats.stat_metadata_counts) {
            ThrowInfo(milvus::ErrorCode::DataFormatBroken,
                      "Missing Struct binding count");
        }
        auto bindings = std::make_shared<ExternalStructBindings>();
        for (size_t j = 0; j < stats.stat_metadata_counts[i]; ++j) {
            if (!stats.stat_metadata_keys || !stats.stat_metadata_values ||
                !stats.stat_metadata_keys[i] ||
                !stats.stat_metadata_values[i] ||
                !stats.stat_metadata_keys[i][j] ||
                !stats.stat_metadata_values[i][j]) {
                ThrowInfo(milvus::ErrorCode::DataFormatBroken,
                          "Incomplete external Struct binding");
            }
            AddExternalStructBinding(*bindings,
                                     stats.stat_metadata_keys[i][j],
                                     stats.stat_metadata_values[i][j]);
        }
        return bindings;
    }
    return nullptr;
}

bool
IsOrdinaryExternalStructChildBound(const milvus::FieldMeta& field,
                                   bool ordinary_child,
                                   const ExternalStructBindings* bindings) {
    if (!ordinary_child) {
        return true;
    }
    if (!bindings) {
        return !field.is_added_struct_sub_field();
    }
    const auto it = bindings->field_bindings.find(field.get_id().get());
    return it != bindings->field_bindings.end() &&
           it->second == field.get_external_field();
}

MilvusTableFieldIdMapping
ParseMilvusTableFieldIdMapping(const std::string& encoded) {
    const auto parsed = ParseFieldIDMappingJSON(encoded);
    MilvusTableFieldIdMapping mapping;
    for (auto it = parsed.begin(); it != parsed.end(); ++it) {
        const auto target_id = ParseCanonicalFieldID(it.key());
        if (!it.value().is_string()) {
            ThrowInfo(milvus::ErrorCode::DataFormatBroken,
                      "source field ID for target {} must be a string",
                      it.key());
        }
        const auto& physical = it.value().get_ref<const std::string&>();
        (void)ParseCanonicalFieldID(physical);
        mapping.physical_columns.emplace(target_id, physical);
        if (!mapping.target_fields.emplace(physical, target_id).second) {
            ThrowInfo(milvus::ErrorCode::DataFormatBroken,
                      "duplicate source field ID {}",
                      physical);
        }
    }
    return mapping;
}

std::shared_ptr<const MilvusTableFieldIdMapping>
ResolveMilvusTableFieldIdMapping(
    const milvus_storage::api::ColumnGroups& column_groups) {
    if (auto mapping = ReadMilvusTableFieldIdMapping(column_groups)) {
        return mapping;
    }
    auto identity = std::make_shared<MilvusTableFieldIdMapping>();
    for (const auto& group : column_groups) {
        for (const auto& column : group->columns) {
            const auto id = ParseCanonicalFieldID(column);
            identity->physical_columns.emplace(id, column);
            identity->target_fields.emplace(column, id);
        }
    }
    return identity;
}

std::shared_ptr<const MilvusTableFieldIdMapping>
ReadMilvusTableFieldIdMapping(
    const milvus_storage::api::ColumnGroups& column_groups) {
    std::shared_ptr<MilvusTableFieldIdMapping> mapping;
    bool saw_unmapped_nonempty = false;
    for (const auto& group : column_groups) {
        if (group == nullptr) {
            ThrowInfo(milvus::ErrorCode::DataFormatBroken,
                      "Null column group in field ID mapping");
        }
        std::optional<MilvusTableFieldIdMapping> group_mapping;
        bool any_property = false;
        bool any_missing = false;
        for (const auto& file : group->files) {
            const auto property =
                file.properties.find(kMilvusTableFieldIdMappingProperty);
            if (property == file.properties.end()) {
                any_missing = true;
                continue;
            }
            any_property = true;
            auto parsed = ParseMilvusTableFieldIdMapping(property->second);
            if (group_mapping.has_value() &&
                group_mapping->physical_columns != parsed.physical_columns) {
                ThrowInfo(milvus::ErrorCode::DataFormatBroken,
                          "Column group files disagree on field ID mapping");
            }
            group_mapping = std::move(parsed);
        }
        if (any_property && any_missing) {
            ThrowInfo(milvus::ErrorCode::DataFormatBroken,
                      "Column group files have incomplete field ID mapping "
                      "properties");
        }
        if (!any_property) {
            if (!group->files.empty() || !group->columns.empty()) {
                saw_unmapped_nonempty = true;
            }
            continue;
        }
        if (group_mapping->physical_columns.empty() &&
            !group->columns.empty()) {
            ThrowInfo(milvus::ErrorCode::DataFormatBroken,
                      "Nonempty column group has an empty field ID mapping");
        }
        if (!mapping) {
            mapping = std::make_shared<MilvusTableFieldIdMapping>();
        }
        std::unordered_set<std::string> mapped_group_columns;
        for (const auto& [target_id, physical] :
             group_mapping->physical_columns) {
            if (physical.empty() ||
                std::find(group->columns.begin(),
                          group->columns.end(),
                          physical) == group->columns.end()) {
                ThrowInfo(milvus::ErrorCode::DataFormatBroken,
                          "Mapped physical column '{}' is absent from its "
                          "column group",
                          physical);
            }
            mapped_group_columns.insert(physical);
            auto [physical_it, inserted] =
                mapping->physical_columns.emplace(target_id, physical);
            if (!inserted && physical_it->second != physical) {
                ThrowInfo(milvus::ErrorCode::DataFormatBroken,
                          "Target field {} has conflicting physical columns",
                          target_id);
            }
            auto [target_it, target_inserted] =
                mapping->target_fields.emplace(physical, target_id);
            if (!target_inserted && target_it->second != target_id) {
                ThrowInfo(milvus::ErrorCode::DataFormatBroken,
                          "Physical column '{}' maps to multiple target fields",
                          physical);
            }
        }
        if (mapped_group_columns.size() != group->columns.size()) {
            ThrowInfo(milvus::ErrorCode::DataFormatBroken,
                      "Column group field ID mapping does not cover every "
                      "physical column");
        }
    }
    if (mapping != nullptr && saw_unmapped_nonempty) {
        ThrowInfo(milvus::ErrorCode::DataFormatBroken,
                  "Column group has no field ID mapping");
    }
    return mapping;
}

arrow::Result<std::string>
NormalizeBrokerEndpoint(const std::string& raw) {
    for (unsigned char c : raw) {
        if (c <= 32 || c >= 127 || c == '\\') {
            return arrow::Status::Invalid(
                "Invalid credential broker URL characters");
        }
    }
    // Match Go specutil.NormalizeBrokerEndpoint without decoding the path.
    static const std::regex pattern(
        R"(^([A-Za-z][A-Za-z0-9+.-]*)://([^/?#]+)(/[^?#]*)?(\?[^#]*)?$)");
    std::smatch match;
    if (!std::regex_match(raw, match, pattern)) {
        return arrow::Status::Invalid("Invalid credential broker URL");
    }
    auto lower = [](std::string value) {
        std::transform(
            value.begin(), value.end(), value.begin(), [](unsigned char c) {
                return std::tolower(c);
            });
        return value;
    };
    auto scheme = lower(match[1]);
    auto authority = lower(match[2]);
    if ((scheme != "http" && scheme != "https") ||
        authority.find_first_of("@%*") != std::string::npos) {
        return arrow::Status::Invalid("Invalid credential broker authority");
    }
    std::string host, port;
    if (authority.front() == '[') {
        auto end = authority.find(']');
        if (end == std::string::npos || end == 1) {
            return arrow::Status::Invalid("Invalid broker IPv6 host");
        }
        host = authority.substr(0, end + 1);
        if (end + 1 < authority.size()) {
            if (authority[end + 1] != ':') {
                return arrow::Status::Invalid("Invalid broker port");
            }
            port = authority.substr(end + 2);
            if (port.empty())
                return arrow::Status::Invalid("Empty broker port");
        }
    } else {
        auto colon = authority.find(':');
        host = authority.substr(0, colon);
        if (colon != std::string::npos) {
            port = authority.substr(colon + 1);
            if (port.empty())
                return arrow::Status::Invalid("Empty broker port");
        }
    }
    if (!host.empty() && host.front() == '[') {
        in6_addr parsed_address;
        auto literal = host.substr(1, host.size() - 2);
        if (inet_pton(AF_INET6, literal.c_str(), &parsed_address) != 1) {
            return arrow::Status::Invalid("Invalid broker IPv6 host");
        }
    } else if (host.find_first_not_of(
                   "abcdefghijklmnopqrstuvwxyz0123456789.-_") !=
               std::string::npos) {
        return arrow::Status::Invalid("Invalid broker hostname");
    }
    if (host.empty())
        return arrow::Status::Invalid("Empty broker host");
    if (!port.empty()) {
        if (port.size() > 5 ||
            port.find_first_not_of("0123456789") != std::string::npos) {
            return arrow::Status::Invalid("Invalid broker port");
        }
        int value = std::stoi(port);
        if (value < 1 || value > 65535)
            return arrow::Status::Invalid("Invalid broker port");
        port = (scheme == "http" && value == 80) ||
                       (scheme == "https" && value == 443)
                   ? ""
                   : ":" + std::to_string(value);
    }
    // Arrow validates escapes and IPv6 syntax; its decoded path is never used.
    arrow::util::Uri uri;
    ARROW_RETURN_NOT_OK(uri.Parse(raw));
    auto path = match[3].str();
    if (path.empty())
        path = "/";
    if (path.find("//") != std::string::npos || path == "/." || path == "/.." ||
        path.find("/./") != std::string::npos ||
        path.find("/../") != std::string::npos ||
        (path.size() >= 2 && path.compare(path.size() - 2, 2, "/.") == 0) ||
        (path.size() >= 3 && path.compare(path.size() - 3, 3, "/..") == 0) ||
        path.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTU"
                               "VWXYZ0123456789-._~/") != std::string::npos) {
        return arrow::Status::Invalid(
            "Credential broker path must use unescaped unreserved characters, "
            "without repeated separators or dot segments");
    }
    return scheme + "://" + host + port + path + match[4].str();
}

arrow::Status
InitCredentialBrokerPolicy(const std::string& endpoints_json) {
    std::unordered_set<std::string> endpoints;
    try {
        for (const auto& value :
             json::parse(endpoints_json).get<std::vector<std::string>>()) {
            ARROW_ASSIGN_OR_RAISE(auto endpoint,
                                  NormalizeBrokerEndpoint(value));
            endpoints.insert(std::move(endpoint));
        }
    } catch (const json::exception&) {
        return arrow::Status::Invalid(
            "Invalid credential broker allowlist JSON");
    }
    std::lock_guard lock(broker_policy_mutex);
    if (broker_allowed_endpoints.has_value() &&
        *broker_allowed_endpoints != endpoints) {
        return arrow::Status::Invalid(
            "Credential broker policy is immutable; restart required");
    }
    broker_allowed_endpoints = std::move(endpoints);
    return arrow::Status::OK();
}

arrow::Status
CheckCredentialBrokerEndpoint(const std::string& endpoint) {
    std::lock_guard lock(broker_policy_mutex);
    if (!broker_allowed_endpoints.has_value() ||
        broker_allowed_endpoints->count(endpoint) == 0) {
        return arrow::Status::IOError(
            "Credential broker endpoint denied by server policy");
    }
    return arrow::Status::OK();
}

void
SetExternalServerIdentityAllowed(bool allowed) {
    server_identity_allowed.store(allowed);
}

bool
IsCredentialBrokerEndpoint(const std::string& endpoint) {
    auto normalized = NormalizeBrokerEndpoint(endpoint);
    return normalized.ok() && CheckCredentialBrokerEndpoint(*normalized).ok();
}

std::shared_ptr<milvus_storage::api::Properties>
MakeStorageProperties(CStorageConfig config) {
    auto properties = std::make_shared<milvus_storage::api::Properties>();
    // C/protobuf inputs are already typed. Preserve their values, including
    // the configured ChunkManager root, until the filesystem boundary.
    const std::pair<const char*, const char*> strings[] = {
        {PROPERTY_FS_ADDRESS, config.address},
        {PROPERTY_FS_BUCKET_NAME, config.bucket_name},
        {PROPERTY_FS_ACCESS_KEY_ID, config.access_key_id},
        {PROPERTY_FS_ACCESS_KEY_VALUE, config.access_key_value},
        {PROPERTY_FS_ROOT_PATH, config.root_path},
        {PROPERTY_FS_STORAGE_TYPE, config.storage_type},
        {PROPERTY_FS_CLOUD_PROVIDER, config.cloud_provider},
        {PROPERTY_FS_IAM_ENDPOINT, config.iam_endpoint},
        {PROPERTY_FS_LOG_LEVEL, config.log_level},
        {PROPERTY_FS_REGION, config.region},
        {PROPERTY_FS_SSL_CA_CERT, config.sslCACert},
        {PROPERTY_FS_GCP_CREDENTIAL_JSON, config.gcp_credential_json},
        {PROPERTY_FS_TLS_MIN_VERSION, config.tls_min_version},
        {PROPERTY_FS_TALON_COORDINATOR, config.talon_coordinator},
    };
    for (const auto& [key, value] : strings) {
        if (value != nullptr) {
            (*properties)[key] = std::string(value);
        }
    }
    if (config.talon_namespace != nullptr &&
        config.talon_namespace[0] != '\0') {
        (*properties)[PROPERTY_FS_TALON_NAMESPACE] =
            std::string(config.talon_namespace);
    }
    (*properties)[PROPERTY_FS_USE_SSL] = config.useSSL;
    (*properties)[PROPERTY_FS_USE_IAM] = config.useIAM;
    (*properties)[PROPERTY_FS_USE_VIRTUAL_HOST] = config.useVirtualHost;
    (*properties)[PROPERTY_FS_USE_CUSTOM_PART_UPLOAD] =
        config.use_custom_part_upload;
    (*properties)[PROPERTY_FS_REQUEST_TIMEOUT_MS] = config.requestTimeoutMs;
    (*properties)[PROPERTY_FS_USE_CRC32C_CHECKSUM] = config.use_crc32c_checksum;
    // Node-local, like the CRT queue sizes: job messages do not carry it.
    (*properties)[PROPERTY_FS_AZURE_FORCE_FLAT_NAMESPACE] =
        milvus::storage::LoonFFIPropertiesSingleton::GetInstance()
            .GetAzureForceFlatNamespace();
    if (config.max_connections > 0) {
        (*properties)[PROPERTY_FS_MAX_CONNECTIONS] = config.max_connections;
    }
    (*properties)[PROPERTY_FS_S3_CRT_QUEUE_SIZES] =
        config.crt_queue_sizes > 0
            ? config.crt_queue_sizes
            : milvus::storage::LoonFFIPropertiesSingleton::GetInstance()
                  .GetS3CrtQueueSizes();
    // Shared filesystems serve arbitrary operations. Restricted stage masks
    // enable Talon only in the stage-specific properties selected by readers.
    const uint32_t data_mode =
        config.talon_enabled_stages == 0 ||
                config.talon_enabled_stages == milvus::storage::kTalonStagesAll
            ? config.talon_mode
            : 0;
    (*properties)[PROPERTY_FS_TALON_MODE] = data_mode;
    (*properties)[PROPERTY_FS_TALON_OPEN_ONLY] = false;
    const std::pair<const char*, uint32_t> talon_values[] = {
        {PROPERTY_FS_TALON_SMALL_READ_THRESHOLD,
         config.talon_small_read_threshold},
        {PROPERTY_FS_TALON_BLOCK_SIZE, config.talon_block_size},
        {PROPERTY_FS_TALON_MAX_IDLE_PER_ADDR, config.talon_max_idle_per_addr},
    };
    for (const auto& [key, value] : talon_values) {
        if (value > 0) {
            (*properties)[key] = value;
        }
    }
    // Preserve the external-table policy even when the primary is local.
    (*properties)["milvus.talon.external_mode"] =
        std::to_string(config.talon_enable_for_external_table ? data_mode : 0);
    milvus::storage::LoonFFIPropertiesSingleton::GetInstance()
        .ApplyArrowReaderConfig(*properties);
    milvus::storage::LoonFFIPropertiesSingleton::GetInstance()
        .ApplyParquetReaderBackend(*properties);
    return properties;
}

void
SetReadBatchBytes(milvus_storage::api::Properties& properties, int64_t bytes) {
    if (bytes > 0) {
        // The storage property accepts at most 4 GiB.
        milvus_storage::api::SetValue(
            properties,
            PROPERTY_READER_RECORD_BATCH_MAX_SIZE,
            std::to_string(std::min<int64_t>(bytes, 4LL << 30)).c_str());
    }
}

std::shared_ptr<milvus_storage::api::Properties>
MakeInternalProperties(
    const std::shared_ptr<const milvus_storage::api::Properties>& properties) {
    const auto storage_type = milvus::storage::GetStorageProperty<std::string>(
        properties, PROPERTY_FS_STORAGE_TYPE);
    auto result =
        std::make_shared<milvus_storage::api::Properties>(*properties);
    if (storage_type == "local") {
        // Keys already include localStorage.path; do not prepend it twice.
        (*result)[PROPERTY_FS_ROOT_PATH] = std::string(kLoonLocalFSRootPath);
        (*result)[PROPERTY_FS_TALON_MODE] = uint32_t{0};
    }
    if (storage_type == "minio") {
        (*result)[PROPERTY_FS_STORAGE_TYPE] = std::string("remote");
    }
    const auto provider = milvus::storage::GetStorageProperty<std::string>(
        properties, PROPERTY_FS_CLOUD_PROVIDER);
    if ((storage_type == "remote" || storage_type == "minio") &&
        provider == "gcpnative") {
        // Reject before filesystem creation so every C++ entry point reports
        // a configuration error, rather than a generic Arrow Invalid status.
        ThrowInfo(milvus::ErrorCode::ConfigInvalid,
                  "Unsupported cloud provider: gcpnative; the legacy GCP "
                  "native backend has been removed");
    }
    if (provider.empty()) {
        (*result)[PROPERTY_FS_CLOUD_PROVIDER] = std::string("aws");
    }
    const auto address = milvus::storage::GetStorageProperty<std::string>(
        properties, PROPERTY_FS_ADDRESS);
    if (provider != "azure" &&
        !milvus::storage::GetStorageProperty<bool>(properties,
                                                   PROPERTY_FS_USE_SSL) &&
        !address.empty() && address.find("://") == std::string::npos) {
        (*result)[PROPERTY_FS_ADDRESS] = "http://" + address;
    }
    const auto tls = milvus::storage::GetStorageProperty<std::string>(
        properties, PROPERTY_FS_TLS_MIN_VERSION);
    if (tls.empty() || tls == "default") {
        result->erase(PROPERTY_FS_TLS_MIN_VERSION);
    }
    // Older protobuf producers send zero for unset optional tuning fields.
    for (const auto* key : {PROPERTY_FS_MAX_CONNECTIONS,
                            PROPERTY_FS_TALON_SMALL_READ_THRESHOLD,
                            PROPERTY_FS_TALON_BLOCK_SIZE,
                            PROPERTY_FS_TALON_MAX_IDLE_PER_ADDR}) {
        if (milvus::storage::GetStorageProperty<uint32_t>(properties, key) ==
            0) {
            result->erase(key);
        }
    }
    if (!result->contains(PROPERTY_FS_S3_CRT_QUEUE_SIZES)) {
        (*result)[PROPERTY_FS_S3_CRT_QUEUE_SIZES] =
            milvus::storage::LoonFFIPropertiesSingleton::GetInstance()
                .GetS3CrtQueueSizes();
    }
    if (!result->contains(PROPERTY_READER_PARQUET_BACKEND)) {
        milvus::storage::LoonFFIPropertiesSingleton::GetInstance()
            .ApplyParquetReaderBackend(*result);
    }
    return result;
}

std::shared_ptr<milvus_storage::api::Properties>
MakeScanProperties(
    const std::shared_ptr<const milvus_storage::api::Properties>& properties) {
    auto result = MakeInternalProperties(properties);
    result->try_emplace(PROPERTY_READER_PARQUET_PREBUFFER_LAZY, false);
    result->try_emplace(PROPERTY_READER_ASYNC_TASK_SPLIT_STRATEGY,
                        std::string("bytes"));
    return result;
}

std::shared_ptr<milvus_storage::api::Properties>
MakeInternalPropertiesFromStorageConfig(CStorageConfig c_storage_config) {
    return MakeInternalProperties(MakeStorageProperties(c_storage_config));
}

// kAllowedExtfsSpecKeys is the C++-side defense-in-depth allowlist for extfs
// keys that a user-supplied external_spec.extfs JSON object is allowed to
// override. This MUST stay in lock-step with allowedExtfsKeys in
// pkg/util/externalspec/external_spec.go. The Go side is the primary filter;
// this set exists so that any future bypass of the Go validation (new
// internal callers, bugs, admin tools) cannot turn external_spec into an
// arbitrary property-injection point into milvus-storage.
//
// Any key outside this set is dropped with a warning — we do not fail the
// request because the Go side should have rejected it already, so reaching
// here means either a programming error or an attempted bypass.
static const std::unordered_set<std::string> kAllowedExtfsSpecKeys = {
    "use_iam",
    "use_ssl",
    "use_virtual_host",
    "region",
    "cloud_provider",
    "endpoint_url",
    "iam_endpoint",
    "storage_type",
    "ssl_ca_cert",
    "access_key_id",
    "access_key_value",
    "role_arn",
    "session_name",
    "external_id",
    "load_frequency",
    "gcp_target_service_account",
    "bucket_name",
    "anonymous",
    "azure_client_id",
    "azure_tenant_id",
    "azure_credential_endpoint",
    "credential_endpoint",
};

// kExtfsFields is the contract with Go extfsFields in
// internal/storagev2/packed/ffi_common.go. Keep in lockstep.
static const std::vector<std::pair<std::string, bool /*is_bool*/>>
    kExtfsFields = {
        {"storage_type", false},
        {"bucket_name", false},
        {"address", false},
        {"root_path", false},
        {"access_key_id", false},
        {"access_key_value", false},
        {"cloud_provider", false},
        {"iam_endpoint", false},
        {"region", false},
        {"ssl_ca_cert", false},
        {"gcp_target_service_account", false},
        {"use_ssl", true},
        {"use_iam", true},
        {"use_virtual_host", true},
        {"anonymous", true},
};

static std::string
ExternalFsPropertyKey(const std::string& extfs_prefix,
                      const char* fs_property) {
    constexpr std::string_view fs_prefix = PROPERTY_FS_PREFIX;
    std::string_view property(fs_property);
    AssertInfo(property.substr(0, fs_prefix.size()) == fs_prefix,
               "Invalid filesystem property key: {}",
               std::string(property));
    return extfs_prefix + std::string(property.substr(fs_prefix.size()));
}

// kExtfsInheritedFsFields lists fs.* properties that extfs.{collectionID}.*
// inherits verbatim from the process-level storage config.
//
// milvus-storage builds each external filesystem purely from its own
// extfs.<name>.* keys (ExtractExternalFsProperties) — there is no fallback to
// fs.*, and a missing key takes the library's default. Copy server-side
// settings explicitly so they apply to external reads.
//
// These are deliberately NOT in kAllowedExtfsSpecKeys: they come from
// milvus.yaml, not from a user-supplied external_spec.
static const std::vector<const char*> kExtfsInheritedFsFields = {
    PROPERTY_FS_MAX_CONNECTIONS,
    PROPERTY_FS_S3_CRT_QUEUE_SIZES,
    PROPERTY_FS_TLS_MIN_VERSION,
    // A blocked DFS endpoint is a property of the cluster's network, so
    // external Azure sources skip the Hierarchical Namespace check too.
    PROPERTY_FS_AZURE_FORCE_FLAT_NAMESPACE,
};

// PropertyValueAsString renders a PropertyVariant back to the string form
// SetValue accepts. Both variant shapes reach here: the C++ index-build path
// goes through SetValue, which stores registry-typed values (max_connections
// is UINT32), while loon_properties_inject_external_spec rebuilds the map
// from a flat LoonProperties and stores everything as std::string.
static std::optional<std::string>
PropertyValueAsString(const milvus_storage::api::Properties& properties,
                      const char* key) {
    auto it = properties.find(key);
    if (it == properties.end()) {
        return std::nullopt;
    }
    return std::visit(
        [](const auto& v) -> std::optional<std::string> {
            using T = std::decay_t<decltype(v)>;
            if constexpr (std::is_same_v<T, std::string>) {
                return v.empty() ? std::nullopt : std::optional<std::string>(v);
            } else if constexpr (std::is_same_v<T, bool>) {
                return std::optional<std::string>(v ? "true" : "false");
            } else if constexpr (std::is_integral_v<T>) {
                return std::optional<std::string>(std::to_string(v));
            } else {
                // vector<string> / nullptr_t: no scalar rendering, and no
                // inherited field uses them.
                return std::nullopt;
            }
        },
        it->second);
}

static std::string
DeriveUseSSLFromScheme(const std::string& scheme) {
    if (scheme == "minio") {
        return "false";
    }
    return "true";
}

// DeriveEndpoint: mirror of Go externalspec.DeriveEndpoint. Keep in lockstep.
static std::string
DeriveEndpoint(const std::string& cloud_provider, const std::string& region) {
    std::string cp = cloud_provider;
    std::transform(cp.begin(), cp.end(), cp.begin(), [](unsigned char c) {
        return std::tolower(c);
    });
    if (cp == "aws") {
        if (region.empty()) {
            return "";
        }
        if (region.rfind("cn-", 0) == 0) {
            return "https://s3." + region + ".amazonaws.com.cn";
        }
        return "https://s3." + region + ".amazonaws.com";
    }
    if (cp == "gcp") {
        return "https://storage.googleapis.com";
    }
    if (cp == "aliyun") {
        if (region.empty()) {
            return "";
        }
        return "https://oss-" + region + ".aliyuncs.com";
    }
    if (cp == "tencent") {
        if (region.empty()) {
            return "";
        }
        return "https://cos." + region + ".myqcloud.com";
    }
    if (cp == "huawei") {
        if (region.empty()) {
            return "";
        }
        return "https://obs." + region + ".myhuaweicloud.com";
    }
    if (cp == "azure") {
        // Azure endpoint derivation: "region" slot selects sovereign cloud.
        // AzureFileSystemProducer concatenates ".blob."/".dfs." onto
        // config_.address verbatim, so the returned value is a bare authority.
        //
        // Azurite / Azure Stack Hub: use Milvus-form URI
        // (azure://<custom-host>/<container>/<blob>) instead of derive.
        std::string r = region;
        std::transform(r.begin(), r.end(), r.begin(), [](unsigned char c) {
            return std::tolower(c);
        });
        if (r.empty()) {
            // Empty region → not derivable. Caller must supply Milvus-form URI.
            return "";
        }
        if (r.rfind("china", 0) == 0) {
            return "core.chinacloudapi.cn";
        }
        if (r.rfind("usgov", 0) == 0 || r.rfind("usdod", 0) == 0) {
            return "core.usgovcloudapi.net";
        }
        // Microsoft Cloud Germany (core.cloudapi.de) closed in October 2021;
        // germanywestcentral and germanynorth are public Azure regions.
        return "core.windows.net";
    }
    return "";
}

static std::string
StripURIScheme(const std::string& addr) {
    auto pos = addr.find("://");
    return (pos != std::string::npos) ? addr.substr(pos + 3) : addr;
}

// IsAzureStorageAuthority returns true for the bare Azure Storage
// authorities that azure://<authority>/<container>/<blob> names. An Azure
// container name cannot contain a dot, so such a host is never a container.
static bool
IsAzureStorageAuthority(const std::string& host) {
    std::string h = host;
    std::transform(h.begin(), h.end(), h.begin(), [](unsigned char c) {
        return std::tolower(c);
    });
    return h == "core.windows.net" || h == "core.chinacloudapi.cn" ||
           h == "core.usgovcloudapi.net" || h == "core.cloudapi.de";
}

// Keep the endpoint domain families in sync with Go externalspec.IsCloudEndpointHost.
static std::string_view
CloudEndpointProvider(const std::string& host) {
    const auto h = arrow::internal::AsciiToLower(host);
    if (h.ends_with(".amazonaws.com") || h.ends_with(".amazonaws.com.cn")) {
        return "aws";
    }
    if (h.ends_with(".googleapis.com")) {
        return "gcp";
    }
    if (h.ends_with(".aliyuncs.com")) {
        return "aliyun";
    }
    if (h.ends_with(".myqcloud.com")) {
        return "tencent";
    }
    if (h.ends_with(".myhuaweicloud.com")) {
        return "huawei";
    }
    if (h.ends_with(".core.windows.net") ||
        h.ends_with(".core.chinacloudapi.cn") ||
        h.ends_with(".core.usgovcloudapi.net") ||
        h.ends_with(".core.cloudapi.de")) {
        return "azure";
    }
    return {};
}

static arrow::Status
InjectExternalSpecProperties(
    milvus_storage::api::Properties& properties,
    int64_t collection_id,
    const std::string& external_source,
    const std::string& external_spec,
    const milvus::storage::ExternalIopsConfig& iops_config) {
    std::string extfs_prefix = std::string(PROPERTY_EXTFS_PREFIX) +
                               std::to_string(collection_id) + ".";

    // Only set registered boolean defaults. Storage has no fs.anonymous key.
    for (const auto& [name, is_bool] : kExtfsFields) {
        if (is_bool && name != "anonymous") {
            properties[extfs_prefix + name] = std::string("false");
        }
    }

    // Absent keys default to minioadmin in storage and conflict with GCP tokens.
    properties[extfs_prefix + "access_key_id"] = std::string();
    properties[extfs_prefix + "access_key_value"] = std::string();

    // IOPS limiting is an External Table read policy, not an attribute of the
    // internal filesystem. Keep it out of fs.* and stamp it only into the
    // per-collection extfs namespace. These keys are intentionally absent
    // from kAllowedExtfsSpecKeys, so external_spec cannot override them.
    const auto initial_rate_key =
        ExternalFsPropertyKey(extfs_prefix, PROPERTY_FS_IOPS_INITIAL_RATE);
    const auto max_rate_key =
        ExternalFsPropertyKey(extfs_prefix, PROPERTY_FS_IOPS_MAX_RATE);
    milvus_storage::api::SetValue(
        properties,
        initial_rate_key.c_str(),
        std::to_string(iops_config.initial_rate).c_str());
    milvus_storage::api::SetValue(properties,
                                  max_rate_key.c_str(),
                                  std::to_string(iops_config.max_rate).c_str());

    // Layer 0b: inherit process-level fs.* settings. Position relative to the
    // later layers is arbitrary — none of these keys is in
    // kAllowedExtfsSpecKeys nor derived from the URI, so no other layer
    // writes them; it sits next to Layer 0 because both are defaults rather
    // than external-source-derived values.
    // For numeric tunables, "0" means "producer did not set it" (the convention in
    // ChunkManager.cpp, MinioChunkManager.cpp and the Go producer). Mirroring
    // it would be worse than not mirroring at all — before this key existed on
    // the extfs side, ExtractExternalFsProperties fell back to the library
    // default (100 connections), whereas an explicit "0" overrides it and
    // caps the external S3 client at max(io_capacity, 25). The producers are
    // guarded too; this is the last line of defence for the read path this
    // whole change exists to widen.
    for (const auto* fs_key : kExtfsInheritedFsFields) {
        auto value = PropertyValueAsString(properties, fs_key);
        if (!value.has_value() || *value == "0") {
            continue;
        }
        const auto extfs_key = ExternalFsPropertyKey(extfs_prefix, fs_key);
        milvus_storage::api::SetValue(
            properties, extfs_key.c_str(), value->c_str());
    }

    // Layer 1: derive bucket / address / storage_type / use_ssl from URI.
    // Caller must have run Go ValidateExternalSource; malformed here
    // signals etcd corruption or bypass — fail adjacent to bad input.
    auto scheme_end = external_source.find("://");
    if (!(scheme_end != std::string::npos)) {
        ThrowInfo(milvus::ErrorCode::ConfigInvalid,
                  "external_source for collection {} missing scheme: {}",
                  collection_id,
                  external_source);
    }

    std::string scheme = external_source.substr(0, scheme_end);
    auto rest = external_source.substr(scheme_end + 3);
    rest = rest.substr(0, rest.find_first_of("?#"));
    auto slash_pos = rest.find('/');
    // No slash after authority (e.g. "s3://mybucket"): entire rest is host,
    // path is empty. Only assert against the pathological "scheme://" case
    // where rest itself is empty.
    std::string host =
        (slash_pos != std::string::npos) ? rest.substr(0, slash_pos) : rest;
    if (!(!host.empty())) {
        ThrowInfo(milvus::ErrorCode::ConfigInvalid,
                  "external_source for collection {} has empty host: {}",
                  collection_id,
                  external_source);
    }

    std::string path_part =
        (slash_pos != std::string::npos) ? rest.substr(slash_pos + 1) : "";
    auto bucket_end = path_part.find('/');
    std::string path_bucket = (bucket_end != std::string::npos)
                                  ? path_part.substr(0, bucket_end)
                                  : path_part;

    milvus_storage::api::SetValue(
        properties, (extfs_prefix + "storage_type").c_str(), "remote");
    milvus_storage::api::SetValue(properties,
                                  (extfs_prefix + "use_ssl").c_str(),
                                  DeriveUseSSLFromScheme(scheme).c_str());

    // Default to Milvus-form (URI.host as endpoint). Layer 3 may rewrite
    // to AWS-form when DeriveEndpoint(cp, region) differs from URI.host.
    std::string address = host;
    if (address.find("://") == std::string::npos &&
        DeriveUseSSLFromScheme(scheme) == "false") {
        address = "http://" + address;
    }
    milvus_storage::api::SetValue(
        properties, (extfs_prefix + "address").c_str(), address.c_str());
    if (!path_bucket.empty()) {
        milvus_storage::api::SetValue(properties,
                                      (extfs_prefix + "bucket_name").c_str(),
                                      path_bucket.c_str());
    }

    // Layer 2: apply spec.extfs JSON. Gate every key through
    // kAllowedExtfsSpecKeys — defense-in-depth against property injection
    // if a caller bypasses Go ParseExternalSpec. Note: "address" is NOT in
    // the allowlist. endpoint_url is captured below and translated to the
    // internal address property instead of being forwarded verbatim.
    std::string spec_cloud_provider;
    std::string spec_region;
    std::string spec_endpoint_url;
    std::optional<std::string> spec_bucket_name;
    bool has_spec_endpoint_url = false;
    std::string broker_endpoint;
    bool legacy_broker = false;
    if (!external_spec.empty()) {
        try {
            simdjson::ondemand::parser parser;
            simdjson::padded_string padded(external_spec);
            auto doc = parser.iterate(padded);
            auto extfs_obj = doc.find_field("extfs");
            if (extfs_obj.error() == simdjson::SUCCESS) {
                for (auto field : extfs_obj.get_object()) {
                    try {
                        auto key = std::string(field.unescaped_key().value());
                        if (kAllowedExtfsSpecKeys.find(key) ==
                            kAllowedExtfsSpecKeys.end()) {
                            LOG_WARN(
                                "extfs key '{}' not in allowlist, dropped "
                                "(collection_id={}); Go-side validation "
                                "should have already rejected this",
                                key,
                                collection_id);
                            continue;
                        }
                        // Match Go's map[string]string: null is an empty string.
                        auto json_value = field.value();
                        std::string_view text;
                        if (!json_value.is_null().value() &&
                            json_value.get_string().get(text) !=
                                simdjson::SUCCESS) {
                            return arrow::Status::Invalid(
                                "extfs.", key, " must be a JSON string");
                        }
                        auto val = std::string(text);
                        if (key == "endpoint_url") {
                            has_spec_endpoint_url = true;
                            spec_endpoint_url = val;
                            continue;
                        }
                        if (key == "bucket_name") {
                            spec_bucket_name = std::move(val);
                            continue;
                        }
                        if (val.empty()) {
                            continue;
                        }
                        // External Tables read object storage only. Layer 1
                        // already selected it.
                        if (key == "storage_type" && val != "remote") {
                            return arrow::Status::Invalid(
                                "extfs.storage_type must be \"remote\"");
                        }
                        if (key == "credential_endpoint" ||
                            key == "azure_credential_endpoint") {
                            ARROW_ASSIGN_OR_RAISE(auto endpoint,
                                                  NormalizeBrokerEndpoint(val));
                            if (!broker_endpoint.empty() &&
                                broker_endpoint != endpoint) {
                                return arrow::Status::Invalid(
                                    "Conflicting credential broker endpoints");
                            }
                            broker_endpoint = std::move(endpoint);
                            legacy_broker = legacy_broker ||
                                            key == "azure_credential_endpoint";
                            continue;
                        }
                        if (key == "anonymous" && val == "false") {
                            // Explicit false clears the override. The storage
                            // property registry has no fs.anonymous entry.
                            properties.erase(extfs_prefix + key);
                            continue;
                        }
                        if (key == "cloud_provider") {
                            spec_cloud_provider = val;
                        } else if (key == "region") {
                            spec_region = val;
                        }
                        // "minio" is a Milvus-only cloud_provider sentinel
                        // meaning "self-hosted S3-compatible, do not derive
                        // endpoint and do not swap host". loon's allowlist
                        // does not include it, so propagate the value only
                        // for our swap-decision logic above and drop it
                        // before reaching loon.
                        if (key == "cloud_provider" && val == "minio") {
                            continue;
                        }
                        milvus_storage::api::SetValue(
                            properties,
                            (extfs_prefix + key).c_str(),
                            val.c_str());
                    } catch (const simdjson::simdjson_error& per_field) {
                        // A field that cannot be read would leave the spec
                        // partially applied.
                        return arrow::Status::Invalid(
                            "extfs field parse failed: ", per_field.what());
                    }
                }
            }
        } catch (const simdjson::simdjson_error& e) {
            LOG_ERROR(
                "Failed to parse external_spec for extfs overrides "
                "(collection_id={}): {}",
                collection_id,
                e.what());
            ThrowInfo(milvus::ErrorCode::ConfigInvalid,
                      "external_spec parse failed for collection {}: {}",
                      collection_id,
                      e.what());
        }
    }

    const auto value = [&](const char* key) {
        return PropertyValueAsString(properties, (extfs_prefix + key).c_str())
            .value_or("");
    };
    const bool use_iam =
        arrow::internal::AsciiEqualsCaseInsensitive(value("use_iam"), "true");
    const bool has_target = !value("gcp_target_service_account").empty();
    // Without a Broker, use_iam, role_arn and a GCP target all read with this
    // process's own cloud identity. Keep in sync with Go BrokerPolicy.Validate.
    if (broker_endpoint.empty() &&
        (use_iam || has_target || !value("role_arn").empty()) &&
        !server_identity_allowed.load()) {
        return arrow::Status::Invalid(
            "extfs.use_iam=true, extfs.role_arn and "
            "extfs.gcp_target_service_account require a credential broker "
            "unless common.security.allowExternalTableServerIdentity is true");
    }
    const auto validate_token_lifetime = [&](const char* mode) {
        const auto lifetime = value("load_frequency");
        if (lifetime.empty()) {
            return arrow::Status::OK();
        }
        uint64_t seconds = 0;
        const auto* end = lifetime.data() + lifetime.size();
        const auto [ptr, error] =
            std::from_chars(lifetime.data(), end, seconds);
        if (error != std::errc{} || ptr != end) {
            return arrow::Status::Invalid(mode,
                                          " has an invalid token lifetime");
        }
        if (seconds < 900 || seconds > 3600) {
            return arrow::Status::Invalid(
                mode, " requires load_frequency in [900, 3600]");
        }
        return arrow::Status::OK();
    };
    if (!broker_endpoint.empty()) {
        if (legacy_broker && spec_cloud_provider != "azure") {
            return arrow::Status::Invalid(
                "azure_credential_endpoint requires cloud_provider=azure");
        }
        if (spec_cloud_provider != "aws" && spec_cloud_provider != "aliyun" &&
            spec_cloud_provider != "tencent" &&
            spec_cloud_provider != "azure" && spec_cloud_provider != "gcp") {
            return arrow::Status::Invalid(
                "Unsupported credential broker cloud provider");
        }
        const auto reject_fields =
            [&](const char* mode, std::initializer_list<const char*> keys) {
                for (const auto* key : keys) {
                    if (!value(key).empty()) {
                        return arrow::Status::Invalid(
                            "Inactive credential field in ", mode, ": ", key);
                    }
                }
                return arrow::Status::OK();
            };
        if (spec_cloud_provider == "azure") {
            if (value("access_key_id").empty()) {
                return arrow::Status::Invalid(
                    "Azure broker requires access_key_id");
            }
            if (use_iam) {
                // Existing Azure target specs may carry unused S3 session fields.
                ARROW_RETURN_NOT_OK(reject_fields("Azure broker IAM",
                                                  {"azure_client_id",
                                                   "azure_tenant_id",
                                                   "external_id",
                                                   "session_name"}));
                ARROW_RETURN_NOT_OK(
                    validate_token_lifetime("Azure broker IAM"));
            } else if (value("azure_client_id").empty() ||
                       value("azure_tenant_id").empty() ||
                       value("region").empty()) {
                return arrow::Status::Invalid(
                    "Azure broker requires azure_client_id, azure_tenant_id "
                    "and region without use_iam=true");
            }
            ARROW_RETURN_NOT_OK(reject_fields("Azure broker",
                                              {"access_key_value",
                                               "role_arn",
                                               "gcp_target_service_account"}));
            if (value("anonymous") == "true") {
                return arrow::Status::Invalid(
                    "anonymous conflicts with Azure broker");
            }
        } else if (spec_cloud_provider == "gcp" || use_iam) {
            const bool is_gcp = spec_cloud_provider == "gcp";
            if (is_gcp && use_iam == has_target) {
                return arrow::Status::Invalid(
                    "GCP broker requires exactly one of use_iam=true and "
                    "gcp_target_service_account");
            }
            if (!is_gcp && has_target) {
                return arrow::Status::Invalid(
                    "Inactive credential field in broker IAM: "
                    "gcp_target_service_account");
            }
            ARROW_RETURN_NOT_OK(
                reject_fields(is_gcp ? "GCP broker" : "broker IAM",
                              {"role_arn",
                               "external_id",
                               "session_name",
                               "access_key_id",
                               "access_key_value",
                               "azure_client_id",
                               "azure_tenant_id"}));
        }
        ARROW_RETURN_NOT_OK(CheckCredentialBrokerEndpoint(broker_endpoint));
        properties.erase(extfs_prefix + "azure_credential_endpoint");
        milvus_storage::api::SetValue(
            properties,
            (extfs_prefix + "credential_endpoint").c_str(),
            broker_endpoint.c_str());
    }

    // Layer 3: resolve the effective endpoint.
    //
    // endpoint_url selects explicit-endpoint mode. In this mode
    // external_source has the standard scheme://bucket/key shape: URI.host is
    // the bucket, while endpoint_url is the physical S3-compatible address.
    // The Go API boundary validates the full URL contract. The checks here are
    // defense in depth for corrupted metadata or callers that bypass Go.
    if (has_spec_endpoint_url) {
        if (spec_bucket_name.has_value()) {
            return arrow::Status::Invalid(
                "extfs.bucket_name cannot be set with extfs.endpoint_url; "
                "the bucket comes from external_source");
        }
        std::string effective_endpoint = spec_endpoint_url;
        if (!effective_endpoint.empty() && effective_endpoint.back() == '/') {
            effective_endpoint.pop_back();
        }
        auto endpoint_scheme_end = effective_endpoint.find("://");
        AssertInfo(endpoint_scheme_end != std::string::npos,
                   "extfs.endpoint_url for collection {} missing scheme",
                   collection_id);
        std::string endpoint_scheme =
            effective_endpoint.substr(0, endpoint_scheme_end);
        std::transform(endpoint_scheme.begin(),
                       endpoint_scheme.end(),
                       endpoint_scheme.begin(),
                       [](unsigned char c) { return std::tolower(c); });
        AssertInfo(endpoint_scheme == "http" || endpoint_scheme == "https",
                   "extfs.endpoint_url for collection {} must use http or "
                   "https",
                   collection_id);
        std::string endpoint_authority =
            effective_endpoint.substr(endpoint_scheme_end + 3);
        AssertInfo(
            !endpoint_authority.empty() &&
                endpoint_authority.find_first_of("/@?#") == std::string::npos,
            "extfs.endpoint_url for collection {} must contain only "
            "scheme and authority",
            collection_id);
        AssertInfo(
            host.find(':') == std::string::npos,
            "external_source host for collection {} must be a bucket name "
            "without a port when extfs.endpoint_url is set",
            collection_id);

        effective_endpoint = endpoint_scheme + "://" + endpoint_authority;
        milvus_storage::api::SetValue(properties,
                                      (extfs_prefix + "address").c_str(),
                                      effective_endpoint.c_str());
        milvus_storage::api::SetValue(
            properties, (extfs_prefix + "bucket_name").c_str(), host.c_str());
        milvus_storage::api::SetValue(
            properties,
            (extfs_prefix + "use_ssl").c_str(),
            endpoint_scheme == "https" ? "true" : "false");
    } else {
        // AWS-form disambiguation via derived-endpoint vs URI.host.
        //   Compute DeriveEndpoint(cp, region). If non-empty and different
        //   from URI.host, source is AWS-form (scheme://bucket/key) — swap
        //   URI.host into bucket_name and write derived endpoint as address.
        //   Otherwise Milvus-form (URI.host == endpoint) or unresolvable —
        //   keep Layer1 values.
        //
        //   Path-segment heuristics are unreliable: AWS-form S3 keys may
        //   contain '/' (`s3://bucket/deep/key.parquet`) and Milvus-form URIs
        //   may omit keys (`s3://endpoint/bucket`). Comparing derive result
        //   with host handles both cases correctly — the derived endpoint
        //   string is a stable cloud-provider identifier, not dependent on
        //   path structure.
        // Swap decision uses ONLY the user-supplied cloud_provider, never a
        // scheme-inferred fallback. Self-hosted MinIO with
        // `s3://localhost:9000/bucket/...` is Milvus-form; inferring
        // cloud_provider=aws from scheme=s3 would produce
        // derived=https://s3.<region>.amazonaws.com, falsely classify host
        // as a bucket, and swap. When the user does not declare
        // cloud_provider, DeriveEndpoint returns empty and the URI is
        // treated as Milvus-form (host is endpoint).
        std::string derived = DeriveEndpoint(spec_cloud_provider, spec_region);
        // Cloud-family host suffix check: if URI.host ends with a known cloud
        // provider domain (AWS, GCP, Aliyun, Tencent, Huawei, Azure — all
        // endpoint variants including global/accelerate/dualstack/FIPS/VPC),
        // the URI is Milvus-form and URI.host is authoritative. Skip swap
        // regardless of whether DeriveEndpoint string-matches. This prevents
        // misclassifying `s3://s3.amazonaws.com/bucket/key` as AWS-form when
        // spec.region is a regional value.
        // A bare Azure Storage authority is the endpoint the source names, so
        // it also wins over the region-derived authority.
        std::string spec_cp = spec_cloud_provider;
        std::transform(spec_cp.begin(),
                       spec_cp.end(),
                       spec_cp.begin(),
                       [](unsigned char c) { return std::tolower(c); });
        const auto colon = host.find(':');
        const auto provider = CloudEndpointProvider(host.substr(0, colon));
        bool uri_host_is_cloud_endpoint =
            (colon == std::string::npos && !provider.empty()) ||
            (spec_cp == "azure" && IsAzureStorageAuthority(host));
        if (colon != std::string::npos && provider == spec_cp &&
            (provider == "aws" || provider == "aliyun" ||
             provider == "tencent" ||
             (provider == "gcp" &&
              (arrow::internal::AsciiEqualsCaseInsensitive(scheme, "gs") ||
               arrow::internal::AsciiEqualsCaseInsensitive(scheme, "gcs"))))) {
            // Classify the DNS hostname, but keep the complete address for
            // matching the storage URI and connecting to its explicit port.
            arrow::util::Uri endpoint;
            if (!endpoint.Parse("https://" + host).ok() ||
                endpoint.port() <= 0 || endpoint.port() > 65535 ||
                !endpoint.username().empty() || !endpoint.password().empty()) {
                return arrow::Status::Invalid(
                    "Cloud endpoint requires a port between 1 and 65535");
            }
            uri_host_is_cloud_endpoint = true;
        }
        const bool bucket_in_host = !uri_host_is_cloud_endpoint &&
                                    !derived.empty() &&
                                    StripURIScheme(derived) != host;
        // StorageUri::Parse decodes the path before splitting out the bucket.
        auto source_bucket =
            bucket_in_host ? host : arrow::util::UriUnescape(path_bucket);
        source_bucket = source_bucket.substr(0, source_bucket.find('/'));
        if (spec_bucket_name && !spec_bucket_name->empty() &&
            *spec_bucket_name != source_bucket) {
            return arrow::Status::Invalid(
                "extfs.bucket_name must match the bucket in "
                "external_source");
        }
        if (!bucket_in_host && !path_bucket.empty()) {
            if (spec_cp == "azure" && !broker_endpoint.empty() && use_iam &&
                path_bucket != source_bucket) {
                return arrow::Status::Invalid(
                    "Azure broker IAM requires an unescaped source "
                    "container");
            }
            milvus_storage::api::SetValue(
                properties,
                (extfs_prefix + "bucket_name").c_str(),
                source_bucket.c_str());
        }
        if (bucket_in_host) {
            milvus_storage::api::SetValue(
                properties,
                (extfs_prefix + "bucket_name").c_str(),
                host.c_str());
            milvus_storage::api::SetValue(properties,
                                          (extfs_prefix + "address").c_str(),
                                          derived.c_str());
        }
    }

    // Reconcile bare address with final use_ssl. Addresses that already
    // carry a scheme win. Azure is exempt: AzureFileSystemProducer does
    // `options.blob_storage_authority = ".blob." + config_.address`, so the
    // address must be a bare authority (e.g. "core.windows.net"); prepending
    // a scheme would break the concatenation.
    auto final_address = value("address");
    const bool use_ssl = value("use_ssl") == "true";
    if (value("cloud_provider") != "azure" && !final_address.empty() &&
        final_address.find("://") == std::string::npos) {
        final_address = (use_ssl ? "https://" : "http://") + final_address;
        milvus_storage::api::SetValue(properties,
                                      (extfs_prefix + "address").c_str(),
                                      final_address.c_str());
    }

    // Target impersonation and Broker tokens have the same endpoint contract
    // in Go admission and native readers, including persisted specs. Plain IAM
    // keeps milvus-storage's Bearer delivery policy: HTTPS *.googleapis.com,
    // or an endpoint the operator's primary GCP filesystem trusts.
    if (spec_cloud_provider == "gcp" &&
        (has_target || !broker_endpoint.empty())) {
        arrow::util::Uri endpoint;
        ARROW_RETURN_NOT_OK(endpoint.Parse(final_address));
        const auto hostname = arrow::internal::AsciiToLower(endpoint.host());
        constexpr std::string_view suffix = ".googleapis.com";
        if (!use_ssl || endpoint.scheme() != "https" ||
            hostname.size() <= suffix.size() || !hostname.ends_with(suffix)) {
            return arrow::Status::Invalid(
                "GCP Bearer credentials require HTTPS and a *.googleapis.com "
                "endpoint");
        }
        ARROW_RETURN_NOT_OK(validate_token_lifetime("GCP Bearer credentials"));
    }

    for (const auto* key : {PROPERTY_FS_TALON_MODE,
                            PROPERTY_FS_TALON_OPEN_ONLY,
                            PROPERTY_FS_TALON_SMALL_READ_THRESHOLD,
                            PROPERTY_FS_TALON_COORDINATOR,
                            PROPERTY_FS_TALON_NAMESPACE,
                            PROPERTY_FS_TALON_BLOCK_SIZE,
                            PROPERTY_FS_TALON_MAX_IDLE_PER_ADDR}) {
        const auto* source_key = std::string_view(key) == PROPERTY_FS_TALON_MODE
                                     ? "milvus.talon.external_mode"
                                     : key;
        const auto value = PropertyValueAsString(properties, source_key);
        const auto extfs_key = ExternalFsPropertyKey(extfs_prefix, key);
        if (value.has_value()) {
            properties[extfs_key] = *value;
        }
    }
    // Format-layer: emit per-format properties derived from spec.format.
    // Lance, Iceberg, Paimon, and Delta Lake use reader.exttable.snapshot_id.
    if (external_spec.empty()) {
        return arrow::Status::OK();
    }
    try {
        simdjson::ondemand::parser parser;
        simdjson::padded_string padded(external_spec);
        auto doc = parser.iterate(padded);
        std::string_view format_view;
        if (doc.find_field("format").get_string().get(format_view) ==
            simdjson::SUCCESS) {
            std::string format{format_view};
            if (format == "lance-table" || format == "iceberg-table" ||
                format == "paimon-table" || format == "deltalake-table") {
                // JSON fields may appear before or after "format".
                auto snapshot_field = doc.find_field_unordered("snapshot_id");
                int64_t snapshot_id = 0;
                auto int_err = snapshot_field.get_int64().get(snapshot_id);
                if (int_err == simdjson::INCORRECT_TYPE) {
                    std::string_view snapshot_view;
                    if (snapshot_field.get_string().get(snapshot_view) ==
                        simdjson::SUCCESS) {
                        try {
                            snapshot_id =
                                std::stoll(std::string(snapshot_view));
                            int_err = simdjson::SUCCESS;
                        } catch (const std::exception& e) {
                            LOG_WARN(
                                "{} parse failed "
                                "(collection_id={}): {}",
                                PROPERTY_READER_EXTTABLE_SNAPSHOT_ID,
                                collection_id,
                                e.what());
                        }
                    }
                }
                if (int_err == simdjson::SUCCESS) {
                    const auto error = milvus_storage::api::SetValue(
                        properties,
                        PROPERTY_READER_EXTTABLE_SNAPSHOT_ID,
                        std::to_string(snapshot_id).c_str());
                    if (error.has_value()) {
                        // An invalid snapshot must not fall back to latest.
                        return arrow::Status::Invalid(
                            PROPERTY_READER_EXTTABLE_SNAPSHOT_ID, ": ", *error);
                    }
                }
            }
            if (format == "paimon-table") {
                auto scan_mode = doc.find_field_unordered("scan_mode");
                if (scan_mode.error() == simdjson::NO_SUCH_FIELD) {
                    return arrow::Status::OK();
                }
                bool is_null = false;
                std::string_view mode;
                if (scan_mode.is_null().get(is_null) != simdjson::SUCCESS ||
                    (!is_null &&
                     scan_mode.get_string().get(mode) != simdjson::SUCCESS)) {
                    return arrow::Status::Invalid(
                        "Paimon scan_mode must be a string");
                }
                // Missing leaves reader defaults intact; null/empty means auto.
                const auto error = milvus_storage::api::SetValue(
                    properties,
                    PROPERTY_PAIMON_SCAN_MODE,
                    mode.empty() ? "auto" : std::string(mode).c_str());
                if (error.has_value()) {
                    return arrow::Status::Invalid(
                        PROPERTY_PAIMON_SCAN_MODE, ": ", *error);
                }
            }
        }
    } catch (const simdjson::simdjson_error& e) {
        // Top-level parse failure already caught by the extfs block above;
        // this second pass only runs after the first succeeded.
        LOG_WARN("format-props parse failed (collection_id={}): {}",
                 collection_id,
                 e.what());
    }
    return arrow::Status::OK();
}

void
InjectExternalSpecProperties(milvus_storage::api::Properties& properties,
                             int64_t collection_id,
                             const std::string& external_source,
                             const std::string& external_spec) {
    // Native callers bind the external source on a private reader snapshot.
    // Go FFI callers already selected a concrete backend before injection.
    const auto& config =
        milvus::storage::LoonFFIPropertiesSingleton::GetInstance();
    const auto status =
        InjectExternalSpecProperties(properties,
                                     collection_id,
                                     external_source,
                                     external_spec,
                                     config.GetExternalIopsConfig());
    if (!status.ok()) {
        ThrowInfo(milvus::InvalidParameter, "{}", status.message());
    }
    config.ApplyParquetReaderBackend(properties, /*external=*/true);
}

void
InjectExternalSpecPropertiesForReader(
    milvus_storage::api::Properties& properties,
    int64_t collection_id,
    const std::string& external_source,
    const std::string& external_spec) {
    InjectExternalSpecProperties(
        properties, collection_id, external_source, external_spec);
    properties.erase(PROPERTY_READER_EXTTABLE_SNAPSHOT_ID);
}

void
MirrorInternalFsAsExtfs(milvus_storage::api::Properties& properties) {
    const std::string fs_prefix = PROPERTY_FS_PREFIX;
    const std::string extfs_prefix =
        std::string(PROPERTY_EXTFS_PREFIX) + kInternalFsExtfsAlias + ".";
    std::vector<std::pair<std::string, std::string>> mirrored;
    for (const auto& [key, value] : properties) {
        if (key.compare(0, fs_prefix.size(), fs_prefix) != 0) {
            continue;
        }
        std::optional<std::string> text;
        if (const auto* str = std::get_if<std::string>(&value)) {
            // Keep empty strings: an absent access key takes the library
            // default (minioadmin), which conflicts with IAM and GCP tokens.
            text = *str;
        } else {
            text = PropertyValueAsString(properties, key.c_str());
        }
        if (text.has_value()) {
            mirrored.emplace_back(extfs_prefix + key.substr(fs_prefix.size()),
                                  std::move(*text));
        }
    }
    for (auto& [key, text] : mirrored) {
        properties[key] = std::move(text);
    }
}

std::string
LoonFSRootPath(const std::string& storage_type, const std::string& root_path) {
    if (storage_type == "local") {
        return kLoonLocalFSRootPath;
    }
    return root_path;
}

std::optional<LoonManifestPath>
ParseLoonManifestPath(const std::string& path) {
    auto j = json::parse(path, nullptr, /*allow_exceptions=*/false);
    if (j.is_discarded() || !j.is_object()) {
        return std::nullopt;
    }
    auto base_path = j.find("base_path");
    auto ver = j.find("ver");
    if (base_path == j.end() || !base_path->is_string() || ver == j.end() ||
        !ver->is_number_integer()) {
        return std::nullopt;
    }
    LoonManifestPath manifest_path{base_path->get<std::string>(),
                                   ver->get<int64_t>()};
    if (auto size = j.find("size");
        size != j.end() && size->is_number_integer()) {
        manifest_path.size = size->get<int64_t>();
    }
    return manifest_path;
}

LoonFFIResult
ReadLoonManifest(const LoonManifestPath& manifest_path,
                 const LoonProperties* properties,
                 LoonManifest** out_manifest) {
    LoonTransactionHandle handle = 0;
    auto result = loon_transaction_open(manifest_path.base_path.c_str(),
                                        properties,
                                        manifest_path.version,
                                        manifest_path.size,
                                        LOON_TRANSACTION_RESOLVE_FAIL,
                                        1,
                                        &handle);
    if (loon_ffi_is_success(&result) == 0) {
        return result;
    }
    loon_ffi_free_result(&result);
    result = loon_transaction_get_manifest(handle, out_manifest);
    loon_transaction_destroy(handle);
    return result;
}

std::shared_ptr<milvus_storage::api::Manifest>
GetLoonManifest(
    const std::string& path,
    const std::shared_ptr<const milvus_storage::api::Properties>& properties) {
    auto manifest_path = ParseLoonManifestPath(path);
    if (!manifest_path.has_value()) {
        ThrowInfo(milvus::ErrorCode::DataFormatBroken,
                  "Invalid manifest path: {}",
                  path);
    }

    auto fs_result =
        milvus_storage::FilesystemCache::getInstance().get(properties);
    if (!fs_result.ok()) {
        auto error = milvus_storage::ToSegcoreError(fs_result.status());
        ThrowInfo(error.get_error_code(),
                  "Failed to get filesystem: {}",
                  error.what());
    }
    auto fs = std::move(fs_result.ValueOrDie());

    auto transaction_result =
        milvus_storage::api::transaction::Transaction::Open(
            fs,
            manifest_path->base_path,
            manifest_path->version,
            manifest_path->size,
            milvus_storage::api::transaction::FailResolver,
            1);
    if (!transaction_result.ok()) {
        auto error =
            milvus_storage::ToSegcoreError(transaction_result.status());
        ThrowInfo(error.get_error_code(),
                  "Failed to open transaction: {}",
                  error.what());
    }
    auto transaction = std::move(transaction_result.ValueOrDie());
    auto manifest_result = transaction->GetManifest();
    if (!manifest_result.ok()) {
        auto error = milvus_storage::ToSegcoreError(manifest_result.status());
        ThrowInfo(
            error.get_error_code(), "Failed to get manifest: {}", error.what());
    }
    return manifest_result.ValueOrDie();
}

bool
IsSameLoonManifestPath(const std::string& lhs, const std::string& rhs) {
    if (lhs == rhs) {
        return true;
    }
    auto lhs_revision = ParseLoonManifestPath(lhs);
    auto rhs_revision = ParseLoonManifestPath(rhs);
    return lhs_revision.has_value() && rhs_revision.has_value() &&
           lhs_revision->base_path == rhs_revision->base_path &&
           lhs_revision->version == rhs_revision->version;
}

// ==================== C-ABI: external spec injection ====================
//
// Bridges Go callers into the C++ InjectExternalSpecProperties pipeline so
// that URI parsing, endpoint derivation, AWS-form rewriting, allowlist
// enforcement, and format-property derivation (reader.exttable.snapshot_id etc.)
// all live in a single implementation driven by the raw external_spec JSON.

extern "C" LoonFFIResult
loon_properties_inject_external_spec(LoonProperties* properties,
                                     int64_t collection_id,
                                     const char* external_source,
                                     const char* external_spec,
                                     uint32_t iops_initial_rate,
                                     uint32_t iops_max_rate) {
    if (properties == nullptr) {
        RETURN_ERROR(LOON_INVALID_ARGS, "properties is null");
    }
    if (external_source == nullptr || external_source[0] == '\0') {
        RETURN_SUCCESS();  // no-op for internal (non-external) collections
    }
    if (iops_initial_rate == 0) {
        RETURN_ERROR(LOON_INVALID_ARGS,
                     "external IOPS initial rate must be greater than zero");
    }
    try {
        // Load existing flat LoonProperties into a typed Properties map.
        milvus_storage::api::Properties props;
        for (size_t i = 0; i < properties->count; ++i) {
            const auto& p = properties->properties[i];
            if (p.key != nullptr && p.value != nullptr) {
                props[p.key] = std::string(p.value);
            }
        }

        // Keep Go-provided values call-local. Publishing them to the singleton
        // would couple concurrent FFI and native reads through global state.
        const milvus::storage::ExternalIopsConfig iops_config{iops_initial_rate,
                                                              iops_max_rate};
        const auto status =
            InjectExternalSpecProperties(props,
                                         collection_id,
                                         external_source,
                                         external_spec ? external_spec : "",
                                         iops_config);
        if (!status.ok()) {
            RETURN_ERROR(LOON_INVALID_PROPERTIES, status.message());
        }

        // Rebuild LoonProperties from the merged map. Free old entries first
        // so ownership stays with loon_properties_free.
        for (size_t i = 0; i < properties->count; ++i) {
            free(properties->properties[i].key);
            free(properties->properties[i].value);
        }
        free(properties->properties);
        properties->properties = nullptr;
        properties->count = 0;

        size_t n = props.size();
        if (n == 0) {
            RETURN_SUCCESS();
        }
        auto* arr =
            static_cast<LoonProperty*>(malloc(sizeof(LoonProperty) * n));
        if (arr == nullptr) {
            RETURN_ERROR(LOON_MEMORY_ERROR,
                         "failed to malloc LoonProperty array of size ",
                         n);
        }
        size_t i = 0;
        for (const auto& kv : props) {
            arr[i].key = strdup(kv.first.c_str());
            // Registered properties such as snapshot_id are stored as INT64.
            const auto value = PropertyValueAsString(props, kv.first.c_str());
            arr[i].value = strdup(value ? value->c_str() : "");
            ++i;
        }
        properties->properties = arr;
        properties->count = n;
        RETURN_SUCCESS();
    } catch (std::exception& e) {
        RETURN_EXCEPTION(e.what());
    }
}
