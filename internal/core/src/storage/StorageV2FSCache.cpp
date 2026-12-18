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

#include "storage/StorageV2FSCache.h"
#include <future>
#include <mutex>
#include <shared_mutex>
#include "milvus-storage/filesystem/fs.h"
#include "milvus-storage/properties.h"
#include "log/Log.h"
#include "storage/loon_ffi/util.h"
#include "storage/loon_ffi/property_singleton.h"

namespace milvus::storage {

StorageV2FSCache&
StorageV2FSCache::Instance() {
    static StorageV2FSCache instance;
    return instance;
}

milvus_storage::ArrowFileSystemPtr
StorageV2FSCache::Get(const Key& key) {
    // Convert Key to api::Properties and delegate to FilesystemCache
    // This ensures all filesystems are managed by a single cache with metrics support
    milvus_storage::api::Properties props;
    std::string address = key.address;
    if (!key.useSSL && !address.empty() &&
        address.find("://") == std::string::npos) {
        address = "http://" + address;
    }
    props[PROPERTY_FS_ADDRESS] = address;
    props[PROPERTY_FS_BUCKET_NAME] = key.bucket_name;
    props[PROPERTY_FS_ACCESS_KEY_ID] = key.access_key_id;
    props[PROPERTY_FS_ACCESS_KEY_VALUE] = key.access_key_value;
    // Keys handed to this filesystem already carry the storage prefix, so the
    // local filesystem is rooted at "/" (remote is rooted at the bucket by
    // milvus-storage regardless of root_path). See LoonFSRootPath.
    const auto fs_root_path = LoonFSRootPath(key.storage_type, key.root_path);
    props[PROPERTY_FS_ROOT_PATH] = fs_root_path;
    props[PROPERTY_FS_STORAGE_TYPE] = key.storage_type;
    props[PROPERTY_FS_CLOUD_PROVIDER] = key.cloud_provider;
    props[PROPERTY_FS_IAM_ENDPOINT] = key.iam_endpoint;
    props[PROPERTY_FS_LOG_LEVEL] = key.log_level;
    props[PROPERTY_FS_REGION] = key.region;
    props[PROPERTY_FS_USE_SSL] = key.useSSL;
    props[PROPERTY_FS_SSL_CA_CERT] = key.sslCACert;
    props[PROPERTY_FS_USE_IAM] = key.useIAM;
    props[PROPERTY_FS_USE_VIRTUAL_HOST] = key.useVirtualHost;
    props[PROPERTY_FS_REQUEST_TIMEOUT_MS] = key.requestTimeoutMs;
    props[PROPERTY_FS_GCP_NATIVE_WITHOUT_AUTH] = key.gcp_native_without_auth;
    props[PROPERTY_FS_GCP_CREDENTIAL_JSON] = key.gcp_credential_json;
    props[PROPERTY_FS_USE_CUSTOM_PART_UPLOAD] = key.use_custom_part_upload;
    props[PROPERTY_FS_MAX_CONNECTIONS] = key.max_connections;
    const auto crt_queue_sizes =
        LoonFFIPropertiesSingleton::GetInstance().GetS3CrtQueueSizes();
    props[PROPERTY_FS_S3_CRT_QUEUE_SIZES] = crt_queue_sizes;
    if (!key.tls_min_version.empty() && key.tls_min_version != "default") {
        props[PROPERTY_FS_TLS_MIN_VERSION] = key.tls_min_version;
    }
    props[PROPERTY_FS_USE_CRC32C_CHECKSUM] = key.use_crc32c_checksum;
    // Node-local, like the CRT queue sizes: job messages do not carry it.
    props[PROPERTY_FS_AZURE_FORCE_FLAT_NAMESPACE] =
        LoonFFIPropertiesSingleton::GetInstance().GetAzureForceFlatNamespace();
    if (key.storage_type != "local") {
        // This shared FS serves arbitrary operations. Restricted policies are
        // selected only at the corresponding operation's reader entry point.
        props[PROPERTY_FS_TALON_MODE] =
            (key.talon_enabled_stages == 0 ||
             key.talon_enabled_stages == kTalonStagesAll)
                ? key.talon_mode
                : uint32_t{0};
        props[PROPERTY_FS_TALON_COORDINATOR] = key.talon_coordinator;
        if (!key.talon_namespace.empty()) {
            props[PROPERTY_FS_TALON_NAMESPACE] = key.talon_namespace;
        }
        if (key.talon_small_read_threshold > 0) {
            props[PROPERTY_FS_TALON_SMALL_READ_THRESHOLD] =
                key.talon_small_read_threshold;
        }
        if (key.talon_block_size > 0) {
            props[PROPERTY_FS_TALON_BLOCK_SIZE] = key.talon_block_size;
        }
        if (key.talon_max_idle_per_addr > 0) {
            props[PROPERTY_FS_TALON_MAX_IDLE_PER_ADDR] =
                key.talon_max_idle_per_addr;
        }
    }

    LOG_INFO(
        "StorageV2FSCache::Get: address={}, bucket={}, key_prefix={}, "
        "fs_root_path={}, storage_type={}, crt_queue_sizes={}",
        key.address,
        key.bucket_name,
        key.root_path,
        fs_root_path,
        key.storage_type,
        crt_queue_sizes);

    auto result = milvus_storage::FilesystemCache::getInstance().get(props, "");

    if (!result.ok()) {
        LOG_WARN("create arrow file system failed, error: {}",
                 result.status().ToString());
        return nullptr;
    }

    LOG_INFO("StorageV2FSCache::Get: got filesystem successfully");
    return result.ValueOrDie();
}

}  // namespace milvus::storage
