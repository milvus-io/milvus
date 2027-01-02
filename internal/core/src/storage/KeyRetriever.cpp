#include "storage/KeyRetriever.h"

#include <cstdlib>
#include <cstring>
#include <exception>
#include <mutex>
#include <new>
#include <system_error>
#include <utility>

#include "arrow/io/caching.h"
#include "arrow/result.h"
#include "arrow/status.h"
#include "common/EasyAssert.h"
#include "fmt/format.h"
#include "glog/logging.h"
#include "log/Log.h"
#include "milvus-storage/common/extend_status.h"
#include "milvus-storage/reader.h"
#include "parquet/exception.h"
#include "parquet/properties.h"
#include "storage/PluginLoader.h"
#include "storage/StatusToErrorCode.h"
#include "storage/plugin/PluginInterface.h"

namespace milvus::storage {
namespace {
std::mutex arrow_reader_properties_mutex;
parquet::ArrowReaderProperties arrow_reader_properties =
    parquet::default_arrow_reader_properties();

}  // namespace

std::function<std::string(const std::string&)>
MakeManifestKeyRetriever(bool needed) {
    if (needed && PluginLoader::GetInstance().getCipherPlugin()) {
        return [](const std::string& key_metadata) {
            return KeyRetriever().GetKey(key_metadata);
        };
    }
    return nullptr;
}

void
SetManifestKeyRetriever(milvus_storage::api::Reader& reader, bool needed) {
    // A non-empty callback disables Parquet footer reuse even for plain files.
    if (auto retriever = MakeManifestKeyRetriever(needed)) {
        reader.set_keyretriever(std::move(retriever));
    }
}

std::pair<std::string, std::string>
GetWriterEncryptionParams(const CPluginContext* context) {
    if (context == nullptr) {
        ThrowInfo(ErrorCode::InvalidParameter, "c_plugin_context is nullptr");
    }
    if (!context->key || !*context->key) {
        ThrowInfo(ErrorCode::InvalidParameter, "missing writer keyset");
    }
    auto plugin = PluginLoader::GetInstance().getCipherPlugin();
    if (!plugin) {
        ThrowInfo(ErrorCode::Unsupported, "missing cipher plugin");
    }
    constexpr auto failure = "cipher plugin failed to create writer key";
    std::string key;
    std::string metadata;
    try {
        auto result = plugin->GetEncryptorForKeyset(
            context->ez_id, context->collection_id, context->key);
        if (!result.first) {
            ThrowInfo(ErrorCode::InvalidParameter,
                      "cipher plugin returned no encryptor");
        }
        key = result.first->GetKey();
        metadata = std::move(result.second);
    } catch (const SegcoreError& e) {
        ThrowInfo(e.get_error_code(), "{}", failure);
    } catch (const ::parquet::ParquetStatusException& e) {
        ThrowInfo(ArrowStatusToErrorCode(e.status()), "{}", failure);
    } catch (const std::system_error& e) {
        ThrowInfo(e.code() == std::errc::timed_out
                      ? ErrorCode::StorageTransientError
                      : ErrorCode::StorageError,
                  "{}",
                  failure);
    } catch (const std::bad_alloc&) {
        ThrowInfo(ErrorCode::MemAllocateFailed, "{}", failure);
    } catch (...) {
        ThrowInfo(ErrorCode::StorageError, "{}", failure);
    }
    if ((key.size() != 16 && key.size() != 24 && key.size() != 32) ||
        metadata.empty() || metadata.find('\0') != std::string::npos) {
        ThrowInfo(ErrorCode::InvalidParameter,
                  "cipher plugin returned unusable encryption parameters");
    }
    return {std::move(key),
            EncodeKeyMetadata(
                context->ez_id, context->collection_id, std::move(metadata))};
}

KeyRetriever::KeyRetriever(const CPluginContext* context) {
    if (context == nullptr) {
        return;
    }
    if (!context->key || !*context->key) {
        ThrowInfo(ErrorCode::InvalidParameter, "missing reader keyset");
    }
    auto cipher = PluginLoader::GetInstance().getCipherPlugin();
    if (!cipher) {
        ThrowInfo(ErrorCode::Unsupported, "missing cipher plugin");
    }
    has_keyset_ = true;
    bound_ez_id_ = context->ez_id;
    bound_keyset_ = context->key;
}

std::string
KeyRetriever::GetKey(const std::string& key_metadata) {
    // Parquet catches ParquetException at the reader boundary. Never copy
    // plugin diagnostics or key material into the returned status.
    auto retrieve = [&]() -> ::arrow::Result<std::string> {
        constexpr auto failure = "cipher plugin failed to retrieve key";
        try {
            auto context = DecodeKeyMetadata(key_metadata);
            if (!context) {
                return milvus_storage::MakeExtendError(
                    milvus_storage::ExtendStatusCode::PackedFileCorrupted,
                    "invalid encryption metadata");
            }
            if (has_keyset_ && context->ez_id != bound_ez_id_) {
                return milvus_storage::MakeExtendError(
                    milvus_storage::ExtendStatusCode::PackedInvalidArgs,
                    fmt::format("file encryption zone {} does not match bound "
                                "keyset zone {}",
                                context->ez_id,
                                bound_ez_id_));
            }
            auto plugin = PluginLoader::GetInstance().getCipherPlugin();
            if (!plugin) {
                return milvus_storage::MakeExtendError(
                    milvus_storage::ExtendStatusCode::PackedUnexpected,
                    "missing cipher plugin");
            }
            auto decryptor =
                has_keyset_
                    ? plugin->GetDecryptorForKeyset(context->ez_id,
                                                    context->collection_id,
                                                    bound_keyset_,
                                                    std::string(context->key))
                    : plugin->GetDecryptor(context->ez_id,
                                           context->collection_id,
                                           std::string(context->key));
            if (!decryptor) {
                return milvus_storage::MakeExtendError(
                    milvus_storage::ExtendStatusCode::PackedUnexpected,
                    "cipher plugin returned no decryptor");
            }
            return decryptor->GetKey();
        } catch (const SegcoreError& e) {
            if (e.get_error_code() == ErrorCode::StorageTransientError) {
                return milvus_storage::MakeExtendError(
                    milvus_storage::ExtendStatusCode::StorageTransientService,
                    failure);
            }
            if (e.get_error_code() == ErrorCode::MemAllocateFailed) {
                return ::arrow::Status::OutOfMemory(failure);
            }
            return milvus_storage::MakeExtendError(
                milvus_storage::ExtendStatusCode::PackedUnexpected, failure);
        } catch (const ::parquet::ParquetStatusException& e) {
            const auto& status = e.status();
            if (auto detail =
                    milvus_storage::ExtendStatusDetail::UnwrapStatus(status)) {
                return milvus_storage::MakeExtendError(detail->code(), failure);
            }
            return ::arrow::Status(status.code(), failure);
        } catch (const std::system_error& e) {
            if (e.code() == std::errc::timed_out) {
                return milvus_storage::MakeExtendError(
                    milvus_storage::ExtendStatusCode::StorageTransientTimeout,
                    failure);
            }
            return milvus_storage::MakeExtendError(
                milvus_storage::ExtendStatusCode::PackedUnexpected, failure);
        } catch (const std::bad_alloc&) {
            return ::arrow::Status::OutOfMemory(failure);
        } catch (...) {
            return milvus_storage::MakeExtendError(
                milvus_storage::ExtendStatusCode::PackedUnexpected, failure);
        }
    };
    PARQUET_ASSIGN_OR_THROW(auto key, retrieve());
    return key;
}

parquet::ReaderProperties
GetReaderProperties(const CPluginContext* context) {
    parquet::ReaderProperties reader_properties =
        parquet::default_reader_properties();
    parquet::FileDecryptionProperties::Builder builder;
    reader_properties.file_decryption_properties(
        builder.key_retriever(std::make_shared<KeyRetriever>(context))
            ->plaintext_files_allowed()
            ->build());
    return reader_properties;
}

parquet::ArrowReaderProperties
GetArrowReaderProperties() {
    std::lock_guard<std::mutex> lock(arrow_reader_properties_mutex);
    return arrow_reader_properties;
}

parquet::ArrowReaderProperties
GetArrowReaderProperties(bool eager_prebuffer) {
    auto properties = GetArrowReaderProperties();
    if (!eager_prebuffer) {
        return properties;
    }
    // Only when the ranges are fetched changes. The coalescing limits stay as
    // configured, so an eager reader issues the same requests as a lazy one.
    auto cache_options = properties.cache_options();
    cache_options.lazy = false;
    cache_options.prefetch_limit = 0;
    properties.set_pre_buffer(true);
    properties.set_cache_options(cache_options);
    return properties;
}

void
ConfigureArrowReaderProperties(int64_t hole_size_limit_bytes,
                               int64_t range_size_limit_bytes) {
    auto properties = parquet::default_arrow_reader_properties();
    auto cache_options = properties.cache_options();
    if (hole_size_limit_bytes > 0) {
        cache_options.hole_size_limit = hole_size_limit_bytes;
    }
    if (range_size_limit_bytes > 0) {
        cache_options.range_size_limit = range_size_limit_bytes;
    }
    AssertInfo(cache_options.range_size_limit > cache_options.hole_size_limit,
               "arrow reader range size limit must be greater than hole size "
               "limit, range_size_limit={}, hole_size_limit={}",
               cache_options.range_size_limit,
               cache_options.hole_size_limit);
    properties.set_cache_options(cache_options);

    std::lock_guard<std::mutex> lock(arrow_reader_properties_mutex);
    arrow_reader_properties = properties;
}

std::string
EncodeKeyMetadata(int64_t ez_id, int64_t collection_id, std::string key) {
    return fmt::format("{}_{}_{}", ez_id, collection_id, key);
}

std::shared_ptr<CPluginContext>
DecodeKeyMetadata(const std::string& key_metadata) {
    // Keep the wrapped key alive for as long as its C context is used.
    struct OwnedContext : CPluginContext {
        std::string wrapped_key;
    };
    auto context = std::make_shared<OwnedContext>();
    try {
        auto first_pos = key_metadata.find('_');
        if (first_pos == std::string::npos) {
            return nullptr;
        }

        auto second_pos = key_metadata.find('_', first_pos + 1);
        if (second_pos == std::string::npos) {
            return nullptr;
        }

        context->ez_id = std::stoll(key_metadata.substr(0, first_pos));
        context->collection_id = std::stoll(
            key_metadata.substr(first_pos + 1, second_pos - (first_pos + 1)));
        context->wrapped_key = key_metadata.substr(second_pos + 1);
        context->key = context->wrapped_key.c_str();
    } catch (const std::bad_alloc&) {
        throw;
    } catch (const std::exception&) {
        LOG_WARN("failed to decode key metadata");
        return nullptr;
    }
    return context;
}

}  // namespace milvus::storage
