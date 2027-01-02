// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include "capture.h"

#include <new>

#include "common/EasyAssert.h"
#include "folly/OperationCancelled.h"

namespace avocet {

Status::Status(ErrorCode code,
               std::string_view message,
               int32_t native_code) noexcept
    : code_(code), native_code_(native_code) {
    // Converting an allocation failure must work even if the diagnostic cannot fit.
    try {
        message_.assign(message);
    } catch (...) {
    }
}

[[noreturn]] void
internal::InvalidState(const char* message) {
    throw milvus::SegcoreError(milvus::UnexpectedError, message);
}

namespace {

ErrorCode
Classify(milvus::ErrorCode code) noexcept {
    switch (code) {
        case milvus::InvalidParameter:
        case milvus::ExprInvalid:
            return ErrorCode::InvalidParameter;
        case milvus::ConfigInvalid:
        case milvus::DataTypeInvalid:
            return ErrorCode::InvalidConfiguration;
        case milvus::Unsupported:
            return ErrorCode::Unsupported;
        case milvus::NotImplemented:
            return ErrorCode::NotImplemented;
        case milvus::FollyCancel:
            return ErrorCode::Cancelled;
        case milvus::MemAllocateFailed:
            return ErrorCode::OutOfMemory;
        case milvus::InsufficientResource:
            return ErrorCode::InsufficientResource;
        case milvus::DataFormatBroken:
            return ErrorCode::CorruptData;
        case milvus::StorageTransientError:
            return ErrorCode::TransientStorage;
        case milvus::StorageError:
        case milvus::MmapError:
        case milvus::FileCreateFailed:
        case milvus::FileOpenFailed:
        case milvus::FileReadFailed:
        case milvus::FileWriteFailed:
        case milvus::ObjectNotExist:
            return ErrorCode::IO;
        case milvus::UnexpectedError:
            return ErrorCode::Unexpected;
        default:
            return ErrorCode::Backend;
    }
}

}  // namespace

folly::Unexpected<Status>
internal::CurrentFailure() noexcept {
    try {
        throw;
    } catch (const milvus::SegcoreError& e) {
        const auto code = e.get_error_code();
        return folly::makeUnexpected(Status(Classify(code), e.what(), code));
    } catch (const std::bad_alloc& e) {
        return folly::makeUnexpected(Status(
            ErrorCode::OutOfMemory, e.what(), milvus::MemAllocateFailed));
    } catch (const folly::OperationCancelled& e) {
        return folly::makeUnexpected(
            Status(ErrorCode::Cancelled, e.what(), milvus::FollyCancel));
    } catch (const std::exception& e) {
        return folly::makeUnexpected(
            Status(ErrorCode::Unexpected, e.what(), milvus::UnexpectedError));
    } catch (...) {
        return folly::makeUnexpected(Status(ErrorCode::Unexpected,
                                            "Unknown exception",
                                            milvus::UnexpectedError));
    }
}

}  // namespace avocet
