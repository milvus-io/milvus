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

package objectstorage

import (
	"context"
	"io"
	"io/fs"
	"net"
	"net/http"
	"strings"
	"syscall"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/cockroachdb/errors"
	"github.com/minio/minio-go/v7"
	"google.golang.org/api/googleapi"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Error code constants for cloud provider error mapping.
const (
	// Azure Blob Storage error codes
	azureBlobNotFound      = "BlobNotFound"
	azureServerBusy        = "ServerBusy"
	azureAuthFailed        = "AuthenticationFailed"
	azureAuthFailure       = "AuthorizationFailure"
	azureContainerNotFound = "ContainerNotFound"
	azureInvalidParam      = "InvalidParameterValue"
	azureInvalidRange      = "InvalidRange"
	azureRequestBodyTooLg  = "RequestBodyTooLarge"

	// S3-compatible error codes (AWS S3, MinIO, Aliyun OSS, Tencent COS, etc.)
	minioNoSuchKey    = "NoSuchKey"
	minioSlowDown     = "SlowDown"
	minioTooMany      = "TooManyRequestsException"
	minioAccessDenied = "AccessDenied"
	minioInvalidKeyId = "InvalidAccessKeyId"
	minioSigMismatch  = "SignatureDoesNotMatch"
	minioNoSuchBucket = "NoSuchBucket"
	// #nosec G101 -- cloud provider error code constants, not credentials.
	minioInvalidToken = "InvalidToken"
	// #nosec G101 -- cloud provider error code constants, not credentials.
	minioExpiredToken   = "ExpiredToken"
	minioInvalidArg     = "InvalidArgument"
	minioInvalidRequest = "InvalidRequest"
	minioInvalidRange   = "InvalidRange"
	minioEntityTooLarge = "EntityTooLarge"
	minioMaxMessage     = "MaxMessageLengthExceeded"
	// Aliyun OSS specific error codes (S3-compatible, via MinIO client)
	// #nosec G101 -- cloud provider error code constants, not credentials.
	ossSecurityTokenExpired = "SecurityTokenExpired"
	ossInvalidAccessKeyId   = "InvalidAccessKeyId.Inactive"
)

// ToMilvusIoError preserves typed and context errors and classifies provider errors.
func ToMilvusIoError(fileName string, err error) error {
	if err == nil {
		return nil
	}

	// If error is already a Milvus error, return it as-is to avoid double-wrapping
	if merr.IsMilvusError(err) {
		return err
	}

	if merr.IsCanceledOrTimeout(err) {
		// Preserve context termination so callers can stop retries and
		// classify canceled operations correctly.
		if !IsTransportTimeout(err) {
			return err
		}
		// A transport timeout is not a context termination even though
		// net/http reports it as context.DeadlineExceeded through errors.Is.
		// The cause is rendered into the message and not kept in the chain:
		// with the cause attached, the result would still match
		// context.DeadlineExceeded, and callers that test
		// merr.IsCanceledOrTimeout before retriability would stop retrying.
		return merr.WrapErrServiceUnavailableMsg("object storage %s: %s", fileName, err.Error())
	}

	var azErr *azcore.ResponseError
	if errors.As(err, &azErr) {
		switch azErr.ErrorCode {
		case azureBlobNotFound:
			return merr.WrapErrIoKeyNotFound(fileName, err.Error())
		case azureServerBusy:
			return merr.WrapErrIoTooManyRequests(fileName, err)
		case azureAuthFailed, azureAuthFailure:
			return merr.WrapErrIoPermissionDenied(fileName, err)
		case azureContainerNotFound:
			return merr.WrapErrIoBucketNotFound(fileName, err)
		case azureInvalidParam:
			return merr.WrapErrIoInvalidArgument(fileName, err)
		case azureInvalidRange:
			return merr.WrapErrIoInvalidRange(fileName, err)
		case azureRequestBodyTooLg:
			return merr.WrapErrIoEntityTooLarge(fileName, err)
		default:
			return classifyHTTPStatusError(fileName, azErr.StatusCode, err)
		}
	}

	var minioErr minio.ErrorResponse
	if errors.As(err, &minioErr) {
		switch minioErr.Code {
		case minioNoSuchKey:
			return merr.WrapErrIoKeyNotFound(fileName, err.Error())
		case minioSlowDown, minioTooMany:
			return merr.WrapErrIoTooManyRequests(fileName, err)
		case minioAccessDenied, minioInvalidKeyId, minioSigMismatch, ossInvalidAccessKeyId:
			return merr.WrapErrIoPermissionDenied(fileName, err)
		case minioNoSuchBucket:
			return merr.WrapErrIoBucketNotFound(fileName, err)
		case minioInvalidToken, minioExpiredToken, ossSecurityTokenExpired:
			return merr.WrapErrIoInvalidCredentials(fileName, err)
		case minioInvalidArg, minioInvalidRequest:
			return merr.WrapErrIoInvalidArgument(fileName, err)
		case minioInvalidRange:
			return merr.WrapErrIoInvalidRange(fileName, err)
		case minioEntityTooLarge, minioMaxMessage:
			return merr.WrapErrIoEntityTooLarge(fileName, err)
		default:
			return classifyHTTPStatusError(fileName, minioErr.StatusCode, err)
		}
	}

	// Check GCP cloud.google.com/go/storage sentinels before *googleapi.Error:
	// storage >= v1.51 multi-wraps ErrBucketNotExist with a 404 *googleapi.Error,
	// which would otherwise be misclassified as ErrIoKeyNotFound.
	if IsGcsObjectNotExist(err) {
		return merr.WrapErrIoKeyNotFound(fileName, err.Error())
	}
	if IsGcsBucketNotExist(err) {
		return merr.WrapErrIoBucketNotFound(fileName, err)
	}

	var gcsErr *googleapi.Error
	if errors.As(err, &gcsErr) {
		switch gcsErr.Code {
		case http.StatusNotFound:
			return merr.WrapErrIoKeyNotFound(fileName, err.Error())
		case http.StatusTooManyRequests:
			return merr.WrapErrIoTooManyRequests(fileName, err)
		case http.StatusForbidden:
			return merr.WrapErrIoPermissionDenied(fileName, err)
		case http.StatusUnauthorized:
			return merr.WrapErrIoInvalidCredentials(fileName, err)
		case http.StatusBadRequest:
			return merr.WrapErrIoInvalidArgument(fileName, err)
		case http.StatusRequestedRangeNotSatisfiable:
			return merr.WrapErrIoInvalidRange(fileName, err)
		case http.StatusRequestEntityTooLarge:
			return merr.WrapErrIoEntityTooLarge(fileName, err)
		default:
			return classifyHTTPStatusError(fileName, gcsErr.Code, err)
		}
	}

	if errors.Is(err, fs.ErrNotExist) {
		return merr.WrapErrIoKeyNotFound(fileName, err.Error())
	}

	// syscall.ECONNRESET is typically triggered by rate limiting
	if errors.Is(err, syscall.ECONNRESET) {
		return merr.WrapErrIoTooManyRequests(fileName, err)
	}
	if errors.Is(err, io.ErrUnexpectedEOF) {
		return merr.WrapErrIoUnexpectEOF(fileName, err)
	}
	if isTransientNetworkError(err) {
		return merr.WrapErrServiceUnavailableErr(err, "object storage %s", fileName)
	}
	if isSTSThrottlingError(err) {
		return merr.WrapErrIoTooManyRequests(fileName, err)
	}
	return merr.WrapErrIoFailed(fileName, err)
}

func classifyHTTPStatusError(fileName string, statusCode int, err error) error {
	switch {
	case statusCode == http.StatusTooManyRequests:
		return merr.WrapErrIoTooManyRequests(fileName, err)
	case statusCode >= http.StatusInternalServerError, statusCode == http.StatusRequestTimeout:
		return merr.WrapErrServiceUnavailableErr(err, "object storage %s", fileName)
	default:
		return merr.WrapErrIoFailed(fileName, err)
	}
}

func isTransientNetworkError(err error) bool {
	return errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, syscall.EPIPE) || errors.Is(err, syscall.ETIMEDOUT) ||
		IsTransportTimeout(err)
}

// IsTransportTimeout reports whether err is a timeout raised by the network
// transport itself (dial, TLS handshake, response header or read timeout),
// as opposed to the caller's context being canceled or reaching its deadline.
//
// Both satisfy net.Error with Timeout() == true, and net/http makes its
// transport timeouts match context.DeadlineExceeded through errors.Is, so
// errors.Is cannot tell the two apart. err is a transport timeout when it
// contains a timeout net.Error and nothing in it is a context termination
// (see isContextTermination).
// The request never got an answer, so it is safe to send again.
//
// Callers that hold a raw object storage error and test it for context
// termination must exclude this case; an error returned by ToMilvusIoError
// needs no such check.
func IsTransportTimeout(err error) bool {
	var netErr net.Error
	if !errors.As(err, &netErr) || !netErr.Timeout() {
		return false
	}
	return !isContextTermination(err)
}

// isContextTermination reports whether err, or any error it wraps, is a
// termination of the caller's context. An error in the tree counts when it is:
//   - the context.DeadlineExceeded or context.Canceled sentinel itself, or
//   - a wrapper that is not a timeout itself but reports a context sentinel
//     through its Is method. The GCS client returns such an error when the
//     caller's context ends while the client waits between its own retries:
//     Unwrap leads to the last attempt's error, which can be a transport
//     timeout, and the context error is reachable only through Is.
//
// Errors that wrap several causes (Unwrap() []error) are searched in full.
func isContextTermination(err error) bool {
	if err == nil {
		return false
	}
	//nolint:errorlint // identity is the point: errors.Is cannot tell these apart.
	if err == context.DeadlineExceeded || err == context.Canceled {
		return true
	}
	// Type assertions, not errors.As: only this node is inspected here, the
	// rest of the tree is visited below.
	if _, isTimeout := err.(interface{ Timeout() bool }); !isTimeout {
		if m, ok := err.(interface{ Is(error) bool }); ok &&
			(m.Is(context.DeadlineExceeded) || m.Is(context.Canceled)) {
			return true
		}
	}
	if multi, ok := err.(interface{ Unwrap() []error }); ok {
		for _, cause := range multi.Unwrap() {
			if isContextTermination(cause) {
				return true
			}
		}
		return false
	}
	return isContextTermination(errors.UnwrapOnce(err))
}

// isSTSThrottlingError matches raw STS rate-limit errors returned by third-party
// credential providers (such as aliyun/credentials-go or minio-go AWS IAM) before
// an object storage request reaches the bucket endpoint.
func isSTSThrottlingError(err error) bool {
	msg := err.Error()
	return strings.Contains(msg, "Throttling.User") ||
		strings.Contains(msg, "Throttling.Api") ||
		strings.Contains(msg, "ThrottlingException") ||
		strings.Contains(msg, "RequestLimitExceeded")
}
