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

	// Preserve context termination so callers can stop retries and classify
	// canceled operations correctly. A transport timeout is not a context
	// termination even though net/http reports it as context.DeadlineExceeded
	// through errors.Is; it is classified below as a transient network error.
	if merr.IsCanceledOrTimeout(err) && !isTransportTimeout(err) {
		return err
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
		isTransportTimeout(err)
}

// isTransportTimeout reports whether err is a timeout raised by the network
// transport itself (dial, TLS handshake, response header or read timeout),
// as opposed to the caller's context being canceled or reaching its deadline.
//
// Both satisfy net.Error with Timeout() == true, and net/http makes its
// transport timeouts match context.DeadlineExceeded through errors.Is, so the
// two are told apart by identity: a context termination carries the context
// sentinel itself somewhere in its chain, a transport timeout does not.
// The request never got an answer, so it is safe to send again.
func isTransportTimeout(err error) bool {
	var netErr net.Error
	if !errors.As(err, &netErr) || !netErr.Timeout() {
		return false
	}
	for e := err; e != nil; e = errors.UnwrapOnce(e) {
		//nolint:errorlint // identity is the point: errors.Is cannot tell these apart.
		if e == context.DeadlineExceeded || e == context.Canceled {
			return false
		}
	}
	return true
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
