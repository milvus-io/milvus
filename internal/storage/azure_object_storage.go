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

package storage

import (
	"context"
	"fmt"
	"io"
	"net/url"
	"strings"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/bloberror"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blockblob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/container"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/service"

	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	objectstore "github.com/milvus-io/milvus/pkg/v3/objectstorage/store"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type AzureObjectStorage struct {
	*service.Client

	// sourceService addresses the copy source account when it differs from the
	// client's own account. Cross-account source reads cannot be authorized by
	// the client credential, so source URLs built from it carry sourceSAS.
	sourceService *service.Client
	sourceSAS     string
}

const (
	azureCopyPollInterval = 200 * time.Millisecond
	// Caller deadlines are honored. This default only applies when the caller
	// passes a context without a deadline, so pending Azure copies cannot hang forever.
	azureCopyDefaultTimeout = 24 * time.Hour
)

func newAzureObjectStorageWithConfig(ctx context.Context, c *objectstorage.Config) (*AzureObjectStorage, error) {
	client, err := objectstorage.NewAzureObjectStorageClient(ctx, c)
	if err != nil {
		return nil, err
	}
	storage := &AzureObjectStorage{Client: client}
	if c.AzureSourceSAS == "" {
		return storage, nil
	}
	sourceURL, err := azureServiceURL(c.AzureSourceEndpoint, c.AzureSourceUseSSL)
	if err != nil {
		return nil, err
	}
	// NoCredential keeps this client anonymous: the source account is
	// authorized by the SAS token carried on each source URL, not by any
	// credential pipeline of its own.
	sourceService, err := service.NewClientWithNoCredential(sourceURL, nil)
	if err != nil {
		return nil, merr.WrapErrParameterInvalidErr(err, "invalid azure copy source endpoint")
	}
	storage.sourceService = sourceService
	storage.sourceSAS = strings.TrimPrefix(c.AzureSourceSAS, "?")
	return storage, nil
}

func azureServiceURL(host string, useSSL bool) (string, error) {
	host = strings.ToLower(strings.TrimSpace(strings.TrimSuffix(host, ".")))
	if host == "" {
		return "", merr.WrapErrParameterInvalidMsg("azure copy source endpoint is empty")
	}
	scheme := "https"
	if !useSSL {
		scheme = "http"
	}
	// Round-trip through url.Parse so anything that is not a bare host — a
	// path, query, fragment, userinfo, or an invalid character — is rejected
	// here rather than producing a malformed copy source URL.
	u, err := url.Parse(scheme + "://" + host + "/")
	if err != nil || u.Host != host || u.Path != "/" || u.RawQuery != "" || u.Fragment != "" {
		return "", merr.WrapErrParameterInvalidMsg("azure copy source endpoint %q must be a bare service host", host)
	}
	return u.String(), nil
}

// BlobReader is implemented because Azure's stream body does not have ReadAt and Seek interfaces.
// BlobReader is not concurrency safe.
type BlobReader struct {
	ctx           context.Context
	client        *blockblob.Client
	position      int64
	start, end    int64 // Absolute bounds of a range request. A zero end reads to EOF.
	body          io.ReadCloser
	contentLength int64
	hasSize       bool
}

func NewBlobReader(ctx context.Context, client *blockblob.Client, offset, size int64) (*BlobReader, error) {
	if offset < 0 || (size > 0 && offset+size < offset) {
		return nil, merr.WrapErrIoFailedReason("invalid blob range")
	}
	r := &BlobReader{ctx: ctx, client: client, position: offset}
	if size > 0 {
		r.start, r.end = offset, offset+size
	}
	return r, nil
}

// Azure uses count zero for an open-ended range, including a whole-blob GET.
func (b *BlobReader) download(offset, count int64) (blob.DownloadStreamResponse, error) {
	if offset < b.start || (b.end != 0 && offset >= b.end) {
		return blob.DownloadStreamResponse{}, io.EOF
	}
	if b.end != 0 && (count == 0 || count > b.end-offset) {
		count = b.end - offset
	}
	return b.client.DownloadStream(b.ctx, &blob.DownloadStreamOptions{
		Range: blob.HTTPRange{Offset: offset, Count: count},
	})
}

func (b *BlobReader) Read(p []byte) (n int, err error) {
	if b.body == nil {
		object, err := b.download(b.position, 0)
		if err != nil {
			return 0, err
		}
		if object.ContentLength == nil || *object.ContentLength < 0 {
			if object.Body != nil {
				_ = object.Body.Close()
			}
			return 0, merr.WrapErrIoFailedReason("blob response missing valid content length")
		}
		b.body = object.Body
		b.contentLength = *object.ContentLength
		b.hasSize = true
	}
	// RemoteChunkManager primes the response headers with Read(nil).
	if len(p) == 0 {
		return 0, nil
	}
	n, err = b.body.Read(p)
	b.position += int64(n)
	return n, err
}

func (b *BlobReader) Close() error {
	if b.body != nil {
		return b.body.Close()
	}
	return nil
}

func (b *BlobReader) ReadAt(p []byte, off int64) (n int, err error) {
	if len(p) == 0 {
		return 0, nil
	}
	object, err := b.download(off, int64(len(p)))
	if err != nil {
		return 0, err
	}
	defer object.Body.Close()
	return io.ReadFull(object.Body, p)
}

func (b *BlobReader) Seek(offset int64, whence int) (int64, error) {
	var base int64
	switch whence {
	case io.SeekStart:
	case io.SeekCurrent:
		base = b.position
	case io.SeekEnd:
		props, err := b.client.GetProperties(b.ctx, nil)
		if err != nil {
			return 0, err
		}
		base = *props.ContentLength
		if b.end != 0 {
			base = min(base, b.end)
		}
	default:
		return 0, merr.WrapErrIoFailedReason("invalid whence")
	}
	position := base + offset
	if position < b.start {
		return 0, merr.WrapErrIoFailedReason("seek before blob range")
	}
	if position != b.position {
		if err := b.Close(); err != nil {
			return 0, err
		}
		b.body = nil
		b.position = position
	}
	return position, nil
}

func (b *BlobReader) Size() (int64, error) {
	if !b.hasSize {
		return -1, merr.WrapErrIoFailedReason("blob size is unavailable before read")
	}
	return b.contentLength, nil
}

func (AzureObjectStorage *AzureObjectStorage) GetObject(ctx context.Context, bucketName, objectName string, offset int64, size int64) (FileReader, error) {
	return NewBlobReader(ctx, AzureObjectStorage.Client.NewContainerClient(bucketName).NewBlockBlobClient(objectName), offset, size)
}

func (AzureObjectStorage *AzureObjectStorage) PutObject(ctx context.Context, bucketName, objectName string, reader io.Reader, objectSize int64) error {
	_, err := AzureObjectStorage.Client.NewContainerClient(bucketName).NewBlockBlobClient(objectName).UploadStream(ctx, reader, &azblob.UploadStreamOptions{})
	return objectstorage.ToMilvusIoError(objectName, err)
}

func (AzureObjectStorage *AzureObjectStorage) StatObject(ctx context.Context, bucketName, objectName string) (int64, error) {
	info, err := AzureObjectStorage.Client.NewContainerClient(bucketName).NewBlockBlobClient(objectName).GetProperties(ctx, &blob.GetPropertiesOptions{})
	if err != nil {
		return 0, objectstorage.ToMilvusIoError(objectName, err)
	}
	return *info.ContentLength, nil
}

// PrefixWalkSkipsZeroByteObjects reports that recursive prefix walks skip
// 0-byte blobs (directory placeholders on Azure), so callers deleting a prefix
// must retain explicit exact-key deletion for paths that may be 0-byte objects.
func (*AzureObjectStorage) PrefixWalkSkipsZeroByteObjects() bool {
	return true
}

func (AzureObjectStorage *AzureObjectStorage) WalkWithObjects(ctx context.Context, bucketName string, prefix string, recursive bool, walkFunc ChunkObjectWalkFunc) error {
	if recursive {
		pager := AzureObjectStorage.Client.NewContainerClient(bucketName).NewListBlobsFlatPager(&azblob.ListBlobsFlatOptions{
			Prefix: &prefix,
		})
		for pager.More() {
			pageResp, err := pager.NextPage(ctx)
			if err != nil {
				return objectstorage.ToMilvusIoError(prefix, err)
			}
			for _, blob := range pageResp.Segment.BlobItems {
				if azureZeroByteBlob(blob) {
					continue
				}
				if !walkFunc(&ChunkObjectInfo{FilePath: *blob.Name, ModifyTime: *blob.Properties.LastModified}) {
					return nil
				}
			}
		}
	} else {
		pager := AzureObjectStorage.Client.NewContainerClient(bucketName).NewListBlobsHierarchyPager("/", &container.ListBlobsHierarchyOptions{
			Prefix: &prefix,
		})
		for pager.More() {
			pageResp, err := pager.NextPage(ctx)
			if err != nil {
				return objectstorage.ToMilvusIoError(prefix, err)
			}

			for _, blob := range pageResp.Segment.BlobItems {
				if !walkFunc(&ChunkObjectInfo{FilePath: *blob.Name, ModifyTime: *blob.Properties.LastModified}) {
					return nil
				}
			}
			for _, blob := range pageResp.Segment.BlobPrefixes {
				if !walkFunc(&ChunkObjectInfo{FilePath: *blob.Name, ModifyTime: time.Now()}) {
					return nil
				}
			}
		}
	}
	return nil
}

func (AzureObjectStorage *AzureObjectStorage) RemoveObject(ctx context.Context, bucketName, objectName string) error {
	_, err := AzureObjectStorage.Client.NewContainerClient(bucketName).NewBlockBlobClient(objectName).Delete(ctx, &blob.DeleteOptions{})
	return objectstorage.ToMilvusIoError(objectName, err)
}

func (AzureObjectStorage *AzureObjectStorage) CopyObjectCrossBucket(ctx context.Context, srcContainer, srcObjectName, dstContainer, dstObjectName string) error {
	srcURL := AzureObjectStorage.sourceCopyURL(srcContainer, srcObjectName)
	dstBlobClient := AzureObjectStorage.NewContainerClient(dstContainer).NewBlockBlobClient(dstObjectName)
	// General object copies retain overwrite semantics. Only snapshot copies
	// own immutable destinations and may reuse a previous completed copy.
	_, err := startAzureCopy(ctx, dstBlobClient, srcURL, dstObjectName, &blob.StartCopyFromURLOptions{})
	return err
}

// CopyObjectCrossBucketAndGetSize serves the immutable snapshot ObjectStore path.
func (AzureObjectStorage *AzureObjectStorage) CopyObjectCrossBucketAndGetSize(ctx context.Context, srcContainer, srcObjectName, dstContainer, dstObjectName string) (int64, error) {
	srcURL := AzureObjectStorage.sourceCopyURL(srcContainer, srcObjectName)
	dstBlobClient := AzureObjectStorage.NewContainerClient(dstContainer).NewBlockBlobClient(dstObjectName)
	return startOrResumeAzureCopy(ctx, dstBlobClient, srcURL, dstObjectName)
}

// sourceCopyURL builds the read-side URL of a server-side copy. Same-account
// copies reuse the client's own service URL; cross-account copies address the
// source account directly and append the SAS that authorizes the read.
func (AzureObjectStorage *AzureObjectStorage) sourceCopyURL(srcContainer, srcObjectName string) string {
	if AzureObjectStorage.sourceService == nil {
		return AzureObjectStorage.NewContainerClient(srcContainer).NewBlockBlobClient(srcObjectName).URL()
	}
	return AzureObjectStorage.sourceService.NewContainerClient(srcContainer).NewBlockBlobClient(srcObjectName).URL() +
		"?" + AzureObjectStorage.sourceSAS
}

// startOrResumeAzureCopy copies immutable snapshot objects into task/job-owned
// destinations. Conditional creation prevents another task or an SDK retry from
// replacing a completed copy's ID while its original caller is still polling.
// Existing destinations are reusable only after source and status validation.
// A stale failed/aborted copy may be replaced once, guarded by its ETag.
func startOrResumeAzureCopy(ctx context.Context, dstBlobClient *blockblob.Client, srcURL, dstObjectName string) (int64, error) {
	ifNoneMatch := azcore.ETag("*")
	return startAzureCopy(ctx, dstBlobClient, srcURL, dstObjectName, &blob.StartCopyFromURLOptions{
		AccessConditions: &blob.AccessConditions{
			ModifiedAccessConditions: &blob.ModifiedAccessConditions{IfNoneMatch: &ifNoneMatch},
		},
	})
}

func startAzureCopy(ctx context.Context, dstBlobClient *blockblob.Client, srcURL, dstObjectName string, options *blob.StartCopyFromURLOptions) (int64, error) {
	response, err := dstBlobClient.StartCopyFromURL(ctx, srcURL, options)
	if err != nil && !bloberror.HasCode(err, bloberror.PendingCopyOperation) {
		// Azurite reports BlobAlreadyExists for conditional creation. A
		// conflict only permits polling; source, ID and status still validate
		// the existing copy before it can be reported as successful.
		if options.AccessConditions == nil || !bloberror.HasCode(err, bloberror.ConditionNotMet, bloberror.TargetConditionNotMet, bloberror.BlobAlreadyExists) {
			return 0, objectstorage.ToMilvusIoError(dstObjectName, err)
		}
	}

	copyID := ""
	if response.CopyID != nil {
		copyID = *response.CopyID
	}
	// After an initial conditional-create conflict, only a failure observed on
	// the first successful properties read may be restarted.
	// If-Match retries and newly accepted copies must report their own failures.
	restartFailed := err != nil && options.AccessConditions != nil &&
		options.AccessConditions.ModifiedAccessConditions != nil &&
		options.AccessConditions.ModifiedAccessConditions.IfNoneMatch != nil
	return waitAzureCopyComplete(ctx, dstBlobClient, dstObjectName, srcURL, copyID, restartFailed)
}

func waitAzureCopyComplete(
	ctx context.Context,
	dstBlobClient *blockblob.Client,
	dstObjectName string,
	expectedSource string,
	expectedCopyID string,
	restartFailed bool,
) (int64, error) {
	if _, ok := ctx.Deadline(); !ok {
		timeoutCtx, cancel := context.WithTimeout(ctx, azureCopyDefaultTimeout)
		defer cancel()
		ctx = timeoutCtx
	}

	ticker := time.NewTicker(azureCopyPollInterval)
	defer ticker.Stop()
	copyID := expectedCopyID

	for {
		if err := ctx.Err(); err != nil {
			return 0, err
		}

		props, err := dstBlobClient.GetProperties(ctx, &blob.GetPropertiesOptions{})
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return 0, ctxErr
			}
			mappedErr := objectstorage.ToMilvusIoError(dstObjectName, err)
			if merr.IsNonRetryableErr(mappedErr) {
				return 0, mappedErr
			}
			// GetProperties is idempotent, so transient poll failures can be
			// retried without replaying StartCopyFromURL.
			if err := waitAzureCopyPoll(ctx, ticker); err != nil {
				return 0, err
			}
			continue
		}
		// Once a properties read observes pending, a later failure is reported
		// without restarting that copy.
		canRestart := restartFailed
		restartFailed = false
		if expectedSource != "" {
			// The service echoes the copy source without a guarantee about the
			// query string, so compare the URL identity only: a SAS-bearing
			// source must still verify against its credential-free form.
			expectedIdentity := azureCopySourceIdentity(expectedSource)
			actualIdentity := ""
			if props.CopySource != nil {
				actualIdentity = azureCopySourceIdentity(*props.CopySource)
			}
			if actualIdentity != expectedIdentity {
				// Report credential-free identities only: the raw URLs may carry
				// the source SAS in their query strings, and this error bubbles
				// into snapshot job failure reasons and logs.
				return 0, merr.WrapErrIoFailedMsg(
					"azure copy source mismatch for %s: expected %s, actual %s",
					dstObjectName, expectedIdentity, actualIdentity)
			}
		}
		if copyID == "" && props.CopyID != nil {
			copyID = *props.CopyID
		} else if copyID != "" && (props.CopyID == nil || *props.CopyID != copyID) {
			actualCopyID := ""
			if props.CopyID != nil {
				actualCopyID = *props.CopyID
			}
			return 0, merr.WrapErrIoFailedMsg(
				"azure copy ID mismatch for %s: expected %s, actual %s",
				dstObjectName, copyID, actualCopyID)
		}
		if props.CopyStatus == nil {
			return 0, merr.WrapErrIoFailedReason(fmt.Sprintf("azure copy status for %s is empty", dstObjectName))
		}

		switch *props.CopyStatus {
		case blob.CopyStatusTypeSuccess:
			// The successful poll already contains the destination size.
			if props.ContentLength == nil || *props.ContentLength < 0 {
				return 0, &objectstore.CopySizeError{Err: merr.WrapErrDataIntegrityMsg("Azure copy returned no valid size for %s", dstObjectName)}
			}
			return *props.ContentLength, nil
		case blob.CopyStatusTypeFailed, blob.CopyStatusTypeAborted:
			if canRestart && expectedSource != "" && copyID != "" &&
				props.ETag != nil && *props.ETag != "" && *props.ETag != "*" {
				// Replace only the failed version we just validated. A competing
				// retry or an SDK replay loses this condition and joins the winner
				// through startAzureCopy. If-Match disables further restarts.
				return startAzureCopy(ctx, dstBlobClient, expectedSource, dstObjectName, &blob.StartCopyFromURLOptions{
					AccessConditions: &blob.AccessConditions{
						ModifiedAccessConditions: &blob.ModifiedAccessConditions{IfMatch: props.ETag},
					},
				})
			}
			statusDescription := ""
			if props.CopyStatusDescription != nil {
				statusDescription = *props.CopyStatusDescription
			}
			return 0, merr.WrapErrIoFailedReason(
				fmt.Sprintf("azure copy for %s finished with status %s: %s", dstObjectName, *props.CopyStatus, statusDescription))
		case blob.CopyStatusTypePending:
			if err := waitAzureCopyPoll(ctx, ticker); err != nil {
				return 0, err
			}
		default:
			return 0, merr.WrapErrIoFailedReason(
				fmt.Sprintf("azure copy for %s returned unknown status %s", dstObjectName, *props.CopyStatus))
		}
	}
}

func waitAzureCopyPoll(ctx context.Context, ticker *time.Ticker) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-ticker.C:
		return nil
	}
}

func azureCopySourceIdentity(sourceURL string) string {
	if i := strings.Index(sourceURL, "?"); i >= 0 {
		sourceURL = sourceURL[:i]
	}
	if u, err := url.Parse(sourceURL); err == nil && u.Host != "" && (u.Scheme == "http" || u.Scheme == "https") {
		port := u.Port()
		if (u.Scheme == "https" && port == "443") || (u.Scheme == "http" && port == "80") {
			u.Host = strings.TrimSuffix(u.Host, ":"+port)
		}
		u.Host = strings.ToLower(u.Host)
		sourceURL = u.String()
	}
	// Compare the unescaped form: the service may echo an equivalent source
	// URL with different percent-encoding than the request carried.
	if unescaped, err := url.PathUnescape(sourceURL); err == nil {
		return unescaped
	}
	return sourceURL
}
