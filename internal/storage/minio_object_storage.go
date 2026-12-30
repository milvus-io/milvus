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
	"io"
	"net/http"
	"unicode/utf8"

	"github.com/cockroachdb/errors"
	"github.com/minio/minio-go/v7"

	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	objectstore "github.com/milvus-io/milvus/pkg/v3/objectstorage/store"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

var (
	_ ObjectStorage     = (*MinioObjectStorage)(nil)
	_ BulkObjectStorage = (*MinioObjectStorage)(nil)
)

type MinioObjectStorage struct {
	*minio.Client

	cloudProvider string
}

type ObjectReader struct {
	*minio.Object
}

func (or *ObjectReader) Size() (int64, error) {
	stat, err := or.Stat()
	if err != nil {
		return -1, err
	}
	return stat.Size, nil
}

func newMinioObjectStorageWithConfig(ctx context.Context, c *objectstorage.Config) (*MinioObjectStorage, error) {
	resolvedConfig := *c
	resolvedConfig.CloudProvider = objectstorage.ResolveCloudProvider(c)
	minIOClient, err := objectstorage.NewMinioClient(ctx, &resolvedConfig)
	if err != nil {
		return nil, err
	}
	return &MinioObjectStorage{Client: minIOClient, cloudProvider: resolvedConfig.CloudProvider}, nil
}

func (minioObjectStorage *MinioObjectStorage) GetObject(ctx context.Context, bucketName, objectName string, offset int64, size int64) (FileReader, error) {
	opts := minio.GetObjectOptions{}
	if offset > 0 || size > 0 {
		end := int64(0)
		if size > 0 {
			end = offset + size - 1
		}
		err := opts.SetRange(offset, end)
		if err != nil {
			mlog.Warn(ctx, "failed to set range", mlog.String("bucket", bucketName), mlog.String("path", objectName), mlog.Err(err))
			return nil, objectstorage.ToMilvusIoError(objectName, err)
		}
	}
	object, err := minioObjectStorage.Client.GetObject(ctx, bucketName, objectName, opts)
	if err != nil {
		return nil, objectstorage.ToMilvusIoError(objectName, err)
	}
	return &ObjectReader{
		Object: object,
	}, nil
}

func (minioObjectStorage *MinioObjectStorage) PutObject(ctx context.Context, bucketName, objectName string, reader io.Reader, objectSize int64) error {
	_, err := minioObjectStorage.Client.PutObject(ctx, bucketName, objectName, reader, objectSize, minioObjectStorage.putObjectOptions())
	return objectstorage.ToMilvusIoError(objectName, err)
}

func (minioObjectStorage *MinioObjectStorage) putObjectOptions() minio.PutObjectOptions {
	if !paramtable.Get().MinioCfg.DisableAWSChunkedEncoding.GetAsBool() {
		return minio.PutObjectOptions{}
	}
	return minio.PutObjectOptions{
		DisableContentSha256: true,
	}
}

func (minioObjectStorage *MinioObjectStorage) StatObject(ctx context.Context, bucketName, objectName string) (int64, error) {
	info, err := minioObjectStorage.Client.StatObject(ctx, bucketName, objectName, minio.StatObjectOptions{})
	return info.Size, objectstorage.ToMilvusIoError(objectName, err)
}

func (minioObjectStorage *MinioObjectStorage) WalkWithObjects(ctx context.Context, bucketName string, prefix string, recursive bool, walkFunc ChunkObjectWalkFunc) (err error) {
	// if minio has lots of objects under the provided path
	// recursive = true may timeout during the recursive browsing the objects.
	// See also: https://github.com/milvus-io/milvus/issues/19095
	// So we can change the `ListObjectsMaxKeys` to limit the max keys by batch to avoid timeout.
	in := minioObjectStorage.ListObjects(ctx, bucketName, minio.ListObjectsOptions{
		Prefix:    prefix,
		Recursive: recursive,
		MaxKeys:   paramtable.Get().MinioCfg.ListObjectsMaxKeys.GetAsInt(),
	})

	for object := range in {
		if object.Err != nil {
			return objectstorage.ToMilvusIoError(prefix, object.Err)
		}
		if !walkFunc(&ChunkObjectInfo{FilePath: object.Key, ModifyTime: object.LastModified}) {
			return nil
		}
	}
	return nil
}

func (minioObjectStorage *MinioObjectStorage) RemoveObject(ctx context.Context, bucketName, objectName string) error {
	err := minioObjectStorage.Client.RemoveObject(ctx, bucketName, objectName, minio.RemoveObjectOptions{})
	if isDeleteSucceededWithOK(err) {
		return nil
	}
	return objectstorage.ToMilvusIoError(objectName, err)
}

// isDeleteSucceededWithOK reports whether a RemoveObject error only says that the
// store answered DeleteObject with HTTP 200. The S3 API specifies 204 for a
// successful delete and minio-go reports every other status as an error, but
// some S3-compatible stores answer 200 and have deleted the object. A
// conforming store never answers 200 here, so this changes nothing for them.
func isDeleteSucceededWithOK(err error) bool {
	if err == nil {
		return false
	}
	return minio.ToErrorResponse(err).StatusCode == http.StatusOK
}

// errBulkRemoveUnsupported signals that the S3 Multi-Delete endpoint explicitly
// rejected the request with HTTP 501 Not Implemented or 405 Method Not Allowed,
// so RemoteChunkManager may safely fall back to bounded individual deletes.
var errBulkRemoveUnsupported = errors.New("bulk remove unsupported")

// isBulkDeleteUnsupportedStatus reports whether a request-level S3 Multi-Delete
// error explicitly returned HTTP 501 Not Implemented or 405 Method Not Allowed.
// Per-key errors and HTTP 500 responses carrying those codes must not trigger
// whole-batch fallback.
func mergePerKeyRemoveError(existing, incoming error) error {
	if incoming == nil {
		return existing
	}
	if errors.Is(incoming, merr.ErrIoKeyNotFound) {
		if existing == nil {
			return incoming
		}
		return existing
	}
	if existing == nil || errors.Is(existing, merr.ErrIoKeyNotFound) {
		return incoming
	}
	return merr.Combine(existing, incoming)
}

func isBulkDeleteUnsupportedStatus(err error) bool {
	if err == nil {
		return false
	}
	errResp := minio.ToErrorResponse(err)
	return errResp.StatusCode == http.StatusNotImplemented ||
		errResp.StatusCode == http.StatusMethodNotAllowed
}

func isValidXML10Char(r rune) bool {
	return r == 0x09 ||
		r == 0x0A ||
		r == 0x0D ||
		(r >= 0x20 && r <= 0xD7FF) ||
		(r >= 0xE000 && r <= 0xFFFD) ||
		(r >= 0x10000 && r <= 0x10FFFF)
}

// isValidXML10String reports whether str is valid UTF-8 and contains only XML
// 1.0 Char code points (https://www.w3.org/TR/xml/#charsets), matching
// minio-go's hasInvalidXMLChar check plus UTF-8 validation. Keys that fail
// this check are deleted directly via RemoveObject instead of passing through
// RemoveObjectsWithResult, avoiding minio-go's internal single-delete side path
// that reports single-object errors with an empty ObjectName.
func isValidXML10String(str string) bool {
	if !utf8.ValidString(str) {
		return false
	}
	for _, r := range str {
		if !isValidXML10Char(r) {
			return false
		}
	}
	return true
}

// RemoveObjects removes objects with the S3 Multi-Delete API and returns one
// result per input object. The MinIO SDK splits the input into requests of at
// most 1,000 objects. Keys that cannot be represented in XML 1.0 are handled
// independently via RemoveObject so their errors cannot poison the bulk batch.
// A bulk response without an object name has an unknown scope, so the bulk
// subset fails closed.
func (minioObjectStorage *MinioObjectStorage) RemoveObjects(ctx context.Context, bucketName string, objectNames []string) []RemoveResult {
	results := make([]RemoveResult, len(objectNames))
	if len(objectNames) == 0 {
		return results
	}
	positions := make(map[string][]int, len(objectNames))
	bulkNames := make([]string, 0, len(objectNames))
	directNames := make([]string, 0)
	for i, objectName := range objectNames {
		results[i].Path = objectName
		if _, ok := positions[objectName]; !ok {
			if isValidXML10String(objectName) {
				bulkNames = append(bulkNames, objectName)
			} else {
				directNames = append(directNames, objectName)
			}
		}
		positions[objectName] = append(positions[objectName], i)
	}

	directResolved := make([]bool, len(objectNames))
	for _, objectName := range directNames {
		var err error
		if ctx.Err() != nil {
			err = objectstorage.ToMilvusIoError(objectName, ctx.Err())
		} else {
			err = minioObjectStorage.RemoveObject(ctx, bucketName, objectName)
		}
		for _, index := range positions[objectName] {
			directResolved[index] = true
			results[index].Err = err
		}
	}
	if len(bulkNames) == 0 {
		return results
	}

	// The SDK may reject a request before consuming objects (for example, an
	// invalid bucket name). Use a derived context so the producer cannot be left
	// blocked after the result channel closes.
	submitCtx, cancelSubmit := context.WithCancel(ctx)
	defer cancelSubmit()
	objects := make(chan minio.ObjectInfo)
	go func() {
		defer close(objects)
		for _, objectName := range bulkNames {
			select {
			case objects <- minio.ObjectInfo{Key: objectName}:
			case <-submitCtx.Done():
				return
			}
		}
	}()

	resolved := make([]bool, len(objectNames))
	var batchErr error
	unsupportedBulk := false
	nonFallbackBatchErr := false
	observeCtx, obs := objectstorage.WithBulkDeleteObservation(ctx)
	resultCh := minioObjectStorage.RemoveObjectsWithResult(observeCtx, bucketName, objects, minio.RemoveObjectsOptions{})
	for result := range resultCh {
		if result.ObjectName == "" {
			if result.Err != nil {
				switch {
				case isBulkDeleteUnsupportedStatus(result.Err):
					unsupportedBulk = true
					batchErr = merr.Combine(batchErr, objectstorage.ToMilvusIoError(bucketName, result.Err))
				case errors.Is(result.Err, io.EOF) && batchErr != nil:
					// Avoid polluting an already-captured request error (e.g., 503/403/500/501/405)
					// with the trailing EOF minio-go emits when decoding an empty/consumed body.
				default:
					nonFallbackBatchErr = true
					batchErr = merr.Combine(batchErr, objectstorage.ToMilvusIoError(bucketName, result.Err))
				}
			}
			continue
		}

		indexes, ok := positions[result.ObjectName]
		if !ok {
			if result.Err != nil {
				nonFallbackBatchErr = true
				batchErr = merr.Combine(batchErr, objectstorage.ToMilvusIoError(result.ObjectName, result.Err))
			}
			continue
		}
		mappedErr := objectstorage.ToMilvusIoError(result.ObjectName, result.Err)
		for _, index := range indexes {
			resolved[index] = true
			results[index].Err = mergePerKeyRemoveError(results[index].Err, mappedErr)
		}
	}

	filteredErrors, obsOverflow, obsReadErr := obs.Snapshot()
	if obsReadErr != nil {
		nonFallbackBatchErr = true
		batchErr = merr.Combine(batchErr, merr.WrapErrIoFailedMsg("bulk remove response read failed: %v", obsReadErr))
	}
	if obsOverflow {
		nonFallbackBatchErr = true
		batchErr = merr.Combine(batchErr, merr.WrapErrIoFailedMsg("bulk remove response exceeded inspection limit"))
	}
	for key, errs := range filteredErrors {
		indexes, ok := positions[key]
		if !ok {
			for _, err := range errs {
				if err != nil {
					nonFallbackBatchErr = true
					batchErr = merr.Combine(batchErr, err)
				}
			}
			continue
		}
		for _, index := range indexes {
			resolved[index] = true
			for _, err := range errs {
				results[index].Err = mergePerKeyRemoveError(results[index].Err, err)
			}
		}
	}

	if ctx.Err() == nil && unsupportedBulk && !nonFallbackBatchErr {
		for i := range results {
			if directResolved[i] {
				continue
			}
			if !resolved[i] || results[i].Err != nil {
				results[i].Err = merr.WrapErrIoFailedErr(errBulkRemoveUnsupported,
					"bulk remove unsupported for %s", results[i].Path)
			}
		}
		return results
	}

	for i := range results {
		if directResolved[i] {
			continue
		}
		switch {
		case batchErr != nil:
			// Never propagate a request-level ErrIoKeyNotFound (e.g., HTTP 404/500
			// with <Code>NoSuchKey</Code>) as a per-key ErrIoKeyNotFound, which
			// callers treat as an already-deleted object.
			if errors.Is(batchErr, merr.ErrIoKeyNotFound) {
				results[i].Err = merr.WrapErrIoFailedMsg("bulk remove request failed for %s: %v", results[i].Path, batchErr)
			} else {
				results[i].Err = merr.Wrapf(batchErr, "bulk remove result is unknown for %s", results[i].Path)
			}
		case resolved[i]:
		case ctx.Err() != nil:
			results[i].Err = objectstorage.ToMilvusIoError(results[i].Path, ctx.Err())
		default:
			results[i].Err = merr.WrapErrIoFailedMsg("bulk remove returned no result for object %s", results[i].Path)
		}
	}

	return results
}

func (minioObjectStorage *MinioObjectStorage) CopyObjectCrossBucket(ctx context.Context, srcBucket, srcObjectName, dstBucket, dstObjectName string) error {
	_, err := minioObjectStorage.CopyObjectCrossBucketAndGetSize(ctx, srcBucket, srcObjectName, dstBucket, dstObjectName)
	return err
}

// CopyObjectCrossBucketAndGetSize resolves Milvus configuration at the boundary;
// the public object store shares the existing client and provider-side implementation.
func (s *MinioObjectStorage) CopyObjectCrossBucketAndGetSize(ctx context.Context, srcBucket, srcObjectName, dstBucket, dstObjectName string) (int64, error) {
	options := objectstore.DefaultS3Options()
	options.MultipartThreshold = paramtable.Get().MinioCfg.MultipartCopyThreshold.GetAsInt64()
	options.PartSize = paramtable.Get().MinioCfg.MultipartCopyPartSize.GetAsInt64()
	options.DisableMultipart = s.cloudProvider == objectstorage.CloudProviderGCP
	store, err := objectstore.NewS3Store(s.Client, options)
	if err != nil {
		return 0, err
	}
	size, err := store.Copy(ctx, objectstore.CopyRequest{
		Source:      objectstore.Object{Bucket: srcBucket, Key: srcObjectName},
		Destination: objectstore.Object{Bucket: dstBucket, Key: dstObjectName},
	})
	return size, objectstorage.ToMilvusIoError(srcObjectName, err)
}
