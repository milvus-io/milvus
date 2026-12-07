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
	"bytes"
	"context"
	"io"
	"net/http"
	"strings"
	"sync"
	"syscall"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/cockroachdb/errors"
	"github.com/minio/minio-go/v7"
	"golang.org/x/exp/mmap"
	"golang.org/x/sync/errgroup"
	"google.golang.org/api/googleapi"

	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
)

// ChunkObjectWalkFunc is the callback function for walking objects.
// If return false, WalkWithObjects will stop.
// Otherwise, WalkWithObjects will continue until reach the last object.
type ChunkObjectWalkFunc func(chunkObjectInfo *ChunkObjectInfo) bool

type CrossBucketCopier interface {
	CopyCrossBucket(ctx context.Context, srcBucket, srcObject, dstBucket, dstObject string) error
}

// SizedCrossBucketCopier returns the physical byte count of a successful copy.
// The source must remain immutable for the duration of the operation.
type SizedCrossBucketCopier interface {
	CrossBucketCopier
	CopyCrossBucketAndGetSize(ctx context.Context, srcBucket, srcObject, dstBucket, dstObject string) (int64, error)
}

type sizedObjectStorage interface {
	CopyObjectCrossBucketAndGetSize(ctx context.Context, srcBucket, srcObject, dstBucket, dstObject string) (int64, error)
}

// snapshotObjectStorage keeps immutable retry semantics out of ordinary Copy.
type snapshotObjectStorage interface {
	copySnapshotObjectCrossBucket(ctx context.Context, srcBucket, srcObject, dstBucket, dstObject string) error
}

type ObjectStorage interface {
	GetObject(ctx context.Context, bucketName, objectName string, offset int64, size int64) (FileReader, error)
	PutObject(ctx context.Context, bucketName, objectName string, reader io.Reader, objectSize int64) error
	StatObject(ctx context.Context, bucketName, objectName string) (int64, error)
	// WalkWithPrefix walks all objects with prefix @prefix, and call walker for each object.
	// WalkWithPrefix will stop if following conditions met:
	// 1. cb return false or reach the last object, WalkWithPrefix will stop and return nil.
	// 2. underlying walking failed or context canceled, WalkWithPrefix will stop and return a error.
	WalkWithObjects(ctx context.Context, bucketName string, prefix string, recursive bool, walkFunc ChunkObjectWalkFunc) error
	RemoveObject(ctx context.Context, bucketName, objectName string) error
	CopyObjectCrossBucket(ctx context.Context, srcBucket, srcObjectName, dstBucket, dstObjectName string) error
}

// BulkObjectStorage is an optional object-storage capability that reports one
// result per input object. Implementations must fail closed: an object with an
// unknown outcome is returned with a non-nil error.
type BulkObjectStorage interface {
	RemoveObjects(ctx context.Context, bucketName string, objectNames []string) []RemoveResult
}

// RemoteChunkManager is responsible for read and write data stored in mminio.
type RemoteChunkManager struct {
	client ObjectStorage

	//	ctx        context.Context
	bucketName string
	rootPath   string

	readRetryAttempts uint
}

var _ ChunkManager = (*RemoteChunkManager)(nil)

func NewRemoteChunkManager(ctx context.Context, c *objectstorage.Config) (*RemoteChunkManager, error) {
	var client ObjectStorage
	var err error
	switch c.CloudProvider {
	case objectstorage.CloudProviderAzure:
		client, err = newAzureObjectStorageWithConfig(ctx, c)
	case objectstorage.CloudProviderGCPNative:
		client, err = newGcpNativeObjectStorageWithConfig(ctx, c)
	default:
		client, err = newMinioObjectStorageWithConfig(ctx, c)
	}
	if err != nil {
		return nil, err
	}
	mcm := &RemoteChunkManager{
		client:            client,
		bucketName:        c.BucketName,
		rootPath:          strings.TrimLeft(c.RootPath, "/"),
		readRetryAttempts: c.ReadRetryAttempts,
	}
	mlog.Info(ctx, "remote chunk manager init success.", mlog.String("remote", c.CloudProvider), mlog.String("bucketname", c.BucketName), mlog.String("root", mcm.RootPath()))
	return mcm, nil
}

// NewRemoteChunkManagerForTesting is used for testing.
func NewRemoteChunkManagerForTesting(c *minio.Client, bucket string, rootPath string) *RemoteChunkManager {
	mcm := &RemoteChunkManager{
		client:            &MinioObjectStorage{Client: c},
		bucketName:        bucket,
		rootPath:          rootPath,
		readRetryAttempts: 10,
	}
	return mcm
}

// RootPath returns minio root path.
func (mcm *RemoteChunkManager) RootPath() string {
	return mcm.rootPath
}

// BucketName returns the bucket name this chunk manager is configured with.
func (mcm *RemoteChunkManager) BucketName() string {
	return mcm.bucketName
}

// UnderlyingObjectStorage returns the underlying object storage.
func (mcm *RemoteChunkManager) UnderlyingObjectStorage() ObjectStorage {
	return mcm.client
}

// Path returns the path of minio data if exists.
func (mcm *RemoteChunkManager) Path(ctx context.Context, filePath string) (string, error) {
	exist, err := mcm.Exist(ctx, filePath)
	if err != nil {
		return "", err
	}
	if !exist {
		return "", merr.WrapErrServiceInternalMsg("minio file manage cannot be found with filePath:" + filePath)
	}
	return filePath, nil
}

// Reader returns the path of minio data if exists.
func (mcm *RemoteChunkManager) Reader(ctx context.Context, filePath string) (FileReader, error) {
	reader, err := mcm.getObject(ctx, mcm.bucketName, filePath, int64(0), int64(0))
	if err != nil {
		mlog.Warn(ctx, "failed to get object", mlog.String("bucket", mcm.bucketName), mlog.String("path", filePath), mlog.Err(err))
		return nil, err
	}
	return reader, nil
}

func (mcm *RemoteChunkManager) ReaderAtOffset(ctx context.Context, filePath string, offset int64) (FileReader, error) {
	if offset < 0 {
		return nil, io.EOF
	}

	reader, err := mcm.getObject(ctx, mcm.bucketName, filePath, offset, int64(0))
	if err != nil {
		mlog.Warn(ctx, "failed to get object", mlog.String("bucket", mcm.bucketName), mlog.String("path", filePath), mlog.Int64("offset", offset), mlog.Err(err))
		return nil, err
	}
	return reader, nil
}

func (mcm *RemoteChunkManager) Size(ctx context.Context, filePath string) (int64, error) {
	var objectInfo int64
	var err error
	err = retry.Handle(ctx, func() (bool, error) {
		objectInfo, err = mcm.getObjectSize(ctx, mcm.bucketName, filePath)
		if err == nil {
			return false, nil
		}
		mlog.Warn(ctx, "failed to get object size", mlog.String("bucket", mcm.bucketName), mlog.String("path", filePath), mlog.Err(err))
		err = mapObjectStorageError(filePath, err)
		if merr.IsRetryableErr(err) {
			return true, err
		}
		return false, err
	}, retry.Attempts(mcm.readRetryAttempts))
	return objectInfo, err
}

// Write writes the data to minio storage.
func (mcm *RemoteChunkManager) Write(ctx context.Context, filePath string, content []byte) error {
	err := mcm.putObject(ctx, mcm.bucketName, filePath, bytes.NewReader(content), int64(len(content)))
	if err != nil {
		mlog.Warn(ctx, "failed to put object", mlog.String("bucket", mcm.bucketName), mlog.String("path", filePath), mlog.Err(err))
		return err
	}

	metrics.PersistentDataKvSize.WithLabelValues(metrics.DataPutLabel).Observe(float64(len(content)))
	return nil
}

// MultiWrite saves multiple objects, the path is the key of @kvs.
// The object value is the value of @kvs.
func (mcm *RemoteChunkManager) MultiWrite(ctx context.Context, kvs map[string][]byte) error {
	var el error
	for key, value := range kvs {
		err := mcm.Write(ctx, key, value)
		if err != nil {
			el = merr.Combine(el, merr.Wrapf(err, "failed to write %s", key))
		}
	}
	return el
}

// Exist checks whether chunk is saved to minio storage.
func (mcm *RemoteChunkManager) Exist(ctx context.Context, filePath string) (bool, error) {
	_, err := mcm.getObjectSize(ctx, mcm.bucketName, filePath)
	if err != nil {
		if errors.Is(err, merr.ErrIoKeyNotFound) {
			return false, nil
		}
		mlog.Warn(ctx, "failed to stat object", mlog.String("bucket", mcm.bucketName), mlog.String("path", filePath), mlog.Err(err))
		return false, err
	}
	return true, nil
}

// Read reads the minio storage data if exists.
func (mcm *RemoteChunkManager) Read(ctx context.Context, filePath string) ([]byte, error) {
	var data []byte
	err := retry.Do(ctx, func() error {
		object, err := mcm.getObject(ctx, mcm.bucketName, filePath, int64(0), int64(0))
		if err != nil {
			mlog.Warn(ctx, "failed to get object", mlog.String("bucket", mcm.bucketName), mlog.String("path", filePath), mlog.Err(err))
			return err
		}
		defer object.Close()

		// Prefetch object data
		var empty []byte
		_, err = object.Read(empty)
		err = mapObjectStorageError(filePath, err)
		if err != nil {
			mlog.Warn(ctx, "failed to read object", mlog.String("path", filePath), mlog.Err(err))
			return err
		}
		size, err := object.Size()
		if err != nil {
			mlog.Warn(ctx, "failed to stat object", mlog.String("bucket", mcm.bucketName), mlog.String("path", filePath), mlog.Err(err))
			return err
		}
		data, err = read(object, size)
		err = mapObjectStorageError(filePath, err)
		if err != nil {
			mlog.Warn(ctx, "failed to read object", mlog.String("bucket", mcm.bucketName), mlog.String("path", filePath), mlog.Err(err))
			return err
		}
		metrics.PersistentDataKvSize.WithLabelValues(metrics.DataGetLabel).Observe(float64(size))
		return nil
	}, retry.Attempts(mcm.readRetryAttempts), retry.RetryErr(merr.IsRetryableErr))
	if err != nil {
		return nil, err
	}

	return data, nil
}

func (mcm *RemoteChunkManager) MultiRead(ctx context.Context, keys []string) ([][]byte, error) {
	var el error
	var objectsValues [][]byte
	for _, key := range keys {
		objectValue, err := mcm.Read(ctx, key)
		if err != nil {
			el = merr.Combine(el, merr.Wrapf(err, "failed to read %s", key))
		}
		objectsValues = append(objectsValues, objectValue)
	}

	return objectsValues, el
}

func (mcm *RemoteChunkManager) Mmap(ctx context.Context, filePath string) (*mmap.ReaderAt, error) {
	return nil, merr.WrapErrServiceInternalMsg("this method has not been implemented")
}

// ReadAt reads specific position data of minio storage if exists.
func (mcm *RemoteChunkManager) ReadAt(ctx context.Context, filePath string, off int64, length int64) ([]byte, error) {
	if off < 0 || length < 0 {
		return nil, io.EOF
	}

	object, err := mcm.getObject(ctx, mcm.bucketName, filePath, off, length)
	if err != nil {
		mlog.Warn(ctx, "failed to get object", mlog.String("bucket", mcm.bucketName), mlog.String("path", filePath), mlog.Err(err))
		return nil, err
	}
	defer object.Close()

	data, err := read(object, length)
	err = mapObjectStorageError(filePath, err)
	if err != nil {
		mlog.Warn(ctx, "failed to read object", mlog.String("bucket", mcm.bucketName), mlog.String("path", filePath), mlog.Err(err))
		return nil, err
	}
	metrics.PersistentDataKvSize.WithLabelValues(metrics.DataGetLabel).Observe(float64(length))
	return data, nil
}

// Remove deletes an object with @key.
func (mcm *RemoteChunkManager) Remove(ctx context.Context, filePath string) error {
	err := mcm.removeObject(ctx, mcm.bucketName, filePath)
	if err != nil {
		mlog.Warn(ctx, "failed to remove object", mlog.String("bucket", mcm.bucketName), mlog.String("path", filePath), mlog.Err(err))
		return err
	}
	return nil
}

// MultiRemove deletes objects with @keys. Keep the existing individual-delete
// path so callers outside DataCoord do not opt into a new backend request shape.
func (mcm *RemoteChunkManager) MultiRemove(ctx context.Context, keys []string) error {
	var el error
	for _, key := range keys {
		err := mcm.Remove(ctx, key)
		if err != nil {
			el = merr.Combine(el, merr.Wrapf(err, "failed to remove %s", key))
		}
	}
	return el
}

// MultiRemoveWithResult deletes objects and returns exactly one result per
// input key. Object stores with a native bulk API use it; other stores retain
// the existing individual-delete behavior.
func (mcm *RemoteChunkManager) MultiRemoveWithResult(ctx context.Context, keys []string) []RemoveResult {
	if bulkClient, ok := mcm.client.(BulkObjectStorage); ok {
		start := timerecord.NewTimeRecorder("removeObjects")
		results := bulkClient.RemoveObjects(ctx, mcm.bucketName, keys)

		metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataRemoveLabel, metrics.TotalLabel).Add(float64(len(keys)))
		var success, canceled, failed int
		for i := range results {
			if errors.Is(results[i].Err, merr.ErrIoKeyNotFound) {
				results[i].Err = nil
			}
			switch {
			case results[i].Err == nil:
				success++
			case errors.Is(results[i].Err, context.Canceled):
				canceled++
			default:
				failed++
			}
		}
		metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataRemoveLabel, metrics.SuccessLabel).Add(float64(success))
		metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataRemoveLabel, metrics.CancelLabel).Add(float64(canceled))
		metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataRemoveLabel, metrics.FailLabel).Add(float64(failed))
		metrics.PersistentDataRequestLatency.WithLabelValues(metrics.DataRemoveLabel).
			Observe(float64(start.ElapseSpan().Milliseconds()))
		return results
	}

	results := make([]RemoveResult, len(keys))
	var group errgroup.Group
	concurrency := paramtable.Get().DataCoordCfg.GCRemoveConcurrent.GetAsInt()
	if concurrency <= 0 {
		concurrency = 1
	}
	group.SetLimit(concurrency)
	for i, key := range keys {
		i, key := i, key
		group.Go(func() error {
			err := mcm.Remove(ctx, key)
			if errors.Is(err, merr.ErrIoKeyNotFound) {
				err = nil
			}
			results[i] = RemoveResult{Path: key, Err: err}
			return nil
		})
	}
	_ = group.Wait()
	return results
}

type prefixObject struct {
	prefixIndex int
	path        string
}

type removeOutcome struct {
	seen bool
	err  error
}

// MultiRemoveWithPrefix lists multiple prefixes with bounded concurrency and
// combines the resulting object paths into bounded exact-key delete batches.
// There is no portable server-side multi-prefix delete operation, so listing
// remains one operation per prefix; only the object deletes are coalesced.
func (mcm *RemoteChunkManager) MultiRemoveWithPrefix(ctx context.Context, prefixes []string) []RemovePrefixResult {
	results := make([]RemovePrefixResult, len(prefixes))
	if len(prefixes) == 0 {
		return results
	}

	for i, prefix := range prefixes {
		results[i].Prefix = prefix
	}

	batchSize := paramtable.Get().DataCoordCfg.GCIndexFileBatchSize.GetAsInt()
	if batchSize <= 0 {
		batchSize = 1000
	}
	listConcurrency := paramtable.Get().DataCoordCfg.GCRemoveConcurrent.GetAsInt()
	if listConcurrency <= 0 {
		listConcurrency = 1
	}
	listConcurrency = min(listConcurrency, len(prefixes))

	jobs := make(chan int)
	objects := make(chan prefixObject, batchSize)
	listErrors := make([]error, len(prefixes))
	processed := make([]bool, len(prefixes))

	var workers sync.WaitGroup
	workers.Add(listConcurrency)
	for range listConcurrency {
		go func() {
			defer workers.Done()
			for index := range jobs {
				processed[index] = true
				prefix := prefixes[index]
				if prefix == "" {
					listErrors[index] = merr.WrapErrIoFailedMsg("refuse to remove an empty object prefix")
					continue
				}

				start := timerecord.NewTimeRecorder("walkWithPrefixForBatchRemove")
				metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataWalkLabel, metrics.TotalLabel).Inc()
				stopped := false
				err := mcm.client.WalkWithObjects(ctx, mcm.bucketName, prefix, true, func(object *ChunkObjectInfo) bool {
					select {
					case objects <- prefixObject{prefixIndex: index, path: object.FilePath}:
						return true
					case <-ctx.Done():
						stopped = true
						return false
					}
				})
				if err == nil && stopped {
					err = ctx.Err()
				}
				if err != nil {
					metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataWalkLabel, metrics.FailLabel).Inc()
					listErrors[index] = merr.Wrapf(
						mapObjectStorageError(prefix, err),
						"failed to list object prefix %s",
						prefix,
					)
					continue
				}
				metrics.PersistentDataRequestLatency.WithLabelValues(metrics.DataWalkLabel).
					Observe(float64(start.ElapseSpan().Milliseconds()))
				metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataWalkLabel, metrics.SuccessLabel).Inc()
			}
		}()
	}

	go func() {
		defer close(jobs)
		for index := range prefixes {
			select {
			case jobs <- index:
			case <-ctx.Done():
				return
			}
		}
	}()
	go func() {
		workers.Wait()
		close(objects)
	}()

	deleteErrors := make([]error, len(prefixes))
	pending := make([]prefixObject, 0, batchSize)
	flush := func() {
		if len(pending) == 0 {
			return
		}

		paths := make([]string, len(pending))
		expected := make(map[string]struct{}, len(pending))
		for i, object := range pending {
			paths[i] = object.path
			expected[object.path] = struct{}{}
			results[object.prefixIndex].Listed++
		}

		outcomes := make(map[string]removeOutcome, len(expected))
		var batchErr error
		for _, result := range mcm.MultiRemoveWithResult(ctx, paths) {
			if result.Path == "" {
				if result.Err != nil {
					batchErr = merr.Combine(batchErr, result.Err)
				}
				continue
			}
			if _, ok := expected[result.Path]; !ok {
				if result.Err != nil {
					batchErr = merr.Combine(batchErr, result.Err)
				}
				continue
			}

			outcome := outcomes[result.Path]
			outcome.seen = true
			if result.Err != nil && !errors.Is(result.Err, merr.ErrIoKeyNotFound) {
				outcome.err = merr.Combine(outcome.err, result.Err)
			}
			outcomes[result.Path] = outcome
		}

		for _, object := range pending {
			outcome := outcomes[object.path]
			var objectErr error
			switch {
			case batchErr != nil:
				objectErr = batchErr
			case !outcome.seen:
				objectErr = merr.WrapErrIoFailedMsg("batch delete returned no result for %s", object.path)
			case outcome.err != nil:
				objectErr = outcome.err
			default:
				results[object.prefixIndex].Removed++
			}
			// One representative error is enough to retain this prefix's metadata
			// for retry. Avoid retaining an error tree proportional to every object
			// under a large prefix when a request-wide failure occurs.
			if objectErr != nil && deleteErrors[object.prefixIndex] == nil {
				deleteErrors[object.prefixIndex] = objectErr
			}
		}
		pending = pending[:0]
	}

	for object := range objects {
		pending = append(pending, object)
		if len(pending) == batchSize {
			flush()
		}
	}
	flush()

	for i := range results {
		if !processed[i] {
			if err := ctx.Err(); err != nil {
				listErrors[i] = err
			} else {
				listErrors[i] = merr.WrapErrIoFailedMsg("object prefix was not processed: %s", prefixes[i])
			}
		}
		results[i].Err = merr.Combine(listErrors[i], deleteErrors[i])
	}
	return results
}

// RemoveWithPrefix removes all objects with the same prefix @prefix from minio.
func (mcm *RemoteChunkManager) RemoveWithPrefix(ctx context.Context, prefix string) error {
	// An empty prefix matches every object in the bucket, so this API would
	// erase the whole instance. LocalChunkManager refuses it for the same
	// reason; the guard belongs here rather than in each caller.
	if len(prefix) == 0 {
		errMsg := "empty prefix is not allowed for ChunkManager remove operation"
		mlog.Warn(ctx, errMsg)
		return merr.WrapErrStorageMsg("%s", errMsg)
	}
	// removeObject in parallel.
	runningGroup, _ := errgroup.WithContext(ctx)
	runningGroup.SetLimit(10)
	err := mcm.WalkWithPrefix(ctx, prefix, true, func(object *ChunkObjectInfo) bool {
		key := object.FilePath
		runningGroup.Go(func() error {
			err := mcm.removeObject(ctx, mcm.bucketName, key)
			if err != nil {
				mlog.Warn(ctx, "failed to remove object", mlog.String("path", key), mlog.Err(err))
			}
			return err
		})
		return true
	})
	// wait all goroutines done.
	if err := runningGroup.Wait(); err != nil {
		return err
	}
	// return the iteration error
	return err
}

func (mcm *RemoteChunkManager) WalkWithPrefix(ctx context.Context, prefix string, recursive bool, walkFunc ChunkObjectWalkFunc) (err error) {
	start := timerecord.NewTimeRecorder("WalkWithPrefix")
	metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataWalkLabel, metrics.TotalLabel).Inc()
	logger := mlog.With(mlog.String("prefix", prefix), mlog.Bool("recursive", recursive))

	logger.Info(ctx, "start walk through objects")
	if err := mcm.client.WalkWithObjects(ctx, mcm.bucketName, prefix, recursive, walkFunc); err != nil {
		metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataWalkLabel, metrics.FailLabel).Inc()
		logger.Warn(ctx, "failed to walk through objects", mlog.Err(err))
		return err
	}
	metrics.PersistentDataRequestLatency.WithLabelValues(metrics.DataWalkLabel).
		Observe(float64(start.ElapseSpan().Milliseconds()))
	metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataWalkLabel, metrics.SuccessLabel).Inc()
	logger.Info(ctx, "finish walk through objects")
	return nil
}

func (mcm *RemoteChunkManager) getObject(ctx context.Context, bucketName, objectName string,
	offset int64, size int64,
) (FileReader, error) {
	start := timerecord.NewTimeRecorder("getObject")
	reader, err := mcm.client.GetObject(ctx, bucketName, objectName, offset, size)
	metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataGetLabel, metrics.TotalLabel).Inc()
	if err == nil && reader != nil {
		metrics.PersistentDataRequestLatency.WithLabelValues(metrics.DataGetLabel).
			Observe(float64(start.ElapseSpan().Milliseconds()))
		metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataGetLabel, metrics.SuccessLabel).Inc()
	} else {
		if errors.Is(err, context.Canceled) {
			metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataGetLabel, metrics.CancelLabel).Inc()
		} else {
			metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataGetLabel, metrics.FailLabel).Inc()
		}
	}

	return reader, err
}

func (mcm *RemoteChunkManager) putObject(ctx context.Context, bucketName, objectName string, reader io.Reader, objectSize int64) error {
	start := timerecord.NewTimeRecorder("putObject")

	err := mcm.client.PutObject(ctx, bucketName, objectName, reader, objectSize)
	metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataPutLabel, metrics.TotalLabel).Inc()
	if err == nil {
		metrics.PersistentDataRequestLatency.WithLabelValues(metrics.DataPutLabel).
			Observe(float64(start.ElapseSpan().Milliseconds()))
		metrics.PersistentDataOpCounter.WithLabelValues(metrics.MetaPutLabel, metrics.SuccessLabel).Inc()
	} else {
		if errors.Is(err, context.Canceled) {
			metrics.PersistentDataOpCounter.WithLabelValues(metrics.MetaPutLabel, metrics.CancelLabel).Inc()
		} else {
			metrics.PersistentDataOpCounter.WithLabelValues(metrics.MetaPutLabel, metrics.FailLabel).Inc()
		}
	}

	return err
}

func (mcm *RemoteChunkManager) getObjectSize(ctx context.Context, bucketName, objectName string) (int64, error) {
	start := timerecord.NewTimeRecorder("getObjectSize")

	info, err := mcm.client.StatObject(ctx, bucketName, objectName)
	metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataStatLabel, metrics.TotalLabel).Inc()
	if err == nil {
		metrics.PersistentDataRequestLatency.WithLabelValues(metrics.DataStatLabel).
			Observe(float64(start.ElapseSpan().Milliseconds()))
		metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataStatLabel, metrics.SuccessLabel).Inc()
	} else {
		if errors.Is(err, context.Canceled) {
			metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataStatLabel, metrics.CancelLabel).Inc()
		} else {
			metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataStatLabel, metrics.FailLabel).Inc()
		}
	}

	return info, err
}

func (mcm *RemoteChunkManager) removeObject(ctx context.Context, bucketName, objectName string) error {
	start := timerecord.NewTimeRecorder("removeObject")

	err := mcm.client.RemoveObject(ctx, bucketName, objectName)
	metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataRemoveLabel, metrics.TotalLabel).Inc()
	if err == nil {
		metrics.PersistentDataRequestLatency.WithLabelValues(metrics.DataRemoveLabel).
			Observe(float64(start.ElapseSpan().Milliseconds()))
		metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataRemoveLabel, metrics.SuccessLabel).Inc()
	} else {
		if errors.Is(err, context.Canceled) {
			metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataRemoveLabel, metrics.CancelLabel).Inc()
		} else {
			metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataRemoveLabel, metrics.FailLabel).Inc()
		}
	}

	return err
}

func ToMilvusIoError(fileName string, err error) error {
	return mapObjectStorageError(fileName, err)
}

func (mcm *RemoteChunkManager) Copy(ctx context.Context, srcFilePath string, dstFilePath string) error {
	_, err := mcm.copyObject(ctx, mcm.bucketName, srcFilePath, mcm.bucketName, dstFilePath, false, false)
	if err != nil {
		mlog.Warn(ctx, "failed to copy object", mlog.String("bucket", mcm.bucketName), mlog.String("src", srcFilePath), mlog.String("dst", dstFilePath), mlog.Err(err))
		return err
	}
	return nil
}

func (mcm *RemoteChunkManager) CopyCrossBucket(ctx context.Context, srcBucket, srcFilePath, dstBucket, dstFilePath string) error {
	_, err := mcm.copyCrossBucket(ctx, srcBucket, srcFilePath, dstBucket, dstFilePath, false)
	return err
}

func (mcm *RemoteChunkManager) CopyCrossBucketAndGetSize(ctx context.Context, srcBucket, srcFilePath, dstBucket, dstFilePath string) (int64, error) {
	return mcm.copyCrossBucket(ctx, srcBucket, srcFilePath, dstBucket, dstFilePath, true)
}

func (mcm *RemoteChunkManager) copyCrossBucket(ctx context.Context, srcBucket, srcFilePath, dstBucket, dstFilePath string, returnSize bool) (int64, error) {
	size, err := mcm.copyObject(ctx, srcBucket, srcFilePath, dstBucket, dstFilePath, returnSize, true)
	if err != nil {
		mlog.Warn(ctx, "failed to copy object across buckets",
			mlog.String("srcBucket", srcBucket),
			mlog.String("dstBucket", dstBucket),
			mlog.String("src", srcFilePath),
			mlog.String("dst", dstFilePath),
			mlog.Err(err))
		return 0, err
	}
	return size, nil
}

func (mcm *RemoteChunkManager) copyObject(ctx context.Context, srcBucket, srcObjectName, dstBucket, dstObjectName string, returnSize, snapshot bool) (int64, error) {
	start := timerecord.NewTimeRecorder("copyObject")

	var size int64
	var err error
	if client, ok := mcm.client.(sizedObjectStorage); ok && returnSize {
		size, err = client.CopyObjectCrossBucketAndGetSize(ctx, srcBucket, srcObjectName, dstBucket, dstObjectName)
	} else {
		if client, ok := mcm.client.(snapshotObjectStorage); ok && snapshot {
			err = client.copySnapshotObjectCrossBucket(ctx, srcBucket, srcObjectName, dstBucket, dstObjectName)
		} else {
			err = mcm.client.CopyObjectCrossBucket(ctx, srcBucket, srcObjectName, dstBucket, dstObjectName)
		}
		if err == nil && returnSize {
			size, err = mcm.getObjectSize(ctx, dstBucket, dstObjectName)
		}
	}
	if err == nil && size < 0 {
		err = merr.WrapErrDataIntegrityMsg("copied object size cannot be negative")
	}
	metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataPutLabel, metrics.TotalLabel).Inc()
	if err == nil {
		metrics.PersistentDataRequestLatency.WithLabelValues(metrics.DataPutLabel).
			Observe(float64(start.ElapseSpan().Milliseconds()))
		metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataPutLabel, metrics.SuccessLabel).Inc()
	} else {
		if errors.Is(err, context.Canceled) {
			metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataPutLabel, metrics.CancelLabel).Inc()
		} else {
			metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataPutLabel, metrics.FailLabel).Inc()
		}
	}

	return size, err
}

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
	minioNoSuchKey      = "NoSuchKey"
	minioSlowDown       = "SlowDown"
	minioTooMany        = "TooManyRequestsException"
	minioAccessDenied   = "AccessDenied"
	minioInvalidKeyId   = "InvalidAccessKeyId"
	minioSigMismatch    = "SignatureDoesNotMatch"
	minioNoSuchBucket   = "NoSuchBucket"
	minioInvalidToken   = "InvalidToken"
	minioExpiredToken   = "ExpiredToken"
	minioInvalidArg     = "InvalidArgument"
	minioInvalidRequest = "InvalidRequest"
	minioInvalidRange   = "InvalidRange"
	minioEntityTooLarge = "EntityTooLarge"
	minioMaxMessage     = "MaxMessageLengthExceeded"
	// Aliyun OSS specific error codes (S3-compatible, via MinIO client)
	ossSecurityTokenExpired = "SecurityTokenExpired"
	ossInvalidAccessKeyId   = "InvalidAccessKeyId.Inactive"
)

func mapObjectStorageError(fileName string, err error) error {
	if err == nil {
		return nil
	}

	// If error is already a Milvus error, return it as-is to avoid double-wrapping
	if merr.IsMilvusError(err) {
		return err
	}

	// Preserve context termination so callers can stop retries and classify
	// canceled operations correctly.
	if merr.IsCanceledOrTimeout(err) {
		return err
	}

	switch err := err.(type) {
	case *azcore.ResponseError:
		switch err.ErrorCode {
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
			return merr.WrapErrIoFailed(fileName, err)
		}
	case minio.ErrorResponse:
		switch err.Code {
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
			return merr.WrapErrIoFailed(fileName, err)
		}
	case *googleapi.Error:
		switch err.Code {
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
			return merr.WrapErrIoFailed(fileName, err)
		}
	}

	// GCP cloud.google.com/go/storage sentinel errors (not *googleapi.Error).
	// The library wraps them with a multi-%w, so plain errors.Is misses them.
	if objectstorage.IsGcsObjectNotExist(err) {
		return merr.WrapErrIoKeyNotFound(fileName, err.Error())
	}
	if objectstorage.IsGcsBucketNotExist(err) {
		return merr.WrapErrIoBucketNotFound(fileName, err)
	}

	// syscall.ECONNRESET is typically triggered by rate limiting
	if errors.Is(err, syscall.ECONNRESET) {
		return merr.WrapErrIoTooManyRequests(fileName, err)
	}
	if err == io.ErrUnexpectedEOF {
		return merr.WrapErrIoUnexpectEOF(fileName, err)
	}
	return merr.WrapErrIoFailed(fileName, err)
}

// Learn from file.ReadFile
func read(r io.Reader, size int64) ([]byte, error) {
	data := make([]byte, 0, size)
	for {
		n, err := r.Read(data[len(data):cap(data)])
		data = data[:len(data)+n]
		if err != nil {
			if err == io.EOF {
				err = nil
			}
			return data, err
		}
		if len(data) == cap(data) {
			return data, nil
		}
	}
}
