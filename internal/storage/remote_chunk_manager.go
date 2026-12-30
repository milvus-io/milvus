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
	"math"
	"strings"
	"sync"

	"github.com/cockroachdb/errors"
	"github.com/minio/minio-go/v7"
	"golang.org/x/exp/mmap"
	"golang.org/x/sync/errgroup"
	"golang.org/x/time/rate"

	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	objectstore "github.com/milvus-io/milvus/pkg/v3/objectstorage/store"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
)

// ChunkObjectWalkFunc is the callback function for walking objects.
// If return false, WalkWithObjects will stop.
// Otherwise, WalkWithObjects will continue until reach the last object.
type ChunkObjectWalkFunc func(chunkInfo *ChunkObjectInfo) bool

type sizedObjectStorage interface {
	CopyObjectCrossBucketAndGetSize(ctx context.Context, srcBucket, srcObject, dstBucket, dstObject string) (int64, error)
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

const (
	maxBulkRemoveKeys          = 1000
	defaultMaxDeleteKeysPerSec = 2000.0
)

var fallbackDeleteRateLimiter GCDeleteRateLimiter

func currentDeleteKeysPerSec() float64 {
	limit := paramtable.Get().DataCoordCfg.GCBatchDeleteMaxDeleteKeysPerSec.GetAsFloat()
	if math.IsNaN(limit) || math.IsInf(limit, 0) || limit < 0 {
		return defaultMaxDeleteKeysPerSec
	}
	return limit
}

func deleteRateBurst(limit float64) int {
	if limit >= float64(math.MaxInt32) {
		return math.MaxInt32
	}
	return max(1, int(math.Ceil(limit)))
}

// GCDeleteRateLimiter enforces dataCoord.gc.batchDelete.maxDeleteKeysPerSec
// across remote GC delete operations, resizing dynamically on config refresh
// and binding each bulk POST slice size to a single token authorization.
type GCDeleteRateLimiter struct {
	mu      sync.Mutex
	limiter *rate.Limiter
	limit   float64
	burst   int

	// beforeWaitSlice is an optional test-only hook invoked right before
	// WaitSlice reads the active rate-limit configuration.
	beforeWaitSlice func()
}

// NewGCDeleteRateLimiter creates an independent GCDeleteRateLimiter instance.
func NewGCDeleteRateLimiter() *GCDeleteRateLimiter {
	return &GCDeleteRateLimiter{}
}

// WaitSlice atomically selects the next slice size for up to min(remaining, maxChunk)
// keys against the active rate limit and blocks until a single WaitN authorization
// for that exact slice completes.
func (l *GCDeleteRateLimiter) WaitSlice(ctx context.Context, remaining, maxChunk int) (int, error) {
	if l == nil {
		l = &fallbackDeleteRateLimiter
	}
	if remaining <= 0 || maxChunk <= 0 {
		return 0, nil
	}
	if l.beforeWaitSlice != nil {
		l.beforeWaitSlice()
	}

	l.mu.Lock()
	limit := currentDeleteKeysPerSec()
	if limit <= 0 {
		l.limiter = nil
		l.limit = 0
		l.burst = 0
		l.mu.Unlock()
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		return min(remaining, maxChunk), nil
	}
	burst := deleteRateBurst(limit)
	if l.limiter == nil || l.limit != limit || l.burst != burst {
		l.limiter = rate.NewLimiter(rate.Limit(limit), burst)
		l.limit = limit
		l.burst = burst
	}
	limiter := l.limiter
	granted := min(remaining, maxChunk, burst)
	l.mu.Unlock()

	if err := limiter.WaitN(ctx, granted); err != nil {
		return 0, normalizeContextErr(ctx, err)
	}
	return granted, nil
}

func normalizeContextErr(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	return err
}

// Wait blocks until n delete-key tokens are available or ctx is canceled.
func (l *GCDeleteRateLimiter) Wait(ctx context.Context, n int) error {
	if l == nil {
		l = &fallbackDeleteRateLimiter
	}
	if n <= 0 {
		return nil
	}
	remaining := n
	for remaining > 0 {
		granted, err := l.WaitSlice(ctx, remaining, remaining)
		if err != nil {
			return err
		}
		remaining -= granted
	}
	return nil
}

// RemoteChunkManager is responsible for read and write data stored in mminio.
type RemoteChunkManager struct {
	client ObjectStorage

	//	ctx        context.Context
	bucketName string
	rootPath   string

	readRetryAttempts uint
	deleteLimiter     *GCDeleteRateLimiter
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
		deleteLimiter:     NewGCDeleteRateLimiter(),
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
		deleteLimiter:     NewGCDeleteRateLimiter(),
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
		err = objectstorage.ToMilvusIoError(filePath, err)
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

		// Prefetch object data. For a 0-byte object, minio-go returns bare io.EOF on
		// this first read after populating objectInfo. Match bare io.EOF strictly so
		// wrapped transport errors (such as *url.Error{Err: io.EOF}) still fail as
		// read errors instead of falling through to Size().
		var empty []byte
		_, err = object.Read(empty)
		prefetchEOF := err == io.EOF
		if err != nil && !prefetchEOF {
			err = objectstorage.ToMilvusIoError(filePath, err)
			mlog.Warn(ctx, "failed to read object", mlog.String("path", filePath), mlog.Err(err))
			return err
		}
		size, err := object.Size()
		if err != nil {
			err = objectstorage.ToMilvusIoError(filePath, err)
			mlog.Warn(ctx, "failed to stat object", mlog.String("bucket", mcm.bucketName), mlog.String("path", filePath), mlog.Err(err))
			return err
		}
		if size < 0 {
			err = merr.WrapErrIoFailedMsg("object %s has invalid size %d", filePath, size)
			mlog.Warn(ctx, "failed to stat object", mlog.String("bucket", mcm.bucketName), mlog.String("path", filePath), mlog.Int64("size", size), mlog.Err(err))
			return err
		}
		if size == 0 {
			data = []byte{}
			metrics.PersistentDataKvSize.WithLabelValues(metrics.DataGetLabel).Observe(0)
			return nil
		}
		if prefetchEOF {
			err = objectstorage.ToMilvusIoError(filePath, io.ErrUnexpectedEOF)
			mlog.Warn(ctx, "failed to read object", mlog.String("path", filePath), mlog.Int64("size", size), mlog.Err(err))
			return err
		}
		data, err = read(object, size)
		err = objectstorage.ToMilvusIoError(filePath, err)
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
	err = objectstorage.ToMilvusIoError(filePath, err)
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

// WaitDeleteRateLimit waits for n delete-key tokens from this chunk manager's
// GC delete rate limiter so non-bulk remote callers share the same budget as
// MultiRemoveWithResult and MultiRemoveWithPrefix.
func (mcm *RemoteChunkManager) WaitDeleteRateLimit(ctx context.Context, n int) error {
	return mcm.deleteLimiter.Wait(ctx, n)
}

// MultiRemoveWithResult deletes objects and returns exactly one result per
// input key. Object stores with a native bulk API use it when enabled by
// configuration, and automatically fall back to bounded individual deletes
// only when the endpoint explicitly reports request-level HTTP 501/405.
// Ambiguous HTTP 200 responses, throttling, permission, network, and
// cancellation errors fail closed without triggering individual-delete storms.
func (mcm *RemoteChunkManager) MultiRemoveWithResult(ctx context.Context, keys []string) []RemoveResult {
	if len(keys) == 0 {
		return make([]RemoveResult, 0)
	}
	enableBulk := paramtable.Get().DataCoordCfg.GCBatchDeleteEnableBulkRemove.GetAsBool()
	bulkClient, isBulk := mcm.client.(BulkObjectStorage)
	if !isBulk || !enableBulk {
		return mcm.multiRemoveIndividually(ctx, keys)
	}

	results := make([]RemoveResult, 0, len(keys))
	for start := 0; start < len(keys); {
		granted, err := mcm.deleteLimiter.WaitSlice(ctx, len(keys)-start, maxBulkRemoveKeys)
		if err != nil {
			err = normalizeContextErr(ctx, err)
			unsent := len(keys) - start
			metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataRemoveLabel, metrics.TotalLabel).Add(float64(unsent))
			var canceled, failed int
			for i := start; i < len(keys); i++ {
				mappedErr := objectstorage.ToMilvusIoError(keys[i], err)
				results = append(results, RemoveResult{Path: keys[i], Err: mappedErr})
				if errors.Is(mappedErr, context.Canceled) {
					canceled++
				} else {
					failed++
				}
			}
			metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataRemoveLabel, metrics.CancelLabel).Add(float64(canceled))
			metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataRemoveLabel, metrics.FailLabel).Add(float64(failed))
			return results
		}
		chunk := keys[start : start+granted]
		start += granted

		tr := timerecord.NewTimeRecorder("removeObjects")
		chunkResults := bulkClient.RemoveObjects(ctx, mcm.bucketName, chunk)

		var fallbackIndices []int
		var fallbackKeys []string
		if ctx.Err() == nil {
			for i, res := range chunkResults {
				if errors.Is(res.Err, errBulkRemoveUnsupported) {
					fallbackIndices = append(fallbackIndices, i)
					fallbackKeys = append(fallbackKeys, res.Path)
				}
			}
		}

		if len(fallbackKeys) > 0 {
			mlog.RatedWarn(ctx, 10, "bulk object remove unsupported (HTTP 501/405), falling back to individual deletes",
				mlog.String("bucket", mcm.bucketName), mlog.Int("keyCount", len(fallbackKeys)))
			fallbackResults := mcm.multiRemoveIndividually(ctx, fallbackKeys)
			for idx, origPos := range fallbackIndices {
				chunkResults[origPos] = fallbackResults[idx]
			}
		}

		bulkHandled := len(chunkResults) - len(fallbackKeys)
		if bulkHandled > 0 {
			fallbackSet := make(map[int]struct{}, len(fallbackIndices))
			for _, origPos := range fallbackIndices {
				fallbackSet[origPos] = struct{}{}
			}
			metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataRemoveLabel, metrics.TotalLabel).Add(float64(bulkHandled))
			var success, canceled, failed int
			var firstFailErr error
			for i := range chunkResults {
				if _, fellBack := fallbackSet[i]; fellBack {
					continue
				}
				if errors.Is(chunkResults[i].Err, merr.ErrIoKeyNotFound) {
					chunkResults[i].Err = nil
				}
				switch {
				case chunkResults[i].Err == nil:
					success++
				case errors.Is(chunkResults[i].Err, context.Canceled):
					canceled++
				default:
					failed++
					if firstFailErr == nil {
						firstFailErr = chunkResults[i].Err
					}
				}
			}
			if failed == bulkHandled && canceled == 0 {
				mlog.RatedWarn(ctx, 10, "bulk object remove failed for entire batch; for non-standard S3 endpoints set dataCoord.gc.batchDelete.enableBulkRemove=false",
					mlog.String("bucket", mcm.bucketName), mlog.Int("keyCount", bulkHandled), mlog.Err(firstFailErr))
			}
			metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataRemoveLabel, metrics.SuccessLabel).Add(float64(success))
			metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataRemoveLabel, metrics.CancelLabel).Add(float64(canceled))
			metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataRemoveLabel, metrics.FailLabel).Add(float64(failed))
			metrics.PersistentDataRequestLatency.WithLabelValues(metrics.DataRemoveLabel).
				Observe(float64(tr.ElapseSpan().Milliseconds()))
		}

		results = append(results, chunkResults...)
	}
	return results
}

func recordIndividualRemoveEarlyFailure(err error) {
	metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataRemoveLabel, metrics.TotalLabel).Inc()
	if errors.Is(err, context.Canceled) {
		metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataRemoveLabel, metrics.CancelLabel).Inc()
	} else {
		metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataRemoveLabel, metrics.FailLabel).Inc()
	}
}

func (mcm *RemoteChunkManager) multiRemoveIndividually(ctx context.Context, keys []string) []RemoveResult {
	results := make([]RemoveResult, len(keys))
	if len(keys) == 0 {
		return results
	}
	limit := removeConcurrencyLimitFromContext(ctx)
	var group errgroup.Group
	concurrency := paramtable.Get().DataCoordCfg.GCRemoveConcurrent.GetAsInt()
	if concurrency <= 0 {
		concurrency = 1
	}
	group.SetLimit(concurrency)
	for i, key := range keys {
		i, key := i, key
		group.Go(func() error {
			if limit != nil {
				if err := limit.Acquire(ctx); err != nil {
					mappedErr := objectstorage.ToMilvusIoError(key, normalizeContextErr(ctx, err))
					recordIndividualRemoveEarlyFailure(mappedErr)
					results[i] = RemoveResult{Path: key, Err: mappedErr}
					return nil
				}
				defer limit.Release()
			}
			if err := ctx.Err(); err != nil {
				mappedErr := objectstorage.ToMilvusIoError(key, err)
				recordIndividualRemoveEarlyFailure(mappedErr)
				results[i] = RemoveResult{Path: key, Err: mappedErr}
				return nil
			}
			if err := mcm.deleteLimiter.Wait(ctx, 1); err != nil {
				mappedErr := objectstorage.ToMilvusIoError(key, normalizeContextErr(ctx, err))
				recordIndividualRemoveEarlyFailure(mappedErr)
				results[i] = RemoveResult{Path: key, Err: mappedErr}
				return nil
			}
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
	listLimit := prefixListConcurrencyLimitFromContext(ctx)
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
				if listLimit != nil {
					if err := listLimit.Acquire(ctx); err != nil {
						continue
					}
				}
				func() {
					if listLimit != nil {
						defer listLimit.Release()
					}
					processed[index] = true
					prefix := prefixes[index]
					if prefix == "" {
						listErrors[index] = merr.WrapErrIoFailedMsg("refuse to remove an empty object prefix")
						return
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
						mappedErr := objectstorage.ToMilvusIoError(prefix, err)
						if errors.Is(mappedErr, merr.ErrIoKeyNotFound) {
							// Break the ErrIoKeyNotFound chain so no caller can mistake a
							// remote prefix LIST 404/NoSuchKey for an absent individual object.
							listErrors[index] = merr.WrapErrIoFailedMsg("failed to list object prefix %s: %v", prefix, mappedErr)
						} else {
							listErrors[index] = merr.Wrapf(
								mappedErr,
								"failed to list object prefix %s",
								prefix,
							)
						}
						return
					}
					metrics.PersistentDataRequestLatency.WithLabelValues(metrics.DataWalkLabel).
						Observe(float64(start.ElapseSpan().Milliseconds()))
					metrics.PersistentDataOpCounter.WithLabelValues(metrics.DataWalkLabel, metrics.SuccessLabel).Inc()
				}()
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

// ToMilvusIoError exposes the shared classifier to server-side storage consumers.
func ToMilvusIoError(fileName string, err error) error {
	return objectstorage.ToMilvusIoError(fileName, err)
}

func (mcm *RemoteChunkManager) Copy(ctx context.Context, srcFilePath string, dstFilePath string) error {
	_, err := mcm.copyObject(ctx, mcm.bucketName, srcFilePath, mcm.bucketName, dstFilePath, false)
	if err != nil {
		mlog.Warn(ctx, "failed to copy object", mlog.String("bucket", mcm.bucketName), mlog.String("src", srcFilePath), mlog.String("dst", dstFilePath), mlog.Err(err))
		return err
	}
	return nil
}

func (mcm *RemoteChunkManager) copyCrossBucket(ctx context.Context, srcBucket, srcFilePath, dstBucket, dstFilePath string) (int64, error) {
	size, err := mcm.copyObject(ctx, srcBucket, srcFilePath, dstBucket, dstFilePath, true)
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

func (mcm *RemoteChunkManager) copyObject(ctx context.Context, srcBucket, srcObjectName, dstBucket, dstObjectName string, returnSize bool) (int64, error) {
	start := timerecord.NewTimeRecorder("copyObject")

	var size int64
	var err error
	if client, ok := mcm.client.(sizedObjectStorage); ok && returnSize {
		size, err = client.CopyObjectCrossBucketAndGetSize(ctx, srcBucket, srcObjectName, dstBucket, dstObjectName)
	} else {
		err = mcm.client.CopyObjectCrossBucket(ctx, srcBucket, srcObjectName, dstBucket, dstObjectName)
		if err == nil && returnSize {
			size, err = mcm.getObjectSize(ctx, dstBucket, dstObjectName)
			if err != nil {
				err = &objectstore.CopySizeError{Err: err}
			}
		}
	}
	if err == nil && size < 0 {
		err = &objectstore.CopySizeError{Err: merr.WrapErrDataIntegrityMsg("copied object size cannot be negative")}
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
