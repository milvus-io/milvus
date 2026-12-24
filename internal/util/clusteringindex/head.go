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

package clusteringindex

/*
#cgo pkg-config: milvus_core
#include <stdlib.h>
#include "clustering/head_index_c.h"
extern int goWriteClusterHeadFile(uintptr_t, char*, uint8_t*, uint64_t);
static int headFileWriter(uintptr_t h, const char* name, const uint8_t* data, uint64_t size) {
    return goWriteClusterHeadFile(h, (char*)name, (uint8_t*)data, size);
}
static CStatus buildHead(const uint8_t* snapshot, uint64_t snapshotSize, const float* centroids, int64_t centroidFloats, void* cancel, uintptr_t handle) {
    return BuildClusterHead(snapshot, snapshotSize, centroids, centroidFloats, cancel, handle, headFileWriter);
}
*/
import "C"

import (
	"context"
	"math"
	"path"
	"runtime"
	"runtime/cgo"
	"strings"
	"sync"
	"unsafe"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func consume(status C.CStatus) error {
	if status.error_code == 0 {
		return nil
	}
	defer C.free(unsafe.Pointer(status.error_msg))
	return merr.SegcoreError(int32(status.error_code), C.GoString(status.error_msg))
}

func bytesPtr(b []byte) *C.uint8_t {
	if len(b) == 0 {
		return nil
	}
	return (*C.uint8_t)(unsafe.Pointer(unsafe.SliceData(b)))
}

func floatPtr(f []float32) *C.float {
	if len(f) == 0 {
		return nil
	}
	return (*C.float)(unsafe.Pointer(unsafe.SliceData(f)))
}

// DefaultHeadVersion returns the current Knowhere serialization version.
func DefaultHeadVersion() int32 { return int32(C.ClusterHeadCurrentVersion()) }

// BlobWriter writes one immutable object at a complete storage key.
type BlobWriter interface {
	Write(ctx context.Context, filePath string, content []byte) error
}

type headWriteCollector struct {
	ctx    context.Context
	cm     BlobWriter
	prefix string
	files  []string
	blobs  [][]byte
	err    error
}

func validateClusterHeadSliceSize(size uint64) error {
	if size == 0 || size > uint64(math.MaxInt) {
		return merr.WrapErrDataIntegrityMsg("invalid cluster head slice")
	}
	return nil
}

//export goWriteClusterHeadFile
func goWriteClusterHeadFile(h C.uintptr_t, cName *C.char, data *C.uint8_t, size C.uint64_t) C.int {
	w := cgo.Handle(h).Value().(*headWriteCollector)
	if cName == nil || data == nil {
		w.err = merr.WrapErrDataIntegrityMsg("invalid cluster head slice")
		return 0
	}
	if err := validateClusterHeadSliceSize(uint64(size)); err != nil {
		w.err = err
		return 0
	}
	name := C.GoString(cName)
	if name == "" || name == "." || name == ".." || strings.ContainsAny(name, `/\`) {
		w.err = merr.WrapErrDataIntegrityMsg("invalid cluster head slice name %q", name)
		return 0
	}
	object := w.prefix + name
	n := int(size)
	buf := make([]byte, n)
	copy(buf, unsafe.Slice((*byte)(unsafe.Pointer(data)), n))
	if err := w.cm.Write(w.ctx, object, buf); err != nil {
		w.err = err
		return 0
	}
	w.files = append(w.files, object)
	w.blobs = append(w.blobs, buf)
	return 1
}

// Build indexes K * dim contiguous FP32 centroid coordinates aligned 1:1 with centroids.parquet
// and writes Knowhere BinarySet files directly under <prefix>/head/.
// When num_centroids == 1, head_index_params["index_type"] is normalized to "FLAT".
func Build(ctx context.Context, cm BlobWriter, snapshot *clusteringpb.ClusterStatsSnapshot, centroidsFP32 []float32, prefix string) ([]string, error) {
	files, _, err := buildInternal(ctx, cm, snapshot, centroidsFP32, prefix)
	return files, err
}

// BuildAndLoad writes Knowhere BinarySet files under <prefix>/head/, assigns HeadIndexFiles on snapshot,
// and opens an in-memory *Index directly from the serialized blobs without re-reading object storage.
func BuildAndLoad(ctx context.Context, cm BlobWriter, snapshot *clusteringpb.ClusterStatsSnapshot, centroidsFP32 []float32, prefix string) ([]string, *Index, error) {
	files, blobs, err := buildInternal(ctx, cm, snapshot, centroidsFP32, prefix)
	if err != nil {
		return nil, nil, err
	}
	snapshot.GetVector().HeadIndexFiles = files
	idx, err := loadFromBlobs(ctx, snapshot, files, blobs)
	if err != nil {
		return nil, nil, err
	}
	return files, idx, nil
}

func buildInternal(ctx context.Context, cm BlobWriter, snapshot *clusteringpb.ClusterStatsSnapshot, centroidsFP32 []float32, prefix string) ([]string, [][]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if snapshot == nil || snapshot.GetVector() == nil || cm == nil || prefix == "" || len(centroidsFP32) == 0 {
		return nil, nil, merr.WrapErrParameterInvalidMsg("missing cluster head build metadata")
	}
	if snapshot.GetVector().GetNumCentroids() == 1 {
		snapshot.GetVector().HeadIndexParams = map[string]string{
			"index_type":  "FLAT",
			"metric_type": snapshot.GetVector().GetMetricType(),
		}
	}
	headPrefix := strings.TrimSuffix(prefix, "/") + "/head/"
	candidate := proto.Clone(snapshot).(*clusteringpb.ClusterStatsSnapshot)
	vec := candidate.GetVector()
	if len(vec.HeadIndexFiles) == 0 {
		vec.HeadIndexFiles = []string{headPrefix + "placeholder"}
	}
	if err := clusterutil.ValidateSnapshot(candidate); err != nil {
		return nil, nil, err
	}
	numCentroids := int64(vec.GetNumCentroids())
	if int64(len(centroidsFP32)) != numCentroids*vec.GetDim() {
		return nil, nil, merr.WrapErrDataIntegrityMsg("head centroid float len %d != %d*%d", len(centroidsFP32), numCentroids, vec.GetDim())
	}
	meta, err := proto.Marshal(candidate)
	if err != nil {
		return nil, nil, err
	}
	collector := &headWriteCollector{ctx: ctx, cm: cm, prefix: headPrefix}
	handle := cgo.NewHandle(collector)
	defer handle.Delete()
	guard := segcore.NewCancellationGuard(ctx)
	defer guard.Close()
	buildErr := consume(C.buildHead(
		bytesPtr(meta), C.uint64_t(len(meta)),
		floatPtr(centroidsFP32), C.int64_t(len(centroidsFP32)), guard.Source(), C.uintptr_t(handle)))
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if collector.err != nil {
		return nil, nil, collector.err
	}
	if buildErr != nil {
		return nil, nil, buildErr
	}
	if len(collector.files) == 0 {
		return nil, nil, merr.WrapErrDataIntegrityMsg("empty cluster head file list")
	}
	return collector.files, collector.blobs, nil
}

// Index pins the loaded Knowhere engine for probing centroid offsets [0, K).
type Index struct {
	mu        sync.RWMutex
	ptr       C.CClusterHead
	rows, dim int64
	dataType  schemapb.DataType
	byteSize  int64
}

func Load(ctx context.Context, cm storage.ChunkManager, snapshot *clusteringpb.ClusterStatsSnapshot) (*Index, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if cm == nil {
		return nil, merr.WrapErrParameterInvalidMsg("missing cluster head storage")
	}
	if err := clusterutil.ValidateSnapshot(snapshot); err != nil {
		return nil, err
	}
	vec := snapshot.GetVector()
	if vec == nil {
		return nil, merr.WrapErrParameterInvalidMsg("cluster head Load requires vector snapshot")
	}
	files := vec.GetHeadIndexFiles()
	if len(files) == 0 {
		return nil, merr.WrapErrDataIntegrityMsg("missing cluster head files")
	}
	blobs := make([][]byte, len(files))
	for i, key := range files {
		blob, readErr := cm.Read(ctx, key)
		if readErr != nil {
			return nil, readErr
		}
		blobs[i] = blob
	}
	return loadFromBlobs(ctx, snapshot, files, blobs)
}

func loadFromBlobs(ctx context.Context, snapshot *clusteringpb.ClusterStatsSnapshot, files []string, blobs [][]byte) (*Index, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := clusterutil.ValidateSnapshot(snapshot); err != nil {
		return nil, err
	}
	vec := snapshot.GetVector()
	if vec == nil {
		return nil, merr.WrapErrParameterInvalidMsg("cluster head Load requires vector snapshot")
	}
	if len(files) == 0 || len(blobs) != len(files) {
		return nil, merr.WrapErrDataIntegrityMsg("missing cluster head files")
	}
	cNames := make([]*C.char, len(files))
	defer func() {
		for _, p := range cNames {
			if p != nil {
				C.free(unsafe.Pointer(p))
			}
		}
	}()
	cDatas := make([]*C.uint8_t, len(files))
	cSizes := make([]C.uint64_t, len(files))
	var totalBytes int64
	var pinner runtime.Pinner
	defer pinner.Unpin()
	for i, key := range files {
		name := path.Base(key)
		if name == "" || name == "." || name == ".." {
			return nil, merr.WrapErrDataIntegrityMsg("invalid cluster head file name %q", key)
		}
		blob := blobs[i]
		if len(blob) == 0 {
			return nil, merr.WrapErrDataIntegrityMsg("empty cluster head file %q", key)
		}
		totalBytes += int64(len(blob))
		pinner.Pin(&blobs[i][0])
		cNames[i] = C.CString(name)
		cDatas[i] = bytesPtr(blobs[i])
		cSizes[i] = C.uint64_t(len(blob))
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	meta, err := proto.Marshal(snapshot)
	if err != nil {
		return nil, err
	}
	rows := int64(vec.GetNumCentroids())
	index := &Index{
		rows:     rows,
		dim:      vec.GetDim(),
		dataType: snapshot.GetDataType(),
		byteSize: totalBytes,
	}
	var handle C.CClusterHead
	loadErr := consume(C.LoadClusterHead(&handle,
		bytesPtr(meta), C.uint64_t(len(meta)),
		(**C.char)(unsafe.Pointer(unsafe.SliceData(cNames))),
		(**C.uint8_t)(unsafe.Pointer(unsafe.SliceData(cDatas))),
		(*C.uint64_t)(unsafe.Pointer(unsafe.SliceData(cSizes))),
		C.size_t(len(files))))
	runtime.KeepAlive(blobs)
	index.ptr = handle
	if err := ctx.Err(); err != nil {
		index.Close()
		return nil, err
	}
	if loadErr != nil {
		return nil, loadErr
	}
	runtime.SetFinalizer(index, (*Index).Close)
	return index, nil
}

func (index *Index) ByteSize() int64 {
	if index == nil {
		return 0
	}
	return index.byteSize
}

func (index *Index) Rows() int64 {
	if index == nil {
		return 0
	}
	return index.rows
}

func (index *Index) Dim() int64 {
	if index == nil {
		return 0
	}
	return index.dim
}

func (index *Index) Close() {
	if index == nil {
		return
	}
	index.mu.Lock()
	defer index.mu.Unlock()
	if index.ptr != nil {
		C.DeleteClusterHead(index.ptr)
		index.ptr = nil
	}
	runtime.SetFinalizer(index, nil)
}

// Search returns nq rows of topk dense offsets and engine distances in query order (unmasked).
func (index *Index) Search(ctx context.Context, vectors []byte, nq, topk int64) ([]int64, []float32, error) {
	return index.SearchMasked(ctx, vectors, nq, topk, nil, 0)
}

// SearchMasked probes HeadIndex with an optional disableBitset (bit 1 = masked/disabled slot; numBits == K).
func (index *Index) SearchMasked(
	ctx context.Context,
	vectors []byte,
	nq, topk int64,
	disableBitset []byte,
	numBits int,
) ([]int64, []float32, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if index == nil {
		return nil, nil, merr.WrapErrParameterInvalidMsg("missing cluster head")
	}
	index.mu.RLock()
	defer index.mu.RUnlock()
	width := int64(clusterutil.VectorElementBytes(index.dataType))
	if index.ptr == nil || width <= 0 || nq <= 0 || topk <= 0 || topk > index.rows || index.dim <= 0 ||
		nq > math.MaxInt/index.dim/width || int64(len(vectors)) != nq*index.dim*width || nq > math.MaxInt/8/topk {
		return nil, nil, merr.WrapErrParameterInvalidMsg("invalid cluster head query shape")
	}
	var cBitset *C.uint8_t
	var cBits C.uint64_t
	if len(disableBitset) > 0 {
		if int64(numBits) != index.rows || len(disableBitset) < (numBits+7)/8 {
			return nil, nil, merr.WrapErrParameterInvalidMsg("invalid cluster head disableBitset len=%d bits=%d rows=%d", len(disableBitset), numBits, index.rows)
		}
		cBitset = bytesPtr(disableBitset)
		cBits = C.uint64_t(numBits)
	}
	labels, distances := make([]int64, nq*topk), make([]float32, nq*topk)
	guard := segcore.NewCancellationGuard(ctx)
	defer guard.Close()
	searchErr := consume(C.SearchClusterHead(
		index.ptr,
		bytesPtr(vectors),
		C.uint64_t(len(vectors)),
		C.int64_t(nq),
		C.int64_t(topk),
		cBitset,
		cBits,
		(*C.int64_t)(unsafe.Pointer(unsafe.SliceData(labels))),
		(*C.float)(unsafe.Pointer(unsafe.SliceData(distances))),
		guard.Source()))
	runtime.KeepAlive(disableBitset)
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if searchErr != nil {
		return nil, nil, searchErr
	}
	return labels, distances, nil
}
