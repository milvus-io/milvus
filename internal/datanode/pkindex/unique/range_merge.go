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

package unique

import (
	"context"
	"os"
	"path/filepath"
	"sync/atomic"

	"github.com/cockroachdb/errors"
	"golang.org/x/sync/errgroup"

	pkcompaction "github.com/milvus-io/milvus/internal/datanode/pkindex/compaction"
	"github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/sst"
	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const rangeMergeOpenConcurrency = 8

func validateRangeMergeRequest(req *pkindexpb.PKRangeMergeRequest) error {
	if req == nil {
		return merr.WrapErrServiceInternalMsg("nil PKRangeMergeRequest")
	}
	if req.GetTaskId() <= 0 ||
		req.GetRunId() < 0 ||
		req.GetJobId() <= 0 ||
		req.GetCollectionId() <= 0 ||
		req.GetVchannel() == "" ||
		req.GetStagingSstBasePath() == "" ||
		req.GetStorageConfig() == nil ||
		req.GetCipherContext().GetEzId() < 0 {
		return merr.WrapErrServiceInternalMsg(
			"invalid PKRangeMergeRequest: taskID=%d runID=%d jobID=%d collID=%d vchannel=%q stagingPath=%q ezID=%d",
			req.GetTaskId(), req.GetRunId(), req.GetJobId(), req.GetCollectionId(),
			req.GetVchannel(), req.GetStagingSstBasePath(), req.GetCipherContext().GetEzId(),
		)
	}
	switch req.GetMode() {
	case pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL:
		if req.GetSstBasePath() == "" ||
			req.GetSortedRunId() != 1 ||
			req.GetOutputIdEnd() <= req.GetOutputIdBegin() ||
			req.GetTargetFileSize() <= 0 {
			return merr.WrapErrServiceInternalMsg(
				"invalid backfill PKRangeMergeRequest: sstBasePath=%q sortedRunID=%d outputIDs=[%d,%d) targetFileSize=%d",
				req.GetSstBasePath(), req.GetSortedRunId(), req.GetOutputIdBegin(), req.GetOutputIdEnd(), req.GetTargetFileSize(),
			)
		}
	case pkindexpb.PKJobMode_PK_JOB_MODE_DEDUP:
		return merr.Wrapf(merr.ErrServiceUnimplemented, "PKRangeMerge dedup mode is not implemented")
	default:
		return merr.WrapErrServiceInternalMsg("invalid PKRangeMerge mode %v", req.GetMode())
	}
	if len(req.GetRangeStart()) > 0 && len(req.GetRangeEnd()) > 0 &&
		sst.Comparer.Compare(req.GetRangeStart(), req.GetRangeEnd()) >= 0 {
		return merr.WrapErrServiceInternalMsg("invalid PKRangeMergeRequest range: range_start >= range_end")
	}
	return nil
}

type rangeSource struct {
	r     *sst.Reader
	lower []byte
	upper []byte
}

func (s rangeSource) NewIter() (*sst.Iter, error) {
	return s.r.NewRangeIter(s.lower, s.upper)
}

func runRangeMerge(
	ctx context.Context,
	req *pkindexpb.PKRangeMergeRequest,
	dir string,
	store Store,
	processed *atomic.Int64,
) (*pkindexpb.PKRangeMergeResult, error) {
	var lower, upper []byte
	if len(req.GetRangeStart()) > 0 {
		lower = req.GetRangeStart()
	}
	if len(req.GetRangeEnd()) > 0 {
		upper = req.GetRangeEnd()
	}

	overlapping := make([]*pkindexpb.SSTRef, 0, len(req.GetCoarseSsts()))
	for _, ref := range req.GetCoarseSsts() {
		if ref == nil || ref.GetNumEntries() <= 0 || ref.GetSize() <= 0 {
			continue
		}
		if lower != nil && sst.Comparer.Compare(ref.GetMaxKey(), lower) < 0 {
			continue
		}
		if upper != nil && sst.Comparer.Compare(ref.GetMinKey(), upper) >= 0 {
			continue
		}
		overlapping = append(overlapping, ref)
	}
	if len(overlapping) == 0 {
		return &pkindexpb.PKRangeMergeResult{
			Status:           merr.Success(),
			EntriesProcessed: 0,
			RBaseOutputs:     nil,
		}, nil
	}

	scoped := pkindex.ScopeStore(store, pkindex.CipherScope{
		EzID:         req.GetCipherContext().GetEzId(),
		CollectionID: req.GetCollectionId(),
	})
	readableStore, ok := scoped.(pkindex.ReadableStore)
	if !ok {
		return nil, errors.Mark(errors.New("pkindex unique store does not support OpenReadable"), pkindex.ErrUnavailable)
	}

	readers := make([]*sst.Reader, len(overlapping))
	defer func() {
		for _, r := range readers {
			if r != nil {
				_ = r.Close()
			}
		}
	}()

	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(rangeMergeOpenConcurrency)
	for i, ref := range overlapping {
		g.Go(func() error {
			if err := gctx.Err(); err != nil {
				return err
			}
			key := pkindex.SSTKey(req.GetStagingSstBasePath(), ref.GetId())
			// Pass task ctx (not errgroup gctx, which cancels when g.Wait returns)
			// so the opened Readable remains valid during MergeWithOptions.
			readable, err := readableStore.OpenReadable(ctx, key, ref.GetSize())
			if err != nil {
				return errors.Wrapf(err, "open readable coarse sst %d", ref.GetId())
			}
			r, err := sst.OpenReaderFromReadable(key, readable, nil, sst.ExpectSize(ref.GetSize()))
			if err != nil {
				return errors.Wrapf(err, "open coarse sst reader %d", ref.GetId())
			}
			readers[i] = r
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return nil, err
	}

	sources := make([]pkcompaction.Source, len(readers))
	for i, r := range readers {
		sources[i] = rangeSource{r: r, lower: lower, upper: upper}
	}

	outDir := filepath.Join(dir, "out")
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return nil, pkindex.MarkIO(err, "create range merge output dir %s", outDir)
	}

	// Cancel in-flight uploads on merge failure without canceling task ctx, so
	// Executor preserves the exact underlying merge error (e.g. ErrDuplicatePrimaryKey 113).
	uploadCtx, cancelUpload := context.WithCancel(ctx)
	defer cancelUpload()
	up := pkcompaction.StartUploader(uploadCtx, scoped, req.GetSstBasePath(), outDir)
	out := pkcompaction.NewSplitOutput(outDir, req.GetOutputIdBegin(), req.GetOutputIdEnd(), req.GetTargetFileSize(), up.Enqueue)

	if _, err := pkcompaction.MergeWithOptions(ctx, sources, nil, pkcompaction.MergeOptions{
		DropTombstones:   false,
		RejectDuplicates: true,
	}, out, processed); err != nil {
		cancelUpload()
		out.Abort()
		_ = up.Finish()
		_ = os.RemoveAll(outDir)
		return nil, err
	}

	infos, err := out.Finish()
	if err != nil {
		cancelUpload()
		out.Abort()
		_ = up.Finish()
		_ = os.RemoveAll(outDir)
		return nil, err
	}
	if err := up.Finish(); err != nil {
		_ = os.RemoveAll(outDir)
		return nil, err
	}

	outputs := make([]*pkindexpb.SSTRef, 0, len(infos))
	for i, info := range infos {
		if i > 0 && sst.Comparer.Compare(infos[i-1].MaxKey, info.MinKey) >= 0 {
			return nil, merr.WrapErrServiceInternalMsg("range merge produced overlapping or unsorted R_base outputs")
		}
		outputs = append(outputs, sstInfoToRef(info, req.GetSortedRunId()))
	}

	return &pkindexpb.PKRangeMergeResult{
		Status:           merr.Success(),
		EntriesProcessed: processed.Load(),
		RBaseOutputs:     outputs,
	}, nil
}
