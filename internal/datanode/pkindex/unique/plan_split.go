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

	"github.com/cockroachdb/errors"
	"golang.org/x/sync/errgroup"

	"github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/sst"
	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const planSplitOpenConcurrency = 8

func validatePlanSplitRequest(req *pkindexpb.PKPlanSplitRequest) error {
	if req == nil {
		return merr.WrapErrServiceInternalMsg("nil PKPlanSplitRequest")
	}
	if req.GetTaskId() <= 0 ||
		req.GetJobId() <= 0 ||
		req.GetCollectionId() <= 0 ||
		req.GetStagingSstBasePath() == "" ||
		req.GetTargetReducers() <= 0 ||
		req.GetStorageConfig() == nil ||
		req.GetCipherContext().GetEzId() < 0 {
		return merr.WrapErrServiceInternalMsg(
			"invalid PKPlanSplitRequest: taskID=%d jobID=%d collID=%d basePath=%q targetReducers=%d ezID=%d",
			req.GetTaskId(), req.GetJobId(), req.GetCollectionId(),
			req.GetStagingSstBasePath(), req.GetTargetReducers(), req.GetCipherContext().GetEzId(),
		)
	}
	switch req.GetMode() {
	case pkindexpb.PKJobMode_PK_JOB_MODE_BACKFILL:
	case pkindexpb.PKJobMode_PK_JOB_MODE_DEDUP:
		return merr.Wrapf(merr.ErrServiceUnimplemented, "PKPlanSplit dedup mode is not implemented")
	default:
		return merr.WrapErrServiceInternalMsg("invalid PKPlanSplit mode %v", req.GetMode())
	}
	return nil
}

func runPlanSplit(
	ctx context.Context,
	req *pkindexpb.PKPlanSplitRequest,
	store Store,
) (*pkindexpb.PKPlanSplitResult, error) {
	nonEmpty := make([]*pkindexpb.SSTRef, 0, len(req.GetCoarseSsts()))
	for _, ref := range req.GetCoarseSsts() {
		if ref != nil && ref.GetNumEntries() > 0 && ref.GetSize() > 0 {
			nonEmpty = append(nonEmpty, ref)
		}
	}
	if len(nonEmpty) == 0 {
		return &pkindexpb.PKPlanSplitResult{
			Status:            merr.Success(),
			EffectiveReducers: 1,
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

	readers := make([]*sst.Reader, len(nonEmpty))
	tables := make([]sst.TableAnchors, len(nonEmpty))
	defer func() {
		for _, r := range readers {
			if r != nil {
				_ = r.Close()
			}
		}
	}()

	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(planSplitOpenConcurrency)
	for i, ref := range nonEmpty {
		g.Go(func() error {
			if err := gctx.Err(); err != nil {
				return err
			}
			key := pkindex.SSTKey(req.GetStagingSstBasePath(), ref.GetId())
			// Pass task ctx (not errgroup gctx, which cancels when g.Wait returns)
			// so the opened Readable remains valid for refineFn after g.Wait().
			readable, err := readableStore.OpenReadable(ctx, key, ref.GetSize())
			if err != nil {
				return errors.Wrapf(err, "open readable coarse sst %d", ref.GetId())
			}
			r, err := sst.OpenReaderFromReadable(key, readable, nil, sst.ExpectSize(ref.GetSize()))
			if err != nil {
				return errors.Wrapf(err, "open coarse sst reader %d", ref.GetId())
			}
			readers[i] = r
			pts, err := sst.DecodeAnchors(r.UserProperties()[sst.AnchorPropertyKey])
			if err != nil {
				return errors.Wrapf(err, "decode anchors from coarse sst %d", ref.GetId())
			}
			tables[i] = sst.TableAnchors{
				SSTID:  ref.GetId(),
				Points: pts,
			}
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return nil, err
	}

	refineFn := func(prefix, upper []byte) ([][]byte, error) {
		var all [][]byte
		for i, ref := range nonEmpty {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if len(ref.GetMaxKey()) > 0 && sst.Comparer.Compare(ref.GetMaxKey(), prefix) < 0 {
				continue
			}
			if upper != nil && len(ref.GetMinKey()) > 0 && sst.Comparer.Compare(ref.GetMinKey(), upper) >= 0 {
				continue
			}
			sepKeys, err := readers[i].IndexSeparatorKeys(ctx, prefix, upper)
			if err != nil {
				return nil, errors.Wrapf(err, "read index separator keys from coarse sst %d", ref.GetId())
			}
			all = append(all, sepKeys...)
		}
		return all, nil
	}

	// Default SplitBoundBuilder (nil) emits AnchorPoint.Key verbatim for Backfill.
	splitKeys, rEff, err := sst.ComputeRangeBounds(tables, int(req.GetTargetReducers()), nil, refineFn)
	if err != nil {
		return nil, err
	}
	return &pkindexpb.PKPlanSplitResult{
		Status:            merr.Success(),
		SplitKeys:         splitKeys,
		EffectiveReducers: int32(rEff),
	}, nil
}
