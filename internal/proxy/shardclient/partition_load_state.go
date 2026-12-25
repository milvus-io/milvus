// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package shardclient

import (
	"context"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
)

// MarkPartitionNotLoaded decides who owns a "partition not loaded" (201) that
// a delegator returned for a search, query or delete.
//
// The delegator answers from the partition set of its current query view. It
// returns the same 201 for a partition that nobody loaded and for a partition
// whose load is still in progress, and only the first one is a mistake in the
// request. QueryCoord can tell them apart: it reports 201 as an input error
// only when the partition has no load meta and no load failure is recorded.
// On that answer the error is marked as an input error, which also stops the
// replica retries (LBPolicy does not retry an input error). On any other
// answer the error is returned as it came, and the retries go on.
//
// The extra RPC is made on the failure path only.
func MarkPartitionNotLoaded(ctx context.Context, mc types.MixCoordClient, collectionID int64, partitionIDs []int64, err error) error {
	if mc == nil || len(partitionIDs) == 0 || !errors.Is(err, merr.ErrPartitionNotLoaded) || merr.GetErrorType(err) == merr.InputError {
		return err
	}
	// One attempt: the request has already failed, and the answer only decides
	// who is blamed. The coordinator client would otherwise retry an unavailable
	// coordinator for tens of seconds before the request returns.
	resp, rpcErr := mc.ShowLoadPartitions(retry.WithMaxAttemptsContext(ctx, 1), &querypb.ShowPartitionsRequest{
		CollectionID: collectionID,
		PartitionIDs: partitionIDs,
	})
	coordErr := merr.CheckRPCCall(resp, rpcErr)
	if errors.Is(coordErr, merr.ErrPartitionNotLoaded) && merr.GetErrorType(coordErr) == merr.InputError {
		return merr.WrapErrAsInputError(err)
	}
	return err
}
