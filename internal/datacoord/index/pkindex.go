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

package index

import (
	"fmt"
	"slices"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/util/indexparamcheck"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// ErrNotPrimaryCluster reports that the cluster is a secondary of a
// replication, which does not compensate a failed primary key index: the
// DropIndex of the primary reaches it through the replication.
var ErrNotPrimaryCluster = errors.New("the cluster is not the primary of the replication")

// IsPKIndex reports whether idx is a primary key index (KV with unique=true).
func IsPKIndex(idx *model.Index) bool {
	return idx != nil && common.IsUniqueKVIndexParams(idx.IndexParams)
}

// IsSegmentLevelIndex reports whether segments build idx: the index has a build
// task and index files for each segment. Channel-level indexes such as the
// primary key index have neither, so the segment index machinery (build,
// readiness, describe progress) skips them.
func IsSegmentLevelIndex(idx *model.Index) bool {
	return idx != nil && indexparamcheck.IsSegmentLevelIndex(common.GetIndexType(idx.IndexParams))
}

// HasLivePKIndex reports whether the collection has a primary key index that
// is not deleted, Failed ones included: a Failed index may still be enabled
// on some vchannels until its DropIndex.
func HasLivePKIndex(m *IndexMeta, collectionID int64) bool {
	if m == nil {
		return false
	}
	return slices.ContainsFunc(m.GetIndexesForCollection(collectionID, ""), IsPKIndex)
}

// errPKIndexUnsupported is a package-private marker attached by
// ErrPKIndexRejects so callers can distinguish KV primary key index rejection
// from unrelated ErrParameterInvalid failures via IsPKIndexRejection without
// changing the merr code.
var errPKIndexUnsupported = errors.New("operation unsupported on collection with primary key index")

// IsPKIndexRejection reports whether err was originated by ErrPKIndexRejects
// (as opposed to an unrelated ErrParameterInvalid error).
func IsPKIndexRejection(err error) bool {
	return errors.Is(err, errPKIndexUnsupported)
}

// ErrPKIndexRejects returns the Input error of an operation that adds or
// copies rows without the writes of the WAL, on a collection with a primary
// key index.
func ErrPKIndexRejects(operation string, collectionID int64) error {
	return merr.Mark(
		merr.WrapErrParameterInvalidMsg("%s is not supported on collection %d, which has a %s index",
			operation, collectionID, common.KVIndexType),
		errPKIndexUnsupported,
	)
}

// PKIndexStateOf turns the acks of a primary key index CreateIndex into the
// state of the index. A data vchannel whose ack carries no result counts as
// unknown (Failed): an old streaming node acks without one. The control channel
// takes no decision and is skipped.
func PKIndexStateOf(results map[string]*message.AppendResult) (commonpb.IndexState, string) {
	var notEmpty, disabled, unknown []string
	for vchannel, result := range results {
		if funcutil.IsControlChannel(vchannel) {
			continue
		}
		ack := &pkindexpb.CreateIndexAckResult{}
		if result == nil || result.Extra == nil || result.Extra.UnmarshalTo(ack) != nil {
			unknown = append(unknown, vchannel)
			continue
		}
		switch ack.GetOutcome() {
		case pkindexpb.CreateIndexAckResult_ENABLED:
		case pkindexpb.CreateIndexAckResult_NOT_EMPTY:
			notEmpty = append(notEmpty, vchannel)
		case pkindexpb.CreateIndexAckResult_DISABLED:
			disabled = append(disabled, vchannel)
		default:
			unknown = append(unknown, vchannel)
		}
	}
	if len(notEmpty)+len(disabled)+len(unknown) == 0 {
		return commonpb.IndexState_Finished, ""
	}
	reason := ""
	add := func(vchannels []string, what string) {
		if len(vchannels) == 0 {
			return
		}
		slices.Sort(vchannels)
		if reason != "" {
			reason += "; "
		}
		reason += fmt.Sprintf("%s on vchannels %v", what, vchannels)
	}
	add(notEmpty, "collection is not empty")
	add(disabled, "primary key index is disabled on the streaming node")
	add(unknown, "streaming node gave no result")
	return commonpb.IndexState_Failed, reason
}
