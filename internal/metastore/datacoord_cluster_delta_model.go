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

package metastore

import (
	"context"
	"net/url"
	"reflect"
	"strconv"
	"strings"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// ClusterDeltaLedgerRoot is the GenericCatalog directory storing per-scope
// double-buffered ClusterDeltaLedgerProto records.
const ClusterDeltaLedgerRoot = "datacoord-meta/cluster-delta-ledger"

// ClusterDeltaLedgerRecord pairs a ClusterScope coordinate with its persisted
// ClusterDeltaLedgerProto at
// datacoord-meta/cluster-delta-ledger/{collectionID}/{partitionID}/{escapedChannel}/{fieldID}.
type ClusterDeltaLedgerRecord struct {
	Scope  *clusteringpb.ClusterScope
	Ledger *clusteringpb.ClusterDeltaLedgerProto
}

func positiveClusterLedgerID(v int64) string {
	if v <= 0 {
		return ""
	}
	return id(v)
}

func escapeClusterLedgerChannel(channel string) string {
	ch := url.PathEscape(channel)
	if ch == "." || ch == ".." {
		ch = strings.ReplaceAll(ch, ".", "%2E")
	}
	return ch
}

// ClusterDeltaLedgerCoordinate encodes scope into its 4-component GenericCatalog coordinate.
// Invalid components evaluate to "" so GenericCatalog rejects malformed coordinates fail-closed.
func ClusterDeltaLedgerCoordinate(scope *clusteringpb.ClusterScope) []string {
	return []string{
		positiveClusterLedgerID(scope.GetCollectionId()),
		positiveClusterLedgerID(scope.GetPartitionId()),
		escapeClusterLedgerChannel(scope.GetChannel()),
		positiveClusterLedgerID(scope.GetFieldId()),
	}
}

// ClusterDeltaLedgerType is the declarative GenericCatalog model type for
// *ClusterDeltaLedgerRecord.
var ClusterDeltaLedgerType = RegisterModelType(ModelType{
	Root:   ClusterDeltaLedgerRoot,
	Depth:  4,
	GoType: reflect.TypeOf((*ClusterDeltaLedgerRecord)(nil)),
	Coordinate: func(v any) []string {
		r := v.(*ClusterDeltaLedgerRecord)
		return ClusterDeltaLedgerCoordinate(r.Scope)
	},
	Marshal: func(v any) ([]byte, error) {
		r := v.(*ClusterDeltaLedgerRecord)
		if r.Ledger == nil {
			return nil, merr.WrapErrServiceInternalMsg("datacoord catalog: nil cluster delta ledger in UpdateAction")
		}
		return proto.MarshalOptions{Deterministic: true}.Marshal(r.Ledger)
	},
	Unmarshal: func(coordinate []string, value []byte) (any, error) {
		if len(coordinate) != 4 {
			return nil, merr.WrapErrDataIntegrityMsg("invalid cluster delta ledger coordinate %q", coordinate)
		}
		ids, err := parseIDs(coordinate, 2)
		if err != nil || ids[0] <= 0 || ids[1] <= 0 {
			return nil, merr.WrapErrDataIntegrityMsg("invalid cluster delta ledger coordinate %q", coordinate)
		}
		channel, err := url.PathUnescape(coordinate[2])
		if err != nil || channel == "" {
			return nil, merr.WrapErrDataIntegrityMsg("invalid channel in cluster delta ledger coordinate %q", coordinate)
		}
		fieldID, err := strconv.ParseInt(coordinate[3], 10, 64)
		if err != nil || fieldID <= 0 {
			return nil, merr.WrapErrDataIntegrityMsg("invalid fieldID in cluster delta ledger coordinate %q", coordinate)
		}
		ledger := &clusteringpb.ClusterDeltaLedgerProto{}
		if err := proto.Unmarshal(value, ledger); err != nil {
			return nil, merr.WrapErrDataIntegrity(err, "corrupt cluster delta ledger at %q", coordinate)
		}
		return &ClusterDeltaLedgerRecord{
			Scope: &clusteringpb.ClusterScope{
				CollectionId: ids[0],
				PartitionId:  ids[1],
				Channel:      channel,
				FieldId:      fieldID,
			},
			Ledger: ledger,
		}, nil
	},
})

// SaveClusterDeltaLedger returns an UpdateAction that persists a ClusterScope's
// inline double-buffered delta ledger (typically in the same UpdateAtomic txn as DataView).
func SaveClusterDeltaLedger(scope *clusteringpb.ClusterScope, ledger *clusteringpb.ClusterDeltaLedgerProto) UpdateAction {
	return save(&ClusterDeltaLedgerRecord{Scope: scope, Ledger: ledger})
}

// DeleteCollectionClusterDeltaLedgers removes all cluster delta ledgers under collectionID.
func DeleteCollectionClusterDeltaLedgers(collectionID int64) UpdateAction {
	return dropSubtree(ClusterDeltaLedgerType, positiveClusterLedgerID(collectionID))
}

// DeletePartitionClusterDeltaLedgers removes all cluster delta ledgers under (collectionID, partitionID).
func DeletePartitionClusterDeltaLedgers(collectionID, partitionID int64) UpdateAction {
	return dropSubtree(ClusterDeltaLedgerType, positiveClusterLedgerID(collectionID), positiveClusterLedgerID(partitionID))
}

// GetClusterDeltaLedger loads one ClusterScope's persisted ClusterDeltaLedgerProto via GenericCatalog.
// Returns (nil, false, nil) when no ledger key exists for scope.
func GetClusterDeltaLedger(ctx context.Context, c GenericCatalog, scope *clusteringpb.ClusterScope) (*clusteringpb.ClusterDeltaLedgerProto, bool, error) {
	if c == nil {
		return nil, false, nil
	}
	val, _, err := c.Get(ctx, ClusterDeltaLedgerType, ClusterDeltaLedgerCoordinate(scope))
	if err != nil {
		if errors.Is(err, merr.ErrIoKeyNotFound) {
			return nil, false, nil
		}
		return nil, false, err
	}
	rec, _ := val.(*ClusterDeltaLedgerRecord)
	if rec == nil || rec.Ledger == nil {
		return nil, false, nil
	}
	return rec.Ledger, true, nil
}

// ListClusterDeltaLedgers loads all persisted ClusterDeltaLedgerRecords via GenericCatalog.
func ListClusterDeltaLedgers(ctx context.Context, c GenericCatalog) ([]*ClusterDeltaLedgerRecord, error) {
	if c == nil {
		return nil, nil
	}
	return ListValues[*ClusterDeltaLedgerRecord](ctx, c, ClusterDeltaLedgerType, nil)
}
