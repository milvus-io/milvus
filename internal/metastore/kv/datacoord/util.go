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

package datacoord

import (
	"fmt"
	"net/url"
	"strconv"
	"strings"

	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// BuildIndexKey returns the key of a field index record (IndexType).
func BuildIndexKey(collectionID, indexID int64) string {
	return fmt.Sprintf("%s/%d/%d", util.FieldIndexPrefix, collectionID, indexID)
}

// BuildSegmentIndexKey returns the key of a segment index record
// (SegmentIndexType).
func BuildSegmentIndexKey(collectionID, partitionID, segmentID, buildID int64) string {
	return fmt.Sprintf("%s/%d/%d/%d/%d", util.SegmentIndexPrefix, collectionID, partitionID, segmentID, buildID)
}

func buildSnapshotKey(collectionID, snapshotID int64) string {
	return fmt.Sprintf("%s/%d/%d", SnapshotPrefix, collectionID, snapshotID)
}

func buildSnapshotPayloadKey(collectionID, snapshotID int64) string {
	return fmt.Sprintf("%s/%d/%d", SnapshotPayloadPrefix, collectionID, snapshotID)
}

func buildDataViewVersionPrefix(collectionID int64) string {
	return fmt.Sprintf("%s/%d/versions/", DataViewPrefix, collectionID)
}

func buildDataViewVersionKey(collectionID, streamingVersion, compactVersion int64) string {
	return fmt.Sprintf("%s/%d/versions/%d/%d", DataViewPrefix, collectionID, streamingVersion, compactVersion)
}

func escapeClusterLedgerChannel(channel string) string {
	ch := url.PathEscape(channel)
	if ch == "." || ch == ".." {
		ch = strings.ReplaceAll(ch, ".", "%2E")
	}
	return ch
}

func buildClusterDeltaLedgerKey(scope *clusteringpb.ClusterScope) (string, error) {
	if scope == nil || scope.GetCollectionId() <= 0 || scope.GetPartitionId() <= 0 || scope.GetChannel() == "" || scope.GetFieldId() <= 0 {
		return "", merr.WrapErrServiceInternalMsg("datacoord catalog: invalid cluster delta ledger scope %v", scope)
	}
	return fmt.Sprintf("%s/%d/%d/%s/%d",
		ClusterDeltaLedgerPrefix,
		scope.GetCollectionId(),
		scope.GetPartitionId(),
		escapeClusterLedgerChannel(scope.GetChannel()),
		scope.GetFieldId(),
	), nil
}

func buildClusterDeltaLedgerCollectionPrefix(collectionID int64) (string, error) {
	if collectionID <= 0 {
		return "", merr.WrapErrServiceInternalMsg("datacoord catalog: invalid collectionID %d for cluster delta ledger prefix", collectionID)
	}
	return fmt.Sprintf("%s/%d/", ClusterDeltaLedgerPrefix, collectionID), nil
}

func buildClusterDeltaLedgerPartitionPrefix(collectionID, partitionID int64) (string, error) {
	if collectionID <= 0 || partitionID <= 0 {
		return "", merr.WrapErrServiceInternalMsg("datacoord catalog: invalid collection/partition %d/%d for cluster delta ledger prefix", collectionID, partitionID)
	}
	return fmt.Sprintf("%s/%d/%d/", ClusterDeltaLedgerPrefix, collectionID, partitionID), nil
}

func parseClusterDeltaLedgerKey(metaRootpath, rawKey string) (*clusteringpb.ClusterScope, error) {
	trimmed := strings.TrimPrefix(rawKey, rootPrefix(metaRootpath))
	trimmed = strings.TrimPrefix(trimmed, "/")
	prefix := ClusterDeltaLedgerPrefix + "/"
	idx := strings.Index(trimmed, prefix)
	if idx < 0 {
		return nil, merr.WrapErrDataIntegrityMsg("invalid cluster delta ledger key %q", rawKey)
	}
	rest := trimmed[idx+len(prefix):]
	parts := strings.Split(rest, "/")
	if len(parts) != 4 {
		return nil, merr.WrapErrDataIntegrityMsg("invalid cluster delta ledger key %q", rawKey)
	}
	collID, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil || collID <= 0 {
		return nil, merr.WrapErrDataIntegrityMsg("invalid collectionID in cluster delta ledger key %q", rawKey)
	}
	partID, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil || partID <= 0 {
		return nil, merr.WrapErrDataIntegrityMsg("invalid partitionID in cluster delta ledger key %q", rawKey)
	}
	channel, err := url.PathUnescape(parts[2])
	if err != nil || channel == "" {
		return nil, merr.WrapErrDataIntegrityMsg("invalid channel in cluster delta ledger key %q", rawKey)
	}
	fieldID, err := strconv.ParseInt(parts[3], 10, 64)
	if err != nil || fieldID <= 0 {
		return nil, merr.WrapErrDataIntegrityMsg("invalid fieldID in cluster delta ledger key %q", rawKey)
	}
	return &clusteringpb.ClusterScope{
		CollectionId: collID,
		PartitionId:  partID,
		Channel:      channel,
		FieldId:      fieldID,
	}, nil
}
