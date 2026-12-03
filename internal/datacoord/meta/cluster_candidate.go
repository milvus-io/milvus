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

package meta

import (
	"context"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
)

type clusterPublicationStore interface {
	RootPath() string
	Read(context.Context, string) ([]byte, error)
	Size(context.Context, string) (int64, error)
}

// Read and verify a new immutable candidate (or delta artifact) outside writer locks.
func loadClusterPublicationGroups(ctx context.Context, g *model.SegmentChangeGroup, store clusterPublicationStore, hasRows bool) (map[int64]struct{}, error) {
	c := g.Cluster
	if c == nil {
		return nil, nil
	}
	kind := c.EffectiveKind()
	if kind == model.ClusterChangeKindDeltaAppend {
		if c.ProducedDelta != nil {
			if err := clusterutil.ValidateDeltaRef(c.ProducedDelta); err != nil {
				return nil, err
			}
			if store == nil {
				return nil, merr.WrapErrServiceNotReadyMsg("cluster delta publication requires object storage")
			}
			scope, deltaID, _, ok := metautil.ParseClusterDeltaPath(store.RootPath(), c.ProducedDelta.GetPath())
			if !ok || !proto.Equal(scope, c.Scope()) || deltaID != c.ProducedDelta.GetDeltaId() {
				return nil, merr.WrapErrDataIntegrityMsg("cluster delta %d outside its storage root or scope", c.ProducedDelta.GetDeltaId())
			}
			n, err := store.Size(ctx, c.ProducedDelta.GetPath())
			if err != nil {
				return nil, merr.Wrap(err, "stat cluster delta artifact")
			}
			if n != c.ProducedDelta.GetFileSize() {
				return nil, merr.WrapErrDataIntegrityMsg("cluster delta %d size mismatch: got %d, want %d", c.ProducedDelta.GetDeltaId(), n, c.ProducedDelta.GetFileSize())
			}
		}
		if !hasRows || c.ExpectedSnapshot == nil {
			return nil, nil
		}
		if store == nil {
			return nil, merr.WrapErrServiceNotReadyMsg("cluster publication requires object storage")
		}
		snapshot, err := readClusterDescriptor(ctx, store, c.ExpectedSnapshot)
		if err != nil {
			return nil, err
		}
		s := snapshot.Metadata()
		if err := clusterutil.ValidateSnapshotBinding(s, c.ExpectedSnapshot); err != nil {
			return nil, merr.WrapErrDataIntegrityMsg("invalid pinned mapping snapshot binding: %v", err)
		}
		groups := make(map[int64]struct{}, len(s.GetClusterGroupIds()))
		for _, id := range s.GetClusterGroupIds() {
			groups[id] = struct{}{}
		}
		return groups, nil
	}

	unchanged := proto.Equal(c.ExpectedSnapshot, c.PublishedSnapshot)
	if unchanged && !hasRows {
		return nil, nil
	}
	if store == nil {
		return nil, merr.WrapErrServiceNotReadyMsg("cluster publication requires object storage")
	}
	ref := c.PublishedSnapshot
	root := store.RootPath()
	snapshot, err := readClusterDescriptor(ctx, store, ref)
	if err != nil {
		return nil, err
	}
	s := snapshot.Metadata()
	groups := make(map[int64]struct{}, len(s.GetClusterGroupIds()))
	for _, id := range s.GetClusterGroupIds() {
		groups[id] = struct{}{}
	}
	if unchanged {
		if err := clusterutil.ValidateSnapshotBinding(s, ref); err != nil {
			return nil, merr.WrapErrDataIntegrityMsg("invalid chosen snapshot binding: %v", err)
		}
		return groups, nil
	}
	var prevMeta *clusteringpb.ClusterStatsSnapshot
	if expected := c.ExpectedSnapshot; expected != nil {
		previous, err := readClusterDescriptor(ctx, store, expected)
		if err != nil {
			return nil, err
		}
		if err := clusterutil.ValidateSnapshotBinding(previous.Metadata(), expected); err != nil {
			return nil, merr.WrapErrDataIntegrityMsg("cluster plan %d predecessor does not match its frozen reference: %v", g.SourceJobID, err)
		}
		if c.FullRetrain {
			if !proto.Equal(previous.Metadata().GetScope(), s.GetScope()) || s.GetVersion() <= previous.Metadata().GetVersion() ||
				s.GetDim() != previous.Metadata().GetDim() || s.GetDataType() != previous.Metadata().GetDataType() {
				return nil, merr.WrapErrDataIntegrityMsg("cluster plan %d invalid full-retrain scope, version, or vector type", g.SourceJobID)
			}
		} else {
			if err := previous.ValidateSuccessor(s); err != nil {
				return nil, merr.WrapErrDataIntegrityMsg("cluster plan %d cannot replace snapshot %d with %d: %v", g.SourceJobID, expected.GetVersion(), ref.GetVersion(), err)
			}
			prevMeta = previous.Metadata()
		}
	}
	if err := clusterutil.ValidatePublicationArtifacts(s, prevMeta, ref, root, g.SourceJobID, c.Attempt); err != nil {
		return nil, merr.WrapErrDataIntegrityMsg("cluster candidate descriptor for plan %d is invalid: %v", g.SourceJobID, err)
	}
	n, err := store.Size(ctx, s.GetCentroidsFile())
	if err != nil {
		return nil, merr.Wrap(err, "stat cluster candidate centroids")
	}
	if n != s.GetCentroidsFileSize() {
		return nil, merr.WrapErrDataIntegrityMsg("cluster candidate centroid size mismatch")
	}
	for _, key := range s.GetHeadIndexFiles() {
		n, err := store.Size(ctx, key)
		if err != nil {
			return nil, merr.Wrap(err, "stat cluster candidate head")
		}
		if n <= 0 {
			return nil, merr.WrapErrDataIntegrityMsg("empty cluster candidate head object")
		}
	}
	countData, err := store.Read(ctx, s.GetClusterCountFile())
	if err != nil {
		return nil, merr.Wrap(err, "read cluster candidate count file")
	}
	if _, err := clusterutil.UnmarshalClusterCounts(countData, len(s.GetClusterIds())); err != nil {
		return nil, merr.WrapErrDataIntegrityMsg("invalid cluster candidate count file: %v", err)
	}
	return groups, nil
}

func readClusterDescriptor(ctx context.Context, store clusterPublicationStore, ref *clusteringpb.ClusterSnapshotRef) (*clusterutil.Snapshot, error) {
	scope, version, ok := metautil.ParseClusterStatsSnapshotPath(store.RootPath(), ref.GetPath())
	if !ok || version != ref.GetVersion() || !proto.Equal(scope, ref.GetScope()) {
		return nil, merr.WrapErrDataIntegrityMsg("cluster descriptor key does not match its storage root, scope and version")
	}
	data, err := store.Read(ctx, ref.GetPath())
	if err != nil {
		return nil, merr.Wrapf(err, "read cluster snapshot %d", ref.GetVersion())
	}
	return clusterutil.UnmarshalSnapshot(data)
}
