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

// loadClusterPublicationGroups reads and verifies the target snapshot outside writer locks.
// Returns (validGroupDomain, isScalarSnapshot, error).
func loadClusterPublicationGroups(ctx context.Context, g *model.SegmentChangeGroup, store clusterPublicationStore, hasRows bool) (map[int64]struct{}, bool, error) {
	c := g.Cluster
	if c == nil {
		return nil, false, nil
	}
	kind := c.EffectiveKind()
	if kind == model.ClusterChangeKindShuffle {
		if !hasRows || c.ExpectedSnapshot == nil {
			return nil, false, nil
		}
		if store == nil {
			return nil, false, merr.WrapErrServiceNotReadyMsg("cluster publication requires object storage")
		}
		snapshot, err := readClusterDescriptor(ctx, store, c.ExpectedSnapshot)
		if err != nil {
			return nil, false, err
		}
		s := snapshot.Metadata()
		if err := clusterutil.ValidateSnapshotBinding(s, c.ExpectedSnapshot); err != nil {
			return nil, false, merr.WrapErrDataIntegrityMsg("invalid shuffle snapshot binding: %v", err)
		}
		return clusterutil.SnapshotGroupDomain(s), clusterutil.IsScalarSnapshot(s), nil
	}

	unchanged := proto.Equal(c.ExpectedSnapshot, c.PublishedSnapshot)
	if unchanged && !hasRows {
		return nil, false, nil
	}
	if store == nil {
		return nil, false, merr.WrapErrServiceNotReadyMsg("cluster publication requires object storage")
	}
	ref := c.PublishedSnapshot
	if ref == nil {
		return nil, false, nil
	}
	root := store.RootPath()
	snapshot, err := readClusterDescriptor(ctx, store, ref)
	if err != nil {
		return nil, false, err
	}
	s := snapshot.Metadata()
	groups := clusterutil.SnapshotGroupDomain(s)
	isScalar := clusterutil.IsScalarSnapshot(s)
	if expected := c.ExpectedSnapshot; expected != nil {
		previous, err := readClusterDescriptor(ctx, store, expected)
		if err != nil {
			return nil, false, err
		}
		if err := clusterutil.ValidateSnapshotBinding(previous.Metadata(), expected); err != nil {
			return nil, false, merr.WrapErrDataIntegrityMsg("cluster plan %d predecessor does not match its reference: %v", g.SourceJobID, err)
		}
		if !proto.Equal(previous.Metadata().GetScope(), s.GetScope()) || s.GetVersion() <= previous.Metadata().GetVersion() ||
			s.GetDataType() != previous.Metadata().GetDataType() {
			return nil, false, merr.WrapErrDataIntegrityMsg("cluster plan %d invalid retrain scope, version, or data type", g.SourceJobID)
		}
		if !isScalar && s.GetVector().GetDim() != previous.Metadata().GetVector().GetDim() {
			return nil, false, merr.WrapErrDataIntegrityMsg("cluster plan %d changed vector dim", g.SourceJobID)
		}
	}
	// Verify external artifacts for vector snapshots (scalar snapshots are fully inline).
	if err := clusterutil.ValidatePublicationArtifacts(s, nil, ref, root, g.SourceJobID, 1); err != nil {
		return nil, false, merr.WrapErrDataIntegrityMsg("cluster candidate descriptor for plan %d is invalid: %v", g.SourceJobID, err)
	}
	if vec := s.GetVector(); vec != nil {
		n, err := store.Size(ctx, vec.GetCentroidsFile())
		if err != nil {
			return nil, false, merr.Wrap(err, "stat cluster candidate centroids")
		}
		if n != vec.GetCentroidsFileSize() {
			return nil, false, merr.WrapErrDataIntegrityMsg("cluster candidate centroid size mismatch")
		}
		for _, key := range vec.GetHeadIndexFiles() {
			n, err := store.Size(ctx, key)
			if err != nil {
				return nil, false, merr.Wrap(err, "stat cluster candidate head")
			}
			if n <= 0 {
				return nil, false, merr.WrapErrDataIntegrityMsg("empty cluster candidate head object")
			}
		}
		countData, err := store.Read(ctx, vec.GetClusterCountFile())
		if err != nil {
			return nil, false, merr.Wrap(err, "read cluster candidate count file")
		}
		if _, err := clusterutil.UnmarshalClusterCounts(countData, len(vec.GetClusterIds())); err != nil {
			return nil, false, merr.WrapErrDataIntegrityMsg("invalid cluster candidate count file: %v", err)
		}
	}
	return groups, isScalar, nil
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
