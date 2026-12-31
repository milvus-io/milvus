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

//go:build test && dynamic

package cmek

import (
	"context"
	"crypto/sha256"
	"maps"
	"path"
	"slices"
	"strconv"

	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/tests/integration/cmek/inspector"
)

type parquetKeySample struct {
	object inspector.ColumnGroupObjectV3
	raw    []byte
	edek   string
	column string
}

func (s *RawDataSuite) InspectRawDataV3(ctx context.Context, segments []*datapb.SegmentInfo, collectionID int64, baselineColumn string) (map[int64]inspector.ManifestLocatorV3, *parquetKeySample) {
	expected := make(map[int64]inspector.ManifestLocatorV3, len(segments))
	references, err := inspector.LocateManifestsV3(segments, collectionID)
	s.Require().NoError(err)
	var sample *parquetKeySample
	for _, reference := range references {
		manifest, err := s.Cluster.ChunkManager.Read(ctx, reference.Locator.ObjectPath())
		s.Require().NoError(err, "segment=%d manifest=%s", reference.SegmentID, reference.Locator.ObjectPath())
		objects, err := inspector.ParseParquetObjectsV3(manifest, reference.Locator.BasePath)
		s.Require().NoError(err, "segment=%d", reference.SegmentID)
		for _, object := range objects {
			raw, err := s.Cluster.ChunkManager.Read(ctx, object.Path)
			s.Require().NoError(err, "segment=%d object=%s", reference.SegmentID, object.Path)
			edek, err := inspector.InspectEncryptedParquet(raw, s.EZID, collectionID)
			s.Require().NoError(err, "segment=%d columns=%v object=%s", reference.SegmentID, object.Columns, object.Path)
			s.T().Logf("stage=encrypted-object segment=%d columns=%v object=%s bytes=%d sha256=%x", reference.SegmentID, object.Columns, object.Path, len(raw), sha256.Sum256(raw))
			if sample == nil && baselineColumn != "" && slices.Contains(object.Columns, baselineColumn) {
				sample = &parquetKeySample{object: object, raw: raw, edek: edek, column: baselineColumn}
			}
		}
		expected[reference.SegmentID] = reference.Locator
		s.T().Logf("stage=manifest segment=%d rows=%d locator=%+v objects=%d", reference.SegmentID, reference.Rows, reference.Locator, len(objects))
	}
	return expected, sample
}

type v3LoadedIdentity struct {
	NodeID int64
}

type v3ServingIdentity struct {
	NodeID                 int64
	MinimumManifestVersion int64
}

type v3ReadSnapshot struct {
	Loaded        map[int64][]v3LoadedIdentity
	Serving       map[int64][]v3ServingIdentity
	Growing       bool
	Unserviceable bool
}

func (snapshot v3ReadSnapshot) matches(expected, current map[int64]inspector.ManifestLocatorV3) bool {
	if snapshot.Growing || snapshot.Unserviceable || len(expected) == 0 || !maps.Equal(expected, current) || len(snapshot.Loaded) != len(expected) || len(snapshot.Serving) != len(expected) {
		return false
	}
	for segmentID, manifest := range expected {
		loaded, serving := snapshot.Loaded[segmentID], snapshot.Serving[segmentID]
		if len(loaded) != 1 || len(serving) != 1 || loaded[0].NodeID <= 0 ||
			serving[0].MinimumManifestVersion != manifest.Version || loaded[0].NodeID != serving[0].NodeID {
			return false
		}
	}
	return true
}

func (s *RawDataSuite) currentParquetSegments(ctx context.Context, collectionID int64) []*datapb.SegmentInfo {
	// A single linearizable prefix read observes the persisted DataCoord set;
	// unlike the legacy MetaWatcher helper, this honors the reading deadline.
	prefix := path.Join(s.Cluster.RootPath(), "meta/datacoord-meta/s", strconv.FormatInt(collectionID, 10)) + "/"
	response, err := s.Cluster.EtcdCli.Get(ctx, prefix, clientv3.WithPrefix())
	s.Require().NoError(err)
	var segments []*datapb.SegmentInfo
	for _, kv := range response.Kvs {
		segment := new(datapb.SegmentInfo)
		s.Require().NoError(proto.Unmarshal(kv.Value, segment))
		s.Require().Equal(collectionID, segment.GetCollectionID())
		if (segment.GetState() == commonpb.SegmentState_Sealed || segment.GetState() == commonpb.SegmentState_Flushed) &&
			segment.GetNumOfRows() > 0 && !segment.GetCompacted() && !segment.GetIsInvisible() {
			segments = append(segments, segment)
		}
	}
	return segments
}

func (s *RawDataSuite) manifestIdentity(segments []*datapb.SegmentInfo) map[int64]inspector.ManifestLocatorV3 {
	identity := make(map[int64]inspector.ManifestLocatorV3, len(segments))
	for _, segment := range segments {
		locator, err := inspector.ParseManifestLocatorV3(segment.GetManifestPath())
		s.Require().NoError(err)
		identity[segment.GetID()] = locator
	}
	return identity
}
