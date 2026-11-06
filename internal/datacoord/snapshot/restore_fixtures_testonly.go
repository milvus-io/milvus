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

package snapshot

import (
	"testing"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metastore"
	kvdatacoord "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
)

func NewReplicaSnapshotTestMeta(t *testing.T) *SnapshotMeta {
	m := CreateTestSnapshotMetaLoaded(t)
	t.Cleanup(m.LoaderCancel)
	m.catalog = kvdatacoord.NewCatalog(meta.NewMetaMemoryKV(), "", "")
	m.ensurePinMaps()
	return m
}

func ReplicaSnapshotTestData() *snapshotstorage.SnapshotData {
	return &snapshotstorage.SnapshotData{
		SnapshotInfo: &datapb.SnapshotInfo{Id: 9001, CollectionId: 100, Name: "snapshot"},
		Collection:   &datapb.CollectionDescription{Schema: &schemapb.CollectionSchema{Name: "source"}},
	}
}

var (
	EnsureRestorePinByIDForTest = (*SnapshotMeta).ensureRestorePinByID
	SnapshotCatalogForTest      = func(m *SnapshotMeta) metastore.DataCoordCatalog { return m.catalog }
)
