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

package pkindex

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestSSTKey(t *testing.T) {
	base := SSTBasePath("files", 100, 101, "by-dev-rootcoord-dml_0_100v0")
	assert.Equal(t, "files/pk_index/100/101/by-dev-rootcoord-dml_0_100v0/sst", base)
	key := SSTKey(base, 42)
	assert.Equal(t, base+"/42.sst", key)

	id, ok := ParseSSTKey(base, key)
	assert.True(t, ok)
	assert.Equal(t, int64(42), id)

	for _, bad := range []string{base + "/42.pb", base + "/x.sst", base + "/a/42.sst", "other/42.sst"} {
		_, ok := ParseSSTKey(base, bad)
		assert.False(t, ok, bad)
	}
}

func TestManifestBodyKey(t *testing.T) {
	dir := ManifestDir("files", 100, 101, "by-dev-rootcoord-dml_0_100v0")
	assert.Equal(t, "files/pk_index/100/101/by-dev-rootcoord-dml_0_100v0/manifest", dir)
	key := ManifestBodyKey(dir, 7, "uuid")
	assert.Equal(t, dir+"/7-uuid.pb", key)

	v, ok := ParseManifestBodyKey(dir, key)
	assert.True(t, ok)
	assert.Equal(t, int64(7), v)

	for _, bad := range []string{dir + "/7.pb", dir + "/7-.pb", dir + "/x-uuid.pb", dir + "/a/7-uuid.pb", dir + "/7-uuid.sst"} {
		_, ok := ParseManifestBodyKey(dir, bad)
		assert.False(t, ok, bad)
	}
}

func TestObjectKeysWithIndexID(t *testing.T) {
	base := SSTBasePath("files", 449, 451, "dml_0_449v0")
	assert.Equal(t, "files/pk_index/449/451/dml_0_449v0/sst", base)
	assert.Equal(t, "files/pk_index/449/451/dml_0_449v0/manifest", ManifestDir("files", 449, 451, "dml_0_449v0"))
	assert.Equal(t, "files/pk_index/449", CollectionDir("files", 449))
	assert.Equal(t, "files/pk_index/449/451", IndexDir("files", 449, 451))

	for _, key := range []string{"files/pk_index/449/451/", "files/pk_index/449/451"} {
		coll, idx, ok := ParseIndexDir("files", key)
		assert.True(t, ok, key)
		assert.Equal(t, int64(449), coll)
		assert.Equal(t, int64(451), idx)
	}
	for _, bad := range []string{
		"files/pk_index/449/", "files/pk_index/449/451/v0/", "files/pk_index/x/451/",
		"files/pk_index/449/x/", "other/pk_index/449/451/", "files/pk_index//451/",
	} {
		_, _, ok := ParseIndexDir("files", bad)
		assert.False(t, ok, bad)
	}
}

func TestStagingPathBuildersAndIsolation(t *testing.T) {
	roots := []struct {
		name     string
		rootPath string
		wantRoot string
	}{
		{name: "s3", rootPath: "files", wantRoot: "files/pk_index/_staging"},
		{name: "s3_trailing_slash", rootPath: "files/", wantRoot: "files/pk_index/_staging"},
		{name: "local", rootPath: "/var/lib/milvus/data", wantRoot: "/var/lib/milvus/data/pk_index/_staging"},
		{name: "local_trailing_slash", rootPath: "/var/lib/milvus/data/", wantRoot: "/var/lib/milvus/data/pk_index/_staging"},
		{name: "empty_root", rootPath: "", wantRoot: "pk_index/_staging"},
	}

	const (
		collID   int64 = 449
		jobID    int64 = 9001
		segID    int64 = 777
		runID    int64 = 3
		vchannel       = "by-dev-rootcoord-dml_0_449v0"
	)

	for _, tc := range roots {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.wantRoot, StagingRootDir(tc.rootPath))
			assert.Equal(t, tc.wantRoot+"/449/9001", StagingJobDir(tc.rootPath, collID, jobID))

			backfillBase := StagingSSTBasePath(tc.rootPath, collID, jobID, vchannel, StagingModeBackfill)
			assert.Equal(t, tc.wantRoot+"/449/9001/"+vchannel+"/backfill", backfillBase)
			backfillSST := SSTKey(backfillBase, 12)
			assert.Equal(t, backfillBase+"/12.sst", backfillSST)
			sstID, ok := ParseSSTKey(backfillBase, backfillSST)
			assert.True(t, ok)
			assert.Equal(t, int64(12), sstID)

			dedupBase := StagingSSTBasePath(tc.rootPath, collID, jobID, vchannel, StagingModeDedup)
			assert.Equal(t, tc.wantRoot+"/449/9001/"+vchannel+"/dedup", dedupBase)
			dedupSST := SSTKey(dedupBase, 34)

			assert.Equal(t, tc.wantRoot+"/449/9001/rowid_drop", StagingRowIDDropDir(tc.rootPath, collID, jobID))
			dropKey := StagingRowIDDropKey(tc.rootPath, collID, jobID, segID, runID)
			assert.Equal(t, tc.wantRoot+"/449/9001/rowid_drop/777-3.binlog", dropKey)

			for _, key := range []string{backfillSST, dedupSST, dropKey} {
				gotColl, gotJob, ok := ParseStagingObject(tc.rootPath, key)
				assert.True(t, ok, key)
				assert.Equal(t, collID, gotColl)
				assert.Equal(t, jobID, gotJob)

				// Prove isolation from whole-index GC (index_gc.go):
				// ParseIndexDir must reject any _staging/ directory or object key.
				_, _, idxOK := ParseIndexDir(tc.rootPath, key)
				assert.False(t, idxOK, "ParseIndexDir must reject staging key: %s", key)
			}
			_, _, idxOK := ParseIndexDir(tc.rootPath, tc.wantRoot+"/449")
			assert.False(t, idxOK, "ParseIndexDir must reject _staging/<collectionID>")
			_, _, idxOK = ParseIndexDir(tc.rootPath, tc.wantRoot+"/449/")
			assert.False(t, idxOK, "ParseIndexDir must reject _staging/<collectionID>/")
		})
	}

	// Negative ParseStagingObject cases (root confinement & malformed keys).
	for _, bad := range []string{
		"other/pk_index/_staging/449/9001/v0/backfill/1.sst",
		"files/pk_index/449/101/v0/sst/1.sst",
		"files/pk_index/_staging/449/9001",
		"files/pk_index/_staging/449/9001/",
		"files/pk_index/_staging/0/9001/v0/backfill/1.sst",
		"files/pk_index/_staging/-1/9001/v0/backfill/1.sst",
		"files/pk_index/_staging/449/0/v0/backfill/1.sst",
		"files/pk_index/_staging/449/-5/v0/backfill/1.sst",
		"files/pk_index/_staging/+449/9001/v0/backfill/1.sst",
		"files/pk_index/_staging/0449/9001/v0/backfill/1.sst",
		"files/pk_index/_staging/bad/9001/v0/backfill/1.sst",
		"files/pk_index/_staging/449/bad/v0/backfill/1.sst",
		"files/pk_index/_staging/orphan.tmp",
	} {
		_, _, ok := ParseStagingObject("files", bad)
		assert.False(t, ok, bad)
	}
}
