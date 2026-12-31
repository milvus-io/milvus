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

package pklookup

import (
	"context"
	"crypto/sha256"
	"fmt"
	"maps"
	"path"
	"strconv"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/compaction"
	catalog "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/bloomfilter"
	"github.com/milvus-io/milvus/internal/util/pklookupfixture"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/storagev2"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/tests/integration/pklookup/observation"
)

type statsSnapshot struct {
	entry packed.ManifestStat
	files map[string][32]byte
}

type indexSnapshot struct {
	entry packed.ManifestIndexInfo
	files map[string][32]byte
}

// The old physical rows and their Bloom filter survive logical deletes.
// Compare immutable data separately from the changing manifest revision.
type physicalData struct {
	summaries   observation.Summaries
	stats       map[string]statsSnapshot
	indexes     map[int64]indexSnapshot
	groups      []packed.ColumnGroupEntry
	statsPath   string
	statsDigest [32]byte
	dataDigests map[string][32]byte
}

type mutationSnapshot struct {
	original, replacement physicalData
	deletes               map[int64][]string
}

// Only the released index may be added. In particular, an existing peer
// must retain its version, file names and bytes even for equal-size indexes.
func (s *dispatchSuite) verifyPublication(before, after physicalData, published int64) {
	s.Require().NotContains(before.indexes, published)
	s.Require().Contains(after.indexes, published)
	s.Require().NoError(observation.CheckSummaryPublication(before.summaries, after.summaries, published))
	before.summaries, after.summaries = nil, nil
	after.indexes = maps.Clone(after.indexes)
	delete(after.indexes, published)
	s.Require().Equal(before, after, "publishing index %d changed existing objects", published)
}

func (s *dispatchSuite) verifyStatsPublication(before, after physicalData, table pipelineTable, field int64) {
	key := fmt.Sprintf("text_index.%d", field)
	if field == table.attrs {
		key = fmt.Sprintf("json_stats.%d", field)
	} else {
		s.Require().Equal(table.body, field)
	}
	s.Require().NotContains(before.stats, key)
	s.Require().Contains(after.stats, key)
	after.stats = maps.Clone(after.stats)
	delete(after.stats, key)
	s.Require().Equal(before, after, "publishing %s changed a peer", key)
}

func manifestVersion(seg *datapb.SegmentInfo) int64 {
	m, _ := storagev2.ParseManifestPath(seg.GetManifestPath())
	return m.ManifestVersion
}

func (s *dispatchSuite) objectSize(ctx context.Context, key string) int64 {
	s.T().Helper()
	size, err := s.Cluster.ChunkManager.Size(ctx, key)
	s.Require().NoError(err, key)
	s.Require().Positive(size, key)
	return size
}

func (s *dispatchSuite) verifyManifest(ctx context.Context, seg *datapb.SegmentInfo) {
	m, err := storagev2.ParseManifestPath(seg.GetManifestPath())
	s.Require().NoError(err)
	s.Require().Positive(m.ManifestVersion)
	s.Require().Equal(storage.SegmentManifestBasePath(s.Cluster.RootPath(), seg.GetCollectionID(), seg.GetPartitionID(), seg.GetID()), m.BasePath)
	actual := s.objectSize(ctx, storagev2.ManifestObjectPath(m.BasePath, m.ManifestVersion))
	if m.Size != 0 {
		s.Require().Equal(m.Size, actual)
	}
}

func (s *dispatchSuite) verifyL1(ctx context.Context, r *readCase, pk int64, seg *datapb.SegmentInfo, ids []int64, hit *pklookupfixture.Receipt, userIDs ...int64) physicalData {
	s.Require().False(seg.GetIsSorted())
	var expected []int64
	for _, id := range append([]int64{-pk}, userIDs...) {
		if id != 0 && (hit == nil || hit.IndexID != id) {
			expected = append(expected, id)
		}
	}
	return s.verifyPhysicalL1(ctx, r, pk, seg, ids, hit, expected)
}

// A sorted replacement can serve the PK directly without a system artifact.
// Check the same physical data, stats and index inventory for both layouts.
func (s *dispatchSuite) verifyPhysicalL1(ctx context.Context, r *readCase, pk int64, seg *datapb.SegmentInfo, ids []int64, hit *pklookupfixture.Receipt, expected []int64) physicalData {
	s.Require().NotNil(seg)
	if r.flatID != 0 {
		s.Require().NoError(observation.CheckFlatSummary(summary(seg, r.flatID), r.flatField, r.flatID, int64(len(ids))))
	}
	s.Require().Equal(commonpb.SegmentState_Flushed, seg.GetState())
	s.Require().Equal(datapb.SegmentLevel_L1, seg.GetLevel())
	s.Require().Equal(storage.StorageV3, seg.GetStorageVersion())
	s.Require().EqualValues(len(ids), seg.GetNumOfRows())
	s.verifyManifest(ctx, seg)
	cfg := compaction.CreateStorageConfig()
	cfg.RootPath = s.Cluster.RootPath()
	manifest := seg.GetManifestPath()
	groups, err := packed.ReadManifestColumnGroups(manifest, cfg)
	s.Require().NoError(err)
	s.Require().NotEmpty(groups)
	dataDigests := map[string][32]byte{}
	var columns []string
	for _, g := range groups {
		columns = append(columns, g.Columns...)
		var ranges observation.RowRanges
		for _, file := range g.Files {
			s.Require().NoError(ranges.Append(file.StartIndex, file.EndIndex), file.Path)
			// These fixtures contain at most 4096 rows. Read the small objects
			// to catch in-place rewrites that preserve their path and size.
			data, err := s.Cluster.ChunkManager.Read(ctx, file.Path)
			s.Require().NoError(err, file.Path)
			s.Require().NotEmpty(data, file.Path)
			dataDigests[file.Path] = sha256.Sum256(data)
		}
		s.Require().EqualValues(seg.GetNumOfRows(), ranges, "group %+v", g)
	}
	s.Require().Contains(columns, strconv.FormatInt(pk, 10))
	stats, err := packed.GetManifestStats(manifest, cfg)
	s.Require().NoError(err)
	paths := stats[fmt.Sprintf("bloom_filter.%d", pk)].Paths
	s.Require().Len(paths, 1)
	blob, err := s.Cluster.ChunkManager.Read(ctx, paths[0])
	s.Require().NoError(err)
	decoded, err := storage.DeserializeStats([]*storage.Blob{{Value: blob}})
	s.Require().NoError(err)
	s.Require().Len(decoded, 1)
	stat := decoded[0]
	s.Require().Equal(pk, stat.FieldID)
	s.Require().EqualValues(r.pk, stat.PkType)
	s.Require().NotNil(stat.MinPk)
	s.Require().NotNil(stat.MaxPk)
	s.Require().Equal(r.key(ids[0]), stat.MinPk.GetValue())
	s.Require().Equal(r.key(ids[len(ids)-1]), stat.MaxPk.GetValue())
	s.Require().NotNil(stat.BF)
	s.Require().NotEqual(bloomfilter.AlwaysTrueBF, stat.BF.Type())
	for _, id := range ids {
		if r.pk == schemapb.DataType_Int64 {
			buf := make([]byte, 8)
			common.Endian.PutUint64(buf, uint64(id))
			s.Require().True(stat.BF.Test(buf), "missing pk %d", id)
		} else {
			s.Require().True(stat.BF.TestString(strconv.FormatInt(id, 10)), "missing pk %d", id)
		}
	}
	s.T().Logf("L1 segment=%d rows=%d manifest=%s groups=%d stats=%s min=%v max=%v bloom=%s", seg.GetID(), seg.GetNumOfRows(), manifest, len(groups), paths[0], stat.MinPk.GetValue(), stat.MaxPk.GetValue(), stat.BF.Type())
	entries, err := packed.GetManifestIndexInfos(manifest, cfg)
	s.Require().NoError(err)
	s.Require().NoError(observation.CheckIndexes(seg, entries, pk, expected))
	if hit != nil {
		s.verifyLookup(ctx, seg, pk, hit.IndexID, entries, hit)
	}
	indexes := make(map[int64]indexSnapshot, len(entries))
	for _, entry := range entries {
		if entry.FieldID == pk {
			s.Require().Equal(common.PKIndexTypeSTLSort, entry.IndexType)
		}
		indexes[entry.IndexID] = s.verifyLookup(ctx, seg, entry.FieldID, entry.IndexID, entries, nil)
	}
	refs := make(map[string]statsSnapshot)
	for key, entry := range stats {
		files := make(map[string][32]byte)
		for _, file := range entry.Paths {
			s.Require().NotContains(files, file)
			data, err := s.Cluster.ChunkManager.Read(ctx, file)
			s.Require().NoError(err, file)
			s.Require().EqualValues(s.objectSize(ctx, file), len(data), file)
			files[file] = sha256.Sum256(data)
		}
		refs[key] = statsSnapshot{entry: entry, files: files}
	}
	return physicalData{summaries: observation.CaptureSummaries(seg), indexes: indexes, stats: refs, groups: groups, statsPath: paths[0], statsDigest: sha256.Sum256(blob), dataDigests: dataDigests}
}

func (s *dispatchSuite) verifyTaskIdentity(task *indexpb.SegmentIndex, seg *datapb.SegmentInfo, hit pklookupfixture.Receipt) {
	s.T().Helper()
	s.Require().Equal(common.PKIndexTypeSTLSort, task.GetIndexType())
	s.Require().Equal(hit.CollectionID, task.GetCollectionID())
	s.Require().Equal(seg.GetPartitionID(), task.GetPartitionID())
	s.Require().Equal(hit.SegmentID, task.GetSegmentID())
	s.Require().Equal(hit.IndexID, task.GetIndexID())
	s.Require().Equal(hit.BuildID, task.GetBuildID())
	s.Require().Equal(seg.GetNumOfRows(), task.GetNumRows())
}

func (s *dispatchSuite) verifyLookup(ctx context.Context, seg *datapb.SegmentInfo, pk, indexID int64, entries []packed.ManifestIndexInfo, hit *pklookupfixture.Receipt) indexSnapshot {
	root := s.Cluster.RootPath()
	var matches []packed.ManifestIndexInfo
	for _, entry := range entries {
		if entry.IndexID == indexID {
			matches = append(matches, entry)
		}
	}
	idx := summary(seg, indexID)
	build := idx.GetBuildId()
	if hit != nil {
		build = hit.BuildID
	}
	key := path.Join(root, "meta", catalog.BuildSegmentIndexKey(seg.GetCollectionID(), seg.GetPartitionID(), seg.GetID(), build))
	result, err := s.Cluster.EtcdCli.Get(ctx, key)
	s.Require().NoError(err)
	if hit != nil {
		s.Require().Nil(idx)
		s.Require().Equal(hit.IndexID, indexID)
		s.Require().Empty(matches)
		s.Require().Len(result.Kvs, 1, key)
		var task indexpb.SegmentIndex
		s.Require().NoError(proto.Unmarshal(result.Kvs[0].Value, &task))
		s.verifyTaskIdentity(&task, seg, *hit)
		s.Require().Equal(commonpb.IndexState_InProgress, task.GetState())
		s.Require().Equal(hit.WorkerID, task.GetNodeID())
		s.Require().Equal(hit.IndexVersion, task.GetIndexVersion())
		s.Require().Empty(task.GetIndexFileKeys())
		s.T().Logf("held task=%s state=%s version=%d", key, task.GetState(), task.GetIndexVersion())
		return indexSnapshot{}
	}
	s.Require().Empty(result.Kvs, key)
	s.Require().True(idx.GetHasArtifact())
	s.Require().Positive(build)
	s.Require().Equal(pk, idx.GetFieldId())
	s.Require().Equal(seg.GetNumOfRows(), idx.GetNumRows())
	s.Require().NotEmpty(idx.GetIndexType())
	s.Require().Len(matches, 1)
	entry := matches[0]
	s.Require().Equal(pk, entry.FieldID)
	s.Require().Equal(build, entry.BuildID)
	s.Require().Equal(idx.GetIndexVersion(), entry.IndexVersion)
	s.Require().Equal(idx.GetIndexType(), entry.IndexType)
	s.Require().Equal(idx.GetNumRows(), entry.NumRows)
	s.EqualValues(idx.GetSerializedSize(), entry.SerializedSize)
	files, ok := packed.ManifestIndexFilePathInfoForSegment(root, seg.GetManifestPath(), seg.GetCollectionID(), seg.GetPartitionID(), seg.GetID(), entry)
	s.Require().True(ok)
	seen := s.verifyIndexFiles(ctx, files.GetIndexFilePaths(), uint64(entry.SerializedSize))
	s.T().Logf("published segment=%d index=%d build=%d version=%d files=%d serialized=%d", seg.GetID(), entry.IndexID, build, entry.IndexVersion, len(seen), entry.SerializedSize)
	return indexSnapshot{entry: entry, files: seen}
}

func (s *dispatchSuite) verifyIndexFiles(ctx context.Context, paths []string, expectedSize uint64) map[string][32]byte {
	s.T().Helper()
	s.Require().NotEmpty(paths)
	seen := map[string][32]byte{}
	var size int64
	for _, key := range paths {
		s.Require().NotContains(seen, key)
		fileSize := s.objectSize(ctx, key)
		data, err := s.Cluster.ChunkManager.Read(ctx, key)
		s.Require().NoError(err, key)
		s.Require().EqualValues(fileSize, len(data), key)
		seen[key] = sha256.Sum256(data)
		size += fileSize
	}
	s.Require().EqualValues(expectedSize, size, "serialized size mismatch for %v", paths)
	return seen
}

func (s *dispatchSuite) verifyMutationStorage(ctx context.Context, name string, r *readCase, pk int64, old, next *datapb.SegmentInfo, want map[any]uint64) mutationSnapshot {
	live, deletes := s.checkDeltas(ctx, name, r, old.GetCollectionID(), want)
	snap := mutationSnapshot{deletes: deletes}
	for _, seg := range []*datapb.SegmentInfo{old, next} {
		now := live[seg.GetID()]
		s.Require().Equal(seg.GetManifestPath(), now.GetManifestPath())
		s.Require().True(proto.Equal(summary(seg, -pk), summary(now, -pk)))
	}
	snap.original = s.verifyL1(ctx, r, pk, live[old.GetID()], []int64{10, 20, 30}, nil)
	snap.replacement = s.verifyL1(ctx, r, pk, live[next.GetID()], []int64{10}, nil)
	return snap
}

func (s *dispatchSuite) checkDeltas(ctx context.Context, name string, r *readCase, collectionID int64, want map[any]uint64) (map[int64]*datapb.SegmentInfo, map[int64][]string) {
	segs, err := s.Cluster.ShowSegmentsWithDB("", name)
	s.Require().NoError(err)
	deletes := map[int64][]string{}
	live := map[int64]*datapb.SegmentInfo{}
	got := map[any]uint64{}
	for _, seg := range segs {
		if seg.GetState() != commonpb.SegmentState_Flushed {
			continue
		}
		s.Require().Equal(collectionID, seg.GetCollectionID())
		if seg.GetLevel() != datapb.SegmentLevel_L0 {
			live[seg.GetID()] = seg
			continue
		}
		cfg := compaction.CreateStorageConfig()
		cfg.RootPath = s.Cluster.RootPath()
		logs := seg.GetDeltalogs()
		if seg.GetManifestPath() != "" {
			s.verifyManifest(ctx, seg)
			logs, err = packed.GetDeltaLogsFromManifestWithExtfs(seg.GetManifestPath(), cfg, packed.ExternalSpecContext{})
			s.Require().NoError(err)
		}
		var rows int64
		for _, field := range logs {
			for _, log := range field.GetBinlogs() {
				if log.GetLogPath() == "" {
					log.LogPath = metautil.BuildDeltaLogPath(cfg.RootPath, seg.GetCollectionID(), seg.GetPartitionID(), seg.GetID(), log.GetLogID())
				}
				s.objectSize(ctx, log.GetLogPath())
				deletes[seg.GetID()] = append(deletes[seg.GetID()], log.GetLogPath())
				rows += log.GetEntriesNum()
			}
		}
		data, err := compaction.ComposeDeleteDataFromDeltalogs(ctx, r.pk, &datapb.CompactionSegmentBinlogs{SegmentID: seg.GetID(), Manifest: seg.GetManifestPath(), Deltalogs: logs}, storage.WithStorageConfig(cfg), storage.WithDownloader(s.Cluster.ChunkManager.MultiRead))
		s.Require().NoError(err)
		s.Require().Positive(rows)
		s.Require().EqualValues(rows, len(data.Pks))
		s.Require().Len(data.Tss, len(data.Pks))
		for i, key := range data.Pks {
			s.Require().NotContains(got, key.GetValue())
			got[key.GetValue()] = data.Tss[i]
		}
		s.T().Logf("L0 segment=%d manifest=%s delta entries=%d files=%v", seg.GetID(), seg.GetManifestPath(), rows, deletes[seg.GetID()])
	}
	s.T().Logf("delete timestamps actual=%v mutation=%v", got, want)
	s.Equal(want, got)
	s.Require().Len(live, 2)
	return live, deletes
}

// Force both storage transactions to start from the same physical revision.
// Use an isolated prefix: DataCoord serializes its own per-segment commits,
// and writing directly to a live segment would bypass its catalog protocol.
func (s *pipelineSuite) TestConcurrentPKManifestWriters() {
	ctx := s.T().Context()
	cfg := compaction.CreateStorageConfig()
	cfg.RootPath = s.Cluster.RootPath()
	base := path.Join(cfg.RootPath, "pk-writers", s.T().Name())
	cm := s.Cluster.ChunkManager
	defer func() { s.NoError(cm.RemoveWithPrefix(ctx, base+"/")) }()
	seedPath := path.Join(base, "_stats", "bloom_filter.100", "1")
	s.Require().NoError(cm.Write(ctx, seedPath, []byte("seed")))
	seed, err := packed.CommitManifestUpdates(packed.MarshalManifestPath(base, packed.ManifestEarliest), cfg, &packed.ManifestUpdates{
		Stats: []packed.StatEntry{{Key: "bloom_filter.100", Files: []string{seedPath}}},
	})
	s.Require().NoError(err)
	index := func(id, build int64, kind string) packed.ManifestIndexInfo {
		prefix := path.Join(base, "_index", strconv.FormatInt(build, 10), "1")
		relative, err := packed.ManifestIndexRelativePath(base, prefix)
		s.Require().NoError(err)
		s.Require().NoError(cm.Write(ctx, path.Join(prefix, "0"), []byte(kind)))
		return packed.ManifestIndexInfo{
			ColumnName: "100", FieldID: 100, IndexName: kind, IndexType: kind, IndexID: id, BuildID: build,
			Path: relative, IndexVersion: 1, IndexFileKeys: []string{"0"}, NumRows: 1, SerializedSize: int64(len(kind)),
			IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED,
		}
	}
	pk, user := index(-100, 500, common.PKIndexTypeSTLSort), index(10, 501, "INVERTED")
	type result struct {
		manifest string
		writer   int64
		err      error
	}
	start := make(chan struct{})
	done := make(chan result, 2)
	for _, entry := range []packed.ManifestIndexInfo{pk, user} {
		go func(entry packed.ManifestIndexInfo) {
			<-start
			m, err := packed.CommitManifestUpdates(seed, cfg, &packed.ManifestUpdates{Indexes: []packed.ManifestIndexInfo{entry}})
			done <- result{m, entry.IndexID, err}
		}(entry)
	}
	close(start)
	first, second := <-done, <-done
	branches := make(map[int64]string)
	var versions []int64
	for _, r := range []result{first, second} {
		s.Require().NoError(r.err)
		root, version, err := packed.UnmarshalManifestPath(r.manifest)
		s.Require().NoError(err)
		s.Require().Equal(base, root)
		versions = append(versions, version)
		branches[r.writer] = r.manifest
	}
	s.Require().ElementsMatch([]int64{2, 3}, versions)

	// OVERWRITE applies changes to the exact revision read by each writer.
	// Model a catalog that accepted the user index first. Retry the same PK
	// build against that pointer, regardless of which version is numerically higher.
	final, err := packed.CommitManifestUpdates(branches[user.IndexID], cfg, &packed.ManifestUpdates{Indexes: []packed.ManifestIndexInfo{pk}})
	s.Require().NoError(err)
	verify := func(manifest string, want ...packed.ManifestIndexInfo) {
		s.T().Helper()
		indexes, err := packed.GetManifestIndexInfos(manifest, cfg)
		s.Require().NoError(err)
		s.Require().Len(indexes, len(want))
		byID := make(map[int64]packed.ManifestIndexInfo)
		for _, actual := range indexes {
			byID[actual.IndexID] = actual
		}
		for _, expected := range want {
			actual, ok := byID[expected.IndexID]
			s.Require().True(ok, "missing index %d in %s", expected.IndexID, manifest)
			s.Require().Equal(expected.BuildID, actual.BuildID)
			s.Require().Equal(expected.IndexType, actual.IndexType)
			s.Require().Equal(expected.IndexFileKeys, actual.IndexFileKeys)
			data, err := cm.Read(ctx, path.Join(actual.Path, actual.IndexFileKeys[0]))
			s.Require().NoError(err)
			s.Require().Equal([]byte(expected.IndexType), data)
		}
		stats, err := packed.GetManifestStats(manifest, cfg)
		s.Require().NoError(err)
		s.Require().Equal([]string{seedPath}, stats["bloom_filter.100"].Paths)
		data, err := cm.Read(ctx, stats["bloom_filter.100"].Paths[0])
		s.Require().NoError(err)
		s.Require().Equal([]byte("seed"), data)
	}
	verify(seed)
	verify(branches[pk.IndexID], pk)
	verify(branches[user.IndexID], user)
	verify(final, pk, user)
}
