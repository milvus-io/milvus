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

package stats

import (
	"context"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/session"
	globalTask "github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/metastore"
	catalogmocks "github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/lock"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Manifest bases on local storage are complete filesystem paths; cleanup
// deletes the reported files below <base>/_stats/... directly, without
// joining any root.
func TestCleanupRejectedStatsResultFiles_LocalUsesCompletePaths(t *testing.T) {
	root := t.TempDir()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	basePath := filepath.Join(root, "insert_log/1/2/3")
	statsFile := filepath.Join(basePath, "_stats/text_index.100/1178/2/index")
	require.NoError(t, cm.Write(context.Background(), statsFile, []byte("stale")))

	task := &StatsTask{
		StatsTask: &indexpb.StatsTask{CollectionID: 1, PartitionID: 2, SegmentID: 3},
		Meta:      &meta.Meta{ChunkManager: cm},
	}
	task.cleanupRejectedStatsResultFiles(context.Background(), &workerpb.StatsResult{
		CollectionID: 1,
		PartitionID:  2,
		SegmentID:    3,
		BaseManifest: packed.MarshalManifestPath(basePath, 1),
		TextStatsLogs: map[int64]*datapb.TextIndexStats{
			100: {Files: []string{statsFile}},
		},
	})

	_, err := os.Stat(statsFile)
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestCleanupRejectedStatsResultFiles_LocalCompleteTextAndRelativeJSON(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	basePath := filepath.Join(root, "insert_log/1/2/3")
	textFile := filepath.Join(basePath, "_stats/text_index.100/tokenizer.json")
	jsonFile := filepath.Join(basePath, "_stats/json_stats.101/shared_key_index/.managed.json_0")
	untouchedFile := filepath.Join(basePath, "_stats/json_stats.101/shared_key_index/keep")
	for _, file := range []string{textFile, jsonFile, untouchedFile} {
		require.NoError(t, cm.Write(ctx, file, []byte("stats")))
	}

	task := &StatsTask{
		StatsTask: &indexpb.StatsTask{CollectionID: 1, PartitionID: 2, SegmentID: 3},
		Meta:      &meta.Meta{ChunkManager: cm},
	}
	task.cleanupRejectedStatsResultFiles(ctx, &workerpb.StatsResult{
		CollectionID: 1,
		PartitionID:  2,
		SegmentID:    3,
		BaseManifest: packed.MarshalManifestPath(basePath, 1),
		TextStatsLogs: map[int64]*datapb.TextIndexStats{
			100: {Files: []string{textFile}},
		},
		JsonKeyStatsLogs: map[int64]*datapb.JsonKeyStats{
			101: {Files: []string{"shared_key_index/.managed.json_0"}},
		},
	})

	require.NoFileExists(t, textFile)
	require.NoFileExists(t, jsonFile)
	content, err := cm.Read(ctx, untouchedFile)
	require.NoError(t, err)
	require.Equal(t, []byte("stats"), content)
}

func TestCleanupRejectedStatsResultFiles_LocalRejectsRelativeTextFiles(t *testing.T) {
	for _, relativeFile := range []string{"index", "./index", "task/index"} {
		t.Run(relativeFile, func(t *testing.T) {
			ctx := context.Background()
			root := t.TempDir()
			cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
			basePath := filepath.Join(root, "insert_log/1/2/3")
			statsDir := filepath.Join(basePath, "_stats/text_index.100")
			completeFile := filepath.Join(statsDir, "complete")
			guessedFile := filepath.Join(statsDir, relativeFile)
			require.NoError(t, cm.Write(ctx, completeFile, []byte("keep-complete")))
			require.NoError(t, cm.Write(ctx, guessedFile, []byte("keep-relative")))

			task := &StatsTask{
				StatsTask: &indexpb.StatsTask{CollectionID: 1, PartitionID: 2, SegmentID: 3},
				Meta:      &meta.Meta{ChunkManager: cm},
			}
			task.cleanupRejectedStatsResultFiles(ctx, &workerpb.StatsResult{
				CollectionID: 1,
				PartitionID:  2,
				SegmentID:    3,
				BaseManifest: packed.MarshalManifestPath(basePath, 1),
				TextStatsLogs: map[int64]*datapb.TextIndexStats{
					100: {Files: []string{completeFile, relativeFile}},
				},
			})

			// Reject the whole result, including its otherwise valid entry; no
			// relative entry may be guessed into a complete deletion path.
			content, err := cm.Read(ctx, completeFile)
			require.NoError(t, err)
			require.Equal(t, []byte("keep-complete"), content)
			content, err = cm.Read(ctx, guessedFile)
			require.NoError(t, err)
			require.Equal(t, []byte("keep-relative"), content)
		})
	}
}

// A relative manifest base on local storage is a pre-3.0.2 manifest that
// DataCoord has not rewritten; cleanup must neither resolve it against the
// process CWD nor guess a root.
func TestCleanupRejectedStatsResultFiles_LocalRefusesRelativeManifestBase(t *testing.T) {
	root := t.TempDir()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	inRoot := filepath.Join(root, "insert_log/1/2/3/_stats/text_index.100/index")
	require.NoError(t, cm.Write(context.Background(), inRoot, []byte("keep")))

	task := &StatsTask{
		StatsTask: &indexpb.StatsTask{CollectionID: 1, PartitionID: 2, SegmentID: 3},
		Meta:      &meta.Meta{ChunkManager: cm},
	}
	task.cleanupRejectedStatsResultFiles(context.Background(), &workerpb.StatsResult{
		CollectionID: 1,
		PartitionID:  2,
		SegmentID:    3,
		BaseManifest: packed.MarshalManifestPath("insert_log/1/2/3", 1),
		TextStatsLogs: map[int64]*datapb.TextIndexStats{
			100: {Files: []string{"insert_log/1/2/3/_stats/text_index.100/index"}},
		},
	})
	require.FileExists(t, inRoot)
}

func TestCleanupRejectedStatsResultFiles_LocalRejectsUnsafePaths(t *testing.T) {
	ctx := context.Background()
	outer := t.TempDir()
	root := filepath.Join(outer, "storage")
	require.NoError(t, os.MkdirAll(root, 0o755))
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	task := &StatsTask{
		StatsTask: &indexpb.StatsTask{CollectionID: 1, PartitionID: 2, SegmentID: 3},
		Meta:      &meta.Meta{ChunkManager: cm},
	}
	basePath := filepath.Join(root, "insert_log/1/2/3")
	baseManifest := packed.MarshalManifestPath(basePath, 1)
	resultForTextPath := func(filePath string) *workerpb.StatsResult {
		return &workerpb.StatsResult{
			CollectionID: 1,
			PartitionID:  2,
			SegmentID:    3,
			BaseManifest: baseManifest,
			TextStatsLogs: map[int64]*datapb.TextIndexStats{
				100: {Files: []string{filePath}},
			},
		}
	}

	// Traversal and complete paths outside the stats directory are refused.
	outsidePath := filepath.Join(outer, "outside")
	require.NoError(t, os.WriteFile(outsidePath, []byte("keep"), 0o600))
	task.cleanupRejectedStatsResultFiles(ctx, resultForTextPath("../../../../outside"))
	require.FileExists(t, outsidePath)
	task.cleanupRejectedStatsResultFiles(ctx, resultForTextPath(outsidePath))
	require.FileExists(t, outsidePath)

	// A file outside <base>/_stats/<type>.<field> is refused even when it is
	// below the segment base.
	arbitraryPath := filepath.Join(basePath, "not-stats")
	require.NoError(t, os.MkdirAll(basePath, 0o755))
	require.NoError(t, os.WriteFile(arbitraryPath, []byte("keep"), 0o600))
	task.cleanupRejectedStatsResultFiles(ctx, resultForTextPath("../../not-stats"))
	require.FileExists(t, arbitraryPath)
	task.cleanupRejectedStatsResultFiles(ctx, resultForTextPath(arbitraryPath))
	require.FileExists(t, arbitraryPath)

	safePath := filepath.Join(basePath, "_stats/text_index.100/index")
	require.NoError(t, os.MkdirAll(filepath.Dir(safePath), 0o755))
	require.NoError(t, os.WriteFile(safePath, []byte("keep"), 0o600))
	for _, unsafePath := range []string{
		"file://" + safePath,
		filepath.Dir(safePath),
		filepath.Dir(safePath) + "/../../not-stats",
	} {
		task.cleanupRejectedStatsResultFiles(ctx, resultForTextPath(unsafePath))
		require.FileExists(t, safePath, unsafePath)
	}

	// A result for another segment is refused even when it reports a
	// complete path in this task's stats directory.
	task.cleanupRejectedStatsResultFiles(ctx, &workerpb.StatsResult{
		CollectionID: 1,
		PartitionID:  2,
		SegmentID:    4,
		BaseManifest: packed.MarshalManifestPath(filepath.Join(root, "insert_log/1/2/4"), 1),
		TextStatsLogs: map[int64]*datapb.TextIndexStats{
			100: {Files: []string{safePath}},
		},
	})
	require.FileExists(t, safePath)

	// An unparsable or empty manifest is refused.
	task.cleanupRejectedStatsResultFiles(ctx, &workerpb.StatsResult{
		CollectionID: 1,
		PartitionID:  2,
		SegmentID:    3,
		BaseManifest: "not-a-manifest",
		TextStatsLogs: map[int64]*datapb.TextIndexStats{
			100: {Files: []string{safePath}},
		},
	})
	require.FileExists(t, safePath)
	task.cleanupRejectedStatsResultFiles(ctx, &workerpb.StatsResult{
		CollectionID: 1,
		PartitionID:  2,
		SegmentID:    3,
		BaseManifest: packed.MarshalManifestPath("", 1),
		TextStatsLogs: map[int64]*datapb.TextIndexStats{
			100: {Files: []string{safePath}},
		},
	})
	require.FileExists(t, safePath)
}

type rootedStatsChunkManager struct {
	storage.ChunkManager
	rootPath string
	removed  []string
}

func (m *rootedStatsChunkManager) RootPath() string { return m.rootPath }

func (m *rootedStatsChunkManager) MultiRemove(_ context.Context, filePaths []string) error {
	m.removed = append(m.removed, filePaths...)
	return nil
}

// The manifest base is a complete object key; cleanup deletes exactly the keys
// the worker reported under it and does not second-guess them against the
// configured root (a manifest written under an earlier minio.rootPath is still
// authoritative for where its files are).
func TestCleanupRejectedStatsResultFiles_RemoteUsesManifestKeysAsIs(t *testing.T) {
	cm := &rootedStatsChunkManager{rootPath: "files"}
	task := &StatsTask{
		StatsTask: &indexpb.StatsTask{CollectionID: 1, PartitionID: 2, SegmentID: 3},
		Meta:      &meta.Meta{ChunkManager: cm},
	}
	result := func(basePath string) *workerpb.StatsResult {
		return &workerpb.StatsResult{
			CollectionID: 1,
			PartitionID:  2,
			SegmentID:    3,
			BaseManifest: packed.MarshalManifestPath(basePath, 1),
			TextStatsLogs: map[int64]*datapb.TextIndexStats{
				100: {Files: []string{basePath + "/_stats/text_index.100/index"}},
			},
		}
	}

	task.cleanupRejectedStatsResultFiles(context.Background(), result("other/insert_log/1/2/3"))
	require.Equal(t, []string{"other/insert_log/1/2/3/_stats/text_index.100/index"}, cm.removed)

	cm.removed = nil
	task.cleanupRejectedStatsResultFiles(context.Background(), result("files/insert_log/1/2/3"))
	require.Equal(t, []string{"files/insert_log/1/2/3/_stats/text_index.100/index"}, cm.removed)

	cm.rootPath = ""
	cm.removed = nil
	task.cleanupRejectedStatsResultFiles(context.Background(), result("insert_log/1/2/3"))
	require.Equal(t, []string{"insert_log/1/2/3/_stats/text_index.100/index"}, cm.removed)
	for _, base := range []string{"files/./insert_log/1/2/3", "files//insert_log/1/2/3", "files/tmp/../insert_log/1/2/3"} {
		cm.removed = nil
		task.cleanupRejectedStatsResultFiles(context.Background(), result(base))
		require.Equal(t, []string{base + "/_stats/text_index.100/index"}, cm.removed)
	}

	// Wrong segment identity and URI bases are still refused.
	for _, base := range []string{"files/insert_log/1/2/4", "s3://bucket/files/insert_log/1/2/3"} {
		cm.removed = nil
		task.cleanupRejectedStatsResultFiles(context.Background(), result(base))
		require.Empty(t, cm.removed, base)
	}
}

func TestCleanupRejectedStatsResultFiles_RemoteRejectsIncompleteOrUnsafeTextPaths(t *testing.T) {
	for _, basePath := range []string{"files/insert_log/1/2/3", "insert_log/1/2/3"} {
		t.Run(basePath, func(t *testing.T) {
			statsDir := path.Join(basePath, "_stats/text_index.100")
			completeFile := path.Join(statsDir, "index")
			for _, file := range []string{
				"index",
				"./index",
				"task/index",
				"../index",
				"/" + completeFile,
				"s3://bucket/" + completeFile,
				path.Join(basePath, "not-stats"),
				path.Join(basePath, "_stats/text_index.1000/index"),
				statsDir,
				path.Join(statsDir, "../text_index.101/index"),
			} {
				t.Run(file, func(t *testing.T) {
					cm := &rootedStatsChunkManager{}
					task := &StatsTask{
						StatsTask: &indexpb.StatsTask{CollectionID: 1, PartitionID: 2, SegmentID: 3},
						Meta:      &meta.Meta{ChunkManager: cm},
					}
					result := &workerpb.StatsResult{
						CollectionID: 1,
						PartitionID:  2,
						SegmentID:    3,
						BaseManifest: packed.MarshalManifestPath(basePath, 1),
						TextStatsLogs: map[int64]*datapb.TextIndexStats{
							100: {Files: []string{completeFile, file}},
						},
					}

					_, files, err := collectRejectedStatsResultFiles(result, "files", 1, 2, 3)
					require.Error(t, err)
					require.Empty(t, files)
					task.cleanupRejectedStatsResultFiles(context.Background(), result)
					require.Empty(t, cm.removed)
				})
			}
		})
	}
}

func TestCleanupRejectedStatsResultFiles_RemoteRejectsAbsoluteManifestBase(t *testing.T) {
	cm := &rootedStatsChunkManager{rootPath: "files"}
	task := &StatsTask{
		StatsTask: &indexpb.StatsTask{CollectionID: 1, PartitionID: 2, SegmentID: 3},
		Meta:      &meta.Meta{ChunkManager: cm},
	}
	basePath := "/files/insert_log/1/2/3"
	task.cleanupRejectedStatsResultFiles(context.Background(), &workerpb.StatsResult{
		CollectionID: 1,
		PartitionID:  2,
		SegmentID:    3,
		BaseManifest: packed.MarshalManifestPath(basePath, 1),
		TextStatsLogs: map[int64]*datapb.TextIndexStats{
			100: {Files: []string{path.Join(basePath, "_stats/text_index.100/index")}},
		},
	})
	require.Empty(t, cm.removed)
}

func TestCleanupRejectedStatsResultFiles_RejectsInvalidJSONDescriptors(t *testing.T) {
	basePath := "files/insert_log/1/2/3"
	for _, descriptor := range []string{
		"/tmp/index",
	} {
		t.Run(descriptor, func(t *testing.T) {
			cm := &rootedStatsChunkManager{rootPath: "files"}
			task := &StatsTask{
				StatsTask: &indexpb.StatsTask{CollectionID: 1, PartitionID: 2, SegmentID: 3},
				Meta:      &meta.Meta{ChunkManager: cm},
			}
			result := &workerpb.StatsResult{
				CollectionID: 1,
				PartitionID:  2,
				SegmentID:    3,
				BaseManifest: packed.MarshalManifestPath(basePath, 1),
				TextStatsLogs: map[int64]*datapb.TextIndexStats{
					100: {Files: []string{path.Join(basePath, "_stats/text_index.100/index")}},
				},
				JsonKeyStatsLogs: map[int64]*datapb.JsonKeyStats{
					101: {Files: []string{"shared_key_index/index", descriptor}},
				},
			}
			_, files, err := collectRejectedStatsResultFiles(result, "files", 1, 2, 3)
			require.Error(t, err)
			require.Empty(t, files)
			task.cleanupRejectedStatsResultFiles(context.Background(), result)
			require.Empty(t, cm.removed)
		})
	}
}

func TestCollectRejectedStatsResultFiles_LocalJSONDirectoryBoundary(t *testing.T) {
	basePath := filepath.Join(t.TempDir(), "insert_log/1/2/3")
	for _, descriptor := range []string{"../index", "nested/../../index", ".", ".."} {
		t.Run(descriptor, func(t *testing.T) {
			result := &workerpb.StatsResult{
				BaseManifest: packed.MarshalManifestPath(basePath, 1),
				JsonKeyStatsLogs: map[int64]*datapb.JsonKeyStats{
					101: {Files: []string{descriptor}},
				},
			}
			_, files, err := collectRejectedStatsResultFiles(result, "", 1, 2, 3)
			require.Error(t, err)
			require.Empty(t, files)
		})
	}
}

func TestCollectRejectedStatsResultFiles_ManifestBaseIdentity(t *testing.T) {
	for _, root := range []string{"files", t.TempDir()} {
		t.Run(root, func(t *testing.T) {
			base := root + "/./insert_log/1/2/3"
			result := &workerpb.StatsResult{
				BaseManifest: packed.MarshalManifestPath(base, 1),
				Manifest:     packed.MarshalManifestPath(path.Clean(base), 2),
				JsonKeyStatsLogs: map[int64]*datapb.JsonKeyStats{
					101: {Files: []string{"index"}},
				},
			}
			_, files, err := collectRejectedStatsResultFiles(result, root, 1, 2, 3)
			if path.IsAbs(root) {
				require.NoError(t, err)
				require.Equal(t, []string{base + "/_stats/json_stats.101/index"}, files)
			} else {
				// Equivalent filesystem spellings are distinct remote objects.
				require.Error(t, err)
				require.Empty(t, files)
			}
		})
	}
}

func TestCollectRejectedStatsResultFiles_PreservesFileKeys(t *testing.T) {
	for _, root := range []string{"files", "", t.TempDir()} {
		for _, manifestLayout := range []bool{false, true} {
			t.Run(fmt.Sprintf("root=%s/manifest=%t", root, manifestLayout), func(t *testing.T) {
				basePath := path.Join(root, "insert_log/1/2/3")
				textDir := metautil.BuildTextIndexPrefix(root, 10, 1, 1, 2, 3, 100)
				jsonDir := metautil.BuildJSONKeyStatsPrefix(root, 2, 10, 1, 1, 2, 3, 101)
				manifest := ""
				if manifestLayout {
					manifest = packed.MarshalManifestPath(basePath, 1)
					textDir = basePath + "/_stats/text_index.100"
					jsonDir = basePath + "/_stats/json_stats.101"
				}
				names := []string{"./index", "nested//index", "nested/../index", "s3://bucket/index"}
				if !path.IsAbs(root) {
					// These are literal object names, not filesystem traversal.
					names = append(names, "../index", ".", "..")
				}
				textFiles := make([]string, 0, len(names))
				want := make([]string, 0, 2*len(names))
				for _, name := range names {
					textFiles = append(textFiles, textDir+"/"+name)
					want = append(want, textDir+"/"+name, jsonDir+"/"+name)
				}
				result := &workerpb.StatsResult{
					BaseManifest: manifest,
					TextStatsLogs: map[int64]*datapb.TextIndexStats{
						100: {BuildID: 10, Version: 1, Files: append(textFiles, textFiles[0])},
					},
					JsonKeyStatsLogs: map[int64]*datapb.JsonKeyStats{
						101: {BuildID: 10, Version: 1, JsonKeyStatsDataFormat: 2, Files: names},
					},
				}
				_, files, err := collectRejectedStatsResultFiles(result, root, 1, 2, 3)
				require.NoError(t, err)
				require.ElementsMatch(t, want, files)
				require.Equal(t, names, result.GetJsonKeyStatsLogs()[101].GetFiles())
			})
		}
	}
}

func TestCleanupRejectedStatsResultFiles_LocalAcceptsEquivalentPaths(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	basePath := filepath.Join(root, "insert_log/1/2/3")
	statsDir := basePath + "/_stats/text_index.100"
	require.NoError(t, os.MkdirAll(statsDir+"/nested", 0o755))
	task := &StatsTask{
		StatsTask: &indexpb.StatsTask{CollectionID: 1, PartitionID: 2, SegmentID: 3},
		Meta:      &meta.Meta{ChunkManager: cm},
	}
	for _, name := range []string{"./index", "nested//index", "nested/../index"} {
		file := statsDir + "/" + name
		require.NoError(t, cm.Write(ctx, file, []byte("stale")))
		task.cleanupRejectedStatsResultFiles(ctx, &workerpb.StatsResult{
			CollectionID:  1,
			PartitionID:   2,
			SegmentID:     3,
			BaseManifest:  packed.MarshalManifestPath(basePath, 1),
			TextStatsLogs: map[int64]*datapb.TextIndexStats{100: {Files: []string{file}}},
		})
		require.NoFileExists(t, file)
	}
}

type statsTaskSuite struct {
	suite.Suite
	mt  *meta.Meta
	stm *StatsTaskMeta

	collID   int64
	partID   int64
	segID    int64
	taskID   int64
	targetID int64
}

type mockeyDataCoordCatalog struct {
	metastore.GenericCatalog
}

type mockeyStatsCluster struct {
	session.Cluster
}

type mockeyChunkManager struct {
	storage.ChunkManager
}

func (m *mockeyChunkManager) RootPath() string { return "" }

func Test_statsTaskSuite(t *testing.T) {
	suite.Run(t, new(statsTaskSuite))
}

func (s *statsTaskSuite) SetupSuite() {
	s.collID = 1
	s.partID = 2
	s.taskID = 1178
	s.segID = 1179
	s.targetID = 1180

	s.mt, s.stm = s.newMeta()
}

// newMeta builds a fresh meta holding one flushed segment and a statsTaskMeta
// holding one Init stats task on it. Tests that remove the task or drop the
// segment should use their own instances instead of mutating the shared s.mt.
func (s *statsTaskSuite) newMeta() (*meta.Meta, *StatsTaskMeta) {
	tasks := typeutil.NewConcurrentMap[UniqueID, *indexpb.StatsTask]()
	statsTask := &indexpb.StatsTask{
		CollectionID:  1,
		PartitionID:   2,
		SegmentID:     s.segID,
		InsertChannel: "ch1",
		TaskID:        s.taskID,
		SubJobType:    indexpb.StatsSubJob_JsonKeyIndexJob,
		Version:       0,
		NodeID:        0,
		State:         indexpb.JobState_JobStateInit,
		FailReason:    "",
	}
	tasks.Insert(s.taskID, statsTask)
	secondaryIndex := typeutil.NewConcurrentMap[string, *indexpb.StatsTask]()
	secondaryKey := createSecondaryIndexKey(statsTask.GetSegmentID(), statsTask.GetSubJobType().String())
	secondaryIndex.Insert(secondaryKey, statsTask)

	executor := meta.NewManifestCommitExecutor(1)
	s.T().Cleanup(executor.Close)

	metaStore := metacache.NewMetaStore(nil)
	segments := meta.NewSegmentsInfo(metaStore)
	seg := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:            s.segID,
			CollectionID:  s.collID,
			PartitionID:   s.partID,
			InsertChannel: "ch1",
			NumOfRows:     65535,
			State:         commonpb.SegmentState_Flushed,
			MaxRowNum:     65535,
			Level:         datapb.SegmentLevel_L2,
			Stats:         &datapb.Statistics{InsertBinlogSize: 512 * 1024 * 1024},
		},
	}
	segments.SetSegment(s.segID, seg)

	return &meta.Meta{
			ManifestCommitExecutor: executor,
			MetaStore:              metaStore,
			Segments:               segments,
		}, &StatsTaskMeta{
			keyLock:         lock.NewKeyLock[UniqueID](),
			ctx:             context.Background(),
			catalog:         nil,
			tasks:           tasks,
			segmentID2Tasks: secondaryIndex,
		}
}

func (s *statsTaskSuite) TestBasicTaskOperations() {
	st := newStatsTask(&indexpb.StatsTask{
		TaskID:          s.taskID,
		SegmentID:       s.segID,
		TargetSegmentID: s.targetID,
		SubJobType:      indexpb.StatsSubJob_JsonKeyIndexJob,
		State:           indexpb.JobState_JobStateInit,
	}, 1, s.mt, s.stm, nil, nil, index.NewIndexEngineVersionManager())

	s.Run("task type and state", func() {
		s.Equal(taskcommon.Stats, st.GetTaskType())
		s.Equal(st.GetState(), st.GetTaskState())
		s.Equal(int64(1), st.GetTaskSlot())
	})

	s.Run("time management", func() {
		now := time.Now()

		st.SetTaskTime(taskcommon.TimeQueue, now)
		s.Equal(now, st.GetTaskTime(taskcommon.TimeQueue))

		st.SetTaskTime(taskcommon.TimeStart, now)
		s.Equal(now, st.GetTaskTime(taskcommon.TimeStart))

		st.SetTaskTime(taskcommon.TimeEnd, now)
		s.Equal(now, st.GetTaskTime(taskcommon.TimeEnd))
	})

	s.Run("state management", func() {
		st.SetState(indexpb.JobState_JobStateInProgress, "test reason")
		s.Equal(indexpb.JobState_JobStateInProgress, st.GetState())
		s.Equal("test reason", st.GetFailReason())
	})
}

func (s *statsTaskSuite) TestUpdateStateAndVersion() {
	st := newStatsTask(&indexpb.StatsTask{
		TaskID:     s.taskID,
		SegmentID:  s.segID,
		SubJobType: indexpb.StatsSubJob_JsonKeyIndexJob,
		State:      indexpb.JobState_JobStateInit,
		Version:    1,
		NodeID:     0,
	}, 1, s.mt, s.stm, nil, nil, index.NewIndexEngineVersionManager())

	s.Run("update state success", func() {
		catalog := catalogmocks.NewGenericCatalog(s.T())
		s.stm.catalog = catalog
		catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.StatsTaskType)).Return(nil)
		err := st.UpdateStateWithMeta(indexpb.JobState_JobStateInProgress, "running")
		s.NoError(err)
		s.Equal(indexpb.JobState_JobStateInProgress, st.GetState())
		s.Equal("running", st.GetFailReason())
	})

	s.Run("update state failure", func() {
		catalog := catalogmocks.NewGenericCatalog(s.T())
		s.stm.catalog = catalog
		catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.StatsTaskType)).
			Return(errors.New("mock error"))
		err := st.UpdateStateWithMeta(indexpb.JobState_JobStateFailed, "error")
		s.Error(err)
	})

	s.Run("update version success", func() {
		catalog := catalogmocks.NewGenericCatalog(s.T())
		s.stm.catalog = catalog
		catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.StatsTaskType)).Return(nil)
		err := st.UpdateTaskVersion(100)
		s.NoError(err)
		s.Equal(int64(2), st.GetVersion())
		s.Equal(int64(100), st.GetNodeID())
	})

	s.Run("update version failure", func() {
		catalog := catalogmocks.NewGenericCatalog(s.T())
		s.stm.catalog = catalog
		catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.StatsTaskType)).
			Return(errors.New("mock error"))
		err := st.UpdateTaskVersion(200)
		s.Error(err)
	})
}

func (s *statsTaskSuite) TestResetTask() {
	catalog := catalogmocks.NewGenericCatalog(s.T())
	s.stm.catalog = catalog

	st := newStatsTask(&indexpb.StatsTask{
		TaskID:     s.taskID,
		SegmentID:  s.segID,
		SubJobType: indexpb.StatsSubJob_JsonKeyIndexJob,
		State:      indexpb.JobState_JobStateInProgress,
	}, 1, s.mt, s.stm, nil, nil, index.NewIndexEngineVersionManager())

	s.Run("reset success", func() {
		catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.StatsTaskType)).Return(nil)
		st.resetTask(context.Background(), "reset task")
		s.Equal(indexpb.JobState_JobStateInit, st.GetState())
		s.Equal("reset task", st.GetFailReason())
		s.False(s.mt.Segments.GetSegment(s.segID).IsCompacting)
	})

	s.Run("reset with update failure", func() {
		catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.StatsTaskType)).
			Return(errors.New("mock error"))
		st.resetTask(context.Background(), "reset task")
		// State remains unchanged on error
		s.Equal(indexpb.JobState_JobStateInit, st.GetState())
	})
}

func (s *statsTaskSuite) TestHandleEmptySegment() {
	handler := meta.NewNMockHandler(s.T())

	st := newStatsTask(&indexpb.StatsTask{
		TaskID:     s.taskID,
		SegmentID:  s.segID,
		SubJobType: indexpb.StatsSubJob_JsonKeyIndexJob,
		State:      indexpb.JobState_JobStateInit,
	}, 1, s.mt, s.stm, handler, nil, index.NewIndexEngineVersionManager())

	s.Run("handle empty segment success", func() {
		catalog := catalogmocks.NewGenericCatalog(s.T())
		s.stm.catalog = catalog
		catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.StatsTaskType)).Return(nil)
		err := st.handleEmptySegment(context.Background())
		s.NoError(err)
		s.Equal(indexpb.JobState_JobStateFinished, st.GetState())
	})

	s.Run("handle empty segment with update failure", func() {
		catalog := catalogmocks.NewGenericCatalog(s.T())
		s.stm.catalog = catalog
		s.mt.Segments.GetSegment(s.segID).State = commonpb.SegmentState_Flushed
		catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.StatsTaskType)).
			Return(errors.New("mock error"))
		err := st.handleEmptySegment(context.Background())
		s.Error(err)
	})
}

func (s *statsTaskSuite) TestCreateTaskOnWorker() {
	st := newStatsTask(&indexpb.StatsTask{
		TaskID:          s.taskID,
		SegmentID:       s.segID,
		TargetSegmentID: s.targetID,
		SubJobType:      indexpb.StatsSubJob_JsonKeyIndexJob,
		State:           indexpb.JobState_JobStateInit,
	}, 1, s.mt, s.stm, nil, nil, index.NewIndexEngineVersionManager())

	s.Run("segment not healthy", func() {
		// Set up a temporary nil segment return
		s.mt.Segments.GetSegment(s.segID).State = commonpb.SegmentState_Dropped

		s.Run("drop task failed", func() {
			catalog := catalogmocks.NewGenericCatalog(s.T())
			catalog.EXPECT().Update(mock.Anything, catalogmocks.DropOf(metastore.StatsTaskType)).Return(errors.New("mock error"))
			st.statsTaskMeta.catalog = catalog
			st.CreateTaskOnWorker(1, session.NewMockCluster(s.T()), st.GetTaskResource())
			s.Equal(indexpb.JobState_JobStateInit, st.GetState())
		})

		s.Run("drop task success", func() {
			s.mt.Segments.SetIsCompacting(s.segID, false)
			catalog := catalogmocks.NewGenericCatalog(s.T())
			catalog.EXPECT().Update(mock.Anything, catalogmocks.DropOf(metastore.StatsTaskType)).Return(nil)
			st.statsTaskMeta.catalog = catalog
			st.CreateTaskOnWorker(1, session.NewMockCluster(s.T()), st.GetTaskResource())
			s.Equal(indexpb.JobState_JobStateNone, st.GetState())
		})
	})

	s.Run("empty segment", func() {
		catalog := catalogmocks.NewGenericCatalog(s.T())
		catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.StatsTaskType)).Return(nil)
		st.statsTaskMeta.catalog = catalog
		st.Meta.Catalog = catalog
		s.NoError(s.stm.AddStatsTask(st.StatsTask))
		s.mt.Segments.GetSegment(s.segID).NumOfRows = 0
		s.mt.Segments.SetIsCompacting(s.segID, false)
		s.mt.Segments.GetSegment(s.segID).State = commonpb.SegmentState_Flushed

		st.CreateTaskOnWorker(1, session.NewMockCluster(s.T()), st.GetTaskResource())
		s.Equal(indexpb.JobState_JobStateFinished, st.GetState())
	})

	s.Run("update version failed", func() {
		st.SetState(indexpb.JobState_JobStateInit, "")
		s.mt.Segments.SetIsCompacting(s.segID, false)
		s.mt.Segments.GetSegment(s.segID).State = commonpb.SegmentState_Flushed
		s.mt.Segments.GetSegment(s.segID).NumOfRows = 1000
		catalog := catalogmocks.NewGenericCatalog(s.T())
		catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.StatsTaskType)).Return(errors.New("mock error"))
		st.statsTaskMeta.catalog = catalog

		st.CreateTaskOnWorker(1, session.NewMockCluster(s.T()), st.GetTaskResource())
		s.Equal(indexpb.JobState_JobStateInit, st.GetState())
	})

	s.Run("prepare job request failed", func() {
		st.SetState(indexpb.JobState_JobStateInit, "")
		s.mt.Segments.SetIsCompacting(s.segID, false)
		s.mt.Segments.GetSegment(s.segID).State = commonpb.SegmentState_Flushed
		catalog := catalogmocks.NewGenericCatalog(s.T())
		catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.StatsTaskType)).Return(nil)
		st.statsTaskMeta.catalog = catalog
		handler := meta.NewNMockHandler(s.T())
		handler.EXPECT().GetCollection(mock.Anything, mock.Anything).Return(nil, errors.New("mock error"))
		st.handler = handler

		cluster := session.NewMockCluster(s.T())
		st.CreateTaskOnWorker(1, cluster, st.GetTaskResource())
		s.Equal(indexpb.JobState_JobStateInit, st.GetState())
	})

	s.Run("send job to worker failed", func() {
		st.SetState(indexpb.JobState_JobStateInit, "")
		s.mt.Segments.SetIsCompacting(s.segID, false)
		s.mt.Segments.GetSegment(s.segID).State = commonpb.SegmentState_Flushed
		catalog := catalogmocks.NewGenericCatalog(s.T())
		catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.StatsTaskType)).Return(nil)
		st.statsTaskMeta.catalog = catalog
		handler := meta.NewNMockHandler(s.T())
		handler.EXPECT().GetCollection(mock.Anything, mock.Anything).Return(&meta.CollectionInfo{
			ID: s.collID,
			Properties: []*commonpb.KeyValuePair{
				{Key: common.CollectionTTLConfigKey, Value: "3600"},
			},
			Schema: meta.NewTestSchema(),
		}, nil)
		st.handler = handler
		ac := allocator.NewMockAllocator(s.T())
		ac.EXPECT().AllocN(mock.Anything).Return(1, 1000000, nil)
		st.allocator = ac

		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().CreateStats(mock.Anything, mock.Anything, mock.Anything).Return(errors.New("mock error"))
		cluster.EXPECT().DropStats(mock.Anything, mock.Anything).Return(nil)

		st.CreateTaskOnWorker(1, cluster, st.GetTaskResource())
		s.Equal(indexpb.JobState_JobStateInit, st.GetState())
	})

	s.Run("update InProgress failed", func() {
		st.SetState(indexpb.JobState_JobStateInit, "")
		s.mt.Segments.SetIsCompacting(s.segID, false)
		s.mt.Segments.GetSegment(s.segID).State = commonpb.SegmentState_Flushed
		catalog := catalogmocks.NewGenericCatalog(s.T())
		catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.StatsTaskType)).Return(nil).Once()
		catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.StatsTaskType)).Return(errors.New("mock error")).Once()
		catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.StatsTaskType)).Return(nil).Once()
		st.statsTaskMeta.catalog = catalog

		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().CreateStats(mock.Anything, mock.Anything, mock.Anything).Return(nil)
		cluster.EXPECT().DropStats(mock.Anything, mock.Anything).Return(nil)

		st.CreateTaskOnWorker(1, cluster, st.GetTaskResource())
		s.Equal(indexpb.JobState_JobStateInit, st.GetState())
	})

	s.Run("success case", func() {
		s.mt.Segments.SetIsCompacting(s.segID, false)
		catalog := catalogmocks.NewGenericCatalog(s.T())
		catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.StatsTaskType)).Return(nil)
		st.statsTaskMeta.catalog = catalog

		var placed taskcommon.Resource
		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().CreateStats(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(
			func(_ int64, _ *workerpb.CreateStatsRequest, resource taskcommon.Resource) error {
				placed = resource
				return nil
			})

		charged := taskcommon.Resource{CPU: 7, Memory: 77 << 20}
		st.CreateTaskOnWorker(1, cluster, charged)
		s.Equal(indexpb.JobState_JobStateInProgress, st.GetState())
		// The dispatch ships exactly what the scheduler placed the task on.
		s.Equal(charged, placed)
	})
}

func (s *statsTaskSuite) TestCreateTaskOnWorkerDropsExternalJSONWithoutV3Manifest() {
	restoreCollection := s.installStatsTaskCollection(true)
	defer restoreCollection()

	segmentID := int64(3179)
	taskID := int64(4179)
	segment := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:             segmentID,
			CollectionID:   s.collID,
			PartitionID:    s.partID,
			InsertChannel:  "ch1",
			NumOfRows:      1024,
			State:          commonpb.SegmentState_Flushed,
			MaxRowNum:      2048,
			Level:          datapb.SegmentLevel_L1,
			StorageVersion: storage.StorageV2,
		},
	}
	s.mt.Segments.SetSegment(segmentID, segment)
	defer s.mt.Segments.DropSegment(segmentID)

	statsTask := &indexpb.StatsTask{
		CollectionID:    s.collID,
		PartitionID:     s.partID,
		SegmentID:       segmentID,
		TargetSegmentID: segmentID,
		InsertChannel:   "ch1",
		TaskID:          taskID,
		SubJobType:      indexpb.StatsSubJob_JsonKeyIndexJob,
		State:           indexpb.JobState_JobStateInit,
	}
	s.stm.tasks.Insert(taskID, statsTask)
	s.stm.segmentID2Tasks.Insert(
		createSecondaryIndexKey(segmentID, indexpb.StatsSubJob_JsonKeyIndexJob.String()),
		statsTask,
	)

	dropped := make([]int64, 0)
	catalog := &mockeyDataCoordCatalog{}
	mockDropStatsTask := mockey.Mock((*mockeyDataCoordCatalog).Update).To(
		func(_ *mockeyDataCoordCatalog, _ context.Context, actions ...metastore.UpdateAction) error {
			if metastore.Writes(actions, metastore.StatsTaskType) && actions[0].Type == metastore.ActionDelete {
				dropped = append(dropped, taskID)
			}
			return nil
		}).Build()
	defer mockDropStatsTask.UnPatch()
	s.stm.catalog = catalog

	created := 0
	cluster := &mockeyStatsCluster{}
	mockCreateStats := mockey.Mock((*mockeyStatsCluster).CreateStats).To(
		func(*mockeyStatsCluster, int64, *workerpb.CreateStatsRequest, taskcommon.Resource) error {
			created++
			return nil
		}).Build()
	defer mockCreateStats.UnPatch()

	st := newStatsTask(statsTask, 1, s.mt, s.stm, nil, nil, index.NewIndexEngineVersionManager())

	st.CreateTaskOnWorker(1, cluster, st.GetTaskResource())

	s.Equal(indexpb.JobState_JobStateNone, st.GetState())
	s.Nil(s.stm.GetStatsTaskBySegmentID(segmentID, indexpb.StatsSubJob_JsonKeyIndexJob))
	s.Equal([]int64{taskID}, dropped)
	s.Zero(created)
}

func (s *statsTaskSuite) TestQueryTaskOnWorker() {
	st := newStatsTask(&indexpb.StatsTask{
		TaskID:     s.taskID,
		SegmentID:  s.segID,
		SubJobType: indexpb.StatsSubJob_JsonKeyIndexJob,
		State:      indexpb.JobState_JobStateInProgress,
		NodeID:     100,
	}, 1, s.mt, s.stm, nil, nil, index.NewIndexEngineVersionManager())

	s.Run("query task success", func() {
		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().QueryStats(mock.Anything, mock.Anything).Return(&workerpb.StatsResults{
			Results: []*workerpb.StatsResult{{
				TaskID: s.taskID,
				State:  indexpb.JobState_JobStateFinished,
			}},
		}, nil)

		catalog := catalogmocks.NewGenericCatalog(s.T())
		catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.StatsTaskType)).Return(nil)
		st.statsTaskMeta.catalog = catalog

		st.QueryTaskOnWorker(cluster)
		s.Equal(indexpb.JobState_JobStateFinished, st.GetState())
	})

	s.Run("node not found", func() {
		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().QueryStats(mock.Anything, mock.Anything).Return(nil, merr.ErrNodeNotFound)
		cluster.EXPECT().DropStats(mock.Anything, mock.Anything).Return(nil)

		catalog := catalogmocks.NewGenericCatalog(s.T())
		catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.StatsTaskType)).Return(nil)
		st.statsTaskMeta.catalog = catalog

		// Should skip the query
		st.QueryTaskOnWorker(cluster)
		s.Equal(indexpb.JobState_JobStateInit, st.GetState()) // No change
	})

	s.Run("query with error", func() {
		st.SetState(indexpb.JobState_JobStateInProgress, "")
		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().QueryStats(mock.Anything, mock.Anything).Return(nil, errors.New("mock error"))
		cluster.EXPECT().DropStats(mock.Anything, mock.Anything).Return(nil)

		st.QueryTaskOnWorker(cluster)
		s.Equal(indexpb.JobState_JobStateInit, st.GetState()) // No change
	})
}

func (s *statsTaskSuite) TestQueryTaskOnWorkerAbortsWhenSegmentDropped() {
	newTask := func(mt *meta.Meta, stm *StatsTaskMeta) *StatsTask {
		return newStatsTask(&indexpb.StatsTask{
			TaskID:     s.taskID,
			SegmentID:  s.segID,
			SubJobType: indexpb.StatsSubJob_JsonKeyIndexJob,
			State:      indexpb.JobState_JobStateInProgress,
			NodeID:     100,
		}, 1, mt, stm, nil, nil, index.NewIndexEngineVersionManager())
	}

	s.Run("segment dropped", func() {
		mt, stm := s.newMeta()
		mt.Segments.GetSegment(s.segID).State = commonpb.SegmentState_Dropped
		catalog := catalogmocks.NewGenericCatalog(s.T())
		catalog.EXPECT().Update(mock.Anything, catalogmocks.DropOf(metastore.StatsTaskType)).Return(nil)
		stm.catalog = catalog
		st := newTask(mt, stm)

		// No QueryStats expectation: the dropped segment must be detected
		// before polling the worker, and the worker-side job canceled.
		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().DropStats(int64(100), s.taskID).Return(nil)
		st.QueryTaskOnWorker(cluster)

		s.Equal(indexpb.JobState_JobStateNone, st.GetState())
		s.Nil(stm.GetStatsTask(s.taskID))
	})

	s.Run("segment removed from meta", func() {
		mt, stm := s.newMeta()
		mt.Segments.DropSegment(s.segID)
		catalog := catalogmocks.NewGenericCatalog(s.T())
		catalog.EXPECT().Update(mock.Anything, catalogmocks.DropOf(metastore.StatsTaskType)).Return(nil)
		stm.catalog = catalog
		st := newTask(mt, stm)

		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().DropStats(int64(100), s.taskID).Return(nil)
		st.QueryTaskOnWorker(cluster)

		s.Equal(indexpb.JobState_JobStateNone, st.GetState())
		s.Nil(stm.GetStatsTask(s.taskID))
	})

	s.Run("drop on worker failed keeps task for next round", func() {
		mt, stm := s.newMeta()
		mt.Segments.GetSegment(s.segID).State = commonpb.SegmentState_Dropped
		st := newTask(mt, stm)

		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().DropStats(int64(100), s.taskID).Return(errors.New("mock error"))
		st.QueryTaskOnWorker(cluster)

		s.Equal(indexpb.JobState_JobStateInProgress, st.GetState())
		s.NotNil(stm.GetStatsTask(s.taskID))
	})

	s.Run("drop meta failed keeps task for next round", func() {
		mt, stm := s.newMeta()
		mt.Segments.GetSegment(s.segID).State = commonpb.SegmentState_Dropped
		catalog := catalogmocks.NewGenericCatalog(s.T())
		catalog.EXPECT().Update(mock.Anything, catalogmocks.DropOf(metastore.StatsTaskType)).Return(errors.New("mock error"))
		stm.catalog = catalog
		st := newTask(mt, stm)

		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().DropStats(int64(100), s.taskID).Return(nil)
		st.QueryTaskOnWorker(cluster)

		s.Equal(indexpb.JobState_JobStateInProgress, st.GetState())
		s.NotNil(stm.GetStatsTask(s.taskID))
	})
}

func (s *statsTaskSuite) TestDropTaskOnWorker() {
	st := newStatsTask(&indexpb.StatsTask{
		TaskID:     s.taskID,
		SegmentID:  s.segID,
		SubJobType: indexpb.StatsSubJob_JsonKeyIndexJob,
		State:      indexpb.JobState_JobStateInProgress,
		NodeID:     100,
	}, 1, s.mt, s.stm, nil, nil, index.NewIndexEngineVersionManager())

	s.Run("drop task success", func() {
		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().DropStats(mock.Anything, mock.Anything).Return(nil)

		st.DropTaskOnWorker(cluster)
		s.Equal(indexpb.JobState_JobStateInProgress, st.GetState())
	})

	s.Run("drop with error from worker", func() {
		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().DropStats(mock.Anything, mock.Anything).Return(errors.New("mock error"))

		st.DropTaskOnWorker(cluster)
		s.Equal(indexpb.JobState_JobStateInProgress, st.GetState())
	})
}

func (s *statsTaskSuite) TestSetJobInfo() {
	st := newStatsTask(&indexpb.StatsTask{
		TaskID:     s.taskID,
		SegmentID:  s.segID,
		SubJobType: indexpb.StatsSubJob_JsonKeyIndexJob,
		State:      indexpb.JobState_JobStateInProgress,
	}, 1, s.mt, s.stm, nil, nil, index.NewIndexEngineVersionManager())

	result := &workerpb.StatsResult{
		TaskID:       s.taskID,
		State:        indexpb.JobState_JobStateFinished,
		FailReason:   "",
		CollectionID: 1,
		PartitionID:  2,
		SegmentID:    3,
		Channel:      "test-channel",
		NumRows:      1000,
	}

	// Temporarily replace the segment with one we control
	origSegments := s.mt.Segments

	// Create test segment for testing
	testSegment := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:            s.segID,
			CollectionID:  s.collID,
			PartitionID:   s.partID,
			InsertChannel: "ch1",
			State:         commonpb.SegmentState_Flushed,
		},
	}

	s.mt.Segments.SetSegment(s.segID, testSegment)

	s.Run("set job info success for different sub job types", func() {
		catalog := &mockeyDataCoordCatalog{}
		s.stm.catalog = catalog
		s.mt.Catalog = catalog

		st.SubJobType = indexpb.StatsSubJob_JsonKeyIndexJob
		err := st.SetJobInfo(context.Background(), result)
		s.NoError(err)

		// Test TextIndexJob job type
		st.SubJobType = indexpb.StatsSubJob_TextIndexJob
		err = st.SetJobInfo(context.Background(), result)
		s.NoError(err)

		// Test BM25Job job type
		st.SubJobType = indexpb.StatsSubJob_BM25Job
		err = st.SetJobInfo(context.Background(), result)
		s.NoError(err)
	})

	// Restore original segments
	s.mt.Segments = origSegments
}

func (s *statsTaskSuite) TestSetSortJobInfoEnqueuesTargetSegment() {
	meta.DrainBuildIndexChForTest()
	defer meta.DrainBuildIndexChForTest()

	s.mt.Segments.SetSegment(s.targetID, &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:            s.targetID,
			CollectionID:  s.collID,
			PartitionID:   s.partID,
			InsertChannel: "ch1",
			State:         commonpb.SegmentState_Flushed,
		},
	})
	st := newStatsTask(&indexpb.StatsTask{
		TaskID:          s.taskID,
		SegmentID:       s.segID,
		TargetSegmentID: s.targetID,
		SubJobType:      indexpb.StatsSubJob_Sort,
		State:           indexpb.JobState_JobStateInProgress,
	}, 1, s.mt, s.stm, nil, nil, index.NewIndexEngineVersionManager())

	err := st.SetJobInfo(context.Background(), &workerpb.StatsResult{
		TaskID: s.taskID,
		State:  indexpb.JobState_JobStateFinished,
	})

	s.NoError(err)
	meta.AssertBuildIndexEvents(s.T(), s.targetID)
}

// TestSetJobInfoJSONStatsResultManifestHandling exercises the structured-delta
// publish path for a standalone JsonKeyIndexJob: DataCoord rebuilds the JSON key
// StatEntries from the worker's raw result and runs the manifest transaction
// itself, rebasing on the segment's CURRENT manifest.
func (s *statsTaskSuite) TestSetJobInfoJSONStatsResultManifestHandling() {
	basePath := "files/insert_log/1/2/1179"
	currentManifest := packed.MarshalManifestPath(basePath, 2)
	committedManifest := packed.MarshalManifestPath(basePath, 3)

	// The worker ships manifest-relative paths (kept relative in SegmentInfo for
	// read reconstruction); DataCoord rebuilds the absolute form for the manifest.
	relativeFiles := []string{"shared_key_index/.managed.json_0"}
	absoluteFiles := []string{basePath + "/_stats/json_stats.500/shared_key_index/.managed.json_0"}
	freshStats := map[int64]*datapb.JsonKeyStats{
		500: {
			FieldID:                500,
			Version:                1,
			LogSize:                327,
			MemorySize:             593,
			BuildID:                s.taskID,
			Files:                  relativeFiles,
			JsonKeyStatsDataFormat: common.JSONStatsDataFormatVersion,
		},
	}

	testCases := []struct {
		name           string
		preStats       map[int64]*datapb.JsonKeyStats
		logs           map[int64]*datapb.JsonKeyStats
		expectCommit   bool
		expectManifest string
		expectStats    bool
	}{
		{
			name:           "fresh_commit",
			logs:           freshStats,
			expectCommit:   true,
			expectManifest: committedManifest,
			expectStats:    true,
		},
		{
			// Result already persisted (same BuildID): the idempotent-replay guard
			// short-circuits before any manifest transaction.
			name:           "already_applied_skip",
			preStats:       map[int64]*datapb.JsonKeyStats{500: {FieldID: 500, BuildID: s.taskID}},
			logs:           freshStats,
			expectCommit:   false,
			expectManifest: currentManifest,
			expectStats:    true,
		},
		{
			name:           "empty_stats_noop",
			logs:           map[int64]*datapb.JsonKeyStats{},
			expectCommit:   false,
			expectManifest: currentManifest,
			expectStats:    false,
		},
	}

	for _, testCase := range testCases {
		s.Run(testCase.name, func() {
			restore := s.installJSONStatsSegment(currentManifest)
			defer restore()
			if testCase.preStats != nil {
				s.mt.Segments.GetSegment(s.segID).JsonKeyStats = testCase.preStats
			}

			commitCalled := false
			mockCommit := mockey.Mock(packed.CommitManifestUpdatesWithResultAsync).To(
				func(_ context.Context, _ *packed.ManifestIOContext, baseManifest string, _ *indexpb.StorageConfig, updates *packed.ManifestUpdates) (packed.ManifestUpdateResult, error) {
					commitCalled = true
					// Rebased on the segment's current manifest (version 2), not the
					// worker's plan-time base.
					s.Equal(currentManifest, baseManifest)
					s.Require().Len(updates.Stats, 1)
					s.Equal("json_stats.500", updates.Stats[0].Key)
					s.EqualValues(327, updates.Stats[0].FileSize)
					s.EqualValues(593, updates.Stats[0].MemorySize)
					// Manifest stores absolute paths reconstructed from the relative result.
					s.Equal(absoluteFiles, updates.Stats[0].Files)
					return meta.MockManifestUpdateResult(committedManifest, updates), nil
				}).Build()
			defer mockCommit.UnPatch()

			catalogWrites := 0
			s.mt.Catalog = &mockeyDataCoordCatalog{}
			write := func(_ *mockeyDataCoordCatalog, _ context.Context, _ ...metastore.UpdateAction) error {
				catalogWrites++
				return nil
			}
			mockUpdate := mockey.Mock((*mockeyDataCoordCatalog).Update).To(write).Build()
			defer mockUpdate.UnPatch()
			mockUpdateAtomic := mockey.Mock((*mockeyDataCoordCatalog).UpdateAtomic).To(write).Build()
			defer mockUpdateAtomic.UnPatch()

			err := s.newJSONStatsTask().SetJobInfo(context.Background(), &workerpb.StatsResult{
				TaskID:           s.taskID,
				CollectionID:     s.collID,
				PartitionID:      s.partID,
				SegmentID:        s.segID,
				Channel:          "ch1",
				JsonKeyStatsLogs: testCase.logs,
			})
			s.NoError(err)
			s.Equal(testCase.expectCommit, commitCalled)

			segment := s.mt.GetHealthySegment(context.Background(), s.segID)
			s.Require().NotNil(segment)
			s.Equal(testCase.expectManifest, segment.GetManifestPath())
			if testCase.expectStats {
				s.Require().Contains(segment.GetJsonKeyStats(), int64(500))
				s.Equal(s.taskID, segment.GetJsonKeyStats()[500].GetBuildID())
			} else {
				s.Empty(segment.GetJsonKeyStats())
			}
			if testCase.expectCommit {
				s.Equal(1, catalogWrites)
				// V3 segments keep JSON key stats file paths in the manifest only;
				// SegmentInfo keeps the map entry and scalar metadata with Files cleared.
				s.Empty(segment.GetJsonKeyStats()[500].GetFiles())
			} else {
				s.Equal(0, catalogWrites)
			}
		})
	}
}

// TestSetJobInfoTextStatsResultManifestHandling exercises the structured-delta
// publish path for a standalone TextIndexJob: DataCoord rebuilds the text-index
// StatEntries from the worker's raw result (pinning the scalar index version the
// index was built with) and runs the manifest transaction itself, rebasing on the
// segment's CURRENT manifest.
func (s *statsTaskSuite) TestSetJobInfoTextStatsResultManifestHandling() {
	basePath := "files/insert_log/1/2/1179"
	currentManifest := packed.MarshalManifestPath(basePath, 2)
	committedManifest := packed.MarshalManifestPath(basePath, 3)

	files := []string{basePath + "/_stats/text_index.500/tokenizer.json"}
	freshStats := map[int64]*datapb.TextIndexStats{
		500: {
			FieldID:                   500,
			Version:                   1,
			LogSize:                   327,
			MemorySize:                593,
			BuildID:                   s.taskID,
			Files:                     files,
			CurrentScalarIndexVersion: 7,
		},
	}

	testCases := []struct {
		name           string
		preStats       map[int64]*datapb.TextIndexStats
		logs           map[int64]*datapb.TextIndexStats
		expectCommit   bool
		expectManifest string
		expectStats    bool
	}{
		{
			name:           "fresh_commit",
			logs:           freshStats,
			expectCommit:   true,
			expectManifest: committedManifest,
			expectStats:    true,
		},
		{
			// Result already persisted (same BuildID): the idempotent-replay guard
			// short-circuits before any manifest transaction.
			name:           "already_applied_skip",
			preStats:       map[int64]*datapb.TextIndexStats{500: {FieldID: 500, BuildID: s.taskID}},
			logs:           freshStats,
			expectCommit:   false,
			expectManifest: currentManifest,
			expectStats:    true,
		},
		{
			name:           "empty_stats_noop",
			logs:           map[int64]*datapb.TextIndexStats{},
			expectCommit:   false,
			expectManifest: currentManifest,
			expectStats:    false,
		},
	}

	for _, testCase := range testCases {
		s.Run(testCase.name, func() {
			restore := s.installJSONStatsSegment(currentManifest)
			defer restore()
			if testCase.preStats != nil {
				s.mt.Segments.GetSegment(s.segID).TextStatsLogs = testCase.preStats
			}

			commitCalled := false
			mockCommit := mockey.Mock(packed.CommitManifestUpdatesWithResultAsync).To(
				func(_ context.Context, _ *packed.ManifestIOContext, baseManifest string, _ *indexpb.StorageConfig, updates *packed.ManifestUpdates) (packed.ManifestUpdateResult, error) {
					commitCalled = true
					// Rebased on the segment's current manifest (version 2), not the
					// worker's plan-time base.
					s.Equal(currentManifest, baseManifest)
					s.Require().Len(updates.Stats, 1)
					s.Equal("text_index.500", updates.Stats[0].Key)
					s.EqualValues(327, updates.Stats[0].FileSize)
					s.EqualValues(593, updates.Stats[0].MemorySize)
					s.Equal(files, updates.Stats[0].Files)
					// Scalar index version pinned to the value the worker built with.
					s.Equal("7", updates.Stats[0].Metadata["current_scalar_index_version"])
					return meta.MockManifestUpdateResult(committedManifest, updates), nil
				}).Build()
			defer mockCommit.UnPatch()

			catalogWrites := 0
			s.mt.Catalog = &mockeyDataCoordCatalog{}
			write := func(_ *mockeyDataCoordCatalog, _ context.Context, _ ...metastore.UpdateAction) error {
				catalogWrites++
				return nil
			}
			mockUpdate := mockey.Mock((*mockeyDataCoordCatalog).Update).To(write).Build()
			defer mockUpdate.UnPatch()
			mockUpdateAtomic := mockey.Mock((*mockeyDataCoordCatalog).UpdateAtomic).To(write).Build()
			defer mockUpdateAtomic.UnPatch()

			err := s.newTextStatsTask().SetJobInfo(context.Background(), &workerpb.StatsResult{
				TaskID:        s.taskID,
				CollectionID:  s.collID,
				PartitionID:   s.partID,
				SegmentID:     s.segID,
				Channel:       "ch1",
				TextStatsLogs: testCase.logs,
			})
			s.NoError(err)
			s.Equal(testCase.expectCommit, commitCalled)

			segment := s.mt.GetHealthySegment(context.Background(), s.segID)
			s.Require().NotNil(segment)
			s.Equal(testCase.expectManifest, segment.GetManifestPath())
			if testCase.expectStats {
				s.Require().Contains(segment.GetTextStatsLogs(), int64(500))
				s.Equal(s.taskID, segment.GetTextStatsLogs()[500].GetBuildID())
			} else {
				s.Empty(segment.GetTextStatsLogs())
			}
			if testCase.expectCommit {
				s.Equal(1, catalogWrites)
				s.Empty(segment.GetTextStatsLogs()[500].GetFiles())
			} else {
				s.Equal(0, catalogWrites)
			}
		})
	}
}

func (s *statsTaskSuite) TestClassifyStatsManifestCommitError() {
	s.Nil(classifyStatsManifestCommitError(nil))

	transient := merr.WrapErrServiceUnavailableMsg("object storage temporarily unavailable")
	classified := classifyStatsManifestCommitError(transient)
	s.ErrorIs(classified, merr.ErrServiceUnavailable)
	s.NotErrorIs(classified, errStatsResultStale)

	conflict := meta.StaleSegmentManifestError(s.segID, "manifest-1", "manifest-2")
	classified = classifyStatsManifestCommitError(conflict)
	s.ErrorIs(classified, merr.ErrServiceUnavailable)
	s.ErrorIs(classified, meta.ErrSegmentManifestStale)
	s.ErrorIs(classified, errStatsResultStale)
}

func (s *statsTaskSuite) TestCollectRejectedStatsResultFiles() {
	baseManifest := `{"base_path":"files/insert_log/1/2/1179","ver":2}`
	s.Run("collect text and json stats files", func() {
		basePath, files, err := collectRejectedStatsResultFiles(&workerpb.StatsResult{
			BaseManifest: baseManifest,
			TextStatsLogs: map[int64]*datapb.TextIndexStats{
				101: {
					Files: []string{"files/insert_log/1/2/1179/_stats/text_index.101/tokenizer.json"},
				},
			},
			JsonKeyStatsLogs: map[int64]*datapb.JsonKeyStats{
				102: {
					Files: []string{"shared_key_index/.managed.json_0"},
				},
			},
		}, "files", 1, 2, 1179)

		s.NoError(err)
		s.Equal("files/insert_log/1/2/1179", basePath)
		s.ElementsMatch([]string{
			"files/insert_log/1/2/1179/_stats/text_index.101/tokenizer.json",
			"files/insert_log/1/2/1179/_stats/json_stats.102/shared_key_index/.managed.json_0",
		}, files)
	})

	s.Run("deduplicate text stats files without json stats", func() {
		basePath, files, err := collectRejectedStatsResultFiles(&workerpb.StatsResult{
			BaseManifest: baseManifest,
			TextStatsLogs: map[int64]*datapb.TextIndexStats{
				101: {
					Files: []string{
						"",
						"files/insert_log/1/2/1179/_stats/text_index.101/tokenizer.json",
						"files/insert_log/1/2/1179/_stats/text_index.101/tokenizer.json",
					},
				},
			},
		}, "files", 1, 2, 1179)

		s.NoError(err)
		s.Equal("files/insert_log/1/2/1179", basePath)
		s.Equal([]string{"files/insert_log/1/2/1179/_stats/text_index.101/tokenizer.json"}, files)
	})

	// Without a manifest the legacy prefix is rebuilt from the build ID and task
	// version, so a result that reports neither does not say where its files
	// live. Refuse rather than addressing build 0 / version 0.
	s.Run("stats without manifest or build coordinates are refused", func() {
		basePath, files, err := collectRejectedStatsResultFiles(&workerpb.StatsResult{
			JsonKeyStatsLogs: map[int64]*datapb.JsonKeyStats{
				102: {
					Files: []string{"shared_key_index/.managed.json_0"},
				},
			},
		}, "files", 1, 2, 1179)

		s.Empty(basePath)
		s.Empty(files)
		s.ErrorIs(err, merr.ErrDataIntegrity)
		s.Contains(err.Error(), "carries no build ID or version")
	})

	s.Run("json stats with invalid manifest returns error", func() {
		basePath, files, err := collectRejectedStatsResultFiles(&workerpb.StatsResult{
			BaseManifest: "invalid",
			JsonKeyStatsLogs: map[int64]*datapb.JsonKeyStats{
				102: {
					Files: []string{"shared_key_index/.managed.json_0"},
				},
			},
		}, "files", 1, 2, 1179)

		s.Empty(basePath)
		s.Empty(files)
		s.Error(err)
	})

	// A StorageV2 stats result has no manifest at all: the worker writes TEXT and
	// JSON stats to the traditional prefixes under the storage root. Requiring a
	// manifest would skip cleanup and leak those files.
	s.Run("legacy text stats without manifest are collected", func() {
		basePath, files, err := collectRejectedStatsResultFiles(&workerpb.StatsResult{
			TextStatsLogs: map[int64]*datapb.TextIndexStats{
				101: {
					BuildID: 77,
					Version: 3,
					Files: []string{
						"files/text_log/77/3/1/2/1179/101/tokenizer.json",
						"files/text_log/77/3/1/2/1179/101/meta.json",
					},
				},
			},
		}, "files", 1, 2, 1179)

		s.NoError(err)
		s.Equal("files", basePath)
		s.ElementsMatch([]string{
			"files/text_log/77/3/1/2/1179/101/tokenizer.json",
			"files/text_log/77/3/1/2/1179/101/meta.json",
		}, files)
	})

	s.Run("legacy json stats without manifest resolve relative names", func() {
		basePath, files, err := collectRejectedStatsResultFiles(&workerpb.StatsResult{
			JsonKeyStatsLogs: map[int64]*datapb.JsonKeyStats{
				102: {
					BuildID:                77,
					Version:                3,
					JsonKeyStatsDataFormat: 2,
					Files:                  []string{"shared_key_index/.managed.json_0"},
				},
			},
		}, "files", 1, 2, 1179)

		s.NoError(err)
		s.Equal("files", basePath)
		s.Equal([]string{"files/json_stats/2/77/3/1/2/1179/102/shared_key_index/.managed.json_0"}, files)
	})

	// Local storage keys are absolute, and the legacy prefix is rebuilt from the
	// storage root rather than guessed against the process working directory.
	s.Run("legacy stats under an absolute local root", func() {
		basePath, files, err := collectRejectedStatsResultFiles(&workerpb.StatsResult{
			TextStatsLogs: map[int64]*datapb.TextIndexStats{
				101: {
					BuildID: 77,
					Version: 3,
					Files:   []string{"/var/lib/milvus/data/text_log/77/3/1/2/1179/101/tokenizer.json"},
				},
			},
		}, "/var/lib/milvus/data", 1, 2, 1179)

		s.NoError(err)
		s.Equal("/var/lib/milvus/data", basePath)
		s.Equal([]string{"/var/lib/milvus/data/text_log/77/3/1/2/1179/101/tokenizer.json"}, files)
	})

	// The segment identity still comes from the task, so a file written under
	// another segment's legacy prefix is refused rather than deleted.
	s.Run("legacy stats outside the task segment prefix are refused", func() {
		basePath, files, err := collectRejectedStatsResultFiles(&workerpb.StatsResult{
			TextStatsLogs: map[int64]*datapb.TextIndexStats{
				101: {
					BuildID: 77,
					Version: 3,
					Files:   []string{"files/text_log/77/3/1/2/9999/101/tokenizer.json"},
				},
			},
		}, "files", 1, 2, 1179)

		s.Empty(basePath)
		s.Empty(files)
		s.ErrorIs(err, merr.ErrDataIntegrity)
	})
}

func (s *statsTaskSuite) TestQueryTaskOnWorkerDiscardsStaleStatsResult() {
	oldManifest := `{"base_path":"files/insert_log/1/2/1179","ver":1}`
	currentManifest := `{"base_path":"files/insert_log/1/2/1179","ver":2}`
	resultManifest := `{"base_path":"files/insert_log/1/2/1179","ver":3}`

	resultFiles := []string{"files/insert_log/1/2/1179/_stats/text_index.500/tokenizer.json"}
	testCases := []struct {
		name          string
		external      bool
		expectCleanup bool
	}{
		{
			name:     "internal_collection_skips_file_cleanup",
			external: false,
		},
		{
			name:          "external_collection_cleans_files",
			external:      true,
			expectCleanup: true,
		},
	}

	for _, testCase := range testCases {
		s.Run(testCase.name, func() {
			restoreSegment := s.installJSONStatsSegment(currentManifest)
			defer restoreSegment()
			restoreCollection := s.installStatsTaskCollection(testCase.external)
			defer restoreCollection()

			// The delta commit rebases on the current manifest under the per-segment
			// lock, so it does not itself reject on a concurrent advance; this guards
			// the remaining defensive wiring: if CommitSegmentManifest ever surfaces a
			// classified stale conflict, QueryTaskOnWorker must discard (not retry) the
			// obsolete worker result. Mock the commit to return that classified error.
			mockCommit := mockey.Mock((*meta.Meta).CommitSegmentManifest).Return(
				meta.StaleSegmentManifestError(s.segID, oldManifest, currentManifest)).Build()
			defer mockCommit.UnPatch()

			task := &indexpb.StatsTask{
				CollectionID:    s.collID,
				PartitionID:     s.partID,
				SegmentID:       s.segID,
				TargetSegmentID: s.segID,
				InsertChannel:   "ch1",
				TaskID:          s.taskID + 1000,
				SubJobType:      indexpb.StatsSubJob_TextIndexJob,
				State:           indexpb.JobState_JobStateInProgress,
				NodeID:          11,
			}
			origStatsTaskMeta := s.stm
			droppedStatsTasks := make([]int64, 0)
			statsCatalog := &mockeyDataCoordCatalog{}
			// saves succeed; stats task deletes are recorded
			mockDropStatsTask := mockey.Mock((*mockeyDataCoordCatalog).Update).To(
				func(_ *mockeyDataCoordCatalog, _ context.Context, actions ...metastore.UpdateAction) error {
					for _, action := range actions {
						if task, ok := action.Entry.(*indexpb.StatsTask); ok && action.Type == metastore.ActionDelete {
							droppedStatsTasks = append(droppedStatsTasks, task.GetTaskID())
						}
					}
					return nil
				}).Build()
			defer mockDropStatsTask.UnPatch()
			s.stm = &StatsTaskMeta{
				keyLock:         lock.NewKeyLock[UniqueID](),
				ctx:             context.Background(),
				catalog:         statsCatalog,
				tasks:           typeutil.NewConcurrentMap[UniqueID, *indexpb.StatsTask](),
				segmentID2Tasks: typeutil.NewConcurrentMap[string, *indexpb.StatsTask](),
			}
			s.NoError(s.stm.AddStatsTask(task))
			defer func() {
				s.stm = origStatsTaskMeta
			}()

			removedFiles := make([]string, 0)
			chunkManager := &mockeyChunkManager{}
			mockMultiRemove := mockey.Mock((*mockeyChunkManager).MultiRemove).To(
				func(_ *mockeyChunkManager, _ context.Context, filePaths []string) error {
					removedFiles = append(removedFiles, filePaths...)
					return nil
				}).Build()
			defer mockMultiRemove.UnPatch()
			origChunkManager := s.mt.ChunkManager
			s.mt.ChunkManager = chunkManager
			defer func() {
				s.mt.ChunkManager = origChunkManager
			}()

			result := &workerpb.StatsResult{
				TaskID:        task.GetTaskID(),
				State:         indexpb.JobState_JobStateFinished,
				CollectionID:  s.collID,
				PartitionID:   s.partID,
				SegmentID:     s.segID,
				Channel:       "ch1",
				BaseManifest:  oldManifest,
				Manifest:      resultManifest,
				TextStatsLogs: map[int64]*datapb.TextIndexStats{500: {Files: resultFiles}},
			}
			cluster := &mockeyStatsCluster{}
			mockQueryStats := mockey.Mock((*mockeyStatsCluster).QueryStats).Return(
				&workerpb.StatsResults{Results: []*workerpb.StatsResult{result}}, nil).Build()
			defer mockQueryStats.UnPatch()
			droppedWorkerTasks := make([]int64, 0)
			mockDropStats := mockey.Mock((*mockeyStatsCluster).DropStats).To(
				func(_ *mockeyStatsCluster, _ int64, taskID int64) error {
					droppedWorkerTasks = append(droppedWorkerTasks, taskID)
					return nil
				}).Build()
			defer mockDropStats.UnPatch()
			st := newStatsTask(task, 1, s.mt, s.stm, nil, nil, index.NewIndexEngineVersionManager())
			meta.DrainStatsBuildChForTest()
			defer meta.DrainStatsBuildChForTest()

			st.QueryTaskOnWorker(cluster)

			s.Equal(indexpb.JobState_JobStateNone, st.GetState())
			s.Nil(s.stm.GetStatsTaskBySegmentID(s.segID, indexpb.StatsSubJob_TextIndexJob))
			s.Equal([]UniqueID{s.segID}, meta.DrainStatsBuildChForTest(), "a rejected result must send the segment back to discovery")
			s.Equal([]int64{task.GetTaskID()}, droppedStatsTasks)
			s.Equal([]int64{task.GetTaskID()}, droppedWorkerTasks)
			if testCase.expectCleanup {
				s.ElementsMatch(resultFiles, removedFiles)
			} else {
				s.Empty(removedFiles)
			}
		})
	}
}

func (s *statsTaskSuite) installStatsTaskCollection(external bool) func() {
	origColl := s.mt.GetCollection(s.collID)
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{
				FieldID:  100,
				Name:     "pk",
				DataType: schemapb.DataType_Int64,
			},
		},
	}
	if external {
		schema.Fields[0].ExternalField = "pk"
	}
	s.mt.AddCollection(&meta.CollectionInfo{
		ID:     s.collID,
		Schema: schema,
	})
	return func() {
		if origColl != nil {
			s.mt.AddCollection(origColl)
		} else {
			s.mt.DropCollection(s.collID)
		}
	}
}

func (s *statsTaskSuite) installJSONStatsSegment(manifest string) func() {
	origSegment := s.mt.Segments.GetSegment(s.segID)
	origCatalog := s.mt.Catalog
	s.mt.Segments.SetSegment(s.segID, &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:             s.segID,
			CollectionID:   s.collID,
			PartitionID:    s.partID,
			InsertChannel:  "ch1",
			NumOfRows:      1024,
			State:          commonpb.SegmentState_Flushed,
			Level:          datapb.SegmentLevel_L1,
			ManifestPath:   manifest,
			StorageVersion: 3,
		},
	})
	return func() {
		if origSegment != nil {
			s.mt.Segments.SetSegment(s.segID, origSegment)
		} else {
			s.mt.Segments.DropSegment(s.segID)
		}
		s.mt.Catalog = origCatalog
	}
}

func (s *statsTaskSuite) newJSONStatsTask() *StatsTask {
	return newStatsTask(&indexpb.StatsTask{
		CollectionID:    s.collID,
		PartitionID:     s.partID,
		SegmentID:       s.segID,
		TargetSegmentID: s.segID,
		InsertChannel:   "ch1",
		TaskID:          s.taskID,
		SubJobType:      indexpb.StatsSubJob_JsonKeyIndexJob,
		State:           indexpb.JobState_JobStateInProgress,
	}, 1, s.mt, s.stm, nil, nil, index.NewIndexEngineVersionManager())
}

func (s *statsTaskSuite) newTextStatsTask() *StatsTask {
	return newStatsTask(&indexpb.StatsTask{
		CollectionID:    s.collID,
		PartitionID:     s.partID,
		SegmentID:       s.segID,
		TargetSegmentID: s.segID,
		InsertChannel:   "ch1",
		TaskID:          s.taskID,
		SubJobType:      indexpb.StatsSubJob_TextIndexJob,
		State:           indexpb.JobState_JobStateInProgress,
	}, 1, s.mt, s.stm, nil, nil, index.NewIndexEngineVersionManager())
}

// TestPrepareJobRequest tests edge cases of prepareJobRequest
func (s *statsTaskSuite) TestPrepareJobRequest() {
	st := newStatsTask(&indexpb.StatsTask{
		TaskID:     s.taskID,
		SegmentID:  s.segID,
		SubJobType: indexpb.StatsSubJob_JsonKeyIndexJob,
		State:      indexpb.JobState_JobStateInit,
	}, 1, s.mt, s.stm, nil, nil, index.NewIndexEngineVersionManager())

	segment := &meta.SegmentInfo{
		SegmentInfo: &datapb.SegmentInfo{
			ID:            s.segID,
			CollectionID:  s.collID,
			PartitionID:   s.partID,
			InsertChannel: "test-channel",
			NumOfRows:     1000,
		},
	}

	s.Run("get collection failed", func() {
		// Create a handler that returns nil collection
		handler := meta.NewNMockHandler(s.T())
		handler.EXPECT().GetCollection(mock.Anything, s.collID).Return(nil, errors.New("collection not found"))
		st.handler = handler

		_, err := st.prepareJobRequest(context.Background(), segment)
		s.Error(err)
		s.Contains(err.Error(), "failed to get collection info")
	})

	s.Run("nil schema", func() {
		handler := meta.NewNMockHandler(s.T())
		handler.EXPECT().GetCollection(mock.Anything, s.collID).Return(&meta.CollectionInfo{
			Schema: nil,
		}, nil)
		st.handler = handler

		_, err := st.prepareJobRequest(context.Background(), segment)
		s.Error(err)
		s.Contains(err.Error(), "collection schema is nil or has no fields")
	})

	s.Run("empty schema fields", func() {
		handler := meta.NewNMockHandler(s.T())
		handler.EXPECT().GetCollection(mock.Anything, s.collID).Return(&meta.CollectionInfo{
			Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{}},
		}, nil)
		st.handler = handler

		_, err := st.prepareJobRequest(context.Background(), segment)
		s.Error(err)
		s.Contains(err.Error(), "collection schema is nil or has no fields")
	})

	s.Run("allocation failure", func() {
		// Create a handler with valid collection
		collection := &meta.CollectionInfo{
			Schema: meta.NewTestSchema(),
			Properties: []*commonpb.KeyValuePair{
				{Key: common.CollectionTTLConfigKey, Value: "3600"},
			},
		}

		handler := meta.NewNMockHandler(s.T())
		handler.EXPECT().GetCollection(mock.Anything, mock.Anything).Return(collection, nil)

		// Create allocator that fails
		ac := allocator.NewMockAllocator(s.T())
		ac.EXPECT().AllocN(mock.Anything).Return(int64(0), int64(0), errors.New("allocation failed"))

		st.handler = handler
		st.allocator = ac

		_, err := st.prepareJobRequest(context.Background(), segment)
		s.Error(err)
		s.Contains(err.Error(), "failed to allocate log IDs")
	})

	s.Run("success case", func() {
		// Create a handler with valid collection
		collection := &meta.CollectionInfo{
			Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
				{FieldID: 101, DataType: schemapb.DataType_JSON},
			}},
			Properties: []*commonpb.KeyValuePair{
				{Key: common.CollectionTTLConfigKey, Value: "3600"},
			},
		}

		handler := meta.NewNMockHandler(s.T())
		handler.EXPECT().GetCollection(mock.Anything, s.collID).Return(collection, nil)

		// Create successful allocator
		ac := allocator.NewMockAllocator(s.T())
		startID, endID := int64(1000), int64(2000)
		ac.EXPECT().AllocN(mock.Anything).Return(startID, endID, nil)

		st.handler = handler
		st.allocator = ac

		// Add binlogs and deltalogs to the segment
		segment.Binlogs = []*datapb.FieldBinlog{
			{FieldID: 101, Binlogs: []*datapb.Binlog{{LogPath: "binlog1", MemorySize: 384 << 20}}},
		}
		segment.Deltalogs = []*datapb.FieldBinlog{
			{FieldID: 1, Binlogs: []*datapb.Binlog{{LogPath: "deltalog1"}}},
		}

		req, err := st.prepareJobRequest(context.Background(), segment)
		s.NoError(err)
		s.NotNil(req)

		// Verify request fields
		s.True(req.GetEnableManifestDelta())
		s.Equal(s.taskID, req.TaskID)
		s.Equal(s.collID, req.CollectionID)
		s.Equal(s.partID, req.PartitionID)
		s.Equal(s.segID, req.SegmentID)
		s.Equal(startID, req.StartLogID)
		s.Equal(endID, req.EndLogID)
		s.Equal(int64(1000), req.NumRows)
		// The dictionary floor applies only to admission.
		s.EqualValues(384<<20, req.GetReadBasisBytes())
	})
}

func (s *statsTaskSuite) TestObsoleteTaskRetiresBeforeAdmission() {
	for _, missing := range []bool{false, true} {
		s.Run(fmt.Sprint(missing), func() {
			mt, stm := s.newMeta()
			st := newStatsTask(stm.GetStatsTask(s.taskID), 1, mt, stm, nil, nil, nil)
			// Cache a deliberately oversized estimate while the segment is live.
			st.resource.Get(func() (taskcommon.Resource, bool) {
				return taskcommon.Resource{CPU: 1, Memory: 100 << 30}, true
			})
			s.False(st.CanCompleteOnCoordinator())
			s.Equal(globalTask.LocalNeedsWorker, st.CompleteOnCoordinator(context.Background(), nil), "a buildable task still needs a worker")
			if missing {
				mt.Segments.DropSegment(s.segID)
			} else {
				mt.Segments.GetSegment(s.segID).State = commonpb.SegmentState_Dropped
			}
			price := st.GetTaskResource()
			s.Less(price.Memory, int64(100<<30))
			catalog := catalogmocks.NewGenericCatalog(s.T())
			stm.catalog = catalog
			catalog.EXPECT().Update(mock.Anything, catalogmocks.DropOf(metastore.StatsTaskType)).Return(errors.New("metadata unavailable")).Once()
			s.True(st.CanCompleteOnCoordinator())
			s.Equal(globalTask.LocalRetry, st.CompleteOnCoordinator(context.Background(), nil))
			s.Equal(indexpb.JobState_JobStateInit, st.GetState())
			s.NotNil(stm.GetStatsTask(s.taskID))
			catalog.EXPECT().Update(mock.Anything, catalogmocks.DropOf(metastore.StatsTaskType)).Return(nil).Once()
			s.True(st.CanCompleteOnCoordinator())
			s.Equal(globalTask.LocalCompleted, st.CompleteOnCoordinator(context.Background(), nil))
			s.Equal(indexpb.JobState_JobStateNone, st.GetState())
			s.Nil(stm.GetStatsTask(s.taskID))
		})
	}
}

func (s *statsTaskSuite) TestCoordinatorCompletionDeadlineReachesCatalog() {
	mt, stm := s.newMeta()
	st := newStatsTask(stm.GetStatsTask(s.taskID), 1, mt, stm, nil, nil, nil)
	mt.Segments.DropSegment(s.segID)
	s.True(st.CanCompleteOnCoordinator())
	catalog := catalogmocks.NewGenericCatalog(s.T())
	stm.catalog = catalog
	catalog.EXPECT().Update(mock.Anything, catalogmocks.DropOf(metastore.StatsTaskType)).RunAndReturn(func(ctx context.Context, _ ...metastore.UpdateAction) error {
		_, deadline := ctx.Deadline()
		s.True(deadline)
		<-ctx.Done()
		return ctx.Err()
	}).Once()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	version := st.GetVersion()
	st.CompleteOnCoordinator(ctx, nil)
	s.Equal(indexpb.JobState_JobStateInit, st.GetState())
	s.Equal(version, st.GetVersion())
	s.NotNil(stm.GetStatsTask(s.taskID))
}

func (s *statsTaskSuite) TestQueryTaskForPublication_DecouplesAndRetries() {
	setInitialState := func(stm *StatsTaskMeta, state indexpb.JobState) *indexpb.StatsTask {
		t := stm.GetStatsTask(s.taskID)
		cloned := &indexpb.StatsTask{
			CollectionID:  t.GetCollectionID(),
			PartitionID:   t.GetPartitionID(),
			SegmentID:     t.GetSegmentID(),
			InsertChannel: t.GetInsertChannel(),
			TaskID:        t.GetTaskID(),
			SubJobType:    t.GetSubJobType(),
			Version:       t.GetVersion(),
			NodeID:        100,
			State:         state,
		}
		stm.tasks.Insert(s.taskID, cloned)
		return cloned
	}

	s.Run("finished result deferred to async callback and retries transient failure", func() {
		mt, stm := s.newMeta()
		taskProto := setInitialState(stm, indexpb.JobState_JobStateInProgress)

		catalog := catalogmocks.NewGenericCatalog(s.T())
		stm.catalog = catalog
		mt.Catalog = catalog

		st := newStatsTask(taskProto, 1, mt, stm, nil, nil, nil)
		st.ctx = context.Background()

		cluster := session.NewMockCluster(s.T())
		res := &workerpb.StatsResults{
			Results: []*workerpb.StatsResult{{
				TaskID:       s.taskID,
				State:        indexpb.JobState_JobStateFinished,
				CollectionID: s.collID,
				PartitionID:  s.partID,
				SegmentID:    s.segID,
				JsonKeyStatsLogs: map[int64]*datapb.JsonKeyStats{
					101: {FieldID: 101, BuildID: s.taskID, Version: 1, Files: []string{"file1"}},
				},
			}},
		}
		cluster.EXPECT().QueryStats(int64(100), mock.Anything).Return(res, nil).Twice()

		// Synchronous poll returns a callback without mutating meta yet.
		publish := st.QueryTaskForPublication(cluster)
		s.NotNil(publish)
		s.Equal(indexpb.JobState_JobStateInProgress, st.GetState())

		// First publication fails transiently; state remains InProgress and worker is not dropped.
		catalog.EXPECT().Update(mock.Anything, mock.Anything).Return(merr.ErrServiceUnavailable).Once()
		publish()
		s.Equal(indexpb.JobState_JobStateInProgress, st.GetState())
		cluster.AssertNotCalled(s.T(), "DropStats", mock.Anything, mock.Anything)

		// Second poll & publication succeeds (1 segment update + 1 stats task state update).
		publish2 := st.QueryTaskForPublication(cluster)
		s.NotNil(publish2)
		catalog.EXPECT().Update(mock.Anything, mock.Anything).Return(nil).Twice()
		publish2()
		s.Equal(indexpb.JobState_JobStateFinished, st.GetState())
	})

	s.Run("recovered Retry flips to InProgress only on transient error and respects ManifestCommitOutcome", func() {
		for _, tc := range []struct {
			name         string
			err          error
			wantState    indexpb.JobState
			expectFailed bool
		}{
			{name: "transient service unavailable preserves worker result", err: merr.ErrServiceUnavailable, wantState: indexpb.JobState_JobStateInProgress},
			{name: "transient loon error preserves worker result", err: merr.Wrap(objectstorage.ErrLoonTransient, "throttled"), wantState: indexpb.JobState_JobStateInProgress},
			{name: "NOT_COMMITTED with ErrLoonTransient preserves worker result", err: &packed.ManifestCommitError{Outcome: packed.ManifestNotCommitted, Err: objectstorage.ErrLoonTransient}, wantState: indexpb.JobState_JobStateInProgress},
			{name: "UNKNOWN with ErrLoonPermanent must not mark Failed", err: &packed.ManifestCommitError{Outcome: packed.ManifestCommitUnknown, Err: objectstorage.ErrLoonPermanent}, wantState: indexpb.JobState_JobStateRetry},
			{name: "bare ErrLoonPermanent without NOT_COMMITTED proof must not mark Failed", err: objectstorage.ErrLoonPermanent, wantState: indexpb.JobState_JobStateRetry},
			{name: "deadline exceeded preserves worker result", err: context.DeadlineExceeded, wantState: indexpb.JobState_JobStateInProgress},
			{name: "context canceled does not mark Failed", err: context.Canceled, wantState: indexpb.JobState_JobStateRetry},
			{name: "generic ResourceExhausted quota is not permanent request-too-large", err: status.Error(codes.ResourceExhausted, "etcdserver: mvcc: database space exceeded"), wantState: indexpb.JobState_JobStateRetry},
			{name: "ambiguous error keeps Retry without failing", err: errors.New("ambiguous transport error"), wantState: indexpb.JobState_JobStateRetry},
			{name: "NOT_COMMITTED with ErrLoonPermanent marks Failed", err: &packed.ManifestCommitError{Outcome: packed.ManifestNotCommitted, Err: objectstorage.ErrLoonPermanent}, wantState: indexpb.JobState_JobStateFailed, expectFailed: true},
			{name: "permanent etcd request too large marks Failed", err: rpctypes.ErrRequestTooLarge, wantState: indexpb.JobState_JobStateFailed, expectFailed: true},
			{name: "stringified etcd request too large marks Failed", err: merr.WrapErrIoFailedReason(rpctypes.ErrRequestTooLarge.Error()), wantState: indexpb.JobState_JobStateFailed, expectFailed: true},
			{name: "permanent input error marks Failed", err: merr.ErrParameterInvalid, wantState: indexpb.JobState_JobStateFailed, expectFailed: true},
		} {
			s.Run(tc.name, func() {
				mt, stm := s.newMeta()
				taskProto := setInitialState(stm, indexpb.JobState_JobStateRetry)
				catalog := catalogmocks.NewGenericCatalog(s.T())
				stm.catalog = catalog
				mt.Catalog = catalog

				st := newStatsTask(taskProto, 1, mt, stm, nil, nil, nil)
				st.ctx = context.Background()

				cluster := session.NewMockCluster(s.T())
				cluster.EXPECT().QueryStats(int64(100), mock.Anything).Return(&workerpb.StatsResults{
					Results: []*workerpb.StatsResult{{
						TaskID:       s.taskID,
						State:        indexpb.JobState_JobStateFinished,
						CollectionID: s.collID,
						PartitionID:  s.partID,
						SegmentID:    s.segID,
						JsonKeyStatsLogs: map[int64]*datapb.JsonKeyStats{
							101: {FieldID: 101, BuildID: s.taskID, Version: 1, Files: []string{"file1"}},
						},
					}},
				}, nil).Once()

				publish := st.QueryTaskForPublication(cluster)
				s.NotNil(publish)
				catalog.EXPECT().Update(mock.Anything, mock.Anything).Return(tc.err).Once()
				if tc.expectFailed {
					catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.StatsTaskType)).Return(nil).Once()
				}
				publish()
				s.Equal(tc.wantState, st.GetState())
			})
		}
	})

	s.Run("inProgress permanent uncommitted error marks Failed and frees slot while transient uncommitted retries", func() {
		mt, stm := s.newMeta()
		taskProto := setInitialState(stm, indexpb.JobState_JobStateInProgress)
		catalog := catalogmocks.NewGenericCatalog(s.T())
		stm.catalog = catalog
		mt.Catalog = catalog

		st := newStatsTask(taskProto, 1, mt, stm, nil, nil, nil)
		st.ctx = context.Background()

		cluster := session.NewMockCluster(s.T())
		res := &workerpb.StatsResults{
			Results: []*workerpb.StatsResult{{
				TaskID:       s.taskID,
				State:        indexpb.JobState_JobStateFinished,
				CollectionID: s.collID,
				PartitionID:  s.partID,
				SegmentID:    s.segID,
				JsonKeyStatsLogs: map[int64]*datapb.JsonKeyStats{
					101: {FieldID: 101, BuildID: s.taskID, Version: 1, Files: []string{"file1"}},
				},
			}},
		}
		cluster.EXPECT().QueryStats(int64(100), mock.Anything).Return(res, nil).Twice()

		// First attempt hits definitively uncommitted transient ErrLoonTransient:
		// stays InProgress without setting hadAmbiguousPublish or dropping worker job.
		pub1 := st.QueryTaskForPublication(cluster)
		s.NotNil(pub1)
		catalog.EXPECT().Update(mock.Anything, mock.Anything).Return(
			&packed.ManifestCommitError{Outcome: packed.ManifestNotCommitted, Err: objectstorage.ErrLoonTransient},
		).Once()
		pub1()
		s.Equal(indexpb.JobState_JobStateInProgress, st.GetState())
		s.False(st.hadAmbiguousPublish.Load())

		// Second attempt hits ErrRequestTooLarge: persists Failed so finishCheck drops worker task and frees slot.
		pub2 := st.QueryTaskForPublication(cluster)
		s.NotNil(pub2)
		catalog.EXPECT().Update(mock.Anything, mock.Anything).Return(rpctypes.ErrRequestTooLarge).Once()
		catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.StatsTaskType)).Return(nil).Once()
		pub2()
		s.Equal(indexpb.JobState_JobStateFailed, st.GetState())
	})

	s.Run("failed state published asynchronously with cancelable ctx", func() {
		mt, stm := s.newMeta()
		taskProto := setInitialState(stm, indexpb.JobState_JobStateInProgress)
		catalog := catalogmocks.NewGenericCatalog(s.T())
		stm.catalog = catalog

		ctx, cancel := context.WithCancel(context.Background())
		st := newStatsTask(taskProto, 1, mt, stm, nil, nil, nil)
		st.ctx = ctx

		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().QueryStats(int64(100), mock.Anything).Return(&workerpb.StatsResults{
			Results: []*workerpb.StatsResult{{
				TaskID:     s.taskID,
				State:      indexpb.JobState_JobStateFailed,
				FailReason: "boom",
			}},
		}, nil).Once()

		publish := st.QueryTaskForPublication(cluster)
		s.NotNil(publish)
		s.Equal(indexpb.JobState_JobStateInProgress, st.GetState())

		// Cancel context before publication runs; skips starting terminal Failed KV write.
		cancel()
		publish()
		catalog.AssertNotCalled(s.T(), "Update", mock.Anything, mock.Anything)
		s.Equal(indexpb.JobState_JobStateInProgress, st.GetState())
	})

	s.Run("stale result discarded inside async callback", func() {
		mt, stm := s.newMeta()
		taskProto := setInitialState(stm, indexpb.JobState_JobStateInProgress)
		seg := mt.Segments.GetSegment(s.segID).Clone()
		seg.ManifestPath = `{"base_path":"root/1/2/3","ver":2}`
		mt.Segments.SetSegment(s.segID, seg)

		catalog := catalogmocks.NewGenericCatalog(s.T())
		stm.catalog = catalog
		mt.Catalog = catalog

		st := newStatsTask(taskProto, 1, mt, stm, nil, nil, nil)
		st.ctx = context.Background()

		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().QueryStats(int64(100), mock.Anything).Return(&workerpb.StatsResults{
			Results: []*workerpb.StatsResult{{
				TaskID:       s.taskID,
				State:        indexpb.JobState_JobStateFinished,
				CollectionID: s.collID,
				PartitionID:  s.partID,
				SegmentID:    s.segID,
				BaseManifest: `{"base_path":"root/1/2/3","ver":1}`,
				JsonKeyStatsLogs: map[int64]*datapb.JsonKeyStats{
					101: {FieldID: 101, BuildID: s.taskID, Version: 1, Files: []string{"file1"}},
				},
			}},
		}, nil).Once()

		publish := st.QueryTaskForPublication(cluster)
		s.NotNil(publish)
		// Neither DropStats nor DropStatsTask runs during synchronous poll.
		cluster.AssertNotCalled(s.T(), "DropStats", mock.Anything, mock.Anything)
		s.NotNil(stm.GetStatsTask(s.taskID))

		cluster.EXPECT().DropStats(int64(100), s.taskID).Return(nil).Once()
		catalog.EXPECT().Update(mock.Anything, catalogmocks.DropOf(metastore.StatsTaskType)).Return(nil).Once()
		publish()
		s.Equal(indexpb.JobState_JobStateNone, st.GetState())
		s.Nil(stm.GetStatsTask(s.taskID))
	})
}

func (s *statsTaskSuite) TestCreateTaskOnWorker_FreshOpContextAndCompensation() {
	s.Run("InProgress write uses lifecycle ctx without short RequestTimeoutSeconds truncation", func() {
		origTimeout := Params.DataCoordCfg.RequestTimeoutSeconds.SwapTempValue("1")
		defer Params.DataCoordCfg.RequestTimeoutSeconds.SwapTempValue(origTimeout)

		mt, stm := s.newMeta()
		catalog := catalogmocks.NewGenericCatalog(s.T())
		stm.catalog = catalog
		mt.Catalog = catalog

		handler := meta.NewNMockHandler(s.T())
		handler.EXPECT().GetCollection(mock.Anything, s.collID).RunAndReturn(func(ctx context.Context, _ int64) (*meta.CollectionInfo, error) {
			// Exhaust the preparation timeout budget before CreateStats runs.
			<-ctx.Done()
			return &meta.CollectionInfo{
				ID: s.collID,
				Schema: &schemapb.CollectionSchema{
					Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64}},
				},
			}, nil
		}).Once()
		alloc := allocator.NewMockAllocator(s.T())
		alloc.EXPECT().AllocN(mock.Anything).Return(int64(1), int64(100), nil).Once()

		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().CreateStats(int64(10), mock.Anything, mock.Anything).Return(nil).Once()

		// UpdateVersion (1st Save) + UpdateTaskStateWithContext(InProgress) (2nd Save):
		// KV write must NOT carry the short 1s RequestTimeoutSeconds deadline.
		catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.StatsTaskType)).RunAndReturn(func(gotCtx context.Context, _ ...metastore.UpdateAction) error {
			s.NoError(gotCtx.Err())
			_, hasDeadline := gotCtx.Deadline()
			s.False(hasDeadline, "post-CreateStats KV write must use lifecycle ctx so etcd's own requestTimeout applies")
			return nil
		}).Twice()

		st := newStatsTask(stm.GetStatsTask(s.taskID), 1, mt, stm, handler, alloc, index.NewIndexEngineVersionManager())
		st.ctx = context.Background()
		st.CreateTaskOnWorker(10, cluster, st.GetTaskResource())
		s.Equal(indexpb.JobState_JobStateInProgress, st.GetState())
	})

	s.Run("InProgress write failure resets to Init clearing NodeID only when DropStats succeeds", func() {
		for _, dropErr := range []error{nil, errors.New("worker unreachable")} {
			name := "drop_succeeds_resets_init"
			if dropErr != nil {
				name = "drop_fails_keeps_in_progress"
			}
			s.Run(name, func() {
				mt, stm := s.newMeta()
				catalog := catalogmocks.NewGenericCatalog(s.T())
				stm.catalog = catalog
				mt.Catalog = catalog

				handler := meta.NewNMockHandler(s.T())
				handler.EXPECT().GetCollection(mock.Anything, s.collID).Return(&meta.CollectionInfo{
					ID: s.collID,
					Schema: &schemapb.CollectionSchema{
						Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64}},
					},
				}, nil).Once()
				alloc := allocator.NewMockAllocator(s.T())
				alloc.EXPECT().AllocN(mock.Anything).Return(int64(1), int64(100), nil).Once()

				cluster := session.NewMockCluster(s.T())
				cluster.EXPECT().CreateStats(int64(10), mock.Anything, mock.Anything).Return(nil).Once()
				cluster.EXPECT().DropStats(int64(10), s.taskID).Return(dropErr).Once()

				// 1st Save: UpdateVersion succeeds (persists NodeID=10)
				catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.StatsTaskType)).Return(nil).Once()
				// 2nd Save: UpdateTaskStateWithContext(InProgress) fails
				catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.StatsTaskType)).Return(merr.ErrServiceUnavailable).Once()
				if dropErr == nil {
					// 3rd Save: resetTask writes Init with NodeID=0 using lifecycle ctx
					catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.StatsTaskType)).RunAndReturn(func(gotCtx context.Context, _ ...metastore.UpdateAction) error {
						s.NoError(gotCtx.Err())
						return nil
					}).Once()
				}

				st := newStatsTask(stm.GetStatsTask(s.taskID), 1, mt, stm, handler, alloc, index.NewIndexEngineVersionManager())
				st.ctx = context.Background()
				st.CreateTaskOnWorker(10, cluster, st.GetTaskResource())
				if dropErr == nil {
					s.Equal(indexpb.JobState_JobStateInit, st.GetState())
					s.Zero(st.GetNodeID())
					s.Zero(stm.GetStatsTask(s.taskID).GetNodeID())
				} else {
					s.Equal(indexpb.JobState_JobStateInProgress, st.GetState())
					s.Equal(int64(10), st.GetNodeID())
					s.Equal(int64(10), stm.GetStatsTask(s.taskID).GetNodeID())
				}
			})
		}
	})
}

func (s *statsTaskSuite) TestPublishFinishedResult_AmbiguousPublishStaysInProgressConservatively() {
	setup := func() (*StatsTask, *meta.Meta, *StatsTaskMeta, *catalogmocks.GenericCatalog, *workerpb.StatsResult, string, string) {
		root := s.T().TempDir()
		cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
		basePath := filepath.Join(root, fmt.Sprintf("insert_log/%d/%d/%d", s.collID, s.partID, s.segID))
		v1Manifest := packed.MarshalManifestPath(basePath, 1)
		statsDir := filepath.Join(basePath, "_stats/json_stats.500/shared_key_index")
		s.Require().NoError(os.MkdirAll(statsDir, 0o755))

		committedFile := filepath.Join(statsDir, "late_committed_uuid.parquet")
		s.Require().NoError(os.WriteFile(committedFile, []byte("live-v2"), 0o600))

		mt, stm := s.newMeta()
		mt.ChunkManager = cm
		collSchema := &schemapb.CollectionSchema{
			ExternalSource: "s3://external",
			ExternalSpec:   `{"format":"parquet"}`,
			Fields: []*schemapb.FieldSchema{
				{FieldID: 500, Name: "json", DataType: schemapb.DataType_JSON, ExternalField: "col_json"},
			},
		}
		s.Require().True(typeutil.IsExternalCollection(collSchema))
		mt.AddCollection(&meta.CollectionInfo{ID: s.collID, Schema: collSchema})

		cachedSeg := mt.Segments.GetSegment(s.segID).Clone()
		cachedSeg.State = commonpb.SegmentState_Flushed
		cachedSeg.StorageVersion = storage.StorageV3
		cachedSeg.ManifestPath = v1Manifest
		cachedSeg.JsonKeyStats = nil
		mt.Segments.SetSegment(s.segID, cachedSeg)

		catalog := catalogmocks.NewGenericCatalog(s.T())
		stm.catalog = catalog
		mt.Catalog = catalog
		taskProto := &indexpb.StatsTask{
			CollectionID: s.collID,
			PartitionID:  s.partID,
			SegmentID:    s.segID,
			TaskID:       s.taskID,
			Version:      1,
			SubJobType:   indexpb.StatsSubJob_JsonKeyIndexJob,
			NodeID:       100,
			State:        indexpb.JobState_JobStateInProgress,
			CanRecycle:   true,
		}
		stm.tasks.Insert(s.taskID, proto.Clone(taskProto).(*indexpb.StatsTask))
		st := newStatsTask(proto.Clone(taskProto).(*indexpb.StatsTask), 1, mt, stm, nil, nil, nil)
		st.ctx = context.Background()
		s.Require().True(st.shouldCleanupRejectedStatsResultFiles())

		result := &workerpb.StatsResult{
			TaskID:       s.taskID,
			State:        indexpb.JobState_JobStateFinished,
			CollectionID: s.collID,
			PartitionID:  s.partID,
			SegmentID:    s.segID,
			BaseManifest: v1Manifest,
			JsonKeyStatsLogs: map[int64]*datapb.JsonKeyStats{
				500: {
					FieldID:                500,
					BuildID:                s.taskID,
					Version:                1,
					JsonKeyStatsDataFormat: common.JSONStatsDataFormatVersion,
					Files:                  []string{"shared_key_index/late_committed_uuid.parquet"},
				},
			},
		}
		return st, mt, stm, catalog, result, v1Manifest, committedFile
	}

	s.Run("round 1 timeout followed by round 2 NotCommitted permanent stays InProgress with zero deletions and zero cache mutation", func() {
		st, mt, _, _, result, v1Manifest, committedFile := setup()

		var removeCalls, notifyCalls int
		mockRemove := mockey.Mock((*storage.LocalChunkManager).Remove).To(
			func(_ *storage.LocalChunkManager, _ context.Context, _ string) error {
				removeCalls++
				return nil
			},
		).Build()
		defer mockRemove.UnPatch()

		mockNotify := mockey.Mock((*meta.Meta).NotifyQueryViewSegmentUpdates).To(
			func(_ *meta.Meta, _ context.Context, _ []*meta.SegmentInfo) {
				notifyCalls++
			},
		).Build()
		defer mockNotify.UnPatch()

		// Round 1: ambiguous deadline exceeded -> marks hadAmbiguousPublish = true.
		mockCommitTimeout := mockey.Mock((*meta.Meta).CommitSegmentManifest).Return(context.DeadlineExceeded).Build()
		st.publishFinishedResult(context.Background(), session.NewMockCluster(s.T()), result)
		mockCommitTimeout.UnPatch()
		s.True(st.hadAmbiguousPublish.Load())
		s.Equal(indexpb.JobState_JobStateInProgress, st.GetState())

		// Round 2: NotCommitted + ErrLoonPermanent after prior ambiguous publish
		// MUST stay InProgress, perform zero deletions, and NEVER mutate the
		// in-memory segment cache.
		mockCommitPerm := mockey.Mock((*meta.Meta).CommitSegmentManifest).Return(
			&packed.ManifestCommitError{Outcome: packed.ManifestNotCommitted, Err: objectstorage.ErrLoonPermanent},
		).Build()
		defer mockCommitPerm.UnPatch()

		st.publishFinishedResult(context.Background(), session.NewMockCluster(s.T()), result)
		s.Equal(indexpb.JobState_JobStateInProgress, st.GetState())
		s.Equal(0, removeCalls, "hadAmbiguousPublish must delete zero files")
		s.Equal(0, notifyCalls, "hadAmbiguousPublish must never mutate or notify segment cache")
		s.Equal(v1Manifest, mt.Segments.GetSegment(s.segID).GetManifestPath(), "in-memory segment cache must remain untouched")
		s.Nil(mt.Segments.GetSegment(s.segID).GetJsonKeyStats())
		_, err := os.Stat(committedFile)
		s.NoError(err)
	})

	s.Run("recovered task with hadAmbiguousPublish hitting NotCommitted permanent stays InProgress with zero deletions and zero cache mutation", func() {
		st, mt, _, _, result, v1Manifest, committedFile := setup()
		st.hadAmbiguousPublish.Store(true)

		var removeCalls, notifyCalls int
		mockCommitPerm := mockey.Mock((*meta.Meta).CommitSegmentManifest).Return(
			&packed.ManifestCommitError{Outcome: packed.ManifestNotCommitted, Err: objectstorage.ErrLoonPermanent},
		).Build()
		defer mockCommitPerm.UnPatch()
		mockRemove := mockey.Mock((*storage.LocalChunkManager).Remove).To(
			func(_ *storage.LocalChunkManager, _ context.Context, _ string) error {
				removeCalls++
				return nil
			},
		).Build()
		defer mockRemove.UnPatch()
		mockNotify := mockey.Mock((*meta.Meta).NotifyQueryViewSegmentUpdates).To(
			func(_ *meta.Meta, _ context.Context, _ []*meta.SegmentInfo) {
				notifyCalls++
			},
		).Build()
		defer mockNotify.UnPatch()

		st.publishFinishedResult(context.Background(), session.NewMockCluster(s.T()), result)
		s.Equal(indexpb.JobState_JobStateInProgress, st.GetState())
		s.Equal(0, removeCalls)
		s.Equal(0, notifyCalls)
		s.Equal(v1Manifest, mt.Segments.GetSegment(s.segID).GetManifestPath())
		_, err := os.Stat(committedFile)
		s.NoError(err)
	})
}

func (s *statsTaskSuite) TestReconcileAmbiguousStateWrite_BeforeWorkerQueryAndReset() {
	setup := func() (*StatsTask, *StatsTaskMeta, *catalogmocks.GenericCatalog) {
		mt, stm := s.newMeta()
		catalog := catalogmocks.NewGenericCatalog(s.T())
		stm.catalog = catalog
		mt.Catalog = catalog

		taskProto := &indexpb.StatsTask{
			CollectionID: s.collID,
			PartitionID:  s.partID,
			SegmentID:    s.segID,
			TaskID:       s.taskID,
			Version:      2,
			SubJobType:   indexpb.StatsSubJob_JsonKeyIndexJob,
			NodeID:       100,
			State:        indexpb.JobState_JobStateInProgress,
			CanRecycle:   true,
		}
		stm.tasks.Insert(s.taskID, proto.Clone(taskProto).(*indexpb.StatsTask))

		st := newStatsTask(proto.Clone(taskProto).(*indexpb.StatsTask), 1, mt, stm, nil, nil, nil)
		st.ctx = context.Background()
		st.hadAmbiguousStateWrite.Store(true)
		return st, stm, catalog
	}

	durableFailed := func() *indexpb.StatsTask {
		return &indexpb.StatsTask{
			CollectionID: s.collID,
			PartitionID:  s.partID,
			SegmentID:    s.segID,
			TaskID:       s.taskID,
			Version:      2,
			SubJobType:   indexpb.StatsSubJob_JsonKeyIndexJob,
			NodeID:       100,
			State:        indexpb.JobState_JobStateFailed,
			FailReason:   "permanent uncommitted error",
			CanRecycle:   true,
		}
	}

	// Verify all three worker-error/reset paths (DN down ErrNodeNotFound, Retry, None)
	// are intercepted at QueryTaskForPublication entry before QueryStats or resetTask.
	for _, scenario := range []string{"dn_down_ErrNodeNotFound", "worker_Retry", "worker_None"} {
		s.Run(scenario, func() {
			st, stm, catalog := setup()
			cluster := session.NewMockCluster(s.T())
			catalog.EXPECT().Get(mock.Anything, metastore.StatsTaskType, []string{fmt.Sprintf("%d", s.taskID)}).Return(
				durableFailed(), metastore.Revision(5), nil,
			).Once()

			pub := st.QueryTaskForPublication(cluster)
			s.Nil(pub)
			s.Equal(indexpb.JobState_JobStateFailed, st.GetState())
			s.Equal(indexpb.JobState_JobStateFailed, stm.GetStatsTask(s.taskID).GetState())
			s.False(st.hadAmbiguousStateWrite.Load())
			cluster.AssertNotCalled(s.T(), "QueryStats", mock.Anything, mock.Anything)
			cluster.AssertNotCalled(s.T(), "DropStats", mock.Anything, mock.Anything)
		})
	}

	s.Run("durable read failure keeps InProgress and blocks resetTask without writing Init", func() {
		st, stm, catalog := setup()
		cluster := session.NewMockCluster(s.T())
		catalog.EXPECT().Get(mock.Anything, metastore.StatsTaskType, []string{fmt.Sprintf("%d", s.taskID)}).Return(
			nil, metastore.Revision(0), merr.ErrServiceUnavailable,
		).Twice()

		pub := st.QueryTaskForPublication(cluster)
		s.Nil(pub)
		s.Equal(indexpb.JobState_JobStateInProgress, st.GetState())
		s.True(st.hadAmbiguousStateWrite.Load())
		cluster.AssertNotCalled(s.T(), "QueryStats", mock.Anything, mock.Anything)

		// Direct resetTask also reconciles and refuses to overwrite etcd on read failure.
		st.resetTask(context.Background(), "worker gone")
		s.Equal(indexpb.JobState_JobStateInProgress, st.GetState())
		s.Equal(indexpb.JobState_JobStateInProgress, stm.GetStatsTask(s.taskID).GetState())
	})

	s.Run("direct resetTask reconciles durable Failed without overwriting back to Init", func() {
		st, stm, catalog := setup()
		catalog.EXPECT().Get(mock.Anything, metastore.StatsTaskType, []string{fmt.Sprintf("%d", s.taskID)}).Return(
			durableFailed(), metastore.Revision(6), nil,
		).Once()

		st.resetTask(context.Background(), "worker returned Retry/None")
		s.Equal(indexpb.JobState_JobStateFailed, st.GetState())
		s.Equal(indexpb.JobState_JobStateFailed, stm.GetStatsTask(s.taskID).GetState())
		s.False(st.hadAmbiguousStateWrite.Load())
	})

	s.Run("when durable state is still InProgress, clears flag and proceeds to worker query", func() {
		st, stm, catalog := setup()
		durableInProgress := proto.Clone(stm.GetStatsTask(s.taskID)).(*indexpb.StatsTask)
		catalog.EXPECT().Get(mock.Anything, metastore.StatsTaskType, []string{fmt.Sprintf("%d", s.taskID)}).Return(
			durableInProgress, metastore.Revision(6), nil,
		).Once()
		cluster := session.NewMockCluster(s.T())
		cluster.EXPECT().QueryStats(int64(100), mock.Anything).Return(&workerpb.StatsResults{
			Results: []*workerpb.StatsResult{{TaskID: s.taskID, State: indexpb.JobState_JobStateInProgress}},
		}, nil).Once()

		s.Nil(st.QueryTaskForPublication(cluster))
		s.False(st.hadAmbiguousStateWrite.Load())
		s.Equal(indexpb.JobState_JobStateInProgress, st.GetState())
	})
}

func (s *statsTaskSuite) TestQueryTaskForPublication_SetJobInfoUsesLifecycleContextWithoutShortTimeout() {
	origTimeout := Params.DataCoordCfg.RequestTimeoutSeconds.SwapTempValue("1")
	defer Params.DataCoordCfg.RequestTimeoutSeconds.SwapTempValue(origTimeout)

	for _, isV3 := range []bool{false, true} {
		name := "v2_UpdateSegmentsInfo"
		if isV3 {
			name = "v3_CommitSegmentManifest"
		}
		s.Run(name, func() {
			mt, stm := s.newMeta()
			seg := mt.Segments.GetSegment(s.segID).Clone()
			if isV3 {
				seg.StorageVersion = storage.StorageV3
				seg.ManifestPath = packed.MarshalManifestPath("/tmp/base", 1)
			} else {
				seg.StorageVersion = storage.StorageV2
				seg.ManifestPath = ""
			}
			mt.Segments.SetSegment(s.segID, seg)

			catalog := catalogmocks.NewGenericCatalog(s.T())
			stm.catalog = catalog
			mt.Catalog = catalog
			taskProto := &indexpb.StatsTask{
				CollectionID: s.collID,
				PartitionID:  s.partID,
				SegmentID:    s.segID,
				TaskID:       s.taskID,
				SubJobType:   indexpb.StatsSubJob_TextIndexJob,
				NodeID:       100,
				State:        indexpb.JobState_JobStateInProgress,
			}
			stm.tasks.Insert(s.taskID, taskProto)
			lifeCtx, lifeCancel := context.WithCancel(context.Background())
			defer lifeCancel()
			st := newStatsTask(taskProto, 1, mt, stm, nil, nil, nil)
			st.ctx = lifeCtx

			cluster := session.NewMockCluster(s.T())
			cluster.EXPECT().QueryStats(int64(100), mock.Anything).Return(&workerpb.StatsResults{
				Results: []*workerpb.StatsResult{{
					TaskID:       s.taskID,
					State:        indexpb.JobState_JobStateFinished,
					CollectionID: s.collID,
					PartitionID:  s.partID,
					SegmentID:    s.segID,
					TextStatsLogs: map[int64]*datapb.TextIndexStats{
						101: {FieldID: 101, BuildID: s.taskID, Version: 1, Files: []string{"file1"}},
					},
				}},
			}, nil).Twice()

			var observedCtx context.Context
			if isV3 {
				m := mockey.Mock((*meta.Meta).CommitSegmentManifest).To(func(_ *meta.Meta, ctx context.Context, _ meta.SegmentManifestCommit) error {
					observedCtx = ctx
					return ctx.Err()
				}).Build()
				defer m.UnPatch()
			} else {
				m := mockey.Mock((*meta.Meta).UpdateSegmentsInfo).To(func(_ *meta.Meta, ctx context.Context, _ ...meta.UpdateOperator) error {
					observedCtx = ctx
					return ctx.Err()
				}).Build()
				defer m.UnPatch()
			}
			catalog.EXPECT().Update(mock.Anything, catalogmocks.SaveOf(metastore.StatsTaskType)).Return(nil).Once()

			// 1. Live lifecycle ctx -> both V2 UpdateSegmentsInfo and V3 CommitSegmentManifest
			// receive the task lifecycle ctx without a short 1s RequestTimeoutSeconds deadline.
			pub := st.QueryTaskForPublication(cluster)
			s.Require().NotNil(pub)
			pub()
			s.Require().NotNil(observedCtx)
			_, hasDeadline := observedCtx.Deadline()
			s.False(hasDeadline, "SetJobInfo must use lifecycle ctx without short 1s RequestTimeoutSeconds truncation")
			s.Equal(indexpb.JobState_JobStateFinished, st.GetState())

			// 2. Canceled lifecycle ctx before publish -> aborts before invoking SetJobInfo and does not mark Failed.
			st.SetState(indexpb.JobState_JobStateInProgress, "")
			observedCtx = nil
			pub2 := st.QueryTaskForPublication(cluster)
			s.Require().NotNil(pub2)
			lifeCancel()
			pub2()
			s.Nil(observedCtx, "canceled lifecycle ctx must abort before invoking SetJobInfo")
			s.Equal(indexpb.JobState_JobStateInProgress, st.GetState())
		})
	}
}
