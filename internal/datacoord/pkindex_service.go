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
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/ddl"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	pkcompaction "github.com/milvus-io/milvus/internal/datacoord/pkindex/compaction"
	pkindexgc "github.com/milvus-io/milvus/internal/datacoord/pkindex/gc"
	"github.com/milvus-io/milvus/internal/datacoord/pkindex/manifest"
	"github.com/milvus-io/milvus/internal/datacoord/pkindex/uniquejob"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// metaKVStore is the primary key index meta store on the datacoord meta kv.
// Its keys are relative to the root path of the meta kv.
type metaKVStore struct{ kv kv.MetaKv }

var _ manifest.MetaStore = metaKVStore{}

func (p metaKVStore) Load(ctx context.Context, key string) (string, bool, error) {
	v, err := p.kv.Load(ctx, key)
	if errors.Is(err, merr.ErrIoKeyNotFound) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return v, true, nil
}

// MultiLoad reads keys in meta kv calls of at most MaxTxnOps keys each. A key
// is missing when the meta kv returns an empty value for it; a stored pointer
// or pchannel meta is never empty.
func (p metaKVStore) MultiLoad(ctx context.Context, keys []string) ([]string, []bool, error) {
	limit := p.kv.MaxTxnOps()
	if limit <= 0 {
		return nil, nil, merr.WrapErrServiceInternalMsg("meta kv txn limit must be positive, got %d", limit)
	}
	values := make([]string, 0, len(keys))
	for batch := range slices.Chunk(keys, limit) {
		got, err := p.kv.MultiLoad(ctx, batch)
		if err != nil && !errors.Is(err, merr.ErrIoKeyNotFound) {
			return nil, nil, err
		}
		if len(got) != len(batch) {
			return nil, nil, merr.WrapErrServiceInternal(fmt.Sprintf("meta kv returned %d values for %d keys", len(got), len(batch)))
		}
		values = append(values, got...)
	}
	found := make([]bool, len(keys))
	for i, v := range values {
		found[i] = v != ""
	}
	return values, found, nil
}

// Save writes saves in one meta kv transaction under preds.
func (p metaKVStore) Save(ctx context.Context, saves map[string]string, preds ...predicates.Predicate) error {
	return p.kv.MultiSaveAndRemove(ctx, saves, nil, preds...)
}

// List returns the keys under prefix without the root path of the meta kv,
// which LoadWithPrefix includes.
func (p metaKVStore) List(ctx context.Context, prefix string) ([]string, []string, error) {
	keys, values, err := p.kv.LoadWithPrefix(ctx, prefix)
	if err != nil {
		return nil, nil, err
	}
	root := strings.TrimSuffix(p.kv.GetPath(prefix), prefix)
	for i := range keys {
		keys[i] = strings.TrimPrefix(keys[i], root)
	}
	return keys, values, nil
}

// Remove deletes keys from the meta kv. Missing keys are ignored.
func (p metaKVStore) Remove(ctx context.Context, keys []string) error {
	return p.kv.MultiRemove(ctx, keys)
}

// chunkManagerStore is the manifest object store on the datacoord chunk
// manager. Its keys are complete chunk manager keys.
type chunkManagerStore struct{ cm storage.ChunkManager }

var _ manifest.ObjectStore = chunkManagerStore{}

func (s chunkManagerStore) Write(ctx context.Context, key string, data []byte) error {
	return s.cm.Write(ctx, key, data)
}

// Read returns an error marked with pkindex.ErrCorrupted when the key does not exist.
func (s chunkManagerStore) Read(ctx context.Context, key string) ([]byte, error) {
	b, err := s.cm.Read(ctx, key)
	if errors.Is(err, merr.ErrIoKeyNotFound) {
		return nil, errors.Mark(errors.Wrapf(err, "read object %s", key), pkindex.ErrCorrupted)
	}
	return b, err
}

func (s chunkManagerStore) Walk(ctx context.Context, prefix string, fn func(string, time.Time) bool) error {
	return s.cm.WalkWithPrefix(ctx, prefix, true, func(info *storage.ChunkObjectInfo) bool {
		return fn(info.FilePath, info.ModifyTime)
	})
}

func (s chunkManagerStore) MultiRemove(ctx context.Context, keys []string) error {
	return s.cm.MultiRemove(ctx, keys)
}

// PKIndexGC returns the primary key index GC instance, or nil when GC is
// disabled or failed to initialize.
func (s *Server) PKIndexGC() *pkindexgc.GC {
	return s.pkindexGC
}

type uniqueJobAllocator struct {
	alloc allocator.Allocator
}

func (a uniqueJobAllocator) AllocID(ctx context.Context) (int64, error) {
	return a.alloc.AllocID(ctx)
}

func (a uniqueJobAllocator) AllocN(ctx context.Context, n int64) (int64, int64, error) {
	return allocator.AllocNWithContext(ctx, a.alloc, n)
}

// initPKIndex builds the primary key index manifest manager, the compaction
// inspector, the uniquejob controller (Backfill), and the GC on the meta kv
// and cm, and gives the manager to the service. The manager reports each
// manifest change to the inspector, and the GC keeps the outputs of the
// in-flight compactions and active staging jobs. An invalid GC configuration
// leaves s.pkindexGC nil and does not stop the manager.
// GC follows enableGarbageCollection and collection pauses.
func (s *Server) initPKIndex(cm storage.ChunkManager) {
	metaStore := metaKVStore{kv: s.kv}
	store := chunkManagerStore{cm: cm}
	rootPath := cm.RootPath()
	mgr := manifest.New(metaStore, store, rootPath)
	inspector := pkcompaction.New(s.ctx, func() pkcompaction.Config { return pkcompaction.ConfigFromParams(s.ctx) },
		func(ctx context.Context, n int64) (int64, int64, error) {
			return allocator.AllocNWithContext(ctx, s.allocator, n)
		}, mgr, s.globalScheduler, s.pkindexPluginContext)
	mgr.SetObserver(inspector)

	jobMeta := uniquejob.NewMeta(s.kv, func() time.Duration {
		return Params.DataCoordCfg.PKUniqueFailedJobRetainSeconds.GetAsDuration(time.Second)
	})
	var drainer uniquejob.CompactionDrainer
	if d, ok := s.compactionInspector.(uniquejob.CompactionDrainer); ok {
		drainer = d
	}
	ctrl := uniquejob.NewController(s.ctx, jobMeta, s.globalScheduler, uniquejob.Deps{
		RootPath:        rootPath,
		Config:          uniquejob.ConfigFromParams,
		DataViewManager: s.dataViewManager,
		Allocator:       uniqueJobAllocator{alloc: s.allocator},
		PluginContextOf: s.pkindexPluginContext,
		GetCollection: func(collectionID int64) *meta.CollectionInfo {
			if s.meta == nil {
				return nil
			}
			return s.meta.GetCollection(collectionID)
		},
		IsCollectionCreated: func(collectionID int64) bool {
			return s.meta != nil && s.meta.GetCollection(collectionID).IsCreated()
		},
		GetSegment: func(ctx context.Context, segmentID int64) *meta.SegmentInfo {
			if s.meta == nil {
				return nil
			}
			return s.meta.GetSegment(ctx, segmentID)
		},
		SelectSegments: func(ctx context.Context, collectionID int64, vchannel string) []*meta.SegmentInfo {
			if s.meta == nil {
				return nil
			}
			return s.meta.SelectSegments(ctx, meta.WithCollection(collectionID), meta.WithChannel(vchannel))
		},
		CheckPendingPreconditions: s.checkPKIndexPendingPreconditions,
		CompactionDrainer:         drainer,
		StagingCleaner:            cm,
		ManifestInstaller:         mgr,
		PrewarmClient: func() uniquejob.BackfillPrewarmClient {
			wal := streaming.WAL()
			if wal == nil {
				return nil
			}
			return wal.PKIndexBackfillClient()
		},
		Broadcaster:        serverBackfillBroadcaster{s: s},
		GetReplicationRole: ddl.GetReplicationRole,
		IsIndexLive: func(collectionID, indexID int64) bool {
			if s.indexMeta == nil {
				return false
			}
			idxs := s.indexMeta.GetIndexesByID(collectionID, []int64{indexID})
			return len(idxs) > 0 && !idxs[0].IsDeleted
		},
		MarkIndexFailed:   s.markPKIndexFailed,
		NotifyPKIndexFail: s.notifyPKIndexFailed,
	})
	s.pkUniqueJobController = ctrl
	if s.meta != nil {
		s.meta.SetPKUniqueJobFence(jobMeta)
	}
	if s.metaStore != nil {
		s.metaStore.OnCollectionDropping(func(collectionID int64) {
			ctrl.OnCollectionDropping(collectionID)
		})
	}

	cfg := pkindexgc.Config{
		Interval:         Params.DataCoordCfg.PKIndexGCInterval.GetAsDuration(time.Second),
		Grace:            Params.DataCoordCfg.PKIndexGCGrace.GetAsDuration(time.Second),
		RetainVersions:   Params.DataCoordCfg.PKIndexManifestRetainVersions.GetAsInt(),
		RetainDuration:   Params.DataCoordCfg.PKIndexManifestRetainDuration.GetAsDuration(time.Second),
		DropTolerance:    Params.DataCoordCfg.GCDropTolerance.GetAsDuration(time.Second),
		MissingTolerance: Params.DataCoordCfg.GCMissingTolerance.GetAsDuration(time.Second),
	}
	s.pkindexCompaction = inspector
	s.pkindexService.SetManager(mgr)
	if !Params.DataCoordCfg.EnableGarbageCollection.GetAsBool() {
		mlog.Info(s.ctx, "garbage collection is disabled, the primary key index gc does not start")
		return
	}
	var paused pkindexgc.Paused
	if s.garbageCollector != nil {
		paused = s.garbageCollector.IsPaused
	}
	gc, err := pkindexgc.New(metaStore, store, rootPath, cfg, mgr,
		// TODO: add to the live set the tables that a streaming node still
		// reads on demand from object storage.
		inspector.InFlightOutputs, paused)
	if err != nil {
		mlog.Error(s.ctx, "init primary key index gc failed, the gc is disabled", mlog.Err(err))
	} else {
		gc.SetObserver(inspector)
		collectionPaused := func(int64) bool { return false }
		if paused != nil {
			collectionPaused = paused
		}
		gc.EnableStagingGC(pkindexgc.StagingDeps{
			JobAlive:         jobMeta.JobAlive,
			CollectionPaused: collectionPaused,
		})
		if s.indexMeta != nil && s.meta != nil {
			gc.EnableDroppedIndexGC(pkindexgc.IndexDeps{
				IndexPresence: func(collectionID, indexID int64) pkindexgc.IndexPresence {
					idxs := s.indexMeta.GetIndexesByID(collectionID, []int64{indexID})
					if len(idxs) == 0 {
						return pkindexgc.IndexMissing
					}
					if idxs[0].IsDeleted {
						return pkindexgc.IndexDeleted
					}
					return pkindexgc.IndexLive
				},
				HasCollection: func(_ context.Context, collectionID int64) (bool, error) {
					return s.meta.GetCollection(collectionID).IsCreated(), nil
				},
				CollectionPaused: collectionPaused,
			}, mgr)
		}
		s.pkindexGC = gc
	}
}

// pkindexPluginContext resolves the encryption zone ID and storage plugin
// context for a collection before dispatching a PKIndex compaction task.
// Plaintext collections return (0, nil, nil). Encrypted collections require
// a valid positive ezID and populated cipher.ezk entry or fail closed.
func (s *Server) pkindexPluginContext(_ context.Context, collectionID int64) (int64, []*commonpb.KeyValuePair, error) {
	if s.meta == nil {
		return 0, nil, merr.WrapErrServiceUnavailableMsg("datacoord meta is not initialized")
	}
	coll := s.meta.GetCollection(collectionID)
	if coll == nil {
		return 0, nil, merr.WrapErrCollectionNotFound(collectionID)
	}
	if coll.Schema == nil {
		return 0, nil, merr.WrapErrServiceInternalMsg("collection %d schema is missing", collectionID)
	}
	props := coll.Schema.GetProperties()
	pluginCtx, err := hookutil.GetStoragePluginContext(props, collectionID)
	if err != nil {
		return 0, nil, err
	}
	ezID, hasEZ := hookutil.ParseEzIDFromProperties(props)
	if !hasEZ {
		return 0, nil, nil
	}
	if ezID <= 0 || !hasUnsafeEZK(pluginCtx) {
		return 0, nil, merr.WrapErrServiceUnavailableMsg("missing %s in storage plugin context for collection %d ezID %d", hookutil.CipherConfigUnsafeEZK, collectionID, ezID)
	}
	return ezID, pluginCtx, nil
}

func hasUnsafeEZK(pluginCtx []*commonpb.KeyValuePair) bool {
	for _, kv := range pluginCtx {
		if kv.GetKey() == hookutil.CipherConfigUnsafeEZK && kv.GetValue() != "" {
			return true
		}
	}
	return false
}
