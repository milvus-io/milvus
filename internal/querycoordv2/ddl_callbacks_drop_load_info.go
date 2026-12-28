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

package querycoordv2

import (
	"context"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

var errReleaseCollectionNotLoaded = errors.New("release collection not loaded")

// broadcastDropLoadConfigCollectionV2ForReleaseCollection broadcasts the drop load config message for release collection.
func (s *Server) broadcastDropLoadConfigCollectionV2ForReleaseCollection(ctx context.Context, req *querypb.ReleaseCollectionRequest, onlyIfAutoLoaded bool) (released bool, err error) {
	broadcaster, err := s.startBroadcastWithCollectionIDLock(ctx, req.GetCollectionID())
	if err != nil {
		return false, err
	}
	defer broadcaster.Close()

	// A manual load or release may have finished before we acquired the lock.
	cfg := s.qviewsRuntime.loadConfigStore.GetConfig(req.GetCollectionID())
	if onlyIfAutoLoaded && (cfg == nil || !cfg.AutoLoad) {
		return false, nil
	}

	// double check if the collection is already dropped.
	coll, err := s.meta.GetCollectionInfo(req.GetCollectionID())
	if err != nil {
		return false, err
	}

	if cfg == nil {
		// A previous release may have removed desired state before cleanup
		// completed. Keep the collection lock until its views are gone.
		if err := s.waitQueryViewsReleased(ctx, req.GetCollectionID()); err != nil {
			return false, err
		}
		return false, errReleaseCollectionNotLoaded
	}
	msg := message.NewDropLoadConfigMessageBuilderV2().
		WithHeader(&message.DropLoadConfigMessageHeader{
			DbId:         coll.DatabaseID,
			CollectionId: coll.ID,
		}).
		WithBody(&message.DropLoadConfigMessageBody{}).
		WithControlChannelBroadcast().
		MustBuildBroadcast()

	_, err = broadcaster.Broadcast(ctx, msg)
	return err == nil, err
}

func (s *Server) dropLoadConfigV2AckCallback(ctx context.Context, result message.BroadcastResultDropLoadConfigMessageV2) error {
	// A standalone release owns a broadcast lock. DropCollection invokes
	// this callback inline without its own keys and must always release.
	if len(result.Message.BroadcastHeader().ResourceKeys) > 0 {
		coll, _ := s.metaView.GetCollection(result.Message.Header().GetCollectionId())
		if skip, err := coll.CheckRestoreDDL(ctx, result.Message.MessageType()); skip || err != nil {
			return err
		}
	}
	if err := s.qviewsRuntime.loadManager.ReleaseCollection(ctx, result.Message.Header()); err != nil {
		return err
	}
	// Broadcast owns the collection lock until this callback completes. Waiting
	// here also serializes a subsequent load with the old replica's cleanup.
	collectionID := result.Message.Header().GetCollectionId()
	if err := s.waitQueryViewsReleased(ctx, collectionID); err != nil {
		return err
	}
	return s.qviewsRuntime.loadConfigStore.Remove(ctx, collectionID)
}

func (s *Server) waitQueryViewsReleased(ctx context.Context, collectionID int64) error {
	runtime := s.qviewsRuntime
	registry := runtime.shardViewRegistry
	if err := registry.RequestCollectionRelease(ctx, collectionID); err != nil {
		return err
	}
	return s.waitForFinalShardRemoval(ctx, collectionID)
}

func (s *Server) waitForFinalShardRemoval(ctx context.Context, collectionID int64) error {
	return s.waitForShardRemoval(ctx, collectionID, false)
}

func (s *Server) waitForShardRemoval(ctx context.Context, collectionID int64, allowReload bool) error {
	runtime := s.qviewsRuntime
	registry := runtime.shardViewRegistry
	changed := make(chan struct{}, 1)
	// Subscribe before checking to avoid losing a final-removal notification.
	unregister := registry.RegisterShardRemovalListener(collectionID, func() {
		select {
		case changed <- struct{}{}:
		default:
		}
	})
	defer unregister()
	for {
		if err := ctx.Err(); err != nil {
			return merr.Wrapf(err, "waiting for QueryView release, collection=%d", collectionID)
		}
		// Dropping views can have neither Up nor segment stats. Only final
		// registry removal proves node cleanup and durable deletion completed.
		if !registry.HasCollectionShards(collectionID) {
			return nil
		}
		// A replay that observed a withdrawn config holds no collection
		// lock. A later load can publish only after the old shards are gone.
		if allowReload && runtime.loadConfigStore.GetConfig(collectionID) != nil {
			return nil
		}
		select {
		case <-ctx.Done():
		case <-runtime.readyChanges.Done():
			return merr.WrapErrServiceUnavailableMsg("querycoord stopped while waiting for QueryView release, collection=%d", collectionID)
		case <-changed:
		}
	}
}
