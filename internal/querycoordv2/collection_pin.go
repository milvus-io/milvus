package querycoordv2

import (
	"context"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/metacache"
	walbalance "github.com/milvus-io/milvus/internal/streamingcoord/server/balancer/balance"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/views/coord/balancer/cache"
	"github.com/milvus-io/milvus/internal/views/coord/loadmgr"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/replicateutil"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

// CollectionPin accepts durable intent asynchronously. The response describes
// the current proof of residency, independently of broadcast success.
func (s *Server) CollectionPin(ctx context.Context, req *querypb.CollectionPinRequest) (*querypb.CollectionPinResponse, error) {
	failure := func(err error) (*querypb.CollectionPinResponse, error) {
		return &querypb.CollectionPinResponse{Status: merr.Status(err)}, nil
	}
	if err := merr.CheckHealthy(s.State()); err != nil {
		return failure(err)
	}
	id := req.GetCollectionID()
	if id <= 0 {
		return failure(merr.WrapErrParameterInvalidMsg("invalid collection id"))
	}
	switch req.GetAction() {
	case querypb.CollectionPinRequest_Get:
	case querypb.CollectionPinRequest_Pin, querypb.CollectionPinRequest_Unpin:
		if req.Action == querypb.CollectionPinRequest_Pin && (req.DurationMs < -1 || req.DurationMs == 0 || req.DurationMs > int64((1<<63-1)/time.Millisecond)) {
			return failure(merr.WrapErrParameterInvalidMsg("invalid pin duration"))
		}
		if err := s.changePin(ctx, req); err != nil {
			return failure(err)
		}
	default:
		return failure(merr.WrapErrParameterInvalidMsg("unknown collection pin action"))
	}
	coll, err := s.meta.GetCollectionInfo(id)
	if err != nil {
		return failure(err)
	}
	return s.pinStatus(coll, s.qviewsRuntime.loadConfigStore.GetConfig(id), time.Now().UnixMilli()), nil
}

func (s *Server) changePin(ctx context.Context, req *querypb.CollectionPinRequest) error {
	id := req.CollectionID
	guard, err := s.startBroadcastWithCollectionIDLock(ctx, id)
	if err != nil {
		return err
	}
	defer guard.Close()
	cfg := s.qviewsRuntime.loadConfigStore.GetConfig(id)
	if req.Action == querypb.CollectionPinRequest_Unpin {
		if cfg == nil || cfg.Pin == nil {
			return nil
		}
		return publishPin(ctx, guard, cfg, &viewpb.CollectionPin{})
	}
	coll, err := s.meta.GetCollectionInfo(id)
	if err != nil {
		return err
	}
	now := time.Now().UnixMilli()
	pin := &viewpb.CollectionPin{DurationMs: req.DurationMs, RequestedAtUnixMs: now}
	if cfg == nil {
		load, err := s.prepareAutoLoadRequest(ctx, &milvuspb.DescribeCollectionResponse{
			DbId: coll.DatabaseID, CollectionID: id, CollectionName: coll.Schema.GetName(), Schema: coll.Schema,
		})
		if err != nil {
			return err
		}
		// A pin-only load returns to the automatic policy when protection ends.
		return s.broadcastLoadLocked(ctx, guard, true, load, pin)
	}
	if cfg.Pinned() && (cfg.PinDeadline() == 0 || now < cfg.PinDeadline()) {
		pin.RequestedAtUnixMs = cfg.Pin.RequestedAtUnixMs
		if cfg.Pin.ReadyAtUnixMs != 0 {
			// Only an explicit renewal resets an already running period.
			pin.ReadyAtUnixMs = now
		}
	}
	expanded := cfg.Clone()
	expanded.PartitionIDs = coll.Partitions
	expanded.RequiredFields = loadmgr.RequiredFieldsForSchema(coll.Schema)
	return publishPin(ctx, guard, expanded, pin)
}

func publishPin(ctx context.Context, guard broadcaster.BroadcastAPI, cfg *loadmgr.LoadConfig, pin *viewpb.CollectionPin) error {
	msg := message.NewAlterLoadConfigMessageBuilderV2().
		WithHeader(loadConfigIntoAlterLoadConfigHeader(cfg)).
		WithBody(&messagespb.AlterLoadConfigMessageBody{Pin: pin}).
		WithControlChannelBroadcast().MustBuildBroadcast()
	_, err := guard.Broadcast(ctx, msg)
	return err
}

func (s *Server) pinStatus(coll *metacache.CollectionInfo, cfg *loadmgr.LoadConfig, now int64) *querypb.CollectionPinResponse {
	result := &querypb.CollectionPinResponse{Status: merr.Success(), State: "unpinned"}
	if cfg == nil || cfg.Pin == nil {
		return result
	}
	result.ReadyAtUnixMs = cfg.Pin.ReadyAtUnixMs
	result.DurationMs = cfg.Pin.DurationMs
	result.ExpiresAtUnixMs = cfg.PinDeadline()
	if !cfg.Pinned() || (result.ExpiresAtUnixMs != 0 && now >= result.ExpiresAtUnixMs) {
		result.State = "expired"
		return result
	}
	result.State = "warming"
	runtime := s.qviewsRuntime
	current := runtime.resources.BalanceCache.GetCollection(cfg.CollectionID)
	result.Progress, result.ErrorCode = pinProgress(coll, cfg, current, runtime.resources.BalanceCache)
	// Polling must never start another index probe or wait on its I/O.
	// Reserve 100 percent for a committed activation.
	if result.ReadyAtUnixMs == 0 {
		result.Progress = min(result.Progress, 99)
		if result.ErrorCode == 0 {
			result.ErrorCode = runtime.loadConfigStore.PinProbeError(cfg)
		}
	}
	if runtime.loadConfigStore.GetConfig(cfg.CollectionID) != cfg || runtime.resources.BalanceCache.GetCollection(cfg.CollectionID) != current {
		result.Progress, result.ErrorCode = 0, 0
	}
	switch {
	case result.ErrorCode != 0:
		result.State = "failed"
	case result.Progress == 100 && result.ReadyAtUnixMs != 0:
		result.State = "ready"
	}
	return result
}

// Limit the initial build barrier to data visible at the request. New
// publications invalidate the serving proof without restarting the clock.
func (s *Server) initialIndexesReady(ctx context.Context, cfg *loadmgr.LoadConfig) (bool, error) {
	indexes, err := s.mixCoord.DescribeIndex(ctx, &indexpb.DescribeIndexRequest{
		CollectionID: cfg.CollectionID,
		Timestamp:    tsoutil.ComposeTSByTime(time.UnixMilli(cfg.Pin.RequestedAtUnixMs)),
	})
	if err := merr.CheckRPCCall(indexes, err); err != nil {
		if errors.Is(err, merr.ErrIndexNotFound) {
			return true, nil
		}
		return false, err
	}
	ready := true
	for _, index := range indexes.GetIndexInfos() {
		switch index.GetState() {
		case commonpb.IndexState_Failed:
			return false, merr.ErrSegmentLoadFailed
		case commonpb.IndexState_Finished:
		default:
			ready = false
		}
	}
	return ready, nil
}

// A single immutable balance snapshot includes both the desired DataView and
// follower reports. A shard with no sealed data still needs a serving view.
func pinProgress(coll *metacache.CollectionInfo, cfg *loadmgr.LoadConfig, current *cache.CollectionEntry, nodes cache.Reader) (int32, int32) {
	if current == nil || current.ConfigVersion() != cfg.Version || current.DataView() == nil {
		return 0, 0
	}
	data := current.DataView()
	var completed, total int64
	var code int32
	for _, replica := range cfg.Replicas {
		for _, channel := range coll.VChannelNames {
			// Reserve one unit for the final serving fence per shard.
			total++
			target := data.Shard(channel)
			if target == nil {
				continue
			}
			total += int64(target.SegmentCount)
			shard := current.GetShard(qviews.ShardID{ReplicaID: replica.ReplicaID, VChannel: channel})
			if shard == nil || shard.Stats() == nil {
				continue
			}
			stats := shard.Stats()
			p := stats.Pin
			if p == nil || p.LoadInfoVersion != cfg.Version || !p.Version.DataVersion.EQ(data.DataVersion) {
				continue
			}
			alive := true
			for _, owner := range stats.UpNodes {
				node := nodes.GetNode(owner)
				if node == nil || !node.Info().Alive || node.Info().Stopping || node.Info().ResourceGroup != replica.ResourceGroup {
					alive = false
					break
				}
			}
			if p.ErrorCode != 0 {
				code = p.ErrorCode
			}
			completed += min(p.Completed, int64(target.SegmentCount))
			if alive && p.Ready && stats.UpVersion != nil && *stats.UpVersion == p.Version && stats.UpLoadInfoVersion == cfg.Version &&
				stats.UpSchemaVersion == coll.Schema.GetVersion() && p.Total == int64(target.SegmentCount) {
				completed++
			}
		}
	}
	if total == 0 {
		return 0, code
	}
	return int32(100 * completed / total), code
}

// Keep expiry independent of the index/catalog probes on the activation path.
// Each queue has fixed workers and no backlog beyond its current snapshot.
// Stop joins both queues before the QueryView runtime is torn down.
func (s *Server) startCollectionPins(interval time.Duration) func() {
	ctx, cancel := context.WithCancel(s.ctx)
	var inFlight sync.Map
	var queues sync.WaitGroup
	for _, expiry := range []bool{false, true} {
		queues.Go(func() { s.runPinQueue(ctx, interval, expiry, &inFlight) })
	}
	return func() {
		cancel()
		queues.Wait()
	}
}

func (s *Server) runPinQueue(ctx context.Context, interval time.Duration, expiry bool, inFlight *sync.Map) {
	const workersPerQueue = 4
	store := s.qviewsRuntime.loadConfigStore
	jobs := make(chan *loadmgr.LoadConfig)
	var workers sync.WaitGroup
	for range workersPerQueue {
		workers.Go(func() {
			for cfg := range jobs {
				if ctx.Err() == nil && store.GetConfig(cfg.CollectionID) == cfg {
					taskCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
					err := s.advancePin(taskCtx, cfg)
					cancel()
					if err != nil && ctx.Err() == nil {
						mlog.RatedWarn(ctx, 1, "failed to advance collection pin", mlog.FieldCollectionID(cfg.CollectionID), mlog.Err(err))
					}
				}
				inFlight.Delete(cfg.CollectionID)
			}
		})
	}
	defer workers.Wait()
	defer close(jobs)
	timer := time.NewTicker(interval)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-timer.C:
			for _, cfg := range store.Pins() {
				if ctx.Err() != nil {
					return
				}
				if expiry {
					if deadline := cfg.PinDeadline(); deadline == 0 || deadline > now.UnixMilli() {
						continue
					}
				} else if cfg.Pin.ReadyAtUnixMs != 0 {
					continue
				}
				if _, busy := inFlight.LoadOrStore(cfg.CollectionID, struct{}{}); busy {
					continue
				}
				select {
				case jobs <- cfg:
				case <-ctx.Done():
					return
				}
			}
		}
	}
}

// Only the primary publishes activation and expiration. The secondary uses
// the same absolute timestamps even when its local preparation lags behind.
func (s *Server) advancePin(ctx context.Context, cfg *loadmgr.LoadConfig) (err error) {
	role, err := walbalance.GetWithContext(ctx)
	if err != nil || role.ReplicateRole() != replicateutil.RolePrimary {
		return err
	}
	runtime := s.qviewsRuntime
	var minimum qviews.DataVersion
	if cfg.Pin.ReadyAtUnixMs == 0 {
		defer func() { runtime.loadConfigStore.RecordPinProbe(cfg, err) }()
		coll, err := s.meta.GetCollectionInfo(cfg.CollectionID)
		if err != nil {
			return err
		}
		balances := runtime.resources.BalanceCache
		progress, code := pinProgress(coll, cfg, balances.GetCollection(cfg.CollectionID), balances)
		if progress != 100 || code != 0 {
			return nil
		}
		ready, err := s.initialIndexesReady(ctx, cfg)
		if err != nil || !ready {
			return err
		}

		// Finished is visible before the async DataView notification. Project
		// committed segment membership and manifest revisions synchronously
		// *after* observing index completion. Empty builds have no artifact and
		// may legitimately leave this version unchanged.
		if runtime.resources.Reconciler == nil {
			return merr.WrapErrServiceNotReadyMsg("collection pin requires a DataView reconciler")
		}
		version, err := runtime.resources.Reconciler.RefreshDataView(ctx, cfg.CollectionID)
		if err != nil {
			return err
		}
		if version == nil {
			return merr.WrapErrServiceNotReadyMsg("collection %d has no committed DataView", cfg.CollectionID)
		}
		minimum = qviews.FromProtoDataVersion(version)
	}
	guard, err := s.startBroadcastWithCollectionIDLock(ctx, cfg.CollectionID)
	if err != nil {
		return err
	}
	defer guard.Close()
	if runtime.loadConfigStore.GetConfig(cfg.CollectionID) != cfg {
		return nil
	}
	pin := proto.Clone(cfg.Pin).(*viewpb.CollectionPin)
	if pin.ReadyAtUnixMs == 0 {
		// Recheck the current owners under the guard. A previous report for
		// the same segment IDs does not cover an updated index manifest.
		coll, err := s.meta.GetCollectionInfo(cfg.CollectionID)
		if err != nil {
			return err
		}
		balances := runtime.resources.BalanceCache
		current := balances.GetCollection(cfg.CollectionID)
		if current == nil || current.DataView() == nil || !current.DataView().DataVersion.GTE(minimum) {
			return nil
		}
		progress, code := pinProgress(coll, cfg, current, balances)
		if code != 0 || progress != 100 || balances.GetCollection(cfg.CollectionID) != current {
			return nil
		}
		pin.ReadyAtUnixMs = time.Now().UnixMilli()
	} else if deadline := cfg.PinDeadline(); deadline > 0 && deadline <= time.Now().UnixMilli() {
		pin.Expired = true
	} else {
		return nil
	}
	return publishPin(ctx, guard, cfg, pin)
}
