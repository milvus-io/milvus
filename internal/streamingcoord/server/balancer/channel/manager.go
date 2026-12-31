package channel

import (
	"context"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/samber/lo"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/resource"
	"github.com/milvus-io/milvus/internal/util/streamingutil/cchannel"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/replicateutil"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const (
	StreamingVersion260 = 1 // streaming version that since 2.6.0, the streaming based WAL is available.
	StreamingVersion265 = 2 // streaming version that since 2.6.5, the WAL based DDL is available.
	StreamingVersion300 = 3 // streaming version that since 3.0.0, schema-drop DDL is available.
)

var ErrChannelNotExist = errors.New("channel not exist")

type (
	AllocVChannelParam struct {
		CollectionID int64
		Num          int
		// A split cannot share a PChannel with any existing shard of the collection.
		ExcludePChannels []string
		// RequireReadyRW skips channels that are unassigned or not in AccessModeRW.
		RequireReadyRW bool
		FirstIndex     uint32
	}

	WatchChannelAssignmentsCallbackParam struct {
		StreamingVersion       *streamingpb.StreamingVersion
		Version                typeutil.VersionInt64Pair
		CChannelAssignment     *streamingpb.CChannelAssignment
		PChannelView           *PChannelView // channel metas only, Stats is nil
		Relations              []types.PChannelInfoAssigned
		ReplicateConfiguration *commonpb.ReplicateConfiguration
	}
	WatchChannelAssignmentsCallback func(param WatchChannelAssignmentsCallbackParam) error
)

// RecoverChannelManager creates a new channel manager.
func RecoverChannelManager(ctx context.Context, incomingChannel ...string) (*ChannelManager, error) {
	// streamingVersion is used to identify current streaming service version.
	// Used to check if there's some upgrade happens.
	streamingVersion, err := resource.Resource().StreamingCatalog().GetVersion(ctx)
	if err != nil {
		return nil, err
	}
	cchannelMeta, err := cchannel.Initialize(ctx, incomingChannel...)
	if err != nil {
		return nil, err
	}
	replicateConfig, err := recoverReplicateConfiguration(ctx)
	if err != nil {
		return nil, err
	}
	channels, metrics := recoverChannelNames(replicateConfig, incomingChannel)

	globalVersion := resource.Resource().Session().GetRegisteredRevision()
	cm := &ChannelManager{
		cond:     syncutil.NewContextCond(&sync.Mutex{}),
		channels: channels,
		version: typeutil.VersionInt64Pair{
			Global: globalVersion, // global version should be keep increasing globally, use revision of session to promise it.
			Local:  0,
		},
		metrics:          metrics,
		cchannelMeta:     cchannelMeta,
		streamingVersion: streamingVersion,
		replicateConfig:  replicateConfig,
	}
	replicateRole := replicateutil.RolePrimary
	if replicateConfig != nil {
		replicateRole = replicateConfig.GetCurrentCluster().Role()
	}
	cm.replicateRole.Store(int32(replicateRole))

	// Register the channel manager singleton after recovery.
	register(cm)

	return cm, nil
}

// getClusterChannels returns the pchannel names and the control channel name.
// By default, only channels available in replication are returned.
// Use OptIncludeUnavailableInReplication() to include unavailable channels.
func (cm *ChannelManager) getClusterChannels(opts ...GetClusterChannelsOpt) message.ClusterChannels {
	o := &getClusterChannelsOptions{}
	for _, opt := range opts {
		opt(o)
	}

	cm.cond.L.Lock()
	defer cm.cond.L.Unlock()

	channels := make([]string, 0, len(cm.channels))
	for _, ch := range cm.channels {
		if !o.includeUnavailableInReplication && !ch.AvailableInReplication() {
			continue
		}
		channels = append(channels, ch.Name())
	}
	return message.ClusterChannels{
		Channels:       channels,
		ControlChannel: funcutil.GetControlChannel(cm.cchannelMeta.Pchannel),
	}
}

// recoverChannelNames restores the physical channels. A writer enters the
// assignment view after its replica confirms the grant on the current Sync stream.
func recoverChannelNames(config *replicateutil.ConfigHelper, names []string) (map[ChannelID]*PChannelMeta, *channelMetrics) {
	metrics := newPChannelMetrics()
	channels := make(map[ChannelID]*PChannelMeta, len(names))
	for _, name := range names {
		c := NewPChannelMeta(name, types.AccessModeRW)
		c.availableInReplication = isChannelAvailableInReplication(name, config)
		channels[c.ChannelID()] = c
		metrics.AssignPChannelStatus(c)
	}
	return channels, metrics
}

func recoverReplicateConfiguration(ctx context.Context) (*replicateutil.ConfigHelper, error) {
	config, err := resource.Resource().StreamingCatalog().GetReplicateConfiguration(ctx)
	if err != nil {
		return nil, err
	}
	return replicateutil.MustNewConfigHelper(
		paramtable.Get().CommonCfg.ClusterPrefix.GetValue(),
		config.GetReplicateConfiguration(),
	), nil
}

// isChannelAvailableInReplication returns whether a channel is available for replication.
// A channel is unavailable only when there's a multi-cluster replication topology
// AND the channel is not in the current cluster's PChannel list.
func isChannelAvailableInReplication(channelName string, config *replicateutil.ConfigHelper) bool {
	if config == nil {
		return true
	}
	if !config.IsJoinReplication() {
		return true
	}
	for _, pchannel := range config.GetCurrentCluster().GetPchannels() {
		if pchannel == channelName {
			return true
		}
	}
	return false
}

// ChannelManager manages the channels.
// ChannelManager is the `wal` of channel assignment and unassignment.
// Every operation applied to the streaming node should be recorded in ChannelManager first.
type ChannelManager struct {
	mlog.Binder

	cond             *syncutil.ContextCond
	channels         map[ChannelID]*PChannelMeta
	version          typeutil.VersionInt64Pair
	metrics          *channelMetrics
	cchannelMeta     *streamingpb.CChannelMeta
	streamingVersion *streamingpb.StreamingVersion // used to identify the current streaming service version.
	// null if no streaming service has been run.
	// 1 if streaming service has been run once.
	streamingEnableNotifiers []*syncutil.AsyncTaskNotifier[struct{}]
	replicateConfig          *replicateutil.ConfigHelper
	replicateRole            atomic.Int32 // lock-free snapshot published after replicateConfig is persisted
}

// RegisterStreamingEnabledNotifier registers a notifier into the balancer.
func (cm *ChannelManager) RegisterStreamingEnabledNotifier(notifier *syncutil.AsyncTaskNotifier[struct{}]) {
	cm.cond.L.Lock()
	defer cm.cond.L.Unlock()

	if cm.streamingVersion != nil {
		// If the streaming service is already enabled once, notify the notifier and ignore it.
		notifier.Cancel()
		return
	}
	cm.streamingEnableNotifiers = append(cm.streamingEnableNotifiers, notifier)
}

// IsStreamingEnabledOnce returns true if streaming is enabled once.
func (cm *ChannelManager) IsStreamingEnabledOnce() bool {
	cm.cond.L.Lock()
	defer cm.cond.L.Unlock()

	return cm.streamingVersion != nil
}

// WaitUntilStreamingEnabled waits until the streaming service is enabled.
func (cm *ChannelManager) WaitUntilStreamingEnabled(ctx context.Context) error {
	cm.cond.L.Lock()
	for cm.streamingVersion == nil {
		if err := cm.cond.Wait(ctx); err != nil {
			return err
		}
	}
	cm.cond.L.Unlock()
	return nil
}

// IsStreamingVersionAtLeast returns true if the persisted streaming version is at least version.
func (cm *ChannelManager) IsStreamingVersionAtLeast(version int64) bool {
	cm.cond.L.Lock()
	defer cm.cond.L.Unlock()

	return cm.streamingVersion != nil && cm.streamingVersion.Version >= version
}

// ReplicateRole returns the replicate role of the channel manager.
func (cm *ChannelManager) ReplicateRole() replicateutil.Role {
	return replicateutil.Role(cm.replicateRole.Load())
}

// AddPChannels adds new PChannels dynamically. Channels that already exist are skipped.
// Only newly added channels are persisted. Local version is not incremented
// because new PChannels should not trigger service discovery.
func (cm *ChannelManager) AddPChannels(ctx context.Context, newChannels []string) error {
	cm.cond.L.Lock()
	defer cm.cond.L.Unlock()

	added := 0
	for _, name := range newChannels {
		id := ChannelID{Name: name}
		if _, ok := cm.channels[id]; ok {
			continue
		}
		meta := NewPChannelMeta(name, types.AccessModeRW)
		meta.availableInReplication = isChannelAvailableInReplication(name, cm.replicateConfig)
		cm.channels[id] = meta
		cm.metrics.AssignPChannelStatus(meta)
		added++
	}

	if added == 0 {
		return nil
	}

	cm.Logger().Info(ctx, "dynamically added new pchannels",
		mlog.Int("count", added),
		mlog.Strings("channels", newChannels))
	return nil
}

// TriggerWatchUpdate triggers the watch update.
// Because current watch must see new incoming streaming node right away,
// so a watch updating trigger will be called if there's new incoming streaming node.
func (cm *ChannelManager) TriggerWatchUpdate() {
	cm.cond.LockAndBroadcast()
	defer cm.cond.L.Unlock()

	cm.version.Local++
	cm.metrics.UpdateAssignmentVersion(cm.version.Local)
}

// MarkStreamingHasEnabled marks the streaming service has been enabled.
func (cm *ChannelManager) MarkStreamingHasEnabled(ctx context.Context) error {
	cm.cond.L.Lock()
	defer cm.cond.L.Unlock()

	if cm.streamingVersion != nil {
		return nil
	}

	cm.streamingVersion = &streamingpb.StreamingVersion{
		Version: StreamingVersion260,
	}

	if err := resource.Resource().StreamingCatalog().SaveVersion(ctx, cm.streamingVersion); err != nil {
		cm.Logger().Error(ctx, "failed to save streaming version", mlog.Err(err))
		return err
	}

	// notify all notifiers that the streaming service has been enabled.
	for _, notifier := range cm.streamingEnableNotifiers {
		notifier.Cancel()
	}
	// and block until the listener of notifiers are finished.
	for _, notifier := range cm.streamingEnableNotifiers {
		notifier.BlockUntilFinish()
	}
	cm.streamingEnableNotifiers = nil
	cm.cond.UnsafeBroadcast()
	return nil
}

// MarkStreamingVersion persists the streaming version after the related cluster-version gate passes.
func (cm *ChannelManager) MarkStreamingVersion(ctx context.Context, version int64) error {
	cm.cond.L.Lock()
	defer cm.cond.L.Unlock()

	if cm.streamingVersion == nil {
		return status.NewInner("streaming service is not enabled, cannot mark streaming version")
	}
	if cm.streamingVersion.Version >= version {
		return nil
	}
	cm.streamingVersion.Version = version
	if err := resource.Resource().StreamingCatalog().SaveVersion(ctx, cm.streamingVersion); err != nil {
		cm.Logger().Error(ctx, "failed to save streaming version", mlog.Err(err))
		return err
	}
	return nil
}

// CurrentPChannelsView returns the current view of pchannels.
func (cm *ChannelManager) CurrentPChannelsView() *PChannelView {
	cm.cond.L.Lock()
	view := newPChannelMetaView(cm.channels)
	cm.cond.L.Unlock()
	view.fillStats()

	for _, channel := range view.Channels {
		cm.metrics.UpdateVChannelTotal(channel)
	}
	return view
}

// AllocVirtualChannels allocates virtual channels for a collection.
// Only channels that are available in replication are considered.
func (cm *ChannelManager) AllocVirtualChannels(ctx context.Context, param AllocVChannelParam) ([]string, error) {
	cm.cond.L.Lock()
	defer cm.cond.L.Unlock()

	availableChannels := cm.sortAvailableChannelsByVChannelCount()
	if len(param.ExcludePChannels) > 0 || param.RequireReadyRW {
		excluded := typeutil.NewSet(param.ExcludePChannels...)
		availableChannels = slices.DeleteFunc(availableChannels, func(candidate withVChannelCount) bool {
			if excluded.Contain(candidate.id.Name) {
				return true
			}
			if param.RequireReadyRW {
				meta := cm.channels[candidate.id]
				return !meta.IsAssigned() || meta.ChannelInfo().AccessMode != types.AccessModeRW
			}
			return false
		})
	}
	if len(availableChannels) < param.Num {
		return nil, status.NewInner("not enough pchannels to allocate, expected: %d, got: %d", param.Num, len(availableChannels))
	}

	vchannels := make([]string, 0, param.Num)
	for _, channel := range availableChannels {
		if len(vchannels) >= param.Num {
			break
		}
		vchannels = append(vchannels, funcutil.GetVirtualChannel(channel.id.Name, param.CollectionID, int(param.FirstIndex)+len(vchannels)))
	}
	return vchannels, nil
}

// withVChannelCount is a helper struct to sort the channels by the vchannel count.
type withVChannelCount struct {
	id            ChannelID
	vchannelCount int
}

// sortAvailableChannelsByVChannelCount sorts the available channels by the vchannel count.
// Channels that are unavailable in replication are excluded.
func (cm *ChannelManager) sortAvailableChannelsByVChannelCount() []withVChannelCount {
	vchannelCounts := make([]withVChannelCount, 0, len(cm.channels))
	for id, ch := range cm.channels {
		if !ch.AvailableInReplication() {
			continue
		}
		vchannelCounts = append(vchannelCounts, withVChannelCount{
			id:            id,
			vchannelCount: StaticPChannelStatsManager.Get().GetPChannelStats(id).VChannelCount(),
		})
	}
	sort.Slice(vchannelCounts, func(i, j int) bool {
		if vchannelCounts[i].vchannelCount == vchannelCounts[j].vchannelCount {
			// make a stable sort result, so get the order of sort result with same vchannel count by name.
			return vchannelCounts[i].id.Name < vchannelCounts[j].id.Name
		}
		return vchannelCounts[i].vchannelCount < vchannelCounts[j].vchannelCount
	})
	return vchannelCounts
}

// ObserveWriters replaces the routing view with the writers confirmed by replica inventories.
func (cm *ChannelManager) ObserveWriters(writers map[string]types.PChannelInfoAssigned) {
	cm.cond.L.Lock()
	defer cm.cond.L.Unlock()
	changed := false
	for id, c := range cm.channels {
		writer, found := writers[id.Name]
		if !found && !c.IsAssigned() {
			continue
		}
		if found && c.IsAssigned() && c.CurrentAssignment() == writer {
			continue
		}
		next := NewPChannelMeta(id.Name, types.AccessModeRW)
		next.availableInReplication = c.availableInReplication
		if found {
			next.inner.Channel = types.NewProtoFromPChannelInfo(writer.Channel)
			next.inner.Node = types.NewProtoFromStreamingNodeInfo(writer.Node)
			next.inner.State = streamingpb.PChannelMetaState_PCHANNEL_META_STATE_ASSIGNED
			next.inner.LastAssignTimestampSeconds = uint64(time.Now().Unix())
			next.walReplicaID = writer.Channel.WALReplicaID
		}
		cm.channels[id] = next
		cm.metrics.AssignPChannelStatus(next)
		changed = true
	}
	if changed {
		cm.version.Local++
		cm.metrics.UpdateAssignmentVersion(cm.version.Local)
		cm.cond.UnsafeBroadcast()
	}
}

// GetLatestWALLocated returns the server id of the node that the wal of the vChannel is located.
func (cm *ChannelManager) GetLatestWALLocated(ctx context.Context, pchannel string) (int64, bool) {
	cm.cond.L.Lock()
	defer cm.cond.L.Unlock()

	pChannelMeta, ok := cm.channels[types.ChannelID{Name: pchannel}]
	if !ok {
		return 0, false
	}
	if pChannelMeta.IsAssignedOrAssigning() {
		return pChannelMeta.CurrentServerID(), true
	}
	return 0, false
}

// GetLatestChannelAssignment returns the latest channel assignment.
func (cm *ChannelManager) GetLatestChannelAssignment() (*WatchChannelAssignmentsCallbackParam, error) {
	var result WatchChannelAssignmentsCallbackParam
	if _, err := cm.applyAssignments(func(param WatchChannelAssignmentsCallbackParam) error {
		result = param
		return nil
	}); err != nil {
		return nil, err
	}
	return &result, nil
}

func (cm *ChannelManager) WatchAssignmentResult(ctx context.Context, cb WatchChannelAssignmentsCallback) error {
	// push the first balance result to watcher callback function if balance result is ready.
	version, err := cm.applyAssignments(cb)
	if err != nil {
		return err
	}
	for {
		// wait for version change, and apply the latest assignment to callback.
		if err := cm.waitChanges(ctx, version); err != nil {
			return err
		}
		if version, err = cm.applyAssignments(cb); err != nil {
			return err
		}
	}
}

// UpdateReplicateConfiguration updates the in-memory replicate configuration.
func (cm *ChannelManager) UpdateReplicateConfiguration(ctx context.Context, result message.BroadcastResultAlterReplicateConfigMessageV2) error {
	msg := result.Message
	config := replicateutil.MustNewConfigHelper(paramtable.Get().CommonCfg.ClusterPrefix.GetValue(), msg.Header().ReplicateConfiguration)
	cm.cond.L.Lock()
	defer cm.cond.L.Unlock()

	if cm.replicateConfig != nil && proto.Equal(config.GetReplicateConfiguration(), cm.replicateConfig.GetReplicateConfiguration()) {
		// check if the replicate configuration is changed.
		// if not changed, return it directly.
		return nil
	}

	appendResults := lo.MapKeys(result.Results, func(_ *message.AppendResult, key string) string {
		return funcutil.ToPhysicalChannel(key)
	})
	newIncomingCDCTasks := cm.getNewIncomingTask(config, appendResults)

	// Check if this is a force promote based on message header
	isForcePromote := msg.Header().ForcePromote

	var configMeta *streamingpb.ReplicateConfigurationMeta
	if isForcePromote {
		// For force promotes, mark the config with force flags
		configMeta = &streamingpb.ReplicateConfigurationMeta{
			ReplicateConfiguration: config.GetReplicateConfiguration(),
			ForcePromoted:          true,
		}
		cm.Logger().Info(ctx, "Applying force promote to replicate configuration",
			replicateutil.ConfigLogField(config.GetReplicateConfiguration()),
		)
	} else {
		// For normal replicate configuration updates, don't set force flags
		configMeta = &streamingpb.ReplicateConfigurationMeta{
			ReplicateConfiguration: config.GetReplicateConfiguration(),
			ForcePromoted:          false,
		}
	}

	if err := resource.Resource().StreamingCatalog().SaveReplicateConfiguration(ctx, configMeta, newIncomingCDCTasks); err != nil {
		cm.Logger().Error(ctx, "failed to save replicate configuration", mlog.Err(err))
		return err
	}

	cm.Logger().Info(ctx, "Saved replicate configuration", replicateutil.ConfigLogField(config.GetReplicateConfiguration()))

	cm.replicateConfig = config
	// Recompute availableInReplication for all channels after config update
	for _, ch := range cm.channels {
		ch.availableInReplication = isChannelAvailableInReplication(ch.Name(), cm.replicateConfig)
	}
	cm.cond.UnsafeBroadcast()
	cm.version.Local++
	cm.metrics.UpdateAssignmentVersion(cm.version.Local)
	cm.replicateRole.Store(int32(config.GetCurrentCluster().Role()))
	return nil
}

// getNewIncomingTask gets the new incoming task from replicatingTasks.
func (cm *ChannelManager) getNewIncomingTask(newConfig *replicateutil.ConfigHelper, appendResults map[string]*message.AppendResult) []*streamingpb.ReplicatePChannelMeta {
	incoming := newConfig.GetCurrentCluster()
	var current *replicateutil.MilvusCluster
	if cm.replicateConfig != nil {
		current = cm.replicateConfig.GetCurrentCluster()
	}
	incomingReplicatingTasks := make([]*streamingpb.ReplicatePChannelMeta, 0, len(incoming.TargetClusters()))
	for _, targetCluster := range incoming.TargetClusters() {
		// Determine which pchannels are new and need CDC tasks.
		// If the target cluster already exists, only create tasks for newly appended pchannels.
		newPchannels := targetCluster.GetPchannels()
		skipGetReplicateCheckpoint := false
		if current != nil {
			if currentTarget := current.TargetCluster(targetCluster.GetClusterId()); currentTarget != nil {
				existingCount := len(currentTarget.GetPchannels())
				if existingCount >= len(newPchannels) {
					// No new pchannels, skip this target cluster.
					continue
				}
				// Only process newly appended pchannels (validator ensures existing pchannels are preserved at same positions).
				newPchannels = newPchannels[existingCount:]
				// For pchannel-increasing tasks, the secondary WAL for new pchannels hasn't received
				// the AlterReplicateConfig yet, so GetReplicateInfo would fail. Skip it and use
				// InitializedCheckpoint directly. The secondary filters out duplicates on restart.
				skipGetReplicateCheckpoint = true
			}
		}
		for _, pchannel := range newPchannels {
			sourceClusterID := targetCluster.SourceCluster().ClusterId
			sourcePChannel := targetCluster.MustGetSourceChannel(pchannel)
			checkpointTimeTick := appendResults[sourcePChannel].TimeTick
			if skipGetReplicateCheckpoint {
				// For pchannel-increasing tasks, the CDC scanner uses DeliverFilterTimeTickGT
				// (strictly greater than). Subtract 1 so the AlterReplicateConfig message itself
				// (whose TimeTick == appendResults.TimeTick) is included in the scan.
				// The secondary needs this message on ALL pchannels for the broadcast to complete.
				checkpointTimeTick--
			}
			incomingReplicatingTasks = append(incomingReplicatingTasks, &streamingpb.ReplicatePChannelMeta{
				SourceChannelName: sourcePChannel,
				TargetChannelName: pchannel,
				TargetCluster:     targetCluster.MilvusCluster,
				// The checkpoint is set as the initialized checkpoint for one cdc-task,
				// when the startup of one cdc-task, the checkpoint returned from the target cluster is nil,
				// so we set the initialized checkpoint here to start operation from here.
				// the InitializedCheckpoint is always keep same semantic with the checkpoint at target cluster.
				// so the cluster id is the source cluster id (aka. current cluster id)
				InitializedCheckpoint: &commonpb.ReplicateCheckpoint{
					ClusterId: sourceClusterID,
					Pchannel:  sourcePChannel,
					MessageId: appendResults[sourcePChannel].LastConfirmedMessageID.IntoProto(),
					TimeTick:  checkpointTimeTick,
				},
				SkipGetReplicateCheckpoint: skipGetReplicateCheckpoint,
			})
		}
	}
	return incomingReplicatingTasks
}

// applyAssignments applies the assignments.
func (cm *ChannelManager) applyAssignments(cb WatchChannelAssignmentsCallback) (typeutil.VersionInt64Pair, error) {
	cm.cond.L.Lock()
	assignments := make([]types.PChannelInfoAssigned, 0, len(cm.channels))
	for _, c := range cm.channels {
		if c.IsAssigned() {
			assignments = append(assignments, c.CurrentAssignment())
		}
	}
	version := cm.version
	cchannelAssignment := proto.Clone(cm.cchannelMeta).(*streamingpb.CChannelMeta)
	pchannelViews := newPChannelMetaView(cm.channels)
	cm.cond.L.Unlock()

	var replicateConfig *commonpb.ReplicateConfiguration
	if cm.replicateConfig != nil {
		replicateConfig = cm.replicateConfig.GetReplicateConfiguration()
	}
	return version, cb(WatchChannelAssignmentsCallbackParam{
		StreamingVersion: cm.streamingVersion,
		Version:          version,
		CChannelAssignment: &streamingpb.CChannelAssignment{
			Meta: cchannelAssignment,
		},
		PChannelView:           pchannelViews,
		Relations:              assignments,
		ReplicateConfiguration: replicateConfig,
	})
}

// waitChanges waits for the layout to be updated.
func (cm *ChannelManager) waitChanges(ctx context.Context, version typeutil.Version) error {
	cm.cond.L.Lock()
	for version.EQ(cm.version) {
		if err := cm.cond.Wait(ctx); err != nil {
			return err
		}
	}
	cm.cond.L.Unlock()
	return nil
}
