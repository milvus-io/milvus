package vchannel

import (
	"context"
	"maps"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/materializedview"
	"github.com/milvus-io/milvus/pkg/v3/proto/materializedviewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/messageutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Retain the physical source message until the last consumer of its target projection finishes.
func (m *PChannelRecoveryManager) deliverTarget(ctx context.Context, module *VChannelRecoveryModule, src message.RetainedImmutableMessage, target message.ImmutableMessage) error {
	hold := src.Clone()
	key := pendingTarget{source: src.Message().VChannel(), at: src.Message().TimeTick(), module: module}
	m.bindingMu.Lock()
	if m.pendingTargets == nil {
		m.pendingTargets = make(map[pendingTarget]int)
	}
	m.pendingTargets[key]++
	m.bindingMu.Unlock()
	owner := message.NewOwnedImmutableMessageWithFinalizer(target, func(poisoned bool) {
		m.bindingMu.Lock()
		m.pendingTargets[key]--
		if m.pendingTargets[key] == 0 {
			delete(m.pendingTargets, key)
		}
		m.bindingMu.Unlock()
		if poisoned {
			hold.PoisonedRelease()
		} else {
			hold.Release()
		}
	})
	handle := owner.Clone()
	_, err := module.observeMessage(ctx, handle, src.Message())
	if err != nil {
		handle.IntoPoisoned()
	}
	handle.Release()
	owner.Release()
	return err
}

type pendingTarget struct {
	source string
	at     uint64
	module *VChannelRecoveryModule
}

func (m *PChannelRecoveryManager) pendingMaterializedTargets(source string, through uint64) map[*VChannelRecoveryModule]bool {
	m.bindingMu.RLock()
	defer m.bindingMu.RUnlock()
	var targets map[*VChannelRecoveryModule]bool
	for k := range m.pendingTargets {
		if k.source == source && k.at <= through {
			if targets == nil {
				targets = map[*VChannelRecoveryModule]bool{}
			}
			targets[k.module] = true
		}
	}
	return targets
}

type boundInput struct {
	// Delete replay can lag behind DropPartition while the old query view is in use.
	// IDs are immutable. Retain mappings for this WAL owner until the binding is released.
	deletePartitions   map[int64]int64
	source             string
	input              *materializedview.Input
	start              uint64
	restoredDDLThrough uint64
	module             *VChannelRecoveryModule
}

func (m *PChannelRecoveryManager) addInput(src string, b boundInput) {
	if m.config.SummaryManager != nil {
		m.config.SummaryManager.BindMaterializedView(src, b.input.Channel, b.start)
	}
	m.bindingMu.Lock()
	defer m.bindingMu.Unlock()
	if m.inputs == nil {
		m.inputs = map[string][]boundInput{}
		m.inputSources = make(map[string]boundInput)
	}
	b.source = src
	b.deletePartitions = maps.Clone(b.input.Partitions)
	m.inputs[src] = append(m.inputs[src], b)
	m.inputSources[b.input.Channel] = b
}

func (m *PChannelRecoveryManager) removeInput(src string, id int64) {
	m.bindingMu.Lock()
	defer m.bindingMu.Unlock()
	var keep []boundInput
	for _, b := range m.inputs[src] {
		if b.input.CollectionID != id {
			keep = append(keep, b)
		} else {
			delete(m.inputSources, b.input.Channel)
		}
	}
	if len(keep) == 0 {
		delete(m.inputs, src)
	} else {
		m.inputs[src] = keep
	}
}

// QueryMVCCChannel resolves the WAL clock for the target's query view.
func (m *PChannelRecoveryManager) QueryMVCCChannel(channel string) string {
	if m != nil {
		m.bindingMu.RLock()
		source := m.inputSources[channel].source
		m.bindingMu.RUnlock()
		if source != "" {
			return source
		}
	}
	return channel
}

// ObserveBoundQueryBarrier advances each target after the ordered source prefix has been consumed.
func (m *PChannelRecoveryManager) ObserveBoundQueryBarrier(ctx context.Context, source string, tick uint64) {
	for _, b := range m.materializedInputs(source) {
		b.module.ObserveQueryBarrier(ctx, tick)
	}
}

func (m *PChannelRecoveryManager) materializedInputs(src string) []boundInput {
	m.bindingMu.RLock()
	defer m.bindingMu.RUnlock()
	return m.inputs[src]
}

// PrepareMaterializedInputs runs on the ordered PChannel scanner before Summary advances coverage.
func (m *PChannelRecoveryManager) PrepareMaterializedInputs(ctx context.Context, src message.RetainedImmutableMessage) (map[string]*schemapb.IDs, func() error, error) {
	msg := src.Message()
	var results map[string]*schemapb.IDs
	var pending []func() error
	for _, b := range m.materializedInputs(msg.VChannel()) {
		if msg.TimeTick() <= b.start {
			continue
		}
		switch msg.MessageType() {
		case message.MessageTypeInsert, message.MessageTypeUpsert, message.MessageTypeDelete, message.MessageTypeTxn:
			target, ids, err := b.input.Derive(ctx, msg)
			if err != nil {
				return nil, nil, err
			}
			if ids != nil {
				if results == nil {
					results = make(map[string]*schemapb.IDs)
				}
				results[b.input.Channel] = ids
			}
			if target != nil {
				pending = append(pending, func() error {
					if err := m.deliverTarget(ctx, b.module, src, target); err != nil {
						return err
					}
					m.markModuleUpdated(b.module)
					return nil
				})
			}
		}
	}
	if len(pending) == 0 {
		return results, nil, nil
	}
	return results, func() error {
		for _, f := range pending {
			if err := f(); err != nil {
				return err
			}
		}
		return nil
	}, nil
}

func (m *PChannelRecoveryManager) createMaterializedView(ctx context.Context, src message.RetainedImmutableMessage) error {
	create := message.MustAsImmutableCreateMaterializedViewMessageV1(src.Message())
	target, err := messageutil.MaterializedViewCollection(create)
	if err != nil {
		return err
	}
	for _, b := range m.materializedInputs(create.VChannel()) {
		if b.input.CollectionID == target.Header().CollectionId {
			return nil
		}
	}
	if existing := m.Module(target.VChannel()); existing != nil {
		existing.mu.Lock()
		retired := existing.vchannelView != nil && existing.vchannelView.IsTombstoned()
		existing.mu.Unlock()
		if retired {
			// A durable drop has already joined all effects on this collection ID.
			return nil
		}
	}
	source := m.Module(create.VChannel())
	if source == nil {
		return merr.WrapErrServiceInternalMsg("missing source shard %s", create.VChannel())
	}
	source.mu.Lock()
	if source.vchannelView == nil {
		source.mu.Unlock()
		return merr.WrapErrServiceInternalMsg("missing source schema for %s", create.VChannel())
	}
	_, schema := source.vchannelView.GetSchema(create.TimeTick())
	source.mu.Unlock()
	info := create.MustBody().GetMaterializedViewInfo()
	state, err := materializedview.Bind(info, schema)
	if err != nil {
		return err
	}
	in, err := materializedview.NewInput(target.VChannel(), target.Header().CollectionId, state, info.Schema)
	if err != nil {
		return err
	}
	module := m.moduleForMessage(target)
	if module == nil {
		return merr.WrapErrServiceInternalMsg("cannot create materialized view shard %s", target.VChannel())
	}
	if err := m.deliverTarget(ctx, module, src, target); err != nil {
		return err
	}
	module.mu.Lock()
	view := module.vchannelView
	view.mu.Lock()
	view.meta.MaterializedView = state
	view.dirty = true
	view.mu.Unlock()
	view.SetTransformMaterializedTimeTick(create.TimeTick())
	module.mu.Unlock()
	m.addInput(create.VChannel(), boundInput{input: in, start: create.TimeTick(), module: module})
	m.markModuleUpdated(module)
	return nil
}

func (m *PChannelRecoveryManager) observeBoundDDL(ctx context.Context, src message.RetainedImmutableMessage) error {
	msg := src.Message()
	if msg.MessageType() == message.MessageTypeCreateMaterializedView {
		return m.createMaterializedView(ctx, src)
	}
	switch msg.MessageType() {
	case message.MessageTypeDropMaterializedView, message.MessageTypeDropCollection, message.MessageTypeCreatePartition, message.MessageTypeDropPartition:
	default:
		return nil
	}
	for _, b := range m.materializedInputs(msg.VChannel()) {
		if msg.TimeTick() <= max(b.start, b.restoredDDLThrough) {
			continue
		}
		in := b.input
		var target message.ImmutableMessage
		switch msg.MessageType() {
		case message.MessageTypeDropMaterializedView:
			if message.MustAsImmutableDropMaterializedViewMessageV1(msg).Header().MaterializedViewId != in.CollectionID {
				continue
			}
			fallthrough
		case message.MessageTypeDropCollection:
			target = messageutil.MaterializedViewDrop(msg, in.Channel, in.CollectionID)
			m.removeInput(msg.VChannel(), in.CollectionID)
		case message.MessageTypeCreatePartition:
			create := message.MustAsImmutableCreatePartitionMessageV1(msg)
			for _, p := range create.Header().MaterializedViewPartitions {
				if p.MaterializedViewId == in.CollectionID {
					m.bindingMu.Lock()
					in.Partitions[create.Header().PartitionId] = p.TargetPartitionId
					b.deletePartitions[create.Header().PartitionId] = p.TargetPartitionId
					m.bindingMu.Unlock()
					target = messageutil.MaterializedViewPartitionCreate(create, in.Channel, in.CollectionID, p.TargetPartitionId)
				}
			}
		case message.MessageTypeDropPartition:
			id := message.MustAsImmutableDropPartitionMessageV1(msg).Header().PartitionId
			if part, ok := in.Partitions[id]; ok {
				target = messageutil.MaterializedViewPartitionDrop(msg, in.Channel, in.CollectionID, part)
				delete(in.Partitions, id)
			}
		}
		if target != nil {
			if err := m.deliverTarget(ctx, b.module, src, target); err != nil {
				return err
			}
			if msg.MessageType() == message.MessageTypeCreatePartition || msg.MessageType() == message.MessageTypeDropPartition {
				b.module.mu.Lock()
				v := b.module.vchannelView
				v.mu.Lock()
				pairs := make([]*materializedviewpb.InheritedPartitionPair, 0, len(in.Partitions))
				for source, target := range in.Partitions {
					pairs = append(pairs, &materializedviewpb.InheritedPartitionPair{SourcePartitionId: source, TargetPartitionId: target})
				}
				v.meta.MaterializedView.Partitioning.GetInheritSource().Pairs = pairs
				v.dirty = true
				v.mu.Unlock()
				b.module.mu.Unlock()
			}
			m.markModuleUpdated(b.module)
		}
	}
	return nil
}
