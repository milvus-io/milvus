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

package streamingnode

import (
	"context"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/kv/txn"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// SaveRecoverySnapshot saves a WAL recovery snapshot in one compound
// operation: module upserts/removals, salvage checkpoint, and strictly last
// the consume checkpoint - the commit point of the snapshot.
// Nil or empty parts of the snapshot are skipped.
//
// Every component transaction checks the writer term before
// writing, including every batch of an oversized snapshot. The final checkpoint
// remains the last write. The writer claims its term before reading the recovery baseline.
func (c *catalog) SaveRecoverySnapshot(ctx context.Context, pChannelName string, snapshot *metastore.WALRecoverySnapshot) error {
	if snapshot == nil {
		return nil
	}
	b := txn.New()
	// Aggregate every module mutation before adding the checkpoint commit
	// marker. Closed and tombstoned recovery metadata remains persisted until
	// the growing-module cleanup task explicitly includes its removal here.
	removes := make([]string, 0, len(snapshot.RemovedSegmentIDs))
	schemaSaves := make(map[string]string)
	vchannelSaves := make(map[string]string, len(snapshot.VChannels)+len(snapshot.VChannelBaseMetas))
	segmentSaves := make(map[string]string, len(snapshot.SegmentAssignments))
	for _, info := range snapshot.SegmentAssignments {
		key := buildSegmentAssignmentKey(pChannelName, info.GetSegmentId())
		data, err := proto.Marshal(info)
		if err != nil {
			return merr.WrapErrSerializationFailed(err, "marshal segment %d at pchannel %s", info.GetSegmentId(), pChannelName)
		}
		segmentSaves[key] = string(data)
	}
	for _, segmentID := range snapshot.RemovedSegmentIDs {
		removes = append(removes, buildSegmentAssignmentKey(pChannelName, segmentID))
	}
	for _, info := range snapshot.VChannels {
		vremoves, kvs, err := c.getRemovalAndSaveForVChannel(pChannelName, info)
		if err != nil {
			return err
		}
		removes = append(removes, vremoves...)
		baseKey := buildVChannelKey(pChannelName, info.GetVchannel())
		vchannelSaves[baseKey] = kvs[baseKey]
		delete(kvs, baseKey)
		for k, v := range kvs {
			schemaSaves[k] = v
		}
	}
	for _, info := range snapshot.VChannelBaseMetas {
		data, err := marshalVChannelBaseMeta(pChannelName, info)
		if err != nil {
			return err
		}
		vchannelSaves[buildVChannelKey(pChannelName, info.GetVchannel())] = data
	}
	// A vchannel cleanup also removes its transform-log meta. Keep the
	// vchannel removal last so the chunked fallback never exposes an orphaned
	// transform log for a vchannel that has already disappeared.
	for _, info := range snapshot.RemovedVChannels {
		removes = append(removes, buildVChannelKey(pChannelName, info.GetVchannel()))
		for _, schema := range info.GetCollectionInfo().GetSchemas() {
			removes = append(removes, buildVChannelSchemaKey(
				pChannelName,
				info.GetVchannel(),
				schema.GetCheckpointTimeTick(),
			))
		}
	}
	for vchannel, timeticks := range snapshot.RemovedVChannelSchemas {
		for _, timetick := range timeticks {
			key := buildVChannelSchemaKey(pChannelName, vchannel, timetick)
			removes = append(removes, key)
			// A schema change can be frozen after cleanup selected these durable
			// tombstones. Do not rewrite them from that newer full snapshot.
			delete(schemaSaves, key)
		}
	}
	for _, r := range removes {
		b.Remove(r)
	}
	// On chunked fallback, schemas must land before the base that publishes
	// their visibility through its checkpoint. Recovery ignores schemas ahead
	// of that checkpoint if a crash interrupts publication. The base must in
	// turn precede dependent segments. Atomic commits are unaffected.
	for k, v := range schemaSaves {
		b.Save(k, v)
	}
	for k, v := range vchannelSaves {
		b.Save(k, v)
	}
	for k, v := range segmentSaves {
		b.Save(k, v)
	}
	// The salvage checkpoint must be persisted before the consume checkpoint
	// to guarantee ordering across a crash in between. It is a plain save
	// staged after the bulk saves (still coalesced into the same save run), so
	// on the fallback path txn.Commit always flushes it before the CommitSave
	// below.
	if snapshot.SalvageCheckpoint != nil {
		key := buildSalvageCheckpointPath(pChannelName, snapshot.SalvageCheckpoint.GetClusterId())
		data, err := proto.Marshal(snapshot.SalvageCheckpoint)
		if err != nil {
			return merr.WrapErrSerializationFailed(err, "marshal salvage checkpoint at pchannel %s", pChannelName)
		}
		b.Save(key, string(data))
	}
	snapshotKV, err := c.writable(pChannelName)
	if err != nil {
		return err
	}
	if cp := snapshot.ConsumeCheckpoint; cp != nil {
		key := buildConsumeCheckpointKey(pChannelName)
		data, err := proto.Marshal(cp)
		if err != nil {
			return merr.WrapErrSerializationFailed(err, "marshal consume checkpoint for %s", pChannelName)
		}
		if snapshot.CreateOnly {
			snapshotKV.guards = []predicates.Predicate{predicates.KeyNotExist(key)}
		}
		b.CommitSave(key, string(data))
	}
	if anchor := snapshot.LegacyReplayAnchor; anchor != nil {
		key := buildWALPrefix(pChannelName) + keyLegacyReplayAnchor
		value, err := proto.Marshal(anchor)
		if err != nil {
			return merr.Wrap(err, "marshal legacy replay anchor")
		}
		// Preserve the input to a retry before removing any allocation that
		// depends on a replayed CreateSegment. The published V1 position stays put.
		if err := snapshotKV.MultiSave(ctx, map[string]string{key: string(value)}); err != nil {
			return err
		}
		if errors.Is(err, merr.ErrIoKeyNotFound) {
			if snapshot.ExpectedCheckpoint != nil {
				return err
			}
			if len(removes)+len(schemaSaves)+len(vchannelSaves)+len(segmentSaves) != 0 || snapshot.SalvageCheckpoint != nil {
				return merr.WrapErrServiceInternalMsg("initialize consume checkpoint before publishing components of pchannel %s", pChannelName)
			}
			checkpointFirstCreation = true
		} else {
			// Fast-fail on a strictly older publisher before the commit txn.
			currentCP := &streamingpb.WALCheckpoint{}
			if err := proto.Unmarshal([]byte(current), currentCP); err != nil {
				return merr.WrapErrSerializationFailed(err, "decode current consume checkpoint at pchannel %s", pChannelName)
			}
			if snapshot.ExpectedCheckpoint != nil && !proto.Equal(currentCP, snapshot.ExpectedCheckpoint) {
				return merr.WrapErrServiceUnavailable("consume checkpoint advanced during writer takeover")
			}
			if currentCP.GetTerm() > snapshot.ConsumeCheckpoint.GetTerm() {
				return merr.WrapErrServiceInternalMsg(
					"consume checkpoint of pchannel %s is fenced: recorded term %d is newer than publisher term %d",
					pChannelName, currentCP.GetTerm(), snapshot.ConsumeCheckpoint.GetTerm(),
				)
			}
			b.CommitSave(checkpointKey, checkpointValue)
		}
		snapshotKV = &recoverySnapshotKV{
			TxnKV: c.metaKV,
			guard: predicates.ValueEqual(checkpointKey, current),
		}
	}
	return txn.Commit(ctx, snapshotKV, b)
}
