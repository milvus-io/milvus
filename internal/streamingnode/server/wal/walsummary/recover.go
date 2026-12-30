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

package walsummary

import (
	"context"
	"math"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
)

// Restore reads the newest complete manifest and its continuous tail. The
// caller must claim its assignment/checkpoint before calling this method once,
// before observation. Publication is submitted to NodeScheduler, never done
// inline. An absent manifest leaves WAL replay to the caller's safe checkpoint.
// Writers must receive a fresh assignment term on every reopen, including when
// the previous attempt left no manifest. Same-term recovery supports reads only.
func (m *Manager) Restore(ctx context.Context) error {
	snapshot, err := ReadSnapshot(ctx, m.cfg.Store, m.cfg.Term)
	if err != nil {
		return err
	}
	m.RestoreSnapshot(snapshot)
	return nil
}

// Snapshot owns the manifest and the consecutive immutable chunks found after
// its publication. Reading it has no storage side effects.
type Snapshot struct {
	manifest   *streamingpb.PChannelSummaryManifest
	sourceTerm int64
	published  bool
	unchanged  bool
}

// ReadSnapshot can run on the successor after Prepare drains the source.
func ReadSnapshot(ctx context.Context, store *Store, term int64) (*Snapshot, error) {
	terms, err := store.ListManifestTerms(ctx, math.MaxInt64)
	if err != nil {
		return nil, err
	}
	manifest := &streamingpb.PChannelSummaryManifest{}
	var sourceTerm int64
	found := len(terms) > 0
	if found {
		sourceTerm = terms[0]
		if sourceTerm > term {
			return nil, merr.WrapErrServiceUnavailableMsg("summary manifest term %d supersedes writer term %d", sourceTerm, term)
		}
		var exists bool
		manifest, exists, err = store.ReadManifestOfTerm(ctx, sourceTerm)
		if err != nil {
			return nil, err
		}
		if !exists {
			return nil, merr.WrapErrServiceUnavailableMsg("summary manifest disappeared during recovery")
		}
		if err := validateManifest(manifest); err != nil {
			return nil, err
		}
	}
	original := proto.Clone(manifest).(*streamingpb.PChannelSummaryManifest)
	if found && (manifest.Coverage == nil || manifest.Coverage.GetGeneration() != math.MaxUint64) {
		from := uint64(0)
		if manifest.Coverage != nil {
			from = manifest.Coverage.GetGeneration() + 1
		}
		tail, err := store.ProbeChunkForwardOfTerm(ctx, sourceTerm, from)
		if err != nil {
			return nil, err
		}
		for _, entry := range tail {
			if manifest.Coverage != nil && (manifest.Coverage.GetEndTimeTick() == math.MaxUint64 || entry.GetStartTimeTick() != manifest.Coverage.GetEndTimeTick()+1) {
				return nil, storeCorruptedf("summary tail is not contiguous with covered WAL prefix at generation %d", entry.GetGeneration())
			}
			recordChunk(manifest, entry)
		}
	}
	if err := validateManifest(manifest); err != nil {
		return nil, err
	}
	return &Snapshot{manifest: manifest, sourceTerm: sourceTerm, published: found, unchanged: proto.Equal(original, manifest)}, nil
}

// RestoreSnapshot consumes the privately owned snapshot after writer activation.
func (m *Manager) RestoreSnapshot(snapshot *Snapshot) {
	m.installSnapshot(snapshot)
	m.scheduleManifest()
}

// QuerySnapshot holds the immutable inputs for bounded Delete replay on one
// VChannel. It cannot be installed as a writer's recovery snapshot.
type QuerySnapshot struct {
	store       *Store
	vchannel    string
	coverage    *streamingpb.SummaryCoverage
	fastForward uint64
	chunks      []*streamingpb.PChannelSummaryChunkIndexEntry
}

// CoverageEndTimeTick is the inclusive end of durable summary coverage.
func (s *QuerySnapshot) CoverageEndTimeTick() uint64 {
	if s == nil {
		return 0
	}
	return s.coverage.GetEndTimeTick()
}

// QuerySnapshots projects a validated read-only snapshot in one pass. Keep
// whole immutable index entries for footer validation, even for mixed chunks.
func (s *Snapshot) QuerySnapshots(store *Store, vchannels []string) map[string]*QuerySnapshot {
	views := make(map[string]*QuerySnapshot, len(vchannels))
	for _, vc := range vchannels {
		if views[vc] != nil {
			continue
		}
		views[vc] = &QuerySnapshot{
			store:       store,
			vchannel:    vc,
			coverage:    s.manifest.GetCoverage(),
			fastForward: s.manifest.GetTransformFastForwardTimeTick()[vc],
		}
	}
	for _, chunk := range s.manifest.GetChunks() {
		for _, index := range chunk.GetVchannels() {
			view := views[index.GetVchannel()]
			if view == nil || index.GetTransform() == nil {
				continue
			}
			if n := len(view.chunks); n == 0 || view.chunks[n-1] != chunk {
				view.chunks = append(view.chunks, chunk)
			}
		}
	}
	return views
}

// EndTimeTick returns the durable WAL TimeTick covered by this snapshot.
func (s *QuerySnapshot) EndTimeTick() uint64 {
	if s == nil {
		return 0
	}
	return s.coverage.GetEndTimeTick()
}

// NewStream gives each capture its own manifest, cache and pending records.
// Coverage bounds every durable section, including chunks omitted above.
func (s *QuerySnapshot) NewStream(ctx context.Context, suffix []message.ImmutableMessage, through uint64) *Stream {
	reader := NewManager(ManagerConfig{Store: s.store})
	reader.manifest.Coverage = proto.CloneOf(s.coverage)
	reader.manifest.TransformFastForwardTimeTick = map[string]uint64{s.vchannel: s.fastForward}
	reader.restoredTimeTick = s.coverage.GetEndTimeTick()
	reader.readableThrough = reader.restoredTimeTick
	reader.chunkIndex.chunks = make([]*indexedChunk, 0, len(s.chunks))
	for _, chunk := range s.chunks {
		reader.chunkIndex.chunks = append(reader.chunkIndex.chunks, reader.chunkIndex.newChunk(chunk, nil))
	}
	// Physical control messages carry no Delete records. The scanner's
	// complete prefix below covers them even on an idle VChannel.
	for _, msg := range suffix {
		if msg.VChannel() == s.vchannel {
			reader.ObserveMessage(ctx, msg)
		}
	}
	reader.mu.Lock()
	reader.advanceReadableLocked(through)
	reader.mu.Unlock()
	stream := NewStream(reader)
	stream.projected, stream.projectedVChannel = true, s.vchannel
	return stream
}

func (m *Manager) installSnapshot(snapshot *Snapshot) {
	manifest := snapshot.manifest
	m.mu.Lock()
	m.manifest = manifest
	for _, chunk := range manifest.GetChunks() {
		m.chunkIndex.chunks = append(m.chunkIndex.chunks, m.chunkIndex.newChunk(chunk, nil))
	}
	m.reopenedTerm = snapshot.published && snapshot.sourceTerm == m.cfg.Term
	m.manifestPublished = snapshot.published && snapshot.sourceTerm == m.cfg.Term
	m.manifestVersion = 1
	m.publishedVersion = 0
	if m.manifestPublished && snapshot.unchanged {
		m.publishedVersion = 1
	}
	if last := manifest.GetCoverage(); last != nil {
		m.generationExhausted = last.GetGeneration() == math.MaxUint64
		if !m.generationExhausted {
			m.nextGeneration = last.GetGeneration() + 1
		}
	}
	m.latestCoveredTimeTick = manifest.GetCoverage().GetEndTimeTick()
	m.restoredTimeTick = m.latestCoveredTimeTick
	m.advanceReadableLocked(m.restoredTimeTick)
	m.advanceLastAckedLocked(m.restoredTimeTick)
	m.sealedThrough = m.restoredTimeTick
	for _, chunk := range manifest.GetChunks() {
		for _, index := range chunk.GetVchannels() {
			m.durableFrontiers[index.GetVchannel()] = max(m.durableFrontiers[index.GetVchannel()], index.GetEndTimetick())
		}
	}
	m.mu.Unlock()
}

// validateManifest checks structure without reading retained chunk bodies.
func validateManifest(manifest *streamingpb.PChannelSummaryManifest) error {
	coverage := manifest.GetCoverage()
	if coverage != nil && (coverage.GetStartTimeTick() == 0 || coverage.GetStartTimeTick() > coverage.GetEndTimeTick() || coverage.GetTerm() <= 0) {
		return storeCorruptedf("invalid summary coverage")
	}
	for _, frontier := range manifest.GetTransformFastForwardTimeTick() {
		if frontier > coverage.GetEndTimeTick() {
			return storeCorruptedf("summary fast-forward exceeds coverage")
		}
	}
	if len(manifest.GetChunks()) == 0 {
		return nil
	}
	if coverage == nil {
		return storeCorruptedf("summary manifest is missing coverage")
	}
	var previous *streamingpb.PChannelSummaryChunkIndexEntry
	for _, chunk := range manifest.GetChunks() {
		if err := validateChunkIndex(chunk); err != nil {
			return err
		}
		if chunk.GetStartTimeTick() < coverage.GetStartTimeTick() || chunk.GetEndTimetick() > coverage.GetEndTimeTick() ||
			(previous != nil && (previous.GetGeneration() == math.MaxUint64 || chunk.GetGeneration() != previous.GetGeneration()+1 || previous.GetEndTimetick() == math.MaxUint64 || chunk.GetStartTimeTick() != previous.GetEndTimetick()+1)) {
			return storeCorruptedf("invalid or discontinuous summary manifest")
		}
		previous = chunk
	}
	if previous.GetGeneration() != coverage.GetGeneration() || previous.GetTerm() != coverage.GetTerm() || previous.GetEndTimetick() != coverage.GetEndTimeTick() {
		return storeCorruptedf("summary manifest tail differs from coverage")
	}
	return nil
}

func validateChunkIndex(chunk *streamingpb.PChannelSummaryChunkIndexEntry) error {
	if chunk == nil || chunk.GetStartTimeTick() == 0 || chunk.GetStartTimeTick() > chunk.GetEndTimetick() {
		return storeCorruptedf("invalid summary chunk coverage")
	}
	for _, index := range chunk.GetVchannels() {
		if index.GetStartTimetick() < chunk.GetStartTimeTick() || index.GetEndTimetick() > chunk.GetEndTimetick() || index.GetStartTimetick() > index.GetEndTimetick() {
			return storeCorruptedf("summary section exceeds chunk coverage")
		}
		if err := validateTransformIndex(index); err != nil {
			return err
		}
	}
	return nil
}

// Manifest returns an independent snapshot; callers cannot mutate runtime state.
func (m *Manager) Manifest() *streamingpb.PChannelSummaryManifest {
	m.mu.Lock()
	defer m.mu.Unlock()
	return proto.Clone(m.manifest).(*streamingpb.PChannelSummaryManifest)
}

// RestoreTransformGCTimeTicks restores the durable L0 pin and backlog accounting.
// VChannel recovery initializes DataView retention separately from its origin.
func (m *Manager) RestoreTransformGCTimeTicks(vchannels map[string]*streamingpb.VChannelMeta) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for vchannel, meta := range vchannels {
		frontier := meta.GetTransformMaterializedTimeTick()
		// Dropped/tombstoned metadata can precede L0 completion. Only its
		// persisted M counts as completed work; final cleanup removes the pin.
		if frontier > m.gcFrontiers[vchannel] {
			m.gcFrontiers[vchannel] = frontier
			m.materializedFrontiers[vchannel] = max(m.materializedFrontiers[vchannel], frontier)
		}
		if split := meta.GetSplit(); split.GetSourceVchannel() == vchannel && split.GetSwitchTimeTick() > 0 && !metautil.IsCompactSplitTombstone(meta) {
			if m.splitSwitchCap == nil {
				m.splitSwitchCap = make(map[string]uint64)
			}
			m.splitSwitchCap[vchannel] = split.GetSwitchTimeTick()
		}
	}
}
