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
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/idempotencyview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/messageutil"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
)

// DroppedVChannelTimeTick marks a VChannel whose durable Drop is cleanup-ready.
const DroppedVChannelTimeTick = math.MaxUint64

// Manager is the pchannel-scoped WALSummary runtime. A summary is one
// contiguous dense span of the pchannel log kept in two forms:
//
//   - in memory: the records of the span not yet sealed into a chunk.
//     ObserveMessage builds records for committed Inserts, Deletes and Updates
//     immediately and copies them into the pending buffer; the
//     WAL message itself is never retained.
//   - in object storage: sealed chunks, an append-only time-ordered log of
//     per-vchannel records, indexed by the manifest.
//
// Records are copied without retaining WAL handles. LastAcked exposes the
// continuous durable prefix that RecoveryStorage combines with its own
// completed point before publishing a checkpoint.
// mu guards in-memory state; publishMu serializes manifest writes.
type Manager struct {
	chunkIndex        *chunkIndex
	dataViewRetention map[string]uint64 // per-VChannel exclusive starts; unknown channels stay at zero

	mu sync.Mutex
	// Orphan scans require a globally drained reader snapshot. Prefix truncation
	// instead rotates readers, so new suffix readers cannot starve its deletion.
	// Cross-owner fencing is deliberately left to the GC design TODO.
	readMu                sync.RWMutex
	readers               *atomic.Int64 // current read epoch; rotated under mu at truncate
	publishMu             sync.Mutex
	cfg                   ManagerConfig
	pending               []stagedRecord
	pendingBytes          uint64
	pendingSealed         []*SealedChunk
	pendingFlushTimeTick  uint64
	nextGeneration        uint64
	generationExhausted   bool
	reopenedTerm          bool
	manifest              *streamingpb.PChannelSummaryManifest
	manifestVersion       uint64
	publishedVersion      uint64
	manifestPublished     bool
	manifestTask          *manifestWriteTask
	pressureThrough       uint64
	gcTask                *summaryGCTask
	orphanGCTask          *summaryOrphanGCTask
	lastAcked             uint64
	lastObserved          uint64
	uploadedFlushThrough  uint64 // flush markers whose preceding chunks have all uploaded
	sealedThrough         uint64
	latestCoveredTimeTick uint64
	queryBarriers         map[string]uint64 // volatile per-vchannel coverage; never persisted
	readableThrough       uint64
	readableChanged       chan struct{}
	transformNotifiers    map[string]*transformNotifier
	transformSubscribers  map[string]map[*dispatchSubscription]struct{}
	restoredTimeTick      uint64
	terminalErr           error
	gcFrontiers           map[string]uint64
	durableFrontiers      map[string]uint64
	durableTransforms     map[string][]*streamingpb.VChannelSummaryTransformIndex // immutable manifest sections in chunk order
	pendingTransforms     map[string]*streamingpb.VChannelSummaryTransformIndex
	materializedFrontiers map[string]uint64
}

// ManagerConfig carries the wiring of one pchannel's summary manager.
type ManagerConfig struct {
	// FetchDataViewRetention pulls the oldest retained DataView frontier before
	// each GC round. An unavailable frontier must not authorize retirement.
	FetchDataViewRetention func(context.Context) (map[string]uint64, error)
	// CacheMaxBytes bounds cached encoded chunk buffers per PChannel; zero disables residency.
	CacheMaxBytes uint64
	Runtime       moduleapi.Runtime
	// FlushMaxBytes seals a chunk at this staging size. Zero disables size-based sealing.
	FlushMaxBytes uint64
	PChannel      string
	Term          int64
	// Store is the object storage layer of the summary store.
	Store *Store
	// MaxRetentionBytes is the minimum retained object capacity after prefix GC.
	MaxRetentionBytes    uint64
	MaxRetentionDuration time.Duration
	GCInterval           time.Duration
	OrphanGCInterval     time.Duration
	IdempotencyRetention idempotencyview.RetentionConfig
	Logger               *mlog.Logger
	// OnFatal marks the owning WAL unavailable. It must not close or wait for
	// this manager's tasks; the callback runs on the failing task's goroutine.
	OnFatal func(error)
	// RequestMaterialization routes a bounded consumption request to its VChannel.
	RequestMaterialization func(vchannel string, through uint64)
}

// NewManager creates the summary manager of one pchannel.
func NewManager(config ManagerConfig) *Manager {
	return &Manager{
		chunkIndex:            newChunkIndex(config.CacheMaxBytes),
		gcFrontiers:           make(map[string]uint64),
		durableTransforms:     make(map[string][]*streamingpb.VChannelSummaryTransformIndex),
		pendingTransforms:     make(map[string]*streamingpb.VChannelSummaryTransformIndex),
		materializedFrontiers: make(map[string]uint64),
		cfg:                   config,
		manifest:              &streamingpb.PChannelSummaryManifest{},
		durableFrontiers:      make(map[string]uint64),
	}
}

// ObserveMessage copies one ordered WAL message into the summary without
// retaining its source handle. Size thresholds and PChannel flush boundaries
// schedule asynchronous writes.
// DDL messages preserve the history of previously committed requests.
func (m *Manager) ObserveMessage(ctx context.Context, msg message.ImmutableMessage) {
	_ = m.observeMessage(ctx, msg, m.reportTerminalError)
}

// ObserveForRecovery propagates projection failures to the ordered dispatcher
// so it can poison the WAL handle and stop before advertising new coverage.
func (m *Manager) ObserveForRecovery(ctx context.Context, msg message.ImmutableMessage) error {
	return m.observeMessage(ctx, msg, nil)
}

func (m *Manager) observeMessage(ctx context.Context, msg message.ImmutableMessage, onFailure func(context.Context, error)) error {
	if msg == nil {
		return nil
	}

	// Inspect coverage before decrypting anything. Persistence may advance the
	// frontiers while decoding, so recheck under the lock before consuming errors.
	m.mu.Lock()
	if err := m.terminalErr; err != nil {
		m.mu.Unlock()
		return err
	}
	stage := m.needsStagingLocked(msg)
	dispatch := msg.TimeTick() > m.readableThrough
	m.mu.Unlock()

	var idempotency *streamingpb.VChannelSummaryIdempotencyRecord
	var insert *streamingpb.VChannelSummaryInsertRecord
	var resultErr, entryErr error
	if stage {
		idempotency, insert, resultErr = insertSummaryOf(ctx, msg)
	}
	var entry *streamingpb.TransformLogEntry
	var entryBytes int
	if (stage || dispatch) && messageutil.ClassifyTransformLogMessage(msg).IsMutation() {
		entry, entryErr = messageutil.ReadTransformLogEntry(ctx, msg, messageutil.TransformEntryOption{})
		// Staging and live dispatch share this size even if coverage changes under the lock.
		entryBytes = proto.Size(entry)
	}
	var record stagedRecord
	var recordBytes uint64
	if stage && (idempotency != nil || entry != nil) {
		record = stagedRecord{
			entry:       entry,
			vchannel:    msg.VChannel(),
			timeTick:    msg.TimeTick(),
			idempotency: idempotency,
			insert:      insert,
		}
		recordBytes = stagedRecordSize(msg, &record, entryBytes)
	}

	m.mu.Lock()
	if err := m.terminalErr; err != nil {
		m.mu.Unlock()
		return err
	}
	stage = m.needsStagingLocked(msg)
	dispatch = msg.TimeTick() > m.readableThrough
	var payloadErr error
	if stage {
		payloadErr = resultErr
	}
	if payloadErr == nil && (stage || dispatch) {
		payloadErr = entryErr
	}
	if payloadErr != nil {
		if err := ctx.Err(); err != nil {
			m.mu.Unlock()
			return err
		}
		m.setTerminalErrorLocked(payloadErr)
		m.mu.Unlock()
		if onFailure != nil {
			onFailure(ctx, payloadErr)
		}
		return payloadErr
	}
	m.lastObserved = max(m.lastObserved, msg.TimeTick())
	if stage && (idempotency != nil || entry != nil) {
		if entry != nil {
			addTransformSize(m.pendingTransforms, record.vchannel, entry.GetTimeTick(), uint64(entryBytes))
		}
		m.pending = append(m.pending, record)
		m.pendingBytes += recordBytes
	}
	// An in-flight append can leave the ACK prefix ending on a data tick.
	// The following RecoveryBarrier still covers every Transform subscriber.
	if dispatch || (msg.MessageType() == message.MessageTypeRecoveryBarrier && msg.TimeTick() == m.readableThrough) {
		m.advanceReadableLocked(msg.TimeTick())
		m.notifyTransformMessageLocked(msg)
		m.dispatchTransformMessageLocked(msg, entry, entryBytes)
	}
	typ := msg.MessageType()
	flush := typ == message.MessageTypeAlterWAL || typ == message.MessageTypeFlushAll ||
		(typ == message.MessageTypeCreateAllSnapshots && msg.IsPChannelLevel())
	if flush && len(m.pending) == 0 {
		// A payload-free marker can arrive after its last record was sealed.
		// Tie its acknowledgement to that chunk, independently of later records.
		if n := len(m.pendingSealed); n > 0 {
			tail := m.pendingSealed[n-1]
			tail.flushThrough = max(tail.flushThrough, msg.TimeTick())
		} else {
			m.uploadedFlushThrough = max(m.uploadedFlushThrough, msg.TimeTick())
		}
	}
	m.refreshLastAckedLocked()
	overThreshold := m.cfg.FlushMaxBytes > 0 && m.pendingBytes >= m.cfg.FlushMaxBytes
	m.mu.Unlock()
	if flush {
		// Later writes may never arrive to seal a small batch. Cover the
		// observed marker without waiting for storage on the consume path.
		m.RequestFlushThrough(msg.TimeTick())
	} else if overThreshold {
		m.requestSeal()
	}
	return nil
}

func (m *Manager) needsStagingLocked(msg message.ImmutableMessage) bool {
	return msg.VChannel() != "" && !funcutil.IsControlChannel(msg.VChannel()) &&
		msg.TimeTick() > m.restoredTimeTick && msg.TimeTick() > m.durableFrontiers[msg.VChannel()]
}

// stagedRecordSize estimates what the record will cost in a chunk. It is what
// the retention byte budget is spent on, and what a staged span is measured by.
//
// For a delete that is the message: its payload is the primary keys, and the
// record is those keys. For an idempotent insert it is emphatically not — the
// message carries the whole row including its vectors, while the record keeps
// only the client key, the row offsets and the primary keys. Charging the
// message would seal chunks orders of magnitude too early and turn every large
// insert into its own chunk.
func stagedRecordSize(msg message.ImmutableMessage, record *stagedRecord, entryBytes int) uint64 {
	if record.insert == nil {
		return uint64(msg.EstimateSize())
	}
	return uint64(proto.Size(record.insert)) + uint64(proto.Size(record.idempotency)) + uint64(entryBytes)
}

// insertSummaryOf records every committed insert unit. Keyless writes retain
// their WAL positions without acquiring an idempotency identity. Optional
// Insert V1 results come from headers; new-format results use the row projection.
func insertSummaryOf(ctx context.Context, msg message.ImmutableMessage) (*streamingpb.VChannelSummaryIdempotencyRecord, *streamingpb.VChannelSummaryInsertRecord, error) {
	result, key, hasInsert, err := insertResultOf(ctx, msg)
	if err != nil {
		return nil, nil, err
	}
	if !hasInsert {
		return nil, nil, nil
	}

	insert := &streamingpb.VChannelSummaryInsertRecord{
		SourceMessageId:        messageIDProto(msg.MessageID()),
		SourceTimetick:         msg.TimeTick(),
		LastConfirmedMessageId: messageIDProto(msg.LastConfirmedMessageID()),
	}
	if result == nil && msg.MessageType() == message.MessageTypeTxn {
		// Keep the write fact, but never restore a duplicate response from an
		// incomplete transaction result.
		key = ""
	}
	keys := &streamingpb.VChannelSummaryIdempotencyRecord{Key: key}
	if result != nil {
		insert.Ids = result.GetIds()
		keys.RowOffsets = result.GetRowOffsets()
	}
	return keys, insert, nil
}

// insertResultOf reports whether the message contains committed inserts and
// returns their optional result and recoverable key, including replicated writes.
// Missing results do not erase the write fact.
//
// For a transaction it is REBUILT from the insert bodies rather than read off
// the commit: the interceptor merges the per-body results in memory and hands
// them to the window, and nothing stamps the merged value onto the CommitTxn
// message. Insert headers and Upsert PK/mapping carry these results. Merging them in
// RangeOver order reproduces exactly what the interceptor built (both go
// through MergeIdempotentInsertResults over the bodies in append order), which
// is what makes a post-restart duplicate answer with the same primary keys the
// first attempt returned.
func insertResultOf(ctx context.Context, msg message.ImmutableMessage) (*messagespb.IdempotentInsertResult, string, bool, error) {
	key := string(message.IdempotencyKeyOf(msg))
	if msg.MessageType() == message.MessageTypeTxn {
		if txn := message.AsImmutableTxnMessage(msg); txn != nil {
			key = string(message.IdempotencyKeyOf(txn.Commit()))
		}
	}
	return insertResultForSummary(ctx, msg, key != "")
}

// A transaction's commit key determines whether its bodies need results. Body
// keys alone do not establish a committed idempotency identity.
func insertResultForSummary(ctx context.Context, msg message.ImmutableMessage, needResult bool) (*messagespb.IdempotentInsertResult, string, bool, error) {
	switch msg.MessageType() {
	case message.MessageTypeInsert:
		if !needResult {
			return nil, "", true, nil
		}
		switch msg.Version() {
		case message.VersionOld, message.VersionV1:
			typed, err := message.AsImmutableInsertMessageV1(msg)
			if err != nil {
				return nil, "", true, nil
			}
			result := typed.Header().GetIdempotentResult()
			if msg.ReplicateHeader() != nil && message.ValidateIdempotentInsertResult(result) != nil {
				return nil, "", true, nil
			}
			return result, string(message.IdempotencyKeyOf(msg)), true, nil
		case message.VersionV2:
			result, err := message.BuildInsertOrUpsertResult(ctx, msg)
			return result, string(message.IdempotencyKeyOf(msg)), true, err
		default:
			panic("unexpected Insert message version")
		}
	case message.MessageTypeUpsert:
		if !needResult {
			return nil, "", true, nil
		}
		result, err := message.BuildInsertOrUpsertResult(ctx, msg)
		return result, string(message.IdempotencyKeyOf(msg)), true, err
	case message.MessageTypeTxn:
		txn := message.AsImmutableTxnMessage(msg)
		if txn == nil {
			return nil, "", false, nil
		}
		var results []*messagespb.IdempotentInsertResult
		hasInsert, missing := false, false
		err := txn.RangeOver(func(body message.ImmutableMessage) error {
			result, _, insert, err := insertResultForSummary(ctx, body, needResult)
			if err != nil {
				return err
			}
			hasInsert = hasInsert || insert
			missing = missing || (insert && result == nil)
			if result != nil {
				results = append(results, result)
			}
			return nil
		})
		if err != nil {
			return nil, "", hasInsert, err
		}
		if missing {
			return nil, "", hasInsert, nil
		}
		commit := txn.Commit()
		key := string(message.IdempotencyKeyOf(commit))
		if key != "" && commit.ReplicateHeader() != nil {
			bodyCnt := message.MustAsImmutableCommitTxnMessageV2(commit).Header().BodyCnt
			if bodyCnt == 0 || uint64(len(results)) != bodyCnt || txn.Size() != len(results) {
				return nil, "", hasInsert, nil
			}
		}
		merged, _, err := message.MergeIdempotentInsertResults(results...)
		if err != nil || merged == nil {
			return nil, "", hasInsert, err
		}
		return merged, key, hasInsert, nil
	default:
		return nil, "", false, nil
	}
}

func messageIDProto(id message.MessageID) *commonpb.MessageID {
	if id == nil {
		return nil
	}
	return id.IntoProto()
}

// seal takes the pending span out under the lock, organizes the records by
// vchannel, and enqueues the sealed chunk. The records are already built (see
// ObserveMessage); the vchannel grouping is the only organization left.
func (m *Manager) seal() *SealedChunk {
	m.mu.Lock()
	sc, err := m.sealLocked()
	failed := err != nil && m.setTerminalErrorLocked(err)
	m.mu.Unlock()
	if failed {
		m.reportTerminalError(context.TODO(), err)
	}
	return sc
}

func (m *Manager) sealLocked() (*SealedChunk, error) {
	if len(m.pending) == 0 || m.terminalErr != nil {
		return nil, nil
	}
	if m.reopenedTerm {
		// Read-only same-term recovery is allowed, but a writer must use a new
		// assignment term: old objects may exist beyond the first recovered gap.
		return nil, storeCorruptedf("summary writes after recovery require a fresh assignment term")
	}
	if m.generationExhausted {
		return nil, storeCorruptedf("summary generation exhausted")
	}
	// Keep removal and queue insertion atomic: observers must never see a gap
	// where an unwritten chunk appears to have no pending records.
	sc := buildSealedChunk(m.nextGeneration, m.pending)
	sc.Coverage = TimeTickRange{Start: m.sealedThrough + 1, End: m.lastObserved}
	sc.Transforms = m.pendingTransforms
	m.pendingTransforms = make(map[string]*streamingpb.VChannelSummaryTransformIndex)
	m.sealedThrough = m.lastObserved
	if m.nextGeneration == math.MaxUint64 {
		m.generationExhausted = true
	} else {
		m.nextGeneration++
	}
	m.pending = nil
	m.pendingBytes = 0
	m.pendingSealed = append(m.pendingSealed, sc)
	m.pendingFlushTimeTick = sc.MaxTimeTick
	return sc, nil
}

// buildSealedChunk organizes one chunk span by grouping records by vchannel.
func buildSealedChunk(generation uint64, pending []stagedRecord) *SealedChunk {
	recordsByVChannel := make(map[string][]*stagedRecord)
	var maxTimeTick uint64
	for i := range pending {
		record := &pending[i]
		recordsByVChannel[record.vchannel] = append(recordsByVChannel[record.vchannel], record)
		if record.timeTick > maxTimeTick {
			maxTimeTick = record.timeTick
		}
	}
	return &SealedChunk{
		Generation:        generation,
		RecordsByVChannel: recordsByVChannel,
		MaxTimeTick:       maxTimeTick,
	}
}

// writeChunk uploads only this immutable chunk. Each sealed chunk has its own
// scheduler task, so another upload may finish first.
func (m *Manager) writeChunk(ctx context.Context, sc *SealedChunk) error {
	sections := make(map[string]*ChunkSections, len(sc.RecordsByVChannel))
	for vchannel, staged := range sc.RecordsByVChannel {
		cs := &ChunkSections{transformBytes: sc.Transforms[vchannel].GetTotalSize()}
		for _, record := range staged {
			if record.entry != nil {
				cs.Transform = append(cs.Transform, record.entry)
			}
			if record.insert != nil {
				cs.Inserts = append(cs.Inserts, record.insert)
				cs.Idempotency = append(cs.Idempotency, record.idempotency)
			}
		}
		sections[vchannel] = cs
	}
	footer, payload, err := m.cfg.Store.writeChunk(ctx, sc.Generation, sections, sc.Coverage)
	if err != nil {
		return err
	}
	m.mu.Lock()
	sc.index = m.chunkIndex.newChunk(chunkIndexEntryFromFooter(footer, uint64(len(payload))),
		&chunkPayload{bytes: payload, footerStart: chunkFooterOffset(payload)})
	for len(m.pendingSealed) > 0 && m.pendingSealed[0].index != nil {
		head := m.pendingSealed[0]
		recordChunk(m.manifest, head.index.PChannelSummaryChunkIndexEntry)
		m.chunkIndex.chunks = append(m.chunkIndex.chunks, head.index)
		m.indexChunkTransformsLocked(head.index.PChannelSummaryChunkIndexEntry)
		for vchannel, records := range head.RecordsByVChannel {
			for _, record := range records {
				m.durableFrontiers[vchannel] = max(m.durableFrontiers[vchannel], record.timeTick)
			}
		}
		m.latestCoveredTimeTick = m.manifest.GetCoverage().GetEndTimeTick()
		m.uploadedFlushThrough = max(m.uploadedFlushThrough, head.flushThrough)
		m.manifestVersion++
		m.pendingSealed[0] = nil
		m.pendingSealed = m.pendingSealed[1:]
	}
	m.refreshLastAckedLocked()
	m.mu.Unlock()
	m.scheduleManifest()
	return nil
}

// IdempotencyVChannels returns every vchannel the summary holds idempotency
// records for, durable or not.
//
// Summary history can include channels absent from the current write path.
// Callers enumerating that history must use Summary membership rather than
// collection/segment membership. Bounded WAL-open restoration reads the keyed
// history directly through ReadIdempotencySnapshots without this enumeration.
func (m *Manager) IdempotencyVChannels() []string {
	m.mu.Lock()
	defer m.mu.Unlock()

	seen := make(map[string]struct{})
	for _, chunk := range m.manifest.GetChunks() {
		for _, index := range chunk.GetVchannels() {
			if index.GetInserts() != nil {
				seen[index.GetVchannel()] = struct{}{}
			}
		}
	}
	for _, sc := range m.pendingSealed {
		for vchannel, records := range sc.RecordsByVChannel {
			for _, record := range records {
				if record.insert != nil {
					seen[vchannel] = struct{}{}
					break
				}
			}
		}
	}
	for i := range m.pending {
		if m.pending[i].insert != nil {
			seen[m.pending[i].vchannel] = struct{}{}
		}
	}
	vchannels := make([]string, 0, len(seen))
	for vchannel := range seen {
		vchannels = append(vchannels, vchannel)
	}
	sort.Strings(vchannels)
	return vchannels
}

// ReadIdempotencyEntries returns everything the summary knows about one
// vchannel with timetick in (from, to]: the retained chunks in generation
// order, then what is sealed but not yet durable, then what is still staged.
// This general range API is uncapped. WAL-open idempotency restoration uses
// ReadIdempotencySnapshots to bound its selected history before materialization.
//
// The in-memory tail is not an optimization, it is required for correctness. A
// chunk is sealed on a byte threshold, so a low-volume pchannel can run for a
// long time with every idempotency record staged and nothing durable. Those
// records are not lost -- the consume checkpoint is saved only after the
// persist that writes them, so recovery replays their messages and
// ObserveMessage stages them again -- but they are reachable only here. Reading the manifest alone
// would hand back an empty window on exactly the pchannel that has written too
// little to flush, which is to say: idempotency would silently stop working
// across a restart until the first chunk was sealed.
//
// The two halves are returned as they are stored, paired by position, and
// joining them is the consumer's business (see idempotencyview).
//
// The pairing needs one repair the single-chunk read does not: a chunk whose
// writes all lacked a client key stores no idempotency section at all, so
// concatenating chunks would leave fewer keys than inserts and the join would
// pair a key with another write's rows. Whenever any chunk in the range
// contributes keys, the ones that contributed none are backfilled with the
// empty-key records they would have stored -- which is what a write without a
// key means anyway.
func (m *Manager) ReadIdempotencyEntries(
	ctx context.Context,
	vchannel string,
	from, to uint64,
) (*ChunkSections, error) {
	all, err := m.ReadIdempotencyEntriesOfVChannels(ctx, []string{vchannel}, from, to)
	if err != nil {
		return nil, err
	}
	if sections, ok := all[vchannel]; ok {
		return sections, nil
	}
	return &ChunkSections{}, nil
}

// ReadIdempotencyEntriesOfVChannels answers the same question for several
// vchannels at once. Unlike ReadIdempotencySnapshots, it returns the full range.
//
// The chunk loop is the OUTER one on purpose: a chunk is a pchannel-wide object
// with no range read, so reading vchannel by vchannel would download the same
// object once per vchannel if the cache cannot retain the working set. Each
// chunk is acquired once and decoded for all requested vchannels before moving
// on. Encoded buffers share the bounded chunk cache; decoded results belong to
// the caller.
func (m *Manager) ReadIdempotencyEntriesOfVChannels(
	ctx context.Context,
	vchannels []string,
	from, to uint64,
) (map[string]*ChunkSections, error) {
	if len(vchannels) == 0 {
		return nil, nil
	}
	// The manifest and the in-memory tail are captured under one lock. Taken
	// separately, a flush completing in between would pop a sealed chunk from
	// the queue after the manifest read missed it, and its records would be in
	// neither half.
	defer m.pinRead()()
	m.mu.Lock()
	inMemory := make(map[string][][]*stagedRecord, len(vchannels))
	for _, vchannel := range vchannels {
		inMemory[vchannel] = nil
	}
	// Keep only actual sealed sections, in chunk order. Reserving a slot for
	// every (vchannel, chunk) pair amplifies even a sparse tail during recovery.
	for _, sc := range m.pendingSealed {
		for vchannel, records := range sc.RecordsByVChannel {
			if _, requested := inMemory[vchannel]; requested {
				inMemory[vchannel] = append(inMemory[vchannel], records)
			}
		}
	}
	// Partition the pending span once. Each record contributes one pointer,
	// rather than reserving the whole pchannel's pending capacity per vchannel.
	staged := make(map[string][]*stagedRecord)
	for i := range m.pending {
		record := &m.pending[i]
		if _, requested := inMemory[record.vchannel]; requested {
			staged[record.vchannel] = append(staged[record.vchannel], record)
		}
	}
	for vchannel, records := range staged {
		inMemory[vchannel] = append(inMemory[vchannel], records)
	}
	chunks := m.chunkIndex.snapshot(from, to)
	m.mu.Unlock()

	out := make(map[string]*ChunkSections, len(vchannels))
	anyKeys := make(map[string]bool, len(vchannels))
	for _, vchannel := range vchannels {
		out[vchannel] = &ChunkSections{}
	}

	for _, chunk := range chunks {
		if chunk.GetEndTimetick() <= from || chunk.GetStartTimeTick() > to {
			continue
		}
		indexes := make(map[string]*streamingpb.VChannelSummaryChunkIndex)
		for _, vchannel := range vchannels {
			index := vchannelChunkIndex(chunk.PChannelSummaryChunkIndexEntry, vchannel)
			if index == nil || index.GetInserts() == nil {
				continue
			}
			indexes[vchannel] = index
		}
		if len(indexes) == 0 {
			continue
		}
		payload, err := m.chunkIndex.cache.read(ctx, m.cfg.Store, chunk)
		if err != nil {
			return nil, err
		}
		for vchannel, index := range indexes {
			sections, err := unmarshalIdempotencySections(payload.bytes, payload.footerStart, index)
			if err != nil {
				return nil, err
			}
			hasKeys := len(sections.Idempotency) != 0
			anyKeys[vchannel] = anyKeys[vchannel] || hasKeys
			target := out[vchannel]
			for i, insert := range sections.Inserts {
				tt := insert.GetSourceTimetick()
				if tt <= from || tt > to {
					continue
				}
				target.Inserts = append(target.Inserts, insert)
				if hasKeys {
					target.Idempotency = append(target.Idempotency, sections.Idempotency[i])
				} else {
					// Placeholder, dropped below if nothing in the range had a key.
					target.Idempotency = append(target.Idempotency, &streamingpb.VChannelSummaryIdempotencyRecord{})
				}
			}
		}
	}

	for _, vchannel := range vchannels {
		target := out[vchannel]
		for _, records := range inMemory[vchannel] {
			anyKeys[vchannel] = appendStagedIdempotency(target, records, from, to) || anyKeys[vchannel]
		}
		if !anyKeys[vchannel] {
			target.Idempotency = nil
		}
		if err := target.validateIdempotencyAlignment(vchannel); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// appendStagedIdempotency appends the idempotency halves of the staged records
// in the (from, to] window, reporting whether any of them carried a key.
func appendStagedIdempotency(out *ChunkSections, staged []*stagedRecord, from, to uint64) bool {
	anyKeys := false
	for _, record := range staged {
		if record.insert == nil || record.timeTick <= from || record.timeTick > to {
			continue
		}
		out.Inserts = append(out.Inserts, record.insert)
		out.Idempotency = append(out.Idempotency, record.idempotency)
		if record.idempotency.GetKey() != "" {
			anyKeys = true
		}
	}
	return anyKeys
}

// DurableTimeTick returns the newest durable record timetick of one vchannel,
// derived from the manifest: the largest per-vchannel chunk index end across
// all recorded chunks.
func (m *Manager) DurableTimeTick(vchannel string) uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	var frontier uint64
	for _, chunk := range m.manifest.GetChunks() {
		if index := vchannelChunkIndex(chunk, vchannel); index != nil && index.GetEndTimetick() > frontier {
			frontier = index.GetEndTimetick()
		}
	}
	return frontier
}

// LatestCoveredTimeTick returns the newest timetick covered by a durable
// chunk.
func (m *Manager) LatestCoveredTimeTick() uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.latestCoveredTimeTick
}

// IsTransformRangeEmpty proves (after, through] contains no Deletes without
// reading objects. Missing or retired history must take the normal L0 path.
func (m *Manager) IsTransformRangeEmpty(vc string, after, through uint64) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	floor := max(m.initialCoverageFloorLocked(), m.manifest.GetTransformFastForwardTimeTick()[vc])
	if m.terminalErr != nil || after < floor || through > m.readableThrough {
		return false
	}
	var stats TransformStats
	stats.add(m.pendingTransforms[vc], after, through)
	for _, chunk := range m.pendingSealed {
		stats.add(chunk.Transforms[vc], after, through)
	}
	// Most idle channels have no newer durable records. Avoid scanning the
	// full manifest for each of them on a PChannel-wide snapshot.
	if stats.UpperBytes == 0 && m.durableFrontiers[vc] > after {
		for _, chunk := range m.chunkIndex.snapshot(after, through) {
			stats.add(vchannelChunkIndex(chunk.PChannelSummaryChunkIndexEntry, vc).GetTransform(), after, through)
			if stats.UpperBytes > 0 {
				return false
			}
		}
	}
	return stats.UpperBytes == 0
}

// vchannelChunkIndex returns a chunk's index entry of one vchannel, or nil.
func vchannelChunkIndex(chunk *streamingpb.PChannelSummaryChunkIndexEntry, vchannel string) *streamingpb.VChannelSummaryChunkIndex {
	for _, index := range chunk.GetVchannels() {
		if index.GetVchannel() == vchannel {
			return index
		}
	}
	return nil
}

// stagedRecord is one staged record: the built section halves plus the WAL
// position they came from. The message itself is not retained.
type stagedRecord struct {
	entry    *streamingpb.TransformLogEntry
	vchannel string
	timeTick uint64

	// idempotency and insert are the two halves of the idempotency consumer's
	// record, set together or not at all. A message contributes to the sections
	// it has content for, so a committed txn carrying both a delete and an
	// idempotent insert contributes to both from one staged record.
	idempotency *streamingpb.VChannelSummaryIdempotencyRecord
	insert      *streamingpb.VChannelSummaryInsertRecord
}

// SealedChunk is one chunk span taken out of the pending buffer: the records
// are immutable once sealed, so the write task may build and rewrite the
// object without touching the manager state.
type SealedChunk struct {
	task              *chunkWriteTask
	index             *indexedChunk
	flushThrough      uint64 // guarded by Manager.mu; does not change the serialized chunk
	Coverage          TimeTickRange
	Transforms        map[string]*streamingpb.VChannelSummaryTransformIndex
	Generation        uint64
	RecordsByVChannel map[string][]*stagedRecord
	MaxTimeTick       uint64
}

// ReadTransformEntries is an uncapped convenience read over the shared store.
// Streaming consumers should use ReadTransform and its explicit coverage.
func (m *Manager) ReadTransformEntries(ctx context.Context, vchannel string, from, to uint64) ([]*streamingpb.TransformLogEntry, error) {
	batch, err := m.ReadTransform(ctx, vchannel, from, to, ReadLimits{})
	return batch.Entries, err
}

// AdvanceGCTimeTick releases the durable L0 pin through a persisted snapshot.
// Final catalog deletion follows retirement of all Transform history.
func (m *Manager) AdvanceGCTimeTick(vchannel string, timetick uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if timetick == DroppedVChannelTimeTick {
		delete(m.queryBarriers, vchannel)
		delete(m.dataViewRetention, vchannel)
		delete(m.gcFrontiers, vchannel)
		delete(m.materializedFrontiers, vchannel)
		return
	}
	m.gcFrontiers[vchannel] = max(m.gcFrontiers[vchannel], timetick)
}
