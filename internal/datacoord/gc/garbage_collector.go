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

package gc

import (
	"context"
	"fmt"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/samber/lo"
	"go.uber.org/atomic"
	"golang.org/x/time/rate"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/analyze"
	"github.com/milvus-io/milvus/internal/datacoord/copysegment"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/snapshot"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	"github.com/milvus-io/milvus/internal/metastore/model"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// GcOption garbage collection options
type GcOption struct {
	Cli              storage.ChunkManager // client
	Enabled          bool                 // enable switch
	CheckInterval    time.Duration        // each interval
	MissingTolerance time.Duration        // key missing in meta tolerance time
	DropTolerance    time.Duration        // dropped segment related key tolerance time
	ScanInterval     time.Duration        // interval for scan residue for interupted log wrttien

	StreamingNodeCatalog metastore.StreamingNodeCataLog
	RemoveObjectPool     *conc.Pool[struct{}]
	DataViewGC           DataViewGarbageCollector

	// Only remote stores without native bulk deletion need this admission
	// limit. A resized pool can still dispatch work to previously idle workers.
	individualRemoveLimit *syncutil.Semaphore
	// Slowdown-aware DELETE concurrency limit for RemoteChunkManager
	// individual-delete fallback (distinct from prefixListLimit to avoid
	// LIST->DELETE deadlocks inside MultiRemoveWithPrefix).
	removalLimit *syncutil.Semaphore
	// Slowdown-aware LIST/preparation concurrency limit for MultiRemoveWithPrefix
	// listing workers and Pass 1 concurrent manifest preparation.
	prefixListLimit *syncutil.Semaphore
	// Rate limiter fallback for remote chunk managers that do not expose
	// WaitDeleteRateLimit directly (e.g., test doubles).
	deleteRateLimiter *storage.GCDeleteRateLimiter

	// importJobAlive reports whether an ImportJob still exists for jobID. It is
	// wired by the server from ImportMeta so the orphan scan never deletes an
	// active job's import_v3/{job_id}/ prefix. nil disables the import_v3 scan.
	ImportJobAlive func(ctx context.Context, jobID int64) bool
	CopyMeta       copysegment.CopySegmentMeta

	// indexMeta, analyzeMeta and snapshotMeta are the domain metas the collector reads.
	IndexMeta    *index.IndexMeta
	AnalyzeMeta  *analyze.AnalyzeMeta
	SnapshotMeta *snapshot.SnapshotMeta
}

type DataViewGarbageCollector interface {
	GarbageCollect(ctx context.Context, collectionID int64, retainLatest int) error
}

// GarbageCollector handles garbage files in object storage
// which could be dropped collection remanent or data node failure traces
type GarbageCollector struct {
	ctx    context.Context
	cancel context.CancelFunc

	Option  GcOption
	Meta    *meta.Meta
	handler meta.Handler

	startOnce        sync.Once
	stopOnce         sync.Once
	wg               sync.WaitGroup
	cmdCh            chan gcCmd
	pauseUntil       *gcPauseRecords
	PausedCollection *typeutil.ConcurrentMap[int64, *gcPauseRecords]
	controlChannels  map[string]chan gcCmd

	systemMetricsListener *hardware.SystemMetricsListener
}

type gcCmd struct {
	cmdType      datapb.GcCommand
	duration     time.Duration
	collectionID int64
	ticket       string
	done         chan error
	ctx          context.Context
	timeout      <-chan struct{}
}

type gcPauseRecord struct {
	// id uniquely identifies this record within its gcPauseRecords. Tickets are
	// not unique -- the REST route in restful_mgr_routes.go issues every pause
	// with an empty ticket -- so rollback must delete by id, not by ticket.
	id         int64
	ticket     string
	pauseUntil time.Time
}

type gcPauseRecords struct {
	mut     sync.RWMutex
	maxLen  int
	nextID  int64
	records typeutil.Heap[gcPauseRecord]
}

func (gc *gcPauseRecords) PauseUntil() time.Time {
	// nil protection
	if gc == nil {
		return time.Time{}
	}
	gc.mut.RLock()
	defer gc.mut.RUnlock()
	// no pause records, return zero value
	if gc.records.Len() == 0 {
		return time.Time{}
	}

	return gc.records.Peek().pauseUntil
}

// Insert records a pause ticket and returns the id of the record it created, so
// that a failed pause can roll back exactly its own record via DeleteByID.
func (gc *gcPauseRecords) Insert(ticket string, pauseUntil time.Time) (int64, error) {
	gc.mut.Lock()
	defer gc.mut.Unlock()

	// heap small enough, short path
	if gc.records.Len() < gc.maxLen {
		return gc.pushLocked(ticket, pauseUntil), nil
	}

	records := make([]gcPauseRecord, 0, gc.records.Len())
	now := time.Now()
	for gc.records.Len() > 0 {
		record := gc.records.Pop()
		if record.pauseUntil.After(now) {
			records = append(records, record)
		}
	}
	gc.records = typeutil.NewObjectArrayBasedMaximumHeap(records, func(r gcPauseRecord) int64 {
		return r.pauseUntil.UnixNano()
	})

	if gc.records.Len() < gc.maxLen {
		return gc.pushLocked(ticket, pauseUntil), nil
	}

	// too many pause records, refresh heap
	return 0, merr.WrapErrTooManyRequests(64, "too many pause records")
}

// pushLocked appends a new record with a freshly allocated id. Caller must hold mut.
func (gc *gcPauseRecords) pushLocked(ticket string, pauseUntil time.Time) int64 {
	gc.nextID++
	gc.records.Push(gcPauseRecord{
		id:         gc.nextID,
		ticket:     ticket,
		pauseUntil: pauseUntil,
	})
	return gc.nextID
}

// Delete drops every record holding the given ticket. This is the user-facing
// resume semantic ("release my ticket"); use DeleteByID to undo a single record.
func (gc *gcPauseRecords) Delete(ticket string) {
	gc.deleteMatching(func(r gcPauseRecord) bool { return r.ticket == ticket })
}

// DeleteByID drops the single record with the given id, leaving records that
// merely share its ticket untouched.
func (gc *gcPauseRecords) DeleteByID(id int64) {
	gc.deleteMatching(func(r gcPauseRecord) bool { return r.id == id })
}

// Clear drops every record, whatever ticket it holds. It backs the ticket-less
// resume, which has no ticket to match on and means "GC must not be paused".
func (gc *gcPauseRecords) Clear() {
	gc.deleteMatching(func(gcPauseRecord) bool { return true })
}

// deleteMatching rebuilds the heap without the matching records, dropping
// already-expired records along the way.
func (gc *gcPauseRecords) deleteMatching(match func(gcPauseRecord) bool) {
	gc.mut.Lock()
	defer gc.mut.Unlock()
	now := time.Now()
	records := make([]gcPauseRecord, 0, gc.records.Len())
	for gc.records.Len() > 0 {
		record := gc.records.Pop()
		if now.Before(record.pauseUntil) && !match(record) {
			records = append(records, record)
		}
	}
	gc.records = typeutil.NewObjectArrayBasedMaximumHeap(records, func(r gcPauseRecord) int64 {
		return r.pauseUntil.UnixNano()
	})
}

func (gc *gcPauseRecords) Len() int {
	gc.mut.RLock()
	defer gc.mut.RUnlock()
	return gc.records.Len()
}

func NewGCPauseRecords() *gcPauseRecords {
	return &gcPauseRecords{
		records: typeutil.NewObjectArrayBasedMaximumHeap[gcPauseRecord, int64]([]gcPauseRecord{}, func(r gcPauseRecord) int64 {
			return r.pauseUntil.UnixNano()
		}),
		maxLen: 64,
	}
}

// RemoteChunkManager exposes batch results even for individual requests.
// Leave native bulk deletes and other chunk managers on their existing paths.
func newIndividualRemoveLimit(cli storage.ChunkManager, size int) *syncutil.Semaphore {
	remote, ok := cli.(interface{ UnderlyingObjectStorage() storage.ObjectStorage })
	if !ok {
		return nil
	}
	if _, bulk := remote.UnderlyingObjectStorage().(storage.BulkObjectStorage); bulk {
		return nil
	}
	return syncutil.NewSemaphore(max(1, size))
}

func (opt *GcOption) resizeRemovalPool(size int) {
	size = max(1, size)
	if opt.prefixListLimit != nil {
		opt.prefixListLimit.SetCapacity(size)
	}
	if opt.removalLimit != nil {
		opt.removalLimit.SetCapacity(size)
	}
	if opt.individualRemoveLimit != nil && opt.individualRemoveLimit != opt.removalLimit {
		opt.individualRemoveLimit.SetCapacity(size)
	}
	if opt.RemoveObjectPool != nil {
		_ = opt.RemoveObjectPool.Resize(size)
	}
}

// The existing slowdown threshold is applied to the memory usage ratio.
func newSystemMetricsListener(opt *GcOption) *hardware.SystemMetricsListener {
	return &hardware.SystemMetricsListener{
		Cooldown:  15 * time.Second,
		Context:   false,
		Condition: func(metrics hardware.SystemMetrics, listener *hardware.SystemMetricsListener) bool { return true },
		Callback: func(metrics hardware.SystemMetrics, listener *hardware.SystemMetricsListener) {
			isSlowDown := listener.Context.(bool)
			if metrics.UsedRatio() > paramtable.Get().DataCoordCfg.GCSlowDownCPUUsageThreshold.GetAsFloat() {
				if !isSlowDown {
					mlog.Info(context.TODO(), "garbage collector slow down...", mlog.Float64("cpuUsage", metrics.UsedRatio()))
					opt.resizeRemovalPool(1)
					listener.Context = true
				}
				return
			}
			if isSlowDown {
				mlog.Info(context.TODO(), "garbage collector slow down finished", mlog.Float64("cpuUsage", metrics.UsedRatio()))
				opt.resizeRemovalPool(paramtable.Get().DataCoordCfg.GCRemoveConcurrent.GetAsInt())
				listener.Context = false
			}
		},
	}
}

// newGarbageCollector create garbage collector with meta and option
func NewGarbageCollector(mt *meta.Meta, handler meta.Handler, opt GcOption) *GarbageCollector {
	mlog.Info(context.TODO(), "GC with option",
		mlog.Bool("enabled", opt.Enabled),
		mlog.Duration("interval", opt.CheckInterval),
		mlog.Duration("scanInterval", opt.ScanInterval),
		mlog.Duration("missingTolerance", opt.MissingTolerance),
		mlog.Duration("dropTolerance", opt.DropTolerance))
	concurrency := max(1, Params.DataCoordCfg.GCRemoveConcurrent.GetAsInt())
	opt.individualRemoveLimit = newIndividualRemoveLimit(opt.Cli, concurrency)
	if opt.individualRemoveLimit != nil {
		opt.removalLimit = opt.individualRemoveLimit
		concurrency = opt.individualRemoveLimit.Cap()
	} else {
		opt.removalLimit = syncutil.NewSemaphore(concurrency)
	}
	opt.prefixListLimit = syncutil.NewSemaphore(concurrency)
	opt.deleteRateLimiter = storage.NewGCDeleteRateLimiter()
	opt.RemoveObjectPool = conc.NewPool[struct{}](concurrency, conc.WithExpiryDuration(time.Minute))
	ctx, cancel := context.WithCancel(context.Background()) // #nosec G118 -- close() invokes the retained cancel function.
	metaSignal := make(chan gcCmd)
	orphanSignal := make(chan gcCmd)
	lobSignal := make(chan gcCmd)
	controlChannels := map[string]chan gcCmd{
		"meta":   metaSignal,
		"orphan": orphanSignal,
		"lob":    lobSignal,
	}
	return &GarbageCollector{
		ctx:                   ctx,
		cancel:                cancel,
		Meta:                  mt,
		handler:               handler,
		Option:                opt,
		cmdCh:                 make(chan gcCmd),
		systemMetricsListener: newSystemMetricsListener(&opt),
		pauseUntil:            NewGCPauseRecords(),
		PausedCollection:      typeutil.NewConcurrentMap[int64, *gcPauseRecords](),
		controlChannels:       controlChannels,
	}
}

// start a goroutine and perform gc check every `checkInterval`
func (gc *GarbageCollector) Start() {
	if gc.Option.Enabled {
		if gc.Option.Cli == nil {
			mlog.Warn(gc.ctx, "DataCoord gc enabled, but SSO client is not provided")
			return
		}
		gc.startOnce.Do(func() {
			gc.work(gc.ctx)
		})
	}
}

// GcStatus holds the current status of the garbage collector.
type GcStatus struct {
	IsPaused      bool
	TimeRemaining time.Duration
}

// GetStatus returns the current status of the garbage collector.
func (gc *GarbageCollector) GetStatus() GcStatus {
	pauseUntil := gc.pauseUntil.PauseUntil()
	now := time.Now()

	if now.Before(pauseUntil) {
		return GcStatus{
			IsPaused:      true,
			TimeRemaining: pauseUntil.Sub(now),
		}
	}

	return GcStatus{
		IsPaused:      false,
		TimeRemaining: 0,
	}
}

func (gc *GarbageCollector) Pause(ctx context.Context, collectionID int64, ticket string, pauseDuration time.Duration) error {
	if !gc.Option.Enabled {
		mlog.Info(ctx, "garbage collection not enabled")
		return nil
	}
	done := make(chan error, 1)
	select {
	case gc.cmdCh <- gcCmd{
		cmdType:      datapb.GcCommand_Pause,
		duration:     pauseDuration,
		collectionID: collectionID,
		ticket:       ticket,
		done:         done,
		ctx:          ctx,
		timeout:      ctx.Done(),
	}:
		return <-done
	case <-ctx.Done():
		return ctx.Err()
	case <-gc.ctx.Done():
		// cmdCh is unbuffered and startControlLoop has already returned, so the
		// send above can never be received; without this arm the caller parks
		// until its own ctx is canceled (forever for a Done()-less ctx).
		return merr.WrapErrServiceUnavailable("garbage collector is closing")
	}
}

func (gc *GarbageCollector) Resume(ctx context.Context, collectionID int64, ticket string) error {
	if !gc.Option.Enabled {
		mlog.Warn(ctx, "garbage collection not enabled, cannot resume")
		return merr.WrapErrServiceUnavailable("garbage collection not enabled")
	}
	done := make(chan error)
	select {
	case gc.cmdCh <- gcCmd{
		cmdType:      datapb.GcCommand_Resume,
		done:         done,
		collectionID: collectionID,
		ticket:       ticket,
		timeout:      ctx.Done(),
	}:
		<-done
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-gc.ctx.Done():
		// see Pause: the control loop is gone, nothing will receive this send.
		return merr.WrapErrServiceUnavailable("garbage collector is closing")
	}
}

// work contains actual looping check logic
func (gc *GarbageCollector) work(ctx context.Context) {
	// TODO: fast cancel for gc when closing.
	// Run gc tasks in parallel.
	gc.wg.Add(5)
	go func() {
		defer gc.wg.Done()
		gc.runRecycleTaskWithPauser(ctx, "meta", gc.Option.CheckInterval, func(ctx context.Context, signal <-chan gcCmd) {
			gc.recycleDataViews(ctx, signal)
			gc.RecycleDroppedSegments(ctx, signal)
			gc.RecycleChannelCPMeta(ctx, signal)
			gc.recycleUnusedIndexes(ctx, signal)
			gc.RecycleUnusedSegIndexes(ctx, signal)
			gc.RecycleUnusedAnalyzeFiles(ctx, signal)
			gc.RecycleUnusedTextIndexFiles(ctx, signal)
			gc.RecycleUnusedJSONIndexFiles(ctx, signal)
			gc.RecycleUnusedJSONStatsFiles(ctx, signal)
			gc.recycleSnapshots(ctx, signal)
		})
	}()
	go func() {
		defer gc.wg.Done()
		gc.runRecycleTaskWithPauser(ctx, "orphan", gc.Option.ScanInterval, func(ctx context.Context, signal <-chan gcCmd) {
			// orphan file not controlled by collection level pause for now
			gc.RecycleUnusedBinlogFiles(ctx)
			gc.RecycleUnusedIndexFilesV0(ctx)
			gc.recycleUnusedIndexFilesV1(ctx)
			gc.recycleUnusedImportV3Prefixes(ctx)
		})
	}()
	go func() {
		defer gc.wg.Done()
		// LOB (TEXT column) file GC runs on its own interval
		lobCheckInterval := Params.DataCoordCfg.GCLOBCheckInterval.GetAsDuration(time.Second)
		gc.runRecycleTaskWithPauser(ctx, "lob", lobCheckInterval, func(ctx context.Context, signal <-chan gcCmd) {
			gc.recycleUnusedLOBFiles(ctx)
		})
	}()
	go func() {
		defer gc.wg.Done()
		gc.recycleDroppedChannelFlags(ctx)
	}()
	go func() {
		defer gc.wg.Done()
		gc.startControlLoop(ctx)
	}()
}

func (gc *GarbageCollector) ackSignal(signal <-chan gcCmd) {
	select {
	case cmd := <-signal:
		if cmd.done != nil {
			close(cmd.done)
		}
	default:
	}
}

// startControlLoop start a control loop for GarbageCollector.
func (gc *GarbageCollector) startControlLoop(_ context.Context) {
	hardware.RegisterSystemMetricsListener(gc.systemMetricsListener)
	defer hardware.UnregisterSystemMetricsListener(gc.systemMetricsListener)

	for {
		select {
		case cmd := <-gc.cmdCh:
			switch cmd.cmdType {
			case datapb.GcCommand_Pause:
				err := gc.pause(cmd)
				cmd.done <- err
			case datapb.GcCommand_Resume:
				gc.resume(cmd)
			}
			close(cmd.done)
		case <-gc.ctx.Done():
			mlog.Warn(gc.ctx, "garbage collector control loop quit")
			return
		}
	}
}

func (gc *GarbageCollector) pause(cmd gcCmd) error {
	log := mlog.With(
		mlog.Int64("collectionID", cmd.collectionID),
		mlog.String("ticket", cmd.ticket),
	)
	reqPauseUntil := time.Now().Add(cmd.duration)
	log = log.With(
		mlog.Time("pauseUntil", reqPauseUntil),
		mlog.Duration("duration", cmd.duration),
	)
	var err error
	var recordID int64
	if cmd.collectionID <= 0 { // legacy pause all
		recordID, err = gc.pauseUntil.Insert(cmd.ticket, reqPauseUntil)
		log.Info(gc.ctx, "global pause ticket recorded")
	} else {
		curr, has := gc.PausedCollection.Get(cmd.collectionID)
		if !has {
			curr = NewGCPauseRecords()
			gc.PausedCollection.Insert(cmd.collectionID, curr)
		}
		recordID, err = curr.Insert(cmd.ticket, reqPauseUntil)
		log.Info(gc.ctx, "collection new pause ticket recorded")
	}
	if err != nil {
		return err
	}
	signalCh := gc.controlChannels["meta"]
	// send signal to worker
	// make sure worker ack the pause command before returning
	signal := gcCmd{
		done:    make(chan error),
		timeout: cmd.timeout,
	}
	select {
	case signalCh <- signal:
		select {
		case <-signal.done:
		case <-cmd.timeout:
			gc.rollbackPause(cmd, recordID)
			return cmd.ctx.Err()
		}
	case <-cmd.timeout:
		// timeout, resume the pause
		gc.rollbackPause(cmd, recordID)
		return cmd.ctx.Err()
	case <-gc.ctx.Done():
		// The collector is closing. The meta worker may already have returned on
		// its own ctx.Done(), and signalCh is unbuffered, so the send above would
		// never be received: bound the wait by the collector's lifetime instead of
		// parking this control-loop goroutine and hanging gc.wg.Wait() in close().
		gc.rollbackPause(cmd, recordID)
		return merr.WrapErrServiceUnavailable("garbage collector is closing")
	}
	return nil
}

// rollbackPause undoes exactly the record this pause() call inserted. It must not
// go through resume(), whose delete is ticket-scoped: tickets are not unique --
// every pause issued by the REST route in restful_mgr_routes.go carries an empty
// ticket -- so a ticket-scoped delete would also drop a concurrent caller's
// still-valid pause record and resume GC while that caller believes it is paused.
func (gc *GarbageCollector) rollbackPause(cmd gcCmd, recordID int64) {
	if cmd.collectionID <= 0 {
		gc.pauseUntil.DeleteByID(recordID)
	} else if curr, has := gc.PausedCollection.Get(cmd.collectionID); has {
		curr.DeleteByID(recordID)
		if curr.Len() == 0 || time.Now().After(curr.PauseUntil()) {
			gc.PausedCollection.Remove(cmd.collectionID)
		}
	}
	mlog.Info(gc.ctx, "pause rolled back",
		mlog.Int64("collectionID", cmd.collectionID),
		mlog.String("ticket", cmd.ticket))
}

func (gc *GarbageCollector) resume(cmd gcCmd) {
	// A resume carrying no ticket is the pre collection level GC control
	// semantic: release every outstanding pause. Pauses issued through the proxy
	// route always carry a generated ticket, so a ticket-scoped delete would
	// match nothing here and leave GC paused while reporting success.
	if cmd.ticket == "" {
		gc.pauseUntil.Clear()
		gc.PausedCollection.Range(func(collectionID int64, _ *gcPauseRecords) bool {
			gc.PausedCollection.Remove(collectionID)
			return true
		})
		mlog.Info(gc.ctx, "garbage collection resumed", mlog.Bool("stillPaused", false))
		return
	}

	// reset to zero value
	var afterResume time.Time
	if cmd.collectionID <= 0 {
		gc.pauseUntil.Delete(cmd.ticket)
		afterResume = gc.pauseUntil.PauseUntil()
	} else {
		curr, has := gc.PausedCollection.Get(cmd.collectionID)
		if has {
			curr.Delete(cmd.ticket)
			afterResume = curr.PauseUntil()
			if curr.Len() == 0 || time.Now().After(afterResume) {
				gc.PausedCollection.Remove(cmd.collectionID)
			}
		}
	}
	stillPaused := time.Now().Before(afterResume)
	mlog.Info(gc.ctx, "garbage collection resumed", mlog.Bool("stillPaused", stillPaused))
}

// runRecycleTaskWithPauser is a helper function to create a task with pauser
func (gc *GarbageCollector) runRecycleTaskWithPauser(ctx context.Context, name string, interval time.Duration, task func(ctx context.Context, signal <-chan gcCmd)) {
	logger := mlog.With(mlog.String("gcType", name)).With(mlog.Duration("interval", interval))
	timer := time.NewTicker(interval)
	defer timer.Stop()
	// get signal channel, ok if nil, means no control
	signal := gc.controlChannels[name]
	for {
		select {
		case <-ctx.Done():
			return
		case cmd := <-signal:
			// notify signal received
			close(cmd.done)
		case <-timer.C:
			globalPauseUntil := gc.pauseUntil.PauseUntil()
			if time.Now().Before(globalPauseUntil) {
				logger.Info(ctx, "garbage collector paused", mlog.Time("until", globalPauseUntil))
				continue
			}
			logger.Info(ctx, "garbage collector recycle task start...")
			start := time.Now()
			task(ctx, signal)
			logger.Info(ctx, "garbage collector recycle task done", mlog.Duration("timeCost", time.Since(start)))
		}
	}
}

// isPaused reports whether GC of collectionID is paused, globally or for that
// collection.
func (gc *GarbageCollector) IsPaused(collectionID int64) bool {
	return (gc.pauseUntil != nil && time.Now().Before(gc.pauseUntil.PauseUntil())) || gc.collectionGCPaused(collectionID)
}

func (gc *GarbageCollector) collectionGCPaused(collectionID int64) bool {
	if gc.PausedCollection == nil {
		return false
	}
	collPauseUntil, has := gc.PausedCollection.Get(collectionID)
	return has && time.Now().Before(collPauseUntil.PauseUntil())
}

// close stop the garbage collector.
func (gc *GarbageCollector) Close() {
	gc.stopOnce.Do(func() {
		gc.cancel()
		gc.wg.Wait()
		if gc.Option.RemoveObjectPool != nil {
			gc.Option.RemoveObjectPool.Release()
		}
	})
}

// recycleUnusedBinlogFiles load meta file info and compares OSS keys
// if missing found, performs gc cleanup
func (gc *GarbageCollector) RecycleUnusedBinlogFiles(ctx context.Context) {
	start := time.Now()
	log := mlog.With(mlog.String("gcName", "recycleUnusedBinlogFiles"), mlog.Time("startAt", start))
	log.Info(ctx, "start recycleUnusedBinlogFiles...")
	defer func() {
		log.Info(ctx, "recycleUnusedBinlogFiles done", mlog.Duration("timeCost", time.Since(start)))
	}()

	type scanTask struct {
		prefix            string
		checker           func(objectInfo *storage.ChunkObjectInfo, segment *meta.SegmentInfo) bool
		segmentIDFromPath func(rootPath, filePath string) (int64, error)
		label             string
	}
	scanTasks := []scanTask{
		{
			prefix: path.Join(gc.Option.Cli.RootPath(), common.SegmentInsertLogPath),
			checker: func(objectInfo *storage.ChunkObjectInfo, segment *meta.SegmentInfo) bool {
				return segment != nil
			},
			segmentIDFromPath: storage.ParseSegmentIDByBinlog,
			label:             metrics.InsertFileLabel,
		},
		{
			prefix: path.Join(gc.Option.Cli.RootPath(), common.SegmentStatslogPath),
			checker: func(objectInfo *storage.ChunkObjectInfo, segment *meta.SegmentInfo) bool {
				if segment == nil {
					return false
				}
				// Import V3 pre-registers the segment as Importing but persists
				// Statslogs only at acceptance; the PK stats file already sits
				// under stats_log/ while the task retries. Keep it until the
				// segment leaves Importing, or acceptance would persist a log
				// ID whose file was already recycled.
				if segment.GetIsImporting() {
					return true
				}
				logID, err := binlog.GetLogIDFromBingLogPath(objectInfo.FilePath)
				if err != nil {
					log.Warn(ctx, "garbageCollector find dirty stats log", mlog.String("filePath", objectInfo.FilePath), mlog.Err(err))
					return false
				}
				return segment.IsStatsLogExists(logID)
			},
			segmentIDFromPath: storage.ParseSegmentIDByBinlog,
			label:             metrics.StatFileLabel,
		},
		{
			prefix: path.Join(gc.Option.Cli.RootPath(), common.SegmentBm25LogPath),
			checker: func(objectInfo *storage.ChunkObjectInfo, segment *meta.SegmentInfo) bool {
				if segment == nil {
					return false
				}
				for _, fieldLogs := range segment.GetBm25Statslogs() {
					for _, statsLog := range fieldLogs.GetBinlogs() {
						key := statsLog.GetLogPath()
						if key == "" {
							// Catalog binlogs carry IDs, not paths. Match the field too:
							// compound stats reuse the same log ID across fields.
							key = metautil.BuildBm25LogPath(gc.Option.Cli.RootPath(),
								segment.GetCollectionID(), segment.GetPartitionID(), segment.GetID(),
								fieldLogs.GetFieldID(), statsLog.GetLogID())
						}
						if key == objectInfo.FilePath {
							return true
						}
					}
				}
				return false
			},
			segmentIDFromPath: storage.ParseSegmentIDByBinlog,
			label:             common.SegmentBm25LogPath,
		},
		{
			prefix: path.Join(gc.Option.Cli.RootPath(), common.SegmentDeltaLogPath),
			checker: func(objectInfo *storage.ChunkObjectInfo, segment *meta.SegmentInfo) bool {
				logID, err := binlog.GetLogIDFromBingLogPath(objectInfo.FilePath)
				if err != nil {
					log.Warn(ctx, "garbageCollector find dirty dleta log", mlog.String("filePath", objectInfo.FilePath), mlog.Err(err))
					return false
				}
				return segment != nil && segment.IsDeltaLogExists(logID)
			},
			segmentIDFromPath: storage.ParseSegmentIDByBinlog,
			label:             metrics.DeleteFileLabel,
		},
		{
			prefix: path.Join(gc.Option.Cli.RootPath(), common.TextIndexPath),
			checker: func(objectInfo *storage.ChunkObjectInfo, segment *meta.SegmentInfo) bool {
				if segment == nil {
					return false
				}
				_, ok := getTextLogPaths(segment, gc.Option.Cli.RootPath())[objectInfo.FilePath]
				return ok
			},
			segmentIDFromPath: parseSegmentIDFromTextIndexPath,
			label:             common.TextIndexPath,
		},
		{
			prefix: path.Join(gc.Option.Cli.RootPath(), common.JSONStatsPath),
			checker: func(objectInfo *storage.ChunkObjectInfo, segment *meta.SegmentInfo) bool {
				if segment == nil {
					return false
				}
				_, ok := getJSONKeyLogs(segment, gc)[objectInfo.FilePath]
				return ok
			},
			segmentIDFromPath: parseSegmentIDFromJSONStatsPath,
			label:             common.JSONStatsPath,
		},
		{
			prefix: path.Join(gc.Option.Cli.RootPath(), common.JSONIndexPath),
			checker: func(objectInfo *storage.ChunkObjectInfo, segment *meta.SegmentInfo) bool {
				if segment == nil {
					return false
				}
				_, ok := getJSONKeyLogs(segment, gc)[objectInfo.FilePath]
				return ok
			},
			segmentIDFromPath: parseSegmentIDFromJSONIndexPath,
			label:             common.JSONIndexPath,
		},
	}

	for _, task := range scanTasks {
		gc.recycleUnusedBinLogWithChecker(ctx, task.prefix, task.label, task.segmentIDFromPath, task.checker)
	}
	metrics.GarbageCollectorRunCount.WithLabelValues(paramtable.GetStringNodeID()).Add(1)
}

// recycleUnusedImportV3Prefixes removes import_v3/{job_id}/ prefixes that have
// no live ImportJob in the catalog and whose newest object is older than the
// orphan tolerance. It runs on the orphan scan cadence
// (dataCoord.gc.scanInterval, default 7 days); importJobAlive is optional and
// when nil the scan is skipped entirely. The import subsystem itself removes a
// terminal job's prefix in deleteImportJob; this scan only covers abnormal
// leftovers (crashed/aborted creations, late old-run writers after GC).
func (gc *GarbageCollector) recycleUnusedImportV3Prefixes(ctx context.Context) {
	if gc.Option.Cli == nil || gc.Option.ImportJobAlive == nil {
		return
	}
	root := path.Join(gc.Option.Cli.RootPath(), metautil.ImportV3RootPath) + "/"
	paths, modTimes, err := storage.ListAllChunkWithPrefix(ctx, gc.Option.Cli, root, true)
	if err != nil {
		mlog.Warn(ctx, "failed to list import v3 orphan prefixes", mlog.Err(err))
		return
	}
	type jobInfo struct {
		newest time.Time
	}
	jobs := make(map[int64]*jobInfo)
	for i, path := range paths {
		// Chunk managers do not agree on path shape: RemoteChunkManager returns
		// bucket-relative object keys (import_v3/{job}/...), while LocalChunkManager
		// returns absolute filesystem paths rooted above the storage root. Locate
		// the root component anywhere in the path instead of assuming a fixed prefix.
		marker := metautil.ImportV3RootPath + "/"
		idx := strings.Index(path, marker)
		if idx < 0 {
			continue
		}
		rel := path[idx+len(marker):]
		parts := strings.SplitN(rel, "/", 2)
		if len(parts) == 0 || parts[0] == "" {
			continue
		}
		jobID, err := strconv.ParseInt(parts[0], 10, 64)
		if err != nil {
			continue
		}
		info := jobs[jobID]
		if info == nil {
			info = &jobInfo{newest: modTimes[i]}
			jobs[jobID] = info
		} else if modTimes[i].After(info.newest) {
			info.newest = modTimes[i]
		}
	}
	for jobID, info := range jobs {
		if gc.Option.ImportJobAlive(ctx, jobID) {
			continue
		}
		// Only delete when nothing has been written to the prefix for at least
		// missingTolerance: a job that just lost its catalog record but is still
		// being written by a late worker must not have its fragments removed.
		if time.Since(info.newest) <= gc.Option.MissingTolerance {
			continue
		}
		prefix := path.Join(gc.Option.Cli.RootPath(), metautil.BuildImportV3JobPath(jobID)) + "/"
		if err := gc.Option.Cli.RemoveWithPrefix(ctx, prefix); err != nil {
			mlog.Warn(ctx, "remove orphan import v3 prefix failed",
				mlog.Int64("jobID", jobID), mlog.Err(err))
			continue
		}
		mlog.Info(ctx, "removed orphan import v3 prefix",
			mlog.Int64("jobID", jobID), mlog.String("prefix", prefix))
	}
}

// recycleUnusedBinLogWithChecker scans the prefix and checks the path with checker.
// GC the file if checker returns false.
func (gc *GarbageCollector) recycleUnusedBinLogWithChecker(ctx context.Context, prefix string, label string, segmentIDFromPath func(rootPath, filePath string) (int64, error), checker func(objectInfo *storage.ChunkObjectInfo, segment *meta.SegmentInfo) bool) {
	logger := mlog.With(mlog.String("prefix", prefix))
	logger.Info(ctx, "garbageCollector recycleUnusedBinlogFiles start", mlog.String("prefix", prefix))
	lastFilePath := ""
	total := 0
	valid := 0
	unexpectedFailure := atomic.NewInt32(0)
	removed := atomic.NewInt32(0)
	start := time.Now()

	// isSnapshotProtected checks if a segment should be skipped from GC due to snapshot references.
	// Returns true if the segment is protected (should NOT be deleted).
	//
	// Delegates to snapshotMeta.IsSegmentGCBlocked, which is O(1) and handles the
	// fail-closed layering (unloaded RefIndex → coarse collection-level block, else
	// point query on the pre-computed segmentReferencedByGC set). The per-call caching
	// that used to be needed here is no longer necessary because the lookups are now
	// direct set/map reads.
	snapshotMeta := gc.Option.SnapshotMeta
	isSnapshotProtected := func(segmentID, collectionID int64) bool {
		if snapshotMeta == nil {
			return false
		}
		return snapshotMeta.IsSegmentGCBlocked(collectionID, segmentID)
	}

	rootPath := gc.Option.Cli.RootPath()
	insertPrefix := path.Join(rootPath, common.SegmentInsertLogPath) + "/"
	canReclaimIndex := gc.newIndexFileReclaimChecker(ctx)

	futures := make([]*conc.Future[struct{}], 0)
	err := gc.Option.Cli.WalkWithPrefix(ctx, prefix, true, func(chunkInfo *storage.ChunkObjectInfo) bool {
		total++
		lastFilePath = chunkInfo.FilePath

		// Check file tolerance first to avoid unnecessary operation.
		if time.Since(chunkInfo.ModifyTime) <= gc.Option.MissingTolerance {
			logger.Info(ctx, "garbageCollector recycleUnusedBinlogFiles skip file since it is not expired", mlog.String("filePath", chunkInfo.FilePath), mlog.Time("modifyTime", chunkInfo.ModifyTime))
			return true
		}

		var indexCollectionID, indexBuildID int64
		rel, underInsert := strings.CutPrefix(chunkInfo.FilePath, insertPrefix)
		parts := strings.SplitN(rel, "/", 5)
		if underInsert && len(parts) >= 4 && parts[3] == "_index" {
			// Handle indexes before the live-V3 blanket skip. Malformed _index
			// paths stay protected; they must not fall into generic binlog GC.
			collectionID, segmentID, buildID, parseErr := parseIndexV2FilePath(rootPath, chunkInfo.FilePath)
			if parseErr != nil {
				logger.RatedWarn(ctx, 1.0, "garbageCollector recycleUnusedBinlogFiles skip unparsable index file",
					mlog.String("file", chunkInfo.FilePath), mlog.Err(parseErr))
				valid++
				return true
			}
			indexCollectionID, indexBuildID = collectionID, buildID
			if !canReclaimIndex(chunkInfo.FilePath, collectionID, segmentID, buildID) {
				valid++
				return true
			}
		} else {
			// Parse segmentID from file path.
			// TODO: Does all files in the same segment have the same segmentID?
			segmentID, err := segmentIDFromPath(gc.Option.Cli.RootPath(), chunkInfo.FilePath)
			if err != nil {
				// Try V3 path format: insert_log/{coll}/{part}/{seg}/...
				v3SegID, parseErr := parseV3SegmentID(gc.Option.Cli.RootPath(), chunkInfo.FilePath)
				if parseErr != nil {
					unexpectedFailure.Inc()
					logger.Warn(ctx, "garbageCollector recycleUnusedBinlogFiles parse segment id error",
						mlog.String("filePath", chunkInfo.FilePath),
						mlog.Err(err))
					return true
				}
				if v3Seg := gc.Meta.GetSegment(ctx, v3SegID); v3Seg != nil {
					if v3Seg.GetStorageVersion() == storage.StorageV3 {
						// registered V3 segment file — skip, live files are managed by
						// loon and dropped V3 segments are recycled with the whole
						// basePath by recycleDroppedSegments
						valid++
						return true
					}
					unexpectedFailure.Inc()
					logger.Warn(ctx, "garbageCollector recycleUnusedBinlogFiles parse segment id error",
						mlog.String("filePath", chunkInfo.FilePath),
						mlog.Err(err))
					return true
				}
				// Orphan V3 file: its segment was never registered in meta, e.g.
				// output uploaded by a failed sort/mix compaction attempt (issue
				// #50962). Nothing manages it, so recycle it like V1/V2 orphans:
				// fall through to the shared checker/removal path below.
				segmentID = v3SegID
			}

			segment := gc.Meta.GetSegment(ctx, segmentID)

			// Skip V3 segments — orphan files managed by loon
			if segment != nil && segment.GetStorageVersion() == storage.StorageV3 {
				valid++
				return true
			}

			if checker(chunkInfo, segment) {
				valid++
				logger.Info(ctx, "garbageCollector recycleUnusedBinlogFiles skip file since it is valid", mlog.String("filePath", chunkInfo.FilePath), mlog.Int64("segmentID", segmentID))
				return true
			}

			// Check if segment is referenced by any snapshot before deleting its binlog.
			collectionID := int64(-1)
			if segment != nil {
				collectionID = segment.GetCollectionID()
			}
			if isSnapshotProtected(segmentID, collectionID) {
				logger.Info(ctx, "skip GC binlog files since segment is protected by snapshot",
					mlog.Int64("segmentID", segmentID))
				valid++
				return true
			}
		}

		// ignore error since it could be cleaned up next time
		file := chunkInfo.FilePath

		future := gc.Option.RemoveObjectPool.Submit(func() (struct{}, error) {
			if indexBuildID != 0 {
				release, ok := gc.guardIndexGC(indexCollectionID)
				if !ok {
					return struct{}{}, nil
				}
				defer release()
				if snapshotMeta != nil && snapshotMeta.IsBuildIDGCBlocked(indexCollectionID, indexBuildID) {
					return struct{}{}, nil
				}
			}
			logger := logger.With(mlog.String("file", file))
			logger.Info(ctx, "garbageCollector recycleUnusedBinlogFiles remove file...")

			if err := gc.Option.Cli.Remove(ctx, file); err != nil {
				logger.Warn(ctx, "garbageCollector recycleUnusedBinlogFiles remove file failed", mlog.Err(err))
				unexpectedFailure.Inc()
				return struct{}{}, err
			}
			logger.Info(ctx, "garbageCollector recycleUnusedBinlogFiles remove file success")
			removed.Inc()
			return struct{}{}, nil
		})
		futures = append(futures, future)
		return true
	})
	// Wait for all remove tasks done.
	if err := conc.BlockOnAll(futures...); err != nil {
		// error is logged, and can be ignored here.
		logger.Warn(ctx, "some task failure in remove object pool", mlog.Err(err))
	}

	cost := time.Since(start)
	logger.Info(ctx, "garbageCollector recycleUnusedBinlogFiles done",
		mlog.Int("total", total),
		mlog.Int("valid", valid),
		mlog.Int("unexpectedFailure", int(unexpectedFailure.Load())),
		mlog.Int("removed", int(removed.Load())),
		mlog.String("lastFilePath", lastFilePath),
		mlog.Duration("cost", cost),
		mlog.Err(err))

	metrics.GarbageCollectorFileScanDuration.
		WithLabelValues(paramtable.GetStringNodeID(), label).
		Observe(float64(cost.Milliseconds()))
}

func (gc *GarbageCollector) recycleDataViews(ctx context.Context, signal <-chan gcCmd) {
	if gc.Meta == nil || gc.Option.DataViewGC == nil {
		return
	}
	start := time.Now()
	logger := mlog.With(mlog.String("gcName", "recycleDataViews"), mlog.Time("startAt", start))
	logger.Info(ctx, "start recycleDataViews")
	defer func() { logger.Info(ctx, "recycleDataViews done", mlog.Duration("timeCost", time.Since(start))) }()

	for _, collection := range gc.Meta.GetAllCollections() {
		if ctx.Err() != nil {
			return
		}
		gc.ackSignal(signal)

		collectionID := collection.ID
		if gc.IsPaused(collectionID) {
			logger.Info(ctx, "skip DataView GC since collection is paused", mlog.FieldCollectionID(collectionID))
			continue
		}

		if err := gc.Option.DataViewGC.GarbageCollect(ctx, collectionID, 1); err != nil {
			logger.Warn(ctx, "DataView GC failed", mlog.FieldCollectionID(collectionID), mlog.Err(err))
		}
	}
}

func (gc *GarbageCollector) checkDroppedSegmentGC(segment *meta.SegmentInfo,
	childSegment *meta.SegmentInfo,
	indexSet typeutil.UniqueSet,
	cpTimestamp Timestamp,
) bool {
	log := mlog.With(mlog.Int64("segmentID", segment.ID))
	if segment.GetIsImporting() && segment.GetCompacted() {
		// Restore owns retired L0 inputs until its publication finishes. They
		// also prove an applied mutation after a crash before task-state save.
		return false
	}

	if !gc.isExpire(segment.GetDroppedAt()) {
		return false
	}
	isCompacted := childSegment != nil || segment.GetCompacted()
	if isCompacted {
		// For compact A, B -> C, don't GC A or B if C is not indexed,
		// guarantee replacing A, B with C won't downgrade performance
		// If the child is GC'ed first, then childSegment will be nil.
		if childSegment != nil && !indexSet.Contain(childSegment.GetID()) {
			log.RatedInfo(gc.ctx, rate.Limit(60), "skipping GC when compact target segment is not indexed",
				mlog.Int64("child segment ID", childSegment.GetID()))
			return false
		}
	}

	dmlTs := meta.SegmentEffectiveDmlTs(segment.SegmentInfo)
	if dmlTs <= cpTimestamp {
		return true
	}

	log.RatedInfo(gc.ctx, rate.Limit(60), "dropped segment dml position after physical checkpoint, skip meta gc",
		mlog.Uint64("dmlPosTs", dmlTs), mlog.Uint64("checkpointTs", cpTimestamp))
	return false
}

// recycleDroppedSegments scans all segments and remove those dropped segments from meta and oss.
func (gc *GarbageCollector) RecycleDroppedSegments(ctx context.Context, signal <-chan gcCmd) {
	start := time.Now()
	log := mlog.With(mlog.String("gcName", "recycleDroppedSegments"), mlog.Time("startAt", start))
	log.Info(ctx, "start clear dropped segments...")
	defer func() {
		log.Info(ctx, "clear dropped segments done", mlog.Duration("timeCost", time.Since(start)))
	}()

	// The scan keeps only the dropped segments and the outputs they were
	// compacted into: it does not assemble every segment of the meta.
	drops := make(map[int64]*meta.SegmentInfo, 0)
	compactToProtos := make(map[int64]*datapb.SegmentInfo)
	children := make(map[int64][]int64)
	channels := typeutil.NewSet[string]()
	gc.Meta.Segments.RangeReused(func(segment *meta.SegmentInfo) bool {
		if segment.GetState() == commonpb.SegmentState_Dropped {
			drops[segment.GetID()] = segment.ShadowClone()
			channels.Insert(funcutil.ToPhysicalChannel(segment.GetInsertChannel()))
			// continue
			// A(indexed), B(indexed) -> C(no indexed), D(no indexed) -> E(no indexed), A, B can not be GC
		}
		for _, from := range segment.GetCompactionFrom() {
			compactToProtos[from] = segment.SegmentInfo
			children[from] = append(children[from], segment.GetID())
		}
		return true
	})
	compactTo := make(map[int64]*meta.SegmentInfo, len(drops))
	for id := range drops {
		if to, ok := compactToProtos[id]; ok {
			compactTo[id] = &meta.SegmentInfo{SegmentInfo: to}
		}
	}
	// A Dropped parent can still be the published QueryView frontier. Keep
	// its descendants too: intermediate lineage is needed to flatten a later
	// sort/merge before replacing that frontier. Snapshot once per sweep.
	protected := gc.dataViewCompactionProtection(children)

	droppedCompactTo := make(map[int64]*meta.SegmentInfo)
	for id := range drops {
		if to, ok := compactTo[id]; ok {
			droppedCompactTo[to.GetID()] = to
		}
	}
	indexedSegments := index.FilterInIndexedSegments(ctx, gc.handler, gc.Option.IndexMeta, true, lo.Values(droppedCompactTo)...)
	if ctx.Err() != nil {
		return
	}
	indexedSet := make(typeutil.UniqueSet)
	for _, segment := range indexedSegments {
		indexedSet.Insert(segment.GetID())
	}

	// Capture each PChannel's durable replay frontier once per sweep, shared by
	// every VChannel/segment on it. Never fall back to historical DataCoord
	// checkpoints or the potentially newer control checkpoint.
	channelCPs := make(map[string]uint64, len(channels))
	for channel := range channels {
		if ctx.Err() != nil {
			return
		}
		checkpoint, err := gc.Option.StreamingNodeCatalog.GetConsumeCheckpoint(ctx, channel)
		if err != nil {
			log.Warn(ctx, "failed to read physical checkpoint, skip channel GC",
				mlog.String("pchannel", channel), mlog.Err(err))
			continue
		}
		// A legacy checkpoint may rewind during migration, which still needs DataCoord segment metadata.
		if checkpoint.GetRecoveryMagic() != streamingpb.RecoveryMagicRecoveryStorageV2 {
			log.Info(ctx, "no V2 physical checkpoint, skip channel GC", mlog.String("pchannel", channel),
				mlog.Int64("recoveryMagic", checkpoint.GetRecoveryMagic()))
			continue
		}
		channelCPs[channel] = checkpoint.GetTimeTick()
	}

	// try to get loaded segments
	loadedSegments := typeutil.NewSet[int64]()
	segments, err := gc.handler.ListLoadedSegments(ctx)
	if err != nil {
		log.Warn(ctx, "failed to get loaded segments", mlog.Err(err))
		return
	}
	for _, segmentID := range segments {
		loadedSegments.Insert(segmentID)
	}

	manifestConcurrency := max(1, Params.DataCoordCfg.GCRemoveConcurrent.GetAsInt())
	io := packed.NewManifestIOContext(manifestConcurrency)
	defer io.Close()
	log.Info(ctx, "start to GC segments", mlog.Int("drop_num", len(drops)))
	candidateStart := time.Now()
	var stats droppedSegmentGCStats
	defer func() {
		log.Info(ctx, "recycleDroppedSegments candidates done",
			mlog.Int("droppedSegments", len(drops)),
			mlog.Int("processedDroppedSegments", stats.processed),
			mlog.Int("recycledDroppedSegments", stats.recycled),
			mlog.Int("failedDroppedSegments", stats.failed),
			mlog.Bool("interrupted", ctx.Err() != nil),
			mlog.Duration("timeCost", time.Since(candidateStart)))
	}()
	stats = gc.recycleDroppedSegmentsInBatches(ctx, signal, io, drops, compactTo, indexedSet,
		channelCPs, loadedSegments, protected)
}

// isDroppedSegmentGCCandidate applies the per-segment protections of dropped
// segment GC.
func (gc *GarbageCollector) isDroppedSegmentGCCandidate(
	ctx context.Context,
	segment *meta.SegmentInfo,
	compactTo map[int64]*meta.SegmentInfo,
	indexedSet typeutil.UniqueSet,
	checkpoint Timestamp,
	loadedSegments typeutil.Set[int64],
) bool {
	segmentID := segment.GetID()
	if loadedSegments.Contain(segmentID) {
		mlog.RatedInfo(ctx, rate.Limit(1), "skip GC segment since it is loaded", mlog.FieldSegmentID(segmentID))
		return false
	}

	// Skip segments protected by snapshot references. IsSegmentGCBlocked is O(1)
	// and embeds the "RefIndex not loaded → fail-closed" check, so we don't need
	// a separate loaded-state probe.
	if snapshotMeta := gc.Option.SnapshotMeta; snapshotMeta != nil &&
		snapshotMeta.IsSegmentGCBlocked(segment.GetCollectionID(), segmentID) {
		mlog.RatedInfo(ctx, rate.Limit(1), "skip GC segment since it is protected by snapshot",
			mlog.FieldCollectionID(segment.GetCollectionID()),
			mlog.FieldPartitionID(segment.GetPartitionID()),
			mlog.FieldVChannel(segment.GetInsertChannel()),
			mlog.FieldSegmentID(segmentID))
		return false
	}

	return gc.checkDroppedSegmentGC(segment, compactTo[segmentID], indexedSet, checkpoint)
}

type droppedSegmentGCStats struct {
	processed int
	recycled  int
	failed    int
}

// recycleDroppedSegmentsInBatches recycles the GC candidates among drops in
// batches bounded by segment count and by the number of object paths.
//
// A batch drops the candidates of collections paused by the time it starts,
// and a pause is acknowledged only outside a batch, so once a pause is
// acknowledged no deletion of the collection is in flight or starts later.
func (gc *GarbageCollector) recycleDroppedSegmentsInBatches(
	ctx context.Context,
	signal <-chan gcCmd,
	io *packed.ManifestIOContext,
	drops map[int64]*meta.SegmentInfo,
	compactTo map[int64]*meta.SegmentInfo,
	indexedSet typeutil.UniqueSet,
	channelCPs map[string]uint64,
	loadedSegments typeutil.Set[int64],
	protected map[int64]struct{},
) droppedSegmentGCStats {
	batchSize := Params.DataCoordCfg.GCDroppedSegmentBatchSize.GetAsInt()
	if batchSize <= 0 {
		batchSize = 256
	}
	var stats droppedSegmentGCStats
	batchWeight := 0
	batch := make([]*droppedSegmentGCBatchCandidate, 0, batchSize)
	flush := func() bool {
		gc.ackSignal(signal)
		active := make([]*droppedSegmentGCBatchCandidate, 0, len(batch))
		for _, candidate := range batch {
			if !gc.IsPaused(candidate.segment.GetCollectionID()) {
				active = append(active, candidate)
			}
		}
		if len(active) > 0 {
			recycled, failed := gc.recycleDroppedSegmentBatch(ctx, active)
			stats.recycled += recycled
			stats.failed += failed
		}
		batch = batch[:0]
		batchWeight = 0
		gc.ackSignal(signal)
		return ctx.Err() == nil
	}

	prepareAndEnqueueWindow := func(window []*meta.SegmentInfo) bool {
		if len(window) == 0 {
			return ctx.Err() == nil
		}
		gc.ackSignal(signal)
		prepared := gc.prepareDroppedSegmentGCWindow(ctx, io, window)
		for i, res := range prepared {
			if ctx.Err() != nil {
				return false
			}
			if res.err != nil {
				stats.failed++
				mlog.RatedWarn(ctx, rate.Limit(1), "GC segment failed to plan file deletion",
					mlog.FieldSegmentID(window[i].GetID()), mlog.Err(res.err))
				continue
			}
			candidate := res.candidate
			if candidate == nil {
				continue
			}

			weight := len(candidate.exactFiles)
			if candidate.prefix != "" {
				weight++
			}
			weight = max(1, weight)
			if len(batch) > 0 && batchWeight+weight > batchSize && !flush() {
				return false
			}
			batch = append(batch, candidate)
			batchWeight += weight
			if (len(batch) >= batchSize || batchWeight >= batchSize) && !flush() {
				return false
			}
		}
		return ctx.Err() == nil
	}

	window := make([]*meta.SegmentInfo, 0, batchSize)
	for _, segment := range drops {
		stats.processed++
		if ctx.Err() != nil {
			return stats
		}

		gc.ackSignal(signal)

		// Pre-seal views can read A as growing even after every sealed view
		// listing A has expired. Synchronous flushes have no group receipt.
		if gc.retainedByDataView(segment, protected) {
			continue
		}

		if gc.IsPaused(segment.GetCollectionID()) {
			mlog.RatedInfo(ctx, rate.Limit(1), "skip GC segment since GC is paused",
				mlog.FieldSegmentID(segment.GetID()), mlog.FieldCollectionID(segment.GetCollectionID()))
			continue
		}
		// A PChannel without a readable physical checkpoint keeps its segments.
		checkpoint, ok := channelCPs[funcutil.ToPhysicalChannel(segment.GetInsertChannel())]
		if !ok || !gc.isDroppedSegmentGCCandidate(ctx, segment, compactTo, indexedSet, checkpoint, loadedSegments) {
			continue
		}

		window = append(window, segment)
		if len(window) >= batchSize {
			if !prepareAndEnqueueWindow(window) {
				return stats
			}
			window = window[:0]
		}
	}
	if len(window) > 0 && !prepareAndEnqueueWindow(window) {
		return stats
	}
	flush()
	return stats
}

type preparedDroppedSegmentResult struct {
	candidate *droppedSegmentGCBatchCandidate
	err       error
}

// prepareDroppedSegmentGCWindow prepares a bounded window of dropped segments
// concurrently so indexed StorageV3 segments read their S3 manifests in parallel
// while honoring cancellation, collection pauses, and the slowdown semaphore.
func (gc *GarbageCollector) prepareDroppedSegmentGCWindow(
	ctx context.Context,
	io *packed.ManifestIOContext,
	window []*meta.SegmentInfo,
) []preparedDroppedSegmentResult {
	results := make([]preparedDroppedSegmentResult, len(window))
	if len(window) == 0 || ctx.Err() != nil {
		return results
	}
	limit := gc.Option.prefixListLimit
	workerCount := max(1, Params.DataCoordCfg.GCRemoveConcurrent.GetAsInt())
	workerCount = min(workerCount, len(window))
	if workerCount == 1 && limit == nil {
		for i, seg := range window {
			if ctx.Err() != nil {
				break
			}
			if gc.IsPaused(seg.GetCollectionID()) {
				continue
			}
			cand, err := gc.prepareDroppedSegmentGCBatchCandidate(ctx, io, seg.GetID(), seg)
			results[i] = preparedDroppedSegmentResult{candidate: cand, err: err}
		}
		return results
	}

	jobs := make(chan int)
	var wg sync.WaitGroup
	wg.Add(workerCount)
	for range workerCount {
		go func() {
			defer wg.Done()
			for idx := range jobs {
				if ctx.Err() != nil {
					return
				}
				if limit != nil {
					if err := limit.Acquire(ctx); err != nil {
						return
					}
				}
				func() {
					if limit != nil {
						defer limit.Release()
					}
					if ctx.Err() != nil {
						return
					}
					seg := window[idx]
					if gc.IsPaused(seg.GetCollectionID()) {
						return
					}
					cand, err := gc.prepareDroppedSegmentGCBatchCandidate(ctx, io, seg.GetID(), seg)
					results[idx] = preparedDroppedSegmentResult{candidate: cand, err: err}
				}()
			}
		}()
	}

	go func() {
		defer close(jobs)
		for idx := range window {
			select {
			case jobs <- idx:
			case <-ctx.Done():
				return
			}
		}
	}()
	wg.Wait()
	return results
}

// RecycleDroppedSegment recycles one dropped segment through the batch pipeline.
func (gc *GarbageCollector) RecycleDroppedSegment(ctx context.Context, io *packed.ManifestIOContext, segmentID int64) {
	if ctx.Err() != nil {
		return
	}
	candidate, err := gc.prepareDroppedSegmentGCBatchCandidate(ctx, io, segmentID, nil)
	if err != nil {
		mlog.Warn(ctx, "GC segment failed to plan file deletion", mlog.FieldSegmentID(segmentID), mlog.Err(err))
		return
	}
	if candidate != nil {
		gc.recycleDroppedSegmentBatch(ctx, []*droppedSegmentGCBatchCandidate{candidate})
	}
}

func (gc *GarbageCollector) retainedByDataView(segment *meta.SegmentInfo, protected map[int64]struct{}) bool {
	_, referenced := protected[segment.GetID()]
	return referenced || gc.Meta.RetainsGrowingSource(segment.GetCollectionID(), segment.GetSealedAtDataVersion())
}

// dataViewCompactionProtection retains both the published bases and the
// intermediate metadata needed to relate current leaves to those bases. Once
// the latest and all retained Views move past a base, its old ancestry is no
// longer protected. children maps a compaction parent to its outputs. This is
// O(lineage edges), once per GC sweep.
func (gc *GarbageCollector) dataViewCompactionProtection(children map[int64][]int64) map[int64]struct{} {
	if gc.Meta.DataViewManager == nil {
		return nil
	}
	protected := gc.Meta.DataViewManager.ReferencedSegments()
	queue := make([]int64, 0, len(protected))
	for id := range protected {
		queue = append(queue, id)
	}
	for len(queue) > 0 {
		id := queue[0]
		queue = queue[1:]
		for _, child := range children[id] {
			if _, seen := protected[child]; !seen {
				protected[child] = struct{}{}
				queue = append(queue, child)
			}
		}
	}
	return protected
}

// droppedSegmentGCBatchCandidate is a dropped segment admitted to a GC batch
// together with the deletion plan derived from it.
type droppedSegmentGCBatchCandidate struct {
	// segment is the cached value the plan is derived from. Its record is
	// dropped only while the cache still holds this value.
	segment    *meta.SegmentInfo
	indexes    droppedSegmentIndexFiles
	exactFiles []string
	// prefix is the V3 segment directory.
	prefix string
}

// prepareDroppedSegmentGCBatchCandidate plans the deletion of a dropped
// segment. It returns nil when the segment must be kept for now.
func (gc *GarbageCollector) prepareDroppedSegmentGCBatchCandidate(ctx context.Context, io *packed.ManifestIOContext, segmentID int64, observed *meta.SegmentInfo) (*droppedSegmentGCBatchCandidate, error) {
	// Observe the segment and index placements together. Rollback publishes both
	// under this lock, and batch execution rechecks this revision before deletion.
	locks := gc.Meta.GetSegmentManifestLocks()
	locks.Lock(segmentID)
	defer locks.Unlock(segmentID)
	segment := gc.Meta.GetSegment(ctx, segmentID)
	if segment == nil || segment.GetState() != commonpb.SegmentState_Dropped ||
		(observed != nil && segment.SegmentInfo != observed.SegmentInfo) {
		return nil, nil
	}
	indexes, blockReason := gc.planDroppedSegmentIndexFiles(ctx, io, segmentID)
	switch blockReason {
	case gcBlockedBySnapshot:
		mlog.RatedInfo(ctx, rate.Limit(1), "skip GC segment since segment index is protected by snapshot",
			mlog.FieldSegmentID(segmentID), mlog.Int("segmentIndexes", len(indexes.summaries)))
		return nil, nil
	case gcBlockedByManifest:
		// The class-specific message (transient read failure vs invalid
		// entry) is logged where the manifest error is classified.
		return nil, nil
	}

	plan, err := gc.buildDroppedSegmentFilePlan(segment.Clone(), indexes.files)
	if err != nil {
		return nil, err
	}
	exactFiles := make([]string, 0, len(plan.exactFiles))
	for filePath := range plan.exactFiles {
		exactFiles = append(exactFiles, filePath)
	}
	return &droppedSegmentGCBatchCandidate{
		segment:    segment,
		indexes:    indexes,
		exactFiles: exactFiles,
		prefix:     plan.prefix,
	}, nil
}

// lockGCManifests follows the publication lock order and releases each ID once.
func (gc *GarbageCollector) lockGCManifests(ctx context.Context, ids []int64) (func(), error) {
	slices.Sort(ids)
	ids = slices.Compact(ids)
	locks := gc.Meta.GetSegmentManifestLocks()
	if err := meta.AcquireSegmentManifestLocks(ctx, locks, ids); err != nil {
		return nil, err
	}
	return func() { locks.UnlockMany(ids) }, nil
}

// recycleDroppedSegmentBatch recycles dropped segments in stages, each stage
// admitting only the segments whose previous stages fully succeeded: index
// task deletion markers, the exact files of all segments, the V3 segment
// directories, SegmentIndex records and finally the segment records. A failed
// stage leaves the segment's later state in place for the next GC cycle.
//
// This path can race with recycleUnusedSegIndexes on the same BuildID
// whenever a dropped segment's parent field index has also been marked
// IsDeleted — both paths remove the same index files and the same
// SegmentIndex record. The races are safe only because two invariants hold:
//
//  1. Object removal treats merr.ErrIoKeyNotFound as removed, so a double
//     file delete is a no-op for the loser.
//  2. indexMeta.RemoveSegmentIndexes holds the per-buildID keyLock and skips
//     a record that is gone or changed, so a double catalog delete is a
//     no-op for the loser.
//
// Any future refactor on either side must preserve these invariants,
// otherwise dropped-segment GC will silently break under load.
func (gc *GarbageCollector) recycleDroppedSegmentBatch(ctx context.Context, batch []*droppedSegmentGCBatchCandidate) (recycled, failed int) {
	ids := make([]int64, 0, len(batch))
	for _, candidate := range batch {
		ids = append(ids, candidate.segment.GetID())
	}
	unlock, err := gc.lockGCManifests(ctx, ids)
	if err != nil {
		return recycled, failed
	}
	defer unlock()
	// Hold one snapshot guard per collection through summary retirement and
	// object deletion, then release before catalog metadata drops so
	// CreateSnapshot does not wait on etcd/TiKV segment deletion.
	guards := make(map[int64]bool)
	var releases []func()
	var releaseGuardsOnce sync.Once
	releaseGuards := func() {
		releaseGuardsOnce.Do(func() {
			for _, release := range releases {
				release()
			}
		})
	}
	defer releaseGuards()
	// Persisted task markers keep a retained compaction ancestor from
	// appearing ready after partial file cleanup or a failed catalog deletion,
	// including across restart. The marked records and their file keys stay
	// until cleanup completes, so later cycles retry the same files.
	marked := make([]*droppedSegmentGCBatchCandidate, 0, len(batch))
	filePaths := make([]string, 0, len(batch))
	for _, candidate := range batch {
		current := gc.Meta.GetSegment(ctx, candidate.segment.GetID())
		if current == nil || current.SegmentInfo != candidate.segment.SegmentInfo || current.GetState() != commonpb.SegmentState_Dropped {
			continue
		}
		collectionID := current.GetCollectionID()
		if gc.IsPaused(collectionID) {
			continue
		}
		allowed, checked := guards[collectionID]
		if !checked {
			release, ok := gc.guardIndexGC(collectionID)
			allowed = ok
			guards[collectionID] = ok
			if ok {
				releases = append(releases, release)
			}
		}
		if !allowed {
			continue
		}
		if !gc.canProceedDroppedSegmentBatchCandidateLocked(current, candidate) {
			continue
		}
		if err := gc.markSegmentIndexesDeleted(ctx, candidate.indexes.summaries); err != nil {
			failed++
			mlog.RatedWarn(ctx, rate.Limit(1), "GC segment index tasks failed to mark deleted, wait to retry",
				mlog.FieldSegmentID(candidate.segment.GetID()), mlog.Err(err))
			continue
		}
		if gc.Option.IndexMeta.UsesSegmentSummaries() {
			if err := gc.Meta.RetireDroppedSegmentIndexSummariesLocked(ctx, current.GetID()); err != nil {
				failed++
				mlog.RatedWarn(ctx, rate.Limit(1), "GC failed to retire index summaries, wait to retry",
					mlog.FieldSegmentID(current.GetID()), mlog.Err(err))
				continue
			}
			candidate.segment = gc.Meta.GetSegment(ctx, current.GetID())
		}
		marked = append(marked, candidate)
		filePaths = append(filePaths, candidate.exactFiles...)
	}
	if len(marked) == 0 || ctx.Err() != nil {
		return recycled, failed
	}

	var outcomes map[string]removeOutcome
	var batchErr error
	if len(filePaths) > 0 {
		outcomes, batchErr = collectBatchRemoveOutcomes(filePaths, gc.removeObjectFilesWithResult(ctx, filePaths))
	}
	filesRemoved := make([]*droppedSegmentGCBatchCandidate, 0, len(marked))
	prefixes := make([]string, 0, len(marked))
	for _, candidate := range marked {
		if err := batchRemoveError(candidate.exactFiles, outcomes, batchErr); err != nil {
			failed++
			mlog.RatedWarn(ctx, rate.Limit(1), "GC segment remove files failed",
				mlog.FieldSegmentID(candidate.segment.GetID()),
				mlog.Int("exactFiles", len(candidate.exactFiles)),
				mlog.Err(err))
			continue
		}
		filesRemoved = append(filesRemoved, candidate)
		if candidate.prefix != "" {
			prefixes = append(prefixes, candidate.prefix)
		}
	}

	// A V3 segment directory goes after the segment's external index files: the
	// manifest naming them lives inside it, so a partial failure above leaves
	// the manifest for the next cycle to re-derive the survivors from.
	var prefixOutcomes map[string]removeOutcome
	var prefixErr error
	if len(prefixes) > 0 {
		prefixOutcomes, prefixErr = collectBatchRemoveOutcomes(prefixes, gc.removePrefixesWithResult(ctx, prefixes))
	}
	// All summary retirements and object-storage deletions for this batch have
	// completed; release snapshot index-GC guards before catalog drops.
	releaseGuards()
	removed := make([]*droppedSegmentGCBatchCandidate, 0, len(filesRemoved))
	segmentIndexes := make([]*model.SegmentIndex, 0)
	for _, candidate := range filesRemoved {
		if candidate.prefix != "" {
			if err := batchRemoveError([]string{candidate.prefix}, prefixOutcomes, prefixErr); err != nil {
				failed++
				mlog.RatedWarn(ctx, rate.Limit(1), "GC V3 segment remove basePath failed",
					mlog.FieldSegmentID(candidate.segment.GetID()),
					mlog.String("basePath", candidate.prefix),
					mlog.Err(err))
				continue
			}
		}
		removed = append(removed, candidate)
		segmentIndexes = append(segmentIndexes, candidate.indexes.records...)
	}
	if ctx.Err() != nil {
		return recycled, failed
	}

	gc.removeSegmentIndexesInBatches(ctx, segmentIndexes)
	if ctx.Err() != nil {
		return recycled, failed
	}

	// The segment record is the final marker of its GC: drop it only once all
	// of its SegmentIndex records are gone.
	segments := make([]*meta.SegmentInfo, 0, len(removed))
	for _, candidate := range removed {
		if !gc.segmentIndexesRemoved(candidate.indexes.summaries) {
			failed++
			continue
		}
		segments = append(segments, candidate.segment)
	}
	metadataBatchSize := metastoreTxnBatchSize()
	for start := 0; start < len(segments); start += metadataBatchSize {
		if ctx.Err() != nil {
			return recycled, failed
		}
		end := min(start+metadataBatchSize, len(segments))
		dropped, err := gc.Meta.DropSegments(ctx, segments[start:end])
		if err != nil {
			// DropSegments publishes no removals when the catalog call fails.
			failed += end - start
			mlog.RatedWarn(ctx, rate.Limit(1), "GC segment meta failed to drop segments, wait to retry",
				mlog.Int("segments", end-start), mlog.Err(err))
		}
		recycled += dropped
	}
	return recycled, failed
}

// canProceedDroppedSegmentBatchCandidateLocked re-verifies snapshot protection
// and in-memory index task parity under lockGCManifests + guardIndexGC without
// re-reading the immutable S3 manifest (current.SegmentInfo == candidate.segment.SegmentInfo
// proves ManifestPath, ManifestHasIndex, and IndexSummaries are unchanged).
func (gc *GarbageCollector) canProceedDroppedSegmentBatchCandidateLocked(
	current *meta.SegmentInfo,
	candidate *droppedSegmentGCBatchCandidate,
) bool {
	collectionID := current.GetCollectionID()
	snapshot := gc.Option.SnapshotMeta
	if snapshot != nil {
		if snapshot.IsSegmentGCBlocked(collectionID, current.GetID()) {
			return false
		}
		for _, buildID := range candidate.indexes.manifestBuildIDs {
			if snapshot.IsBuildIDGCBlocked(collectionID, buildID) {
				return false
			}
		}
		for _, summary := range candidate.indexes.summaries {
			if snapshot.IsBuildIDGCBlocked(summary.CollectionID, summary.BuildID) {
				return false
			}
		}
		for _, summary := range current.GetIndexSummaries() {
			if snapshot.IsBuildIDGCBlocked(collectionID, summary.GetBuildId()) {
				return false
			}
		}
	}

	liveSummaries := gc.getAllSegmentIndexSummariesForDroppedSegment(current.GetID())
	if len(liveSummaries) > 0 {
		plannedBuilds := make(map[int64]struct{}, len(candidate.indexes.summaries))
		for _, summary := range candidate.indexes.summaries {
			plannedBuilds[summary.BuildID] = struct{}{}
		}
		for _, live := range liveSummaries {
			if snapshot != nil && snapshot.IsBuildIDGCBlocked(live.CollectionID, live.BuildID) {
				return false
			}
			if _, ok := plannedBuilds[live.BuildID]; !ok {
				return false
			}
		}
	}
	if gc.Option.IndexMeta != nil {
		for _, record := range candidate.indexes.records {
			if liveRecord, ok := gc.Option.IndexMeta.GetIndexJob(record.BuildID); ok {
				if liveRecord.IndexVersion != record.IndexVersion ||
					liveRecord.IndexStorePathVersion != record.IndexStorePathVersion ||
					!slices.Equal(liveRecord.IndexFileKeys, record.IndexFileKeys) {
					return false
				}
			}
		}
	}
	return true
}

// metastoreTxnBatchSize is the number of records one metastore transaction may
// remove.
func metastoreTxnBatchSize() int {
	if size := Params.MetaStoreCfg.MaxEtcdTxnNum.GetAsInt(); size > 0 {
		return size
	}
	return 64
}

// removeSegmentIndexesInBatches removes SegmentIndex records in metastore
// transaction sized chunks. A failed chunk keeps its records for the next GC
// cycle.
func (gc *GarbageCollector) removeSegmentIndexesInBatches(ctx context.Context, segmentIndexes []*model.SegmentIndex) {
	batchSize := metastoreTxnBatchSize()
	for start := 0; start < len(segmentIndexes); start += batchSize {
		if ctx.Err() != nil {
			return
		}
		end := min(start+batchSize, len(segmentIndexes))
		if _, err := gc.Option.IndexMeta.RemoveSegmentIndexes(ctx, segmentIndexes[start:end]); err != nil {
			mlog.RatedWarn(ctx, rate.Limit(1), "delete index meta from etcd failed, wait to retry",
				mlog.Int("segmentIndexes", end-start), mlog.Err(err))
		}
	}
}

func (gc *GarbageCollector) segmentIndexesRemoved(segIndexes []*model.SegmentIndexSummary) bool {
	for _, segIdx := range segIndexes {
		if _, exists := gc.Option.IndexMeta.GetIndexJob(segIdx.BuildID); exists {
			return false
		}
	}
	return true
}

type removeOutcome struct {
	seen bool
	err  error
}

// collectBatchRemoveOutcomes indexes per-path removal results. An error that
// names no path, or a path that was not requested, applies to the whole batch.
func collectBatchRemoveOutcomes(expectedPaths []string, results []storage.RemoveResult) (map[string]removeOutcome, error) {
	expected := make(map[string]struct{}, len(expectedPaths))
	for _, filePath := range expectedPaths {
		expected[filePath] = struct{}{}
	}
	outcomes := make(map[string]removeOutcome, len(expected))
	var batchErr error
	for _, result := range results {
		if _, ok := expected[result.Path]; !ok {
			if result.Err != nil {
				batchErr = merr.Combine(batchErr, result.Err)
			}
			continue
		}
		outcome := outcomes[result.Path]
		outcome.seen = true
		if result.Err != nil && !errors.Is(result.Err, merr.ErrIoKeyNotFound) {
			outcome.err = merr.Combine(outcome.err, result.Err)
		}
		outcomes[result.Path] = outcome
	}
	return outcomes, batchErr
}

// batchRemoveError returns the first error among filePaths. A path without a
// result counts as failed.
func batchRemoveError(filePaths []string, outcomes map[string]removeOutcome, batchErr error) error {
	if len(filePaths) > 0 && batchErr != nil {
		return batchErr
	}
	for _, filePath := range filePaths {
		outcome := outcomes[filePath]
		if !outcome.seen {
			return merr.WrapErrIoFailedMsg("batch delete returned no result for %s", filePath)
		}
		if outcome.err != nil {
			return outcome.err
		}
	}
	return nil
}

func (gc *GarbageCollector) waitRemoteDeleteRateLimit(ctx context.Context, n int) error {
	if limiter, ok := gc.Option.Cli.(interface {
		WaitDeleteRateLimit(context.Context, int) error
	}); ok {
		return limiter.WaitDeleteRateLimit(ctx, n)
	}
	if _, ok := gc.Option.Cli.(interface{ UnderlyingObjectStorage() storage.ObjectStorage }); ok {
		return gc.Option.deleteRateLimiter.Wait(ctx, n)
	}
	return nil
}

// removeObjectFilesWithResult removes files and reports one result per path.
// Use the shared removal pool for individual remote requests so a slowdown
// also applies to batches that are already in progress.
func (gc *GarbageCollector) removeObjectFilesWithResult(ctx context.Context, filePaths []string) []storage.RemoveResult {
	if len(filePaths) == 0 {
		return nil
	}
	limit := gc.Option.individualRemoveLimit
	if batchRemover, ok := gc.Option.Cli.(storage.BatchRemoveChunkManager); ok && limit == nil {
		return batchRemover.MultiRemoveWithResult(storage.WithRemoveConcurrencyLimit(ctx, gc.Option.removalLimit), filePaths)
	}

	futures := make([]*conc.Future[struct{}], 0, len(filePaths))
	for _, filePath := range filePaths {
		if limit != nil && ctx.Err() != nil {
			break
		}
		futures = append(futures, gc.Option.RemoveObjectPool.Submit(func() (struct{}, error) {
			if limit != nil {
				if err := limit.Acquire(ctx); err != nil {
					// Acquire returns the cancellation cause, which could itself
					// be a storage error such as ErrIoKeyNotFound.
					return struct{}{}, ctx.Err()
				}
				defer limit.Release()
				if err := ctx.Err(); err != nil {
					return struct{}{}, err
				}
				if err := gc.waitRemoteDeleteRateLimit(ctx, 1); err != nil {
					return struct{}{}, err
				}
			}
			return struct{}{}, gc.Option.Cli.Remove(ctx, filePath)
		}))
	}

	// Drain every submitted task, including failed submissions. Unscheduled
	// keys must retain an explicit cancellation result for their owner.
	results := make([]storage.RemoveResult, len(filePaths))
	for i, filePath := range filePaths {
		err := ctx.Err()
		if i < len(futures) {
			err = futures[i].Err()
		}
		if errors.Is(err, merr.ErrIoKeyNotFound) {
			err = nil
		}
		results[i] = storage.RemoveResult{Path: filePath, Err: err}
	}
	return results
}

// removePrefixesWithResult removes every object under each prefix and reports
// one result per prefix. An absent local directory counts as removed.
func (gc *GarbageCollector) removePrefixesWithResult(ctx context.Context, prefixes []string) []storage.RemoveResult {
	if len(prefixes) == 0 {
		return nil
	}
	prefixCtx := storage.WithPrefixListConcurrencyLimit(ctx, gc.Option.prefixListLimit)
	prefixCtx = storage.WithRemoveConcurrencyLimit(prefixCtx, gc.Option.removalLimit)
	prefixResults := gc.Option.Cli.MultiRemoveWithPrefix(prefixCtx, prefixes)
	results := make([]storage.RemoveResult, len(prefixResults))
	for i, result := range prefixResults {
		err := result.Err
		if err != nil && copysegment.IsAbsentLocalPrefix(gc.Option.Cli, result.Prefix, err) {
			err = nil
		}
		results[i] = storage.RemoveResult{Path: result.Prefix, Err: err}
	}
	return results
}

// gcBlockReason says why getDroppedSegmentIndexFiles refused to release a
// dropped segment for recycling, so the caller reports the actual cause
// instead of folding every block into "protected by snapshot".
type GcBlockReason int

const (
	GcNotBlocked GcBlockReason = iota
	// gcBlockedBySnapshot: a snapshot still references one of the segment's
	// index buildIDs, from a SegmentIndex record or a manifest entry.
	gcBlockedBySnapshot
	// gcBlockedByManifest: the manifest could not be read, or carries an
	// entry that fails validation, so the full delete list is unknown.
	gcBlockedByManifest
)

// Keep the exact task revisions used to select files so a changed task is not
// retired by the later batch. A manifest-only summary has no task row.
type droppedSegmentIndexFiles struct {
	summaries        []*model.SegmentIndexSummary
	records          []*model.SegmentIndex
	manifestBuildIDs []int64
	files            map[string]struct{}
}

func (gc *GarbageCollector) GetDroppedSegmentIndexFiles(ctx context.Context, io *packed.ManifestIOContext, segmentID int64) ([]*model.SegmentIndexSummary, map[string]struct{}, GcBlockReason) {
	plan, reason := gc.planDroppedSegmentIndexFiles(ctx, io, segmentID)
	return plan.summaries, plan.files, reason
}

func (gc *GarbageCollector) planDroppedSegmentIndexFiles(ctx context.Context, io *packed.ManifestIOContext, segmentID int64) (droppedSegmentIndexFiles, GcBlockReason) {
	segIndexes := gc.getAllSegmentIndexSummariesForDroppedSegment(segmentID)
	plan := droppedSegmentIndexFiles{summaries: segIndexes}
	if snapshotMeta := gc.Option.SnapshotMeta; snapshotMeta != nil {
		for _, segIdx := range segIndexes {
			if snapshotMeta.IsBuildIDGCBlocked(segIdx.CollectionID, segIdx.BuildID) {
				return plan, gcBlockedBySnapshot
			}
		}
	}
	indexFiles := make(map[string]struct{}, len(segIndexes))
	for _, summary := range segIndexes {
		if record, ok := gc.Option.IndexMeta.GetIndexJob(summary.BuildID); ok {
			plan.records = append(plan.records, record)
			for key := range gc.getRetainedIndexFilesOfIndex(record) {
				indexFiles[key] = struct{}{}
			}
		}
	}

	// A dropped StorageV3 segment can have both catalog-backed indexes and
	// published artifacts. The manifest still supplies the retry list after
	// dropped-segment GC retires the summaries.
	segment := gc.Meta.GetSegment(ctx, segmentID)
	manifestIndexFiles, manifestBuildIDs, blocked, err := gc.getManifestIndexFiles(ctx, io, segment)
	if err != nil {
		if errors.Is(err, errManifestIndexEntryInvalid) {
			// Deterministic: re-reading the same manifest cannot clear it,
			// and recycling anyway would leak whatever the entry names.
			metrics.GarbageCollectorInvalidManifestCount.WithLabelValues(paramtable.GetStringNodeID()).Inc()
			mlog.Error(ctx, "dropped segment manifest carries an invalid index entry; GC for this segment is blocked until the manifest is repaired",
				mlog.FieldSegmentID(segmentID),
				mlog.String("manifestPath", segment.GetManifestPath()),
				mlog.Err(err))
			return plan, gcBlockedByManifest
		}
		// An unreadable manifest may still reference artifacts that live
		// outside the segment directory, and no scan reclaims those once the
		// segment record is gone. Wait for the next cycle instead - unless the
		// manifest file itself is gone, in which case it is not unreadable but
		// absent, there is nothing left to protect, and blocking would strand
		// this segment's metadata forever.
		if gc.manifestExists(ctx, segment) {
			mlog.Warn(ctx, "failed to read dropped segment manifest index files, blocking GC, will retry",
				mlog.FieldSegmentID(segmentID), mlog.Err(err))
			return plan, gcBlockedByManifest
		}
		mlog.Info(ctx, "dropped segment manifest is already gone, recycling without manifest index metadata",
			mlog.FieldSegmentID(segmentID), mlog.Err(err))
	}
	if blocked {
		return plan, gcBlockedBySnapshot
	}
	plan.manifestBuildIDs = manifestBuildIDs
	for file := range manifestIndexFiles {
		indexFiles[file] = struct{}{}
	}
	if len(indexFiles) == 0 {
		indexFiles = nil
	}
	plan.files = indexFiles
	return plan, GcNotBlocked
}

// manifestExists reports whether the segment's manifest revision is still in
// object storage. The FFI collapses every manifest read failure into one
// transient class, so this is what separates "the manifest could not be read
// right now" from "the manifest is gone". Anything other than a definitive
// "absent" answer counts as present: under doubt, retry the segment later.
func (gc *GarbageCollector) manifestExists(ctx context.Context, segment *meta.SegmentInfo) bool {
	manifestFilePath, err := packed.ManifestFilePath(segment.GetManifestPath())
	if err != nil {
		return true
	}
	exists, err := gc.Option.Cli.Exist(ctx, manifestFilePath)
	if err != nil {
		mlog.Warn(ctx, "failed to check dropped segment manifest existence",
			mlog.FieldSegmentID(segment.GetID()),
			mlog.String("manifestFilePath", manifestFilePath), mlog.Err(err))
		return true
	}
	return exists
}

// errManifestIndexEntryInvalid classifies a manifest index entry that fails
// manifestIndexFilePathInfo validation. Unlike a read failure this is
// deterministic: retrying the read cannot clear it, only a repaired manifest
// revision can.
var errManifestIndexEntryInvalid = errors.New("manifest carries an invalid index entry")

// getManifestIndexFiles returns the external object-storage paths and all
// referenced BuildIDs of every completed index artifact a StorageV3 segment's
// manifest still references. Segment-rooted (v2) paths strictly under the
// segment's validated V3 prefix are still validated and snapshot-checked (and
// their BuildIDs recorded) but are omitted from exactFiles so
// MultiRemoveWithPrefix removes the entire segment directory in one pass.
// Any read or validation failure is returned so callers can fail closed; a
// validation rejection wraps errManifestIndexEntryInvalid so callers can tell
// "retry the read" apart from "the manifest needs repair".
func (gc *GarbageCollector) getManifestIndexFiles(ctx context.Context, io *packed.ManifestIOContext, segment *meta.SegmentInfo) (map[string]struct{}, []int64, bool, error) {
	if segment == nil || segment.GetStorageVersion() != storage.StorageV3 || segment.GetManifestPath() == "" || !segment.GetManifestHasIndex() {
		return nil, nil, false, nil
	}
	manifestIndexes, err := gc.Meta.ReadManifestIndexesWithIO(ctx, io, segment.GetManifestPath(), meta.CreateStorageConfig())
	if err != nil {
		return nil, nil, false, merr.Wrap(err, "failed to read manifest index metadata")
	}
	var v3Prefix string
	if basePath, _, parseErr := packed.UnmarshalManifestPath(segment.GetManifestPath()); parseErr == nil {
		if prefix, prefixErr := gc.v3SegmentGCPrefix(basePath, segment); prefixErr == nil {
			v3Prefix = prefix
		}
	}
	buildIDs := make([]int64, 0, len(manifestIndexes))
	files := make(map[string]struct{})
	for _, manifestIndex := range manifestIndexes {
		buildIDs = append(buildIDs, manifestIndex.BuildID)
		if snapshotMeta := gc.Option.SnapshotMeta; snapshotMeta != nil &&
			snapshotMeta.IsBuildIDGCBlocked(segment.GetCollectionID(), manifestIndex.BuildID) {
			return nil, nil, true, nil
		}
		info, ok := meta.ManifestIndexFilePathInfoForSegment(gc.Option.Cli.RootPath(), segment.SegmentInfo, manifestIndex)
		if !ok {
			return nil, nil, false, errors.Wrapf(errManifestIndexEntryInvalid,
				"segment %d index %d build %d", segment.GetID(), manifestIndex.IndexID, manifestIndex.BuildID)
		}
		skipInPrefix := v3Prefix != "" && metautil.IsSegmentRooted(manifestIndex.IndexStorePathVersion)
		for _, file := range info.GetIndexFilePaths() {
			if skipInPrefix && strings.HasPrefix(file, v3Prefix) {
				continue
			}
			files[file] = struct{}{}
		}
	}
	return files, buildIDs, false, nil
}

// markSegmentIndexesDeleted persists every task's deletion marker before any
// segment artifacts are removed. A failure leaves all files for the next GC
// cycle; markers already persisted remain authoritative and are idempotent.
func (gc *GarbageCollector) markSegmentIndexesDeleted(ctx context.Context, segIndexes []*model.SegmentIndexSummary) error {
	for _, segIdx := range segIndexes {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := gc.Option.IndexMeta.DeleteTask(segIdx.BuildID); err != nil {
			mlog.Warn(ctx, "failed to mark segment index task deleted before GC",
				mlog.FieldSegmentID(segIdx.SegmentID), mlog.FieldBuildID(segIdx.BuildID), mlog.Err(err))
			return err
		}
	}
	return nil
}

// getAllSegmentIndexSummariesForDroppedSegment wraps indexMeta.GetAllSegmentIndexSummaries
// with a defensive nil guard. Production initGarbageCollection always wires indexMeta, but
// the guard is cheap and turns any unexpected nil into "no index records"
// instead of a panic during a GC sweep — keeping a single misbuilt gc
// instance from taking the whole datacoord down.
func (gc *GarbageCollector) getAllSegmentIndexSummariesForDroppedSegment(segmentID int64) []*model.SegmentIndexSummary {
	if gc.Option.IndexMeta == nil {
		return nil
	}
	return gc.Option.IndexMeta.GetAllSegmentIndexSummaries(segmentID)
}

// v3SegmentGCPrefix accepts canonical and legacy namespaces beneath the root,
// but only for this segment. Remote keys retain their literal spelling.
func (gc *GarbageCollector) v3SegmentGCPrefix(basePath string, segment *meta.SegmentInfo) (string, error) {
	root := path.Clean(gc.Option.Cli.RootPath())
	_, local := gc.Option.Cli.(*storage.LocalChunkManager)
	if path.IsAbs(basePath) != local {
		return "", merr.WrapErrDataIntegrityMsg("GC V3 segment %d has an invalid storage path %q", segment.GetID(), basePath)
	}
	basePath = strings.TrimRight(basePath, "/")
	if local {
		basePath = path.Clean(basePath)
		rel, err := filepath.Rel(root, basePath)
		if err != nil || rel == "." || !filepath.IsLocal(rel) {
			return "", merr.WrapErrDataIntegrityMsg("GC V3 segment %d path %q is outside storage root %q", segment.GetID(), basePath, root)
		}
	} else if root != "." && (basePath == root || !strings.HasPrefix(basePath, root+"/")) {
		return "", merr.WrapErrDataIntegrityMsg("GC V3 segment %d path %q is outside storage root %q", segment.GetID(), basePath, root)
	}

	if !meta.SegmentBaseMatches(basePath, segment.GetCollectionID(), segment.GetPartitionID(), segment.GetID()) {
		return "", merr.WrapErrDataIntegrityMsg("GC V3 segment %d manifest base path does not match segment identity", segment.GetID())
	}
	// Keep segment 2001 from matching sibling 20010 during prefix deletion.
	return basePath + "/", nil
}

// droppedSegmentFilePlan lists what a dropped segment leaves in object
// storage: exact file keys, and for a V3 segment the directory holding its
// data and manifest.
type droppedSegmentFilePlan struct {
	prefix     string
	exactFiles map[string]struct{}
}

func (gc *GarbageCollector) buildDroppedSegmentFilePlan(cloned *meta.SegmentInfo, indexFiles map[string]struct{}) (droppedSegmentFilePlan, error) {
	// V3 segment data lives under the manifest base path. Segment index files
	// still live under index file prefixes outside it.
	if cloned.GetStorageVersion() == storage.StorageV3 {
		// An empty ManifestPath means the segment was allocated but never
		// accepted (import retry, failure, or cleanup), so there are no data
		// files to remove; still delete any recorded index files, then proceed
		// to the meta drop instead of erroring.
		if cloned.GetManifestPath() == "" {
			return droppedSegmentFilePlan{exactFiles: indexFiles}, nil
		}
		basePath, _, err := packed.UnmarshalManifestPath(cloned.GetManifestPath())
		if err != nil {
			return droppedSegmentFilePlan{}, merr.Wrapf(err, "failed to parse manifest path of GC V3 segment %d", cloned.GetID())
		}
		prefix, err := gc.v3SegmentGCPrefix(basePath, cloned)
		if err != nil {
			return droppedSegmentFilePlan{}, err
		}
		// Skip segment-rooted (_index/) paths strictly under the validated V3
		// segment prefix so MultiRemoveWithPrefix removes data, manifest, and
		// _index/ in a single pass; external v0/v1 index paths remain in
		// exactFiles and are deleted before the prefix.
		var exactFiles map[string]struct{}
		for file := range indexFiles {
			if strings.HasPrefix(file, prefix) {
				continue
			}
			if exactFiles == nil {
				exactFiles = make(map[string]struct{}, len(indexFiles))
			}
			exactFiles[file] = struct{}{}
		}
		return droppedSegmentFilePlan{prefix: prefix, exactFiles: exactFiles}, nil
	}

	binlog.DecompressBinLogs(cloned.SegmentInfo)
	logs := getLogs(cloned)
	for key := range getTextLogs(cloned) {
		logs[key] = struct{}{}
	}
	for key := range getJSONKeyLogs(cloned, gc) {
		logs[key] = struct{}{}
	}
	for key := range indexFiles {
		logs[key] = struct{}{}
	}
	return droppedSegmentFilePlan{exactFiles: logs}, nil
}

func (gc *GarbageCollector) RecycleChannelCPMeta(ctx context.Context, signal <-chan gcCmd) {
	channelCPs, err := metastore.ListChannelCheckpoints(ctx, gc.Meta.Catalog)
	if err != nil {
		mlog.Warn(ctx, "recycleChannelCPMeta: failed to list channel checkpoints", mlog.Err(err))
		return
	}

	skippedCnt := 0
	// The checkpoints of collections that may be dropped, by collection: a
	// dropped collection's checkpoints go together, after the rest of its meta.
	candidates := make(map[int64][]string)

	mlog.Info(ctx, "start to GC channel cp", mlog.Int("vchannelCPCnt", len(channelCPs)))
	for vChannel := range channelCPs {
		collectionID := funcutil.GetCollectionIDFromVChannel(vChannel)
		if gc.IsPaused(collectionID) {
			continue
		}

		gc.ackSignal(signal)

		// !!! Skip to GC if vChannel format is illegal, it will lead meta leak in this case
		if collectionID == -1 {
			skippedCnt++
			mlog.Warn(ctx, "parse collection id fail, skip to gc channel cp", mlog.String("vchannel", vChannel))
			continue
		}

		if ctx.Err() != nil {
			return
		}
		// A Dropping collection counts as dropped here: its checkpoints go as
		// soon as GcConfirm sees its segment meta removed.
		if gc.Meta.GetCollection(collectionID).IsCreated() {
			skippedCnt++
			continue
		}
		candidates[collectionID] = append(candidates[collectionID], vChannel)
	}

	for collectionID, vChannels := range candidates {
		gc.ackSignal(signal)
		if ctx.Err() != nil {
			return
		}
		if gc.IsPaused(collectionID) {
			continue
		}
		if !gc.collectionRecyclable(ctx, collectionID) {
			skippedCnt += len(vChannels)
			continue
		}
		if err := gc.recycleDroppedCollection(ctx, collectionID, vChannels); err != nil {
			mlog.Warn(ctx, "failed to recycle dropped collection meta, retry in next GC round",
				mlog.Int64("collectionID", collectionID), mlog.Err(err))
		}
	}

	mlog.Info(ctx, "GC channel cp done", mlog.Int("skippedChannelCP", skippedCnt))
}

// collectionRecyclable reports whether all segments of a collection that is
// no longer Created are recycled, the condition RootCoord uses to remove the
// collection meta.
func (gc *GarbageCollector) collectionRecyclable(ctx context.Context, collectionID int64) bool {
	return gc.Meta.MetaStore.GcConfirm(ctx, collectionID, -1)
}

// recycleDroppedCollection drops what DataCoord still keeps for a collection
// that RootCoord has dropped and whose segments are all recycled: its segment
// change groups and the checkpoints of its vChannels. The checkpoints go last:
// they are what brings GC back to the collection if an earlier step fails.
// RootCoord removes the collection itself, and DataCoord cleans up its
// metrics on OnCollectionRemoved.
func (gc *GarbageCollector) recycleDroppedCollection(ctx context.Context, collectionID int64, vChannels []string) error {
	if err := gc.Meta.DropSegmentChangeGroupsOfCollection(ctx, collectionID); err != nil {
		return err
	}
	var errs []error
	for _, vChannel := range vChannels {
		if err := gc.Meta.DropChannelCheckpoint(vChannel); err != nil {
			errs = append(errs, merr.Wrapf(err, "failed to drop checkpoint of vchannel %s", vChannel))
		}
	}
	return merr.Combine(errs...)
}

// recycleDroppedChannelFlags deletes the "removed" channel flags that older
// versions left behind for every dropped channel. Dropping a channel now
// deletes its flag, so no new ones appear: the sweep retries every
// checkInterval until it succeeds once. It runs apart from the meta task, so a
// long first sweep blocks neither the other recycle tasks nor a pause.
func (gc *GarbageCollector) recycleDroppedChannelFlags(ctx context.Context) {
	ticker := time.NewTicker(gc.Option.CheckInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		if time.Now().Before(gc.pauseUntil.PauseUntil()) {
			continue
		}
		removed, err := gc.Meta.MetaStore.RemoveDroppedChannelFlags(ctx)
		if err != nil {
			mlog.Warn(ctx, "failed to remove dropped channel flags, retry later", mlog.Err(err))
			continue
		}
		mlog.Info(ctx, "removed dropped channel flags", mlog.Int("count", removed))
		return
	}
}

func (gc *GarbageCollector) isExpire(dropts Timestamp) bool {
	droptime := time.Unix(0, int64(dropts))
	return time.Since(droptime) > gc.Option.DropTolerance
}

// parseV3SegmentID attempts to parse segmentID from a V3 path format.
// V3 paths: {root}/insert_log/{coll}/{part}/{seg}/...
// Returns segmentID or error if path doesn't match.
func parseV3SegmentID(rootPath, filePath string) (int64, error) {
	if !strings.HasPrefix(filePath, rootPath) {
		return 0, merr.WrapErrServiceInternalMsg("path %q does not contain rootPath %q", filePath, rootPath)
	}
	p := strings.TrimPrefix(filePath[len(rootPath):], "/")
	parts := strings.Split(p, "/")
	if len(parts) < 5 || parts[0] != common.SegmentInsertLogPath {
		return 0, merr.WrapErrServiceInternalMsg("not a V3 insert_log path: %s", filePath)
	}
	return strconv.ParseInt(parts[3], 10, 64)
}

func parseSegmentIDFromAuxIndexPath(rootPath, filePath string) (int64, error) {
	if !strings.HasPrefix(filePath, rootPath) {
		return 0, merr.WrapErrServiceInternalMsg("path %q does not contain rootPath %q", filePath, rootPath)
	}
	p := strings.TrimPrefix(filePath[len(rootPath):], "/")
	parts := strings.Split(p, "/")
	if len(parts) < 8 || (parts[0] != common.TextIndexPath && parts[0] != common.JSONIndexPath) {
		return 0, merr.WrapErrServiceInternalMsg("not an auxiliary index path: %s", filePath)
	}
	return strconv.ParseInt(parts[5], 10, 64)
}

func parseSegmentIDFromJSONStatsPath(rootPath, filePath string) (int64, error) {
	if !strings.HasPrefix(filePath, rootPath) {
		return 0, merr.WrapErrServiceInternalMsg("path %q does not contain rootPath %q", filePath, rootPath)
	}
	p := strings.TrimPrefix(filePath[len(rootPath):], "/")
	parts := strings.Split(p, "/")
	if len(parts) < 9 || parts[0] != common.JSONStatsPath {
		return 0, merr.WrapErrServiceInternalMsg("not a json stats path: %s", filePath)
	}
	return strconv.ParseInt(parts[6], 10, 64)
}

func parseSegmentIDFromTextIndexPath(rootPath, filePath string) (int64, error) {
	return parseSegmentIDFromAuxIndexPath(rootPath, filePath)
}

func parseSegmentIDFromJSONIndexPath(rootPath, filePath string) (int64, error) {
	return parseSegmentIDFromAuxIndexPath(rootPath, filePath)
}

func getLogs(sinfo *meta.SegmentInfo) map[string]struct{} {
	logs := make(map[string]struct{})
	for _, flog := range sinfo.GetBinlogs() {
		for _, l := range flog.GetBinlogs() {
			logs[l.GetLogPath()] = struct{}{}
		}
	}
	for _, flog := range sinfo.GetStatslogs() {
		for _, l := range flog.GetBinlogs() {
			logs[l.GetLogPath()] = struct{}{}
		}
	}
	for _, flog := range sinfo.GetDeltalogs() {
		for _, l := range flog.GetBinlogs() {
			logs[l.GetLogPath()] = struct{}{}
		}
	}
	for _, flog := range sinfo.GetBm25Statslogs() {
		for _, l := range flog.GetBinlogs() {
			logs[l.GetLogPath()] = struct{}{}
		}
	}
	return logs
}

func getTextLogs(sinfo *meta.SegmentInfo) map[string]struct{} {
	return getTextLogPaths(sinfo, "")
}

func getTextLogPaths(sinfo *meta.SegmentInfo, rootPath string) map[string]struct{} {
	textLogs := make(map[string]struct{})
	for _, flog := range sinfo.GetTextStatsLogs() {
		files := flog.GetFiles()
		if rootPath != "" {
			basePath := metautil.BuildTextIndexPrefix(rootPath,
				flog.GetBuildID(), flog.GetVersion(),
				sinfo.GetCollectionID(), sinfo.GetPartitionID(), sinfo.GetID(), flog.GetFieldID())
			files = metautil.BuildStatsFilePaths(basePath, files)
		}
		for _, file := range files {
			textLogs[file] = struct{}{}
		}
	}

	return textLogs
}

func getJSONKeyLogs(sinfo *meta.SegmentInfo, gc *GarbageCollector) map[string]struct{} {
	jsonkeyLogs := make(map[string]struct{})
	for _, flog := range sinfo.GetJsonKeyStats() {
		for _, file := range flog.GetFiles() {
			var prefix string
			if flog.GetJsonKeyStatsDataFormat() >= 2 {
				prefix = metautil.BuildJSONKeyStatsPrefix(
					gc.Option.Cli.RootPath(),
					flog.GetJsonKeyStatsDataFormat(),
					flog.GetBuildID(),
					flog.GetVersion(),
					sinfo.GetCollectionID(),
					sinfo.GetPartitionID(),
					sinfo.GetID(),
					flog.GetFieldID(),
				)
			} else {
				prefix = fmt.Sprintf("%s/%s/%d/%d/%d/%d/%d/%d", gc.Option.Cli.RootPath(), common.JSONIndexPath,
					flog.GetBuildID(), flog.GetVersion(), sinfo.GetCollectionID(), sinfo.GetPartitionID(), sinfo.GetID(), flog.GetFieldID())
			}
			file = path.Join(prefix, file)
			jsonkeyLogs[file] = struct{}{}
		}
	}

	return jsonkeyLogs
}

// removeObjectFiles remove file from oss storage, return error if any log failed to remove.
func (gc *GarbageCollector) RemoveObjectFiles(ctx context.Context, filePaths map[string]struct{}) error {
	futures := make([]*conc.Future[struct{}], 0)
	for filePath := range filePaths {
		filePath := filePath
		future := gc.Option.RemoveObjectPool.Submit(func() (struct{}, error) {
			if err := gc.waitRemoteDeleteRateLimit(ctx, 1); err != nil {
				return struct{}{}, err
			}
			err := gc.Option.Cli.Remove(ctx, filePath)
			// ignore the error Key Not Found
			if err != nil {
				if !errors.Is(err, merr.ErrIoKeyNotFound) {
					return struct{}{}, err
				}
				mlog.Info(ctx, "remove log failed, key not found, may be removed at previous GC, ignore the error",
					mlog.String("path", filePath),
					mlog.Err(err))
			}
			return struct{}{}, nil
		})
		futures = append(futures, future)
	}
	return conc.BlockOnAll(futures...)
}

// recycleUnusedIndexes is used to delete those indexes that is deleted by collection.
func (gc *GarbageCollector) recycleUnusedIndexes(ctx context.Context, signal <-chan gcCmd) {
	start := time.Now()
	log := mlog.With(mlog.String("gcName", "recycleUnusedIndexes"), mlog.Time("startAt", start))
	log.Info(ctx, "start recycleUnusedIndexes...")
	defer func() {
		log.Info(ctx, "recycleUnusedIndexes done", mlog.Duration("timeCost", time.Since(start)))
	}()

	deletedIndexes := gc.Option.IndexMeta.GetDeletedIndexes()
	batchSize := metastoreTxnBatchSize()
	for offset := 0; offset < len(deletedIndexes); offset += batchSize {
		if ctx.Err() != nil {
			// process canceled.
			return
		}
		// Filter against the pause records after acknowledging, so a removal
		// of a paused collection never starts after its pause is acknowledged.
		gc.ackSignal(signal)
		end := min(offset+batchSize, len(deletedIndexes))
		candidates := make([]*model.Index, 0, end-offset)
		for _, index := range deletedIndexes[offset:end] {
			if !gc.IsPaused(index.CollectionID) {
				candidates = append(candidates, index)
			}
		}
		if len(candidates) == 0 {
			continue
		}
		removed, err := gc.Option.IndexMeta.RemoveIndexes(ctx, candidates)
		if err != nil {
			log.Warn(ctx, "remove index on collection fail", mlog.Int("indexes", len(candidates)), mlog.Err(err))
			continue
		}
		log.Info(ctx, "remove index on collection done", mlog.Int("indexes", removed))
	}
}

type manifestIndexIdentity struct {
	indexID int64
	buildID int64
}

type segmentIndexGCItem struct {
	observed *meta.SegmentInfo
	segIdx   *model.SegmentIndex
	files    map[string]struct{}
	summary  *model.SegmentIndexSummary
	nodeID   int64
}

// recycleUnusedSegIndexes removes segment indexes whose index definition or
// segment is gone. Candidates are grouped by segment so one manifest read and
// one manifest revision can retire every eligible entry in a transaction-sized
// chunk, while the files and records of record-only indexes are removed in
// batches across segments.
func (gc *GarbageCollector) RecycleUnusedSegIndexes(ctx context.Context, signal <-chan gcCmd) {
	start := time.Now()
	log := mlog.With(mlog.String("gcName", "recycleUnusedSegIndexes"), mlog.Time("startAt", start))
	log.Info(ctx, "start recycleUnusedSegIndexes...")
	defer func() {
		log.Info(ctx, "recycleUnusedSegIndexes done", mlog.Duration("timeCost", time.Since(start)))
	}()

	manifestConcurrency := max(1, Params.DataCoordCfg.GCRemoveConcurrent.GetAsInt())
	io := packed.NewManifestIOContext(manifestConcurrency)
	defer io.Close()
	if gc.Option.IndexMeta.UsesSegmentSummaries() {
		gc.recycleSummaryIndexes(ctx, io, signal)
		return
	}
	groups := make(map[int64][]*model.SegmentIndexSummary)
	segmentOrder := make([]int64, 0)
	gc.Option.IndexMeta.RangeSegmentIndexes(func(candidate *model.SegmentIndex) bool {
		if candidate == nil {
			return true
		}
		if gc.Meta.GetSegment(ctx, candidate.SegmentID) != nil &&
			gc.Option.IndexMeta.IsIndexExist(candidate.CollectionID, candidate.IndexID) {
			return true
		}
		if _, ok := groups[candidate.SegmentID]; !ok {
			segmentOrder = append(segmentOrder, candidate.SegmentID)
		}
		groups[candidate.SegmentID] = append(groups[candidate.SegmentID], model.SummarizeSegmentIndex(candidate))
		return ctx.Err() == nil
	})

	batchSize := Params.DataCoordCfg.GCIndexFileBatchSize.GetAsInt()
	if batchSize <= 0 {
		batchSize = 1000
	}
	pending := make([]segmentIndexGCItem, 0)
	pendingFiles := 0
	for _, segmentID := range segmentOrder {
		if ctx.Err() != nil {
			return
		}
		for _, item := range gc.recycleUnusedSegIndexesForSegment(ctx, io, segmentID, groups[segmentID], signal) {
			// An index without files still costs a record removal.
			weight := max(1, len(item.files))
			if len(pending) > 0 && pendingFiles+weight > batchSize {
				gc.recycleRecordOnlySegmentIndexes(ctx, signal, pending)
				pending, pendingFiles = pending[:0], 0
			}
			pending = append(pending, item)
			pendingFiles += weight
			if len(pending) >= batchSize || pendingFiles >= batchSize {
				gc.recycleRecordOnlySegmentIndexes(ctx, signal, pending)
				pending, pendingFiles = pending[:0], 0
			}
		}
	}
	if ctx.Err() == nil {
		gc.recycleRecordOnlySegmentIndexes(ctx, signal, pending)
	}
}

// recycleUnusedSegIndexesForSegment recycles the manifest-resident indexes of
// one segment and returns the record-only ones for batch removal.
func (gc *GarbageCollector) recycleUnusedSegIndexesForSegment(ctx context.Context, io *packed.ManifestIOContext, segmentID int64,
	candidates []*model.SegmentIndexSummary, signal <-chan gcCmd,
) []segmentIndexGCItem {
	segment := gc.Meta.GetSegment(ctx, segmentID)
	indexMeta := gc.Option.IndexMeta
	usesSummaries := indexMeta.UsesSegmentSummaries()
	summaries := make([]*model.SegmentIndexSummary, 0, len(candidates))
	for _, candidate := range candidates {
		if ctx.Err() != nil {
			return nil
		}
		if candidate == nil || gc.IsPaused(candidate.CollectionID) {
			continue
		}
		gc.ackSignal(signal)
		// Live summary-only builds can skip the linear search of the segment's
		// summaries. Tasks still refresh before checking the index definition.
		if usesSummaries && segment != nil && !indexMeta.HasBuildInfo(candidate.BuildID) &&
			indexMeta.IsIndexExist(candidate.CollectionID, candidate.IndexID) {
			continue
		}
		// GetAllSegIndexes returns a point-in-time snapshot. Refresh by buildID
		// before making deletion decisions so GC does not act on stale task state
		// or stale index file keys.
		segIdx, ok := gc.getLatestSegmentIndexSummaryForGC(candidate)
		if !ok {
			continue
		}
		if segment != nil && indexMeta.IsIndexExist(segIdx.CollectionID, segIdx.IndexID) {
			continue
		}
		// Non-terminal tasks may still be writing index files or updating meta.
		// Keep the SegmentIndex until the task reaches a terminal state.
		if segIdx.IndexState == commonpb.IndexState_Unissued ||
			segIdx.IndexState == commonpb.IndexState_InProgress ||
			segIdx.IndexState == commonpb.IndexState_Retry {
			mlog.Info(ctx, "skip GC segment index since index task is not terminal",
				mlog.Int64("collectionID", segIdx.CollectionID),
				mlog.Int64("partitionID", segIdx.PartitionID),
				mlog.Int64("segmentID", segIdx.SegmentID),
				mlog.Int64("indexID", segIdx.IndexID),
				mlog.Int64("buildID", segIdx.BuildID),
				mlog.String("state", segIdx.IndexState.String()))
			continue
		}
		if snapshotMeta := gc.Option.SnapshotMeta; snapshotMeta != nil &&
			snapshotMeta.IsBuildIDGCBlocked(segIdx.CollectionID, segIdx.BuildID) {
			mlog.Info(ctx, "skip GC segment index since buildID is protected by snapshot",
				mlog.Int64("collectionID", segIdx.CollectionID),
				mlog.Int64("buildID", segIdx.BuildID))
			continue
		}
		summaries = append(summaries, segIdx)
	}
	if len(summaries) == 0 {
		return nil
	}

	// Task refresh can observe a completion published after the initial segment
	// snapshot. Read placement after admitting terminal tasks, or an old marker
	// or revision could send a manifest-resident result through record-only GC.
	segment = gc.Meta.GetSegment(ctx, segmentID)

	// Only a healthy, marked StorageV3 segment can contain entries to retract.
	// A false marker proves the published section is empty and preserves the
	// legacy path with zero manifest I/O. Dropped/missing segments publish no
	// further revision and are likewise handled record-by-record below.
	manifestEntries := make(map[manifestIndexIdentity]packed.ManifestIndexInfo)
	if segment != nil && meta.IsSegmentHealthy(segment) && segment.GetStorageVersion() == storage.StorageV3 &&
		segment.GetManifestPath() != "" && segment.GetManifestHasIndex() {
		indexes, err := gc.Meta.ReadManifestIndexesWithIO(ctx, io, segment.GetManifestPath(), meta.CreateStorageConfig())
		if err != nil {
			mlog.Warn(ctx, "failed to read segment manifest index metadata, wait to retry",
				mlog.Int64("segmentID", segmentID), mlog.Err(err))
			return nil
		}
		for _, idx := range indexes {
			key := manifestIndexIdentity{indexID: idx.IndexID, buildID: idx.BuildID}
			if _, exists := manifestEntries[key]; !exists {
				manifestEntries[key] = idx
			}
		}
	}

	manifestItems := make([]segmentIndexGCItem, 0, len(summaries))
	legacyItems := make([]segmentIndexGCItem, 0, len(summaries))
	for _, summary := range summaries {
		item := segmentIndexGCItem{summary: summary, files: make(map[string]struct{})}
		record, hasRecord := gc.Option.IndexMeta.GetIndexJob(summary.BuildID)
		if hasRecord {
			item.files = gc.getRetainedIndexFilesOfIndex(record)
			item.nodeID = record.NodeID
			item.segIdx = record
		}
		key := manifestIndexIdentity{indexID: item.summary.IndexID, buildID: item.summary.BuildID}
		entry, matched := manifestEntries[key]
		if !matched {
			if !hasRecord && summary.HasArtifact {
				continue
			}
			item.observed = segment
			legacyItems = append(legacyItems, item)
			continue
		}
		info, ok := meta.ManifestIndexFilePathInfoForSegment(gc.Option.Cli.RootPath(), segment.SegmentInfo, entry)
		if !ok {
			mlog.Warn(ctx, "invalid segment manifest index metadata, wait to retry",
				mlog.Int64("segmentID", item.summary.SegmentID),
				mlog.Int64("indexID", item.summary.IndexID),
				mlog.Int64("buildID", item.summary.BuildID))
			continue
		}
		for _, file := range info.GetIndexFilePaths() {
			item.files[file] = struct{}{}
		}
		manifestItems = append(manifestItems, item)
	}

	if len(manifestItems) > 0 {
		// Preserve master's record-before-manifest order for mixed ownership.
		// Publishing our own retraction first would invalidate the observed
		// revision and unnecessarily defer the record-only siblings a cycle.
		gc.recycleRecordOnlySegmentIndexes(ctx, signal, legacyItems)
		gc.recycleManifestSegmentIndexes(ctx, manifestItems)
		return nil
	}
	return legacyItems
}

// recycleRecordOnlySegmentIndexes removes the files of record-only segment
// indexes in one batch, then the records whose files are all gone. The items
// were admitted before earlier pause acknowledgements, so they are filtered
// again here.
func (gc *GarbageCollector) recycleRecordOnlySegmentIndexes(ctx context.Context, signal <-chan gcCmd, items []segmentIndexGCItem) {
	gc.ackSignal(signal)
	if len(items) == 0 || ctx.Err() != nil {
		return
	}
	if gc.Option.IndexMeta.UsesSegmentSummaries() {
		for _, item := range items {
			gc.ackSignal(signal)
			if ctx.Err() != nil {
				return
			}
			if !gc.IsPaused(item.summary.CollectionID) {
				gc.recycleRecordOnlySegmentIndex(ctx, item.observed, item)
			}
		}
		return
	}
	ids := make([]int64, 0, len(items))
	for _, item := range items {
		ids = append(ids, item.summary.SegmentID)
	}
	unlock, err := gc.lockGCManifests(ctx, ids)
	if err != nil {
		return
	}
	defer unlock()
	active := make([]segmentIndexGCItem, 0, len(items))
	filePaths := make([]string, 0, len(items))
	for _, item := range items {
		if item.segIdx == nil || gc.IsPaused(item.segIdx.CollectionID) ||
			(gc.Option.SnapshotMeta != nil && gc.Option.SnapshotMeta.IsBuildIDGCBlocked(item.segIdx.CollectionID, item.segIdx.BuildID)) {
			continue
		}
		// A concurrent backfill may have published the files selected for removal.
		current := gc.Meta.GetSegment(ctx, item.segIdx.SegmentID)
		if current != nil && (meta.IsSegmentHealthy(current) || current.GetState() == commonpb.SegmentState_Dropped) &&
			(item.observed == nil || current.GetManifestPath() != item.observed.GetManifestPath() ||
				current.GetManifestHasIndex() != item.observed.GetManifestHasIndex()) {
			mlog.RatedInfo(ctx, rate.Limit(10), "segment manifest changed during index GC; retry selection",
				mlog.FieldSegmentID(item.segIdx.SegmentID), mlog.FieldBuildID(item.segIdx.BuildID))
			continue
		}
		active = append(active, item)
		for file := range item.files {
			filePaths = append(filePaths, file)
		}
	}
	if len(active) == 0 {
		return
	}

	var outcomes map[string]removeOutcome
	var batchErr error
	if len(filePaths) > 0 {
		outcomes, batchErr = collectBatchRemoveOutcomes(filePaths, gc.removeObjectFilesWithResult(ctx, filePaths))
	}
	ready := make([]*model.SegmentIndex, 0, len(active))
	for _, item := range active {
		if err := batchRemoveError(lo.Keys(item.files), outcomes, batchErr); err != nil {
			segmentIndexGCLog(item).RatedWarn(ctx, rate.Limit(1), "fail to remove index files for index", mlog.Err(err))
			continue
		}
		ready = append(ready, item.segIdx)
	}
	if ctx.Err() != nil {
		return
	}
	gc.removeSegmentIndexesInBatches(ctx, ready)
}

func (gc *GarbageCollector) recycleRecordOnlySegmentIndex(ctx context.Context, observed *meta.SegmentInfo, item segmentIndexGCItem) {
	// Keep record-only cleanup ordered with publication. Selection may have
	// read an index-free revision just before backfill installed this build.
	// Recheck that observation under the manifest lock before deleting bytes
	// or the record that drives manifest retraction on the next GC cycle.
	locks := gc.Meta.GetSegmentManifestLocks()
	locks.Lock(item.summary.SegmentID)
	defer locks.Unlock(item.summary.SegmentID)
	current := gc.Meta.GetSegment(ctx, item.summary.SegmentID)
	if current != nil && (meta.IsSegmentHealthy(current) || current.GetState() == commonpb.SegmentState_Dropped) &&
		(observed == nil || current.GetManifestPath() != observed.GetManifestPath() ||
			current.GetManifestHasIndex() != observed.GetManifestHasIndex()) {
		mlog.RatedInfo(ctx, rate.Limit(10), "segment manifest changed during index GC; retry selection",
			mlog.FieldSegmentID(item.summary.SegmentID), mlog.FieldBuildID(item.summary.BuildID))
		return
	}
	release, ok := gc.guardIndexGC(item.summary.CollectionID)
	if !ok {
		return
	}
	defer release()
	if gc.Option.SnapshotMeta != nil && gc.Option.SnapshotMeta.IsBuildIDGCBlocked(item.summary.CollectionID, item.summary.BuildID) {
		return
	}
	log := segmentIndexGCLog(item)
	log.Info(ctx, "GC Segment Index file start...")
	if err := gc.RemoveObjectFiles(ctx, item.files); err != nil {
		log.Warn(ctx, "fail to remove index files for index", mlog.Err(err))
		return
	}
	if err := gc.removeIndexRecordLocked(ctx, item.summary); err != nil {
		log.Warn(ctx, "delete index meta from etcd failed, wait to retry", mlog.Err(err))
		return
	}
	log.Info(ctx, "index meta recycle success")
}

func (gc *GarbageCollector) recycleManifestSegmentIndexes(ctx context.Context, items []segmentIndexGCItem) {
	// All items belong to one segment. Candidate selection and the record-only
	// batch may have acknowledged a pause since these items were admitted.
	// Recheck before starting deletion; do not acknowledge again until the
	// manifest files and metadata have finished retiring.
	if len(items) == 0 || ctx.Err() != nil || gc.IsPaused(items[0].summary.CollectionID) {
		return
	}
	var manifestUpdates []*meta.SegmentInfo
	defer func() { gc.Meta.NotifyQueryViewSegmentUpdates(ctx, manifestUpdates) }()
	locks := gc.Meta.GetSegmentManifestLocks()
	locks.Lock(items[0].summary.SegmentID)
	defer locks.Unlock(items[0].summary.SegmentID)
	release, ok := gc.guardIndexGC(items[0].summary.CollectionID)
	if !ok {
		return
	}
	defer release()
	// Serialize file retirement with migration copies and publication.
	// One segment pointer PUT shares the atomic transaction with every
	// defensive SegmentIndex DELETE. Keep each chunk within the configured
	// etcd bound; stores with a larger native limit are conservatively split.
	maxBatch := paramtable.Get().MetaStoreCfg.MaxEtcdTxnNum.GetAsInt() - 1
	if maxBatch < 1 {
		mlog.Error(ctx, "cannot atomically retract manifest indexes with the configured transaction limit",
			mlog.Int("maxEtcdTxnNum", paramtable.Get().MetaStoreCfg.MaxEtcdTxnNum.GetAsInt()))
		return
	}
	for start := 0; start < len(items); start += maxBatch {
		end := min(start+maxBatch, len(items))
		ready := make([]segmentIndexGCItem, 0, end-start)
		for _, item := range items[start:end] {
			if gc.Option.SnapshotMeta != nil && gc.Option.SnapshotMeta.IsBuildIDGCBlocked(item.summary.CollectionID, item.summary.BuildID) {
				continue
			}
			log := segmentIndexGCLog(item)
			log.Info(ctx, "GC Segment Index file start...")
			if err := gc.RemoveObjectFiles(ctx, item.files); err != nil {
				log.Warn(ctx, "fail to remove index files for index", mlog.Err(err))
				continue
			}
			ready = append(ready, item)
		}
		if len(ready) == 0 {
			continue
		}

		retracted, updates, err := gc.commitManifestIndexRetractionsLocked(ctx, ready)
		manifestUpdates = append(manifestUpdates, updates...)
		if err != nil {
			mlog.Warn(ctx, "failed to retract segment indexes from manifest, wait to retry",
				mlog.Int64("segmentID", ready[0].summary.SegmentID),
				mlog.Int("indexCount", len(ready)), mlog.Err(err))
			continue
		}
		if retracted {
			for _, item := range ready {
				segmentIndexGCLog(item).Info(ctx, "index meta recycle success")
			}
			continue
		}
		// The segment retired between resolution and commit. It will publish no
		// further manifest revision; remove any surviving records via the legacy
		// idempotent path so they do not strand the already-deleted files.
		for _, item := range ready {
			if err := gc.removeIndexRecordLocked(ctx, item.summary); err != nil {
				segmentIndexGCLog(item).Warn(ctx, "delete index meta from etcd failed, wait to retry", mlog.Err(err))
			}
		}
	}
}

func segmentIndexGCLog(item segmentIndexGCItem) *mlog.Logger {
	return mlog.With(mlog.Int64("collectionID", item.summary.CollectionID),
		mlog.Int64("partitionID", item.summary.PartitionID),
		mlog.Int64("segmentID", item.summary.SegmentID),
		mlog.Int64("indexID", item.summary.IndexID),
		mlog.Int64("buildID", item.summary.BuildID),
		mlog.Int64("nodeID", item.nodeID),
		mlog.Int("indexFiles", len(item.files)))
}

// commitManifestIndexRetractions publishes a manifest revision without these
// indexes and removes their SegmentIndex records in one catalog transaction. It
// reports whether the records were actually removed; false means the segment
// was retired in the meantime, so the caller still has records to remove on
// its own.
//
// ExpectedBuildID makes the drop reject a manifest that a rebuild has
// meanwhile republished under the same index ID; the commit is resolved
// against the revision it is opened at, not the one the file list was resolved
// from. The SegmentIndex removal rides in the same catalog transaction as the
// resulting pointer, so the manifest and etcd can never disagree about whether
// this index still exists. The etcd side needs no expectation of its own: the
// records are keyed by buildID, and rebuilds allocate new ones.
func (gc *GarbageCollector) commitManifestIndexRetractions(ctx context.Context, items []segmentIndexGCItem) (bool, error) {
	if len(items) == 0 {
		return true, nil
	}
	var manifestUpdates []*meta.SegmentInfo
	defer func() { gc.Meta.NotifyQueryViewSegmentUpdates(ctx, manifestUpdates) }()
	locks := gc.Meta.GetSegmentManifestLocks()
	locks.Lock(items[0].summary.SegmentID)
	defer locks.Unlock(items[0].summary.SegmentID)
	retracted, manifestUpdates, err := gc.commitManifestIndexRetractionsLocked(ctx, items)
	return retracted, err
}

// Caller holds the segment manifest lock through deletion and publication.
// Returned updates must be notified after that lock is released.
func (gc *GarbageCollector) commitManifestIndexRetractionsLocked(ctx context.Context, items []segmentIndexGCItem) (bool, []*meta.SegmentInfo, error) {
	drops := make([]packed.DropIndexEntry, 0, len(items))
	mutations := make([]meta.SegmentIndexMutation, 0, len(items))
	for _, item := range items {
		drops = append(drops, packed.DropIndexEntry{IndexID: item.summary.IndexID, ExpectedBuildID: item.summary.BuildID})
		mutations = append(mutations, meta.SegmentIndexMutation{Type: meta.SegmentIndexRemove, BuildID: item.summary.BuildID})
	}
	manifestUpdates, err := gc.Meta.CommitSegmentManifestLocked(ctx, meta.SegmentManifestCommit{
		SegmentID:     items[0].summary.SegmentID,
		StorageConfig: meta.CreateStorageConfig(),
		Mutation: meta.ManifestMutation{
			Type: meta.ManifestMutationCommitUpdates,
			Updates: &packed.ManifestUpdates{
				DropIndexes: drops,
			},
		},
		CatalogMutation: meta.SegmentCatalogMutation{
			SegmentIndexes: mutations,
		},
	}, 0)
	if err != nil {
		// Retired between resolution and this commit: the whole manifest goes
		// away with the segment, so there is nothing left to retract.
		if errors.Is(err, merr.ErrSegmentNotFound) {
			return false, nil, nil
		}
		return false, nil, merr.Wrap(err, "failed to publish segment manifest without the recycled index")
	}
	return true, manifestUpdates, nil
}

// getLatestSegmentIndexSummaryForGC refreshes task state and inventory by buildID. The bool return
// value is false when the candidate is nil or the buildID no longer exists.
func (gc *GarbageCollector) getLatestSegmentIndexSummaryForGC(candidate *model.SegmentIndexSummary) (*model.SegmentIndexSummary, bool) {
	if candidate == nil {
		return nil, false
	}
	if gc.Option.IndexMeta == nil || gc.Option.IndexMeta.SegmentBuildInfo == nil {
		return nil, false
	}
	return gc.Option.IndexMeta.GetSegmentIndexSummary(candidate.SegmentID, candidate.BuildID)
}

type v0CopyTarget struct {
	partitionID int64
	segmentID   int64
}

// Read all durable Copy claims under its meta read lock, after the candidate
// listing. Removing an active claim hands ownership to an installed row or
// summary, which the caller must check after this scan.
func (gc *GarbageCollector) excludeV0CopyOwners(ctx context.Context, rootPrefix string, candidates map[string]int64) (map[v0CopyTarget]struct{}, bool) {
	if gc.Option.CopyMeta == nil {
		return nil, true
	}
	var legacyTargets map[v0CopyTarget]struct{}
	known := true
	gc.Option.CopyMeta.GetTaskBy(ctx, func(task copysegment.CopySegmentTask) bool {
		if !known || ctx.Err() != nil {
			return false
		}
		state := task.GetState()
		inProgress := state == datapb.CopySegmentTaskState_CopySegmentTaskInProgress
		cleanupRequired := task.GetCleanupRequired()
		if prefixes := task.GetCleanupPrefixes(); len(prefixes) > 0 {
			if state == datapb.CopySegmentTaskState_CopySegmentTaskPending || inProgress || cleanupRequired {
				for _, ownedPrefix := range prefixes {
					relative, underRoot := strings.CutPrefix(ownedPrefix, rootPrefix)
					if build, _, hasSlash := strings.Cut(relative, "/"); underRoot && hasSlash {
						delete(candidates, rootPrefix+build+"/")
					}
				}
			}
			return false
		}
		if !inProgress && !cleanupRequired {
			return false
		}
		mappings := task.GetIdMappings()
		if len(mappings) == 0 {
			known = false
			return false
		}
		if legacyTargets == nil {
			legacyTargets = make(map[v0CopyTarget]struct{})
		}
		for _, mapping := range mappings {
			if mapping.GetPartitionId() <= 0 || mapping.GetTargetSegmentId() <= 0 {
				known = false
				break
			}
			legacyTargets[v0CopyTarget{mapping.GetPartitionId(), mapping.GetTargetSegmentId()}] = struct{}{}
		}
		return false
	})
	return legacyTargets, known && ctx.Err() == nil
}

// Use a complete listing to identify abandoned versions while honoring legacy
// Copy claims. Workers can add objects later, so only return classified keys.
func (gc *GarbageCollector) reclaimableV0Files(ctx context.Context, buildPrefix string, targets map[v0CopyTarget]struct{}, publishedVersion *int64) ([]string, error) {
	var files []string
	protected := false
	err := gc.Option.Cli.WalkWithPrefix(ctx, buildPrefix, true, func(object *storage.ChunkObjectInfo) bool {
		// Drain the listing even after finding a protected object so streaming
		// object store clients can release their listing resources.
		if protected {
			return true
		}
		rel, underBuild := strings.CutPrefix(object.FilePath, buildPrefix)
		parts := strings.SplitN(rel, "/", 4) // version/partition/segment/file
		if !underBuild || len(parts) != 4 || parts[3] == "" {
			protected = true
			return true
		}
		version, versionErr := strconv.ParseInt(parts[0], 10, 64)
		partitionID, partitionErr := strconv.ParseInt(parts[1], 10, 64)
		segmentID, segmentErr := strconv.ParseInt(parts[2], 10, 64)
		_, owned := targets[v0CopyTarget{partitionID, segmentID}]
		if owned || versionErr != nil || partitionErr != nil || segmentErr != nil || version < 0 || partitionID <= 0 || segmentID <= 0 ||
			strconv.FormatInt(version, 10) != parts[0] || strconv.FormatInt(partitionID, 10) != parts[1] ||
			strconv.FormatInt(segmentID, 10) != parts[2] {
			protected = true
			return true
		}
		if publishedVersion == nil || version < *publishedVersion {
			files = append(files, object.FilePath)
		}
		return true
	})
	if protected || err != nil {
		return nil, err
	}
	return files, err
}

// recycleUnusedIndexFilesV0 deletes orphan files under the legacy v0 index_files prefix.
// v0 paths are rooted by buildID, so the first-level directory can be parsed and
// checked against index meta directly.
func (gc *GarbageCollector) RecycleUnusedIndexFilesV0(ctx context.Context) {
	start := time.Now()
	log := mlog.With(mlog.String("gcName", "recycleUnusedIndexFilesV0"), mlog.Time("startAt", start))
	log.Info(ctx, "start recycleUnusedIndexFilesV0...")

	prefix := path.Join(gc.Option.Cli.RootPath(), common.SegmentIndexV0Path) + "/"

	// Resolve snapshotMeta once. Both IsBuildIDGCBlocked paths below are O(1) so
	// no caching of intermediate state is needed.
	snapshotMeta := gc.Option.SnapshotMeta

	candidates := make(map[string]int64)
	keyCount := 0
	err := gc.Option.Cli.WalkWithPrefix(ctx, prefix, false, func(indexPathInfo *storage.ChunkObjectInfo) bool {
		if ctx.Err() != nil {
			return false
		}
		key := indexPathInfo.FilePath
		keyCount++
		logger := mlog.With(mlog.String("prefix", prefix), mlog.String("key", key))

		// This recycler only walks index_files/ (v0). Its first path level is buildID;
		// v1 collectionID directories live under index_v1/ and are handled below.
		relative, underRoot := strings.CutPrefix(key, prefix)
		if !underRoot {
			return true
		}
		buildID, err := strconv.ParseInt(strings.TrimSuffix(relative, "/"), 10, 64)
		if err != nil {
			logger.Warn(ctx, "garbageCollector recycleUnusedIndexFilesV0 parseIndexFileKey", mlog.Err(err))
			return true
		}
		// Local listings omit the trailing slash. Keep the scan and delete within this build.
		buildPrefix := strings.TrimSuffix(key, "/") + "/"
		logger = logger.With(mlog.Int64("buildID", buildID))
		logger.Info(ctx, "garbageCollector will recycle index files")
		canRecycle, segIdx := gc.Option.IndexMeta.CheckCleanSegmentIndex(buildID)
		if !canRecycle {
			// Even if the index is marked as deleted, the index file will not be recycled, wait for the next gc,
			// and delete all index files about the buildID at one time.
			logger.Info(ctx, "garbageCollector can not recycle index files")
			return true
		}
		if segIdx == nil {
			candidates[buildPrefix] = buildID
			return true
		}

		// Skip buildIDs protected by snapshot references. IsBuildIDGCBlocked is O(1)
		// and embeds the "RefIndex not loaded → fail-closed" check.
		if snapshotMeta != nil {
			if snapshotMeta.IsBuildIDGCBlocked(segIdx.CollectionID, segIdx.BuildID) {
				logger.Info(ctx, "skip GC index files since buildID is protected by snapshot",
					mlog.Int64("collectionID", segIdx.CollectionID),
					mlog.Int64("buildID", segIdx.BuildID))
				return true
			}
		}

		filesMap := gc.getRetainedIndexFilesOfIndex(segIdx)

		logger.Info(ctx, "recycle index files", mlog.Int("meta files num", len(filesMap)))
		deletedFilesNum := atomic.NewInt32(0)
		fileNum := 0

		futures := make([]*conc.Future[struct{}], 0)
		err = gc.Option.Cli.WalkWithPrefix(ctx, buildPrefix, true, func(indexFile *storage.ChunkObjectInfo) bool {
			fileNum++
			file := indexFile.FilePath
			if _, ok := filesMap[file]; !ok {
				future := gc.Option.RemoveObjectPool.Submit(func() (struct{}, error) {
					logger := logger.With(mlog.String("file", file))
					logger.Info(ctx, "garbageCollector recycleUnusedIndexFilesV0 remove file...")

					if err := gc.Option.Cli.Remove(ctx, file); err != nil {
						logger.Warn(ctx, "garbageCollector recycleUnusedIndexFilesV0 remove file failed", mlog.Err(err))
						return struct{}{}, err
					}
					deletedFilesNum.Inc()
					logger.Info(ctx, "garbageCollector recycleUnusedIndexFilesV0 remove file success")
					return struct{}{}, nil
				})
				futures = append(futures, future)
			}
			return true
		})
		// Wait for all remove tasks done.
		if err := conc.BlockOnAll(futures...); err != nil {
			// error is logged, and can be ignored here.
			logger.Warn(ctx, "some task failure in remove object pool", mlog.Err(err))
		}

		logger = logger.With(mlog.Int("deleteIndexFilesNum", int(deletedFilesNum.Load())), mlog.Int("walkFileNum", fileNum))
		if err != nil {
			logger.Warn(ctx, "index files recycle failed when walk with prefix", mlog.Err(err))
			return true
		}
		logger.Info(ctx, "index files recycle done")
		return true
	})
	// Ownership can be established for directories already yielded by a
	// partial top-level listing. Cancellation discards them.
	gc.recycleV0Orphans(ctx, prefix, candidates)
	log = log.With(mlog.Duration("timeCost", time.Since(start)), mlog.Int("keyCount", keyCount), mlog.Err(err))
	if err != nil {
		log.Warn(ctx, "garbageCollector recycleUnusedIndexFilesV0 failed", mlog.Err(err))
		return
	}
	log.Info(ctx, "recycleUnusedIndexFilesV0 done")
}

// Once the workset is frozen, read owners in handoff order: Copy claims,
// installed catalog rows, then published summaries. New builds reserve fresh
// IDs before writing. A retired row's summary is visible before the row can
// miss, and a released Copy claim has already installed its destination.
func (gc *GarbageCollector) recycleV0Orphans(ctx context.Context, rootPrefix string, candidates map[string]int64) {
	if len(candidates) == 0 || ctx.Err() != nil {
		return
	}
	targets, known := gc.excludeV0CopyOwners(ctx, rootPrefix, candidates)
	if !known {
		return
	}
	builds := make(map[int64]struct{}, len(candidates))
	for prefix, buildID := range candidates {
		if gc.Option.IndexMeta.HasBuildInfo(buildID) {
			delete(candidates, prefix)
			continue
		}
		builds[buildID] = struct{}{}
	}
	publishedVersions := gc.v0SummaryVersions(ctx, builds)
	for prefix, buildID := range candidates {
		if ctx.Err() != nil {
			return
		}
		version, published := publishedVersions[buildID]
		var keepVersion *int64
		if published {
			if version <= 0 {
				continue
			}
			keepVersion = &version
		}
		// A summary protects its published version. Legacy Copy can still
		// add objects to this directory, so submit only the classified keys.
		var files []string
		if len(targets) != 0 || published {
			var err error
			files, err = gc.reclaimableV0Files(ctx, prefix, targets, keepVersion)
			if err != nil {
				mlog.Warn(ctx, "failed to list reclaimable V0 index files", mlog.String("prefix", prefix), mlog.Err(err))
			}
			if len(files) == 0 {
				continue
			}
		}
		gc.removeV0Orphan(ctx, prefix, buildID, files)
	}
}

func (gc *GarbageCollector) removeV0Orphan(ctx context.Context, prefix string, buildID int64, files []string) {
	if gc.Option.IndexMeta.HasBuildInfo(buildID) {
		return
	}
	// A row may have been retired after a snapshot captured its files.
	// Without collection context, pending snapshots and unloaded ref indexes
	// anywhere block deletion.
	release, ok := gc.guardIndexGC(-1)
	if !ok {
		return
	}
	defer release()
	if snapshotMeta := gc.Option.SnapshotMeta; snapshotMeta != nil && snapshotMeta.IsBuildIDGCBlocked(-1, buildID) {
		return
	}
	if ctx.Err() != nil {
		return
	}

	var err error
	if files == nil {
		err = gc.Option.Cli.RemoveWithPrefix(ctx, prefix)
	} else {
		err = gc.Option.Cli.MultiRemove(ctx, files)
	}
	if err != nil {
		mlog.Warn(ctx, "failed to remove orphan V0 index files", mlog.String("prefix", prefix), mlog.Err(err))
	}
}

// getAllIndexFilesOfIndex returns all expected index files using the path version
// recorded on the SegmentIndex: v0 builds index_files paths, v1 builds index_v1 paths.
func (gc *GarbageCollector) GetAllIndexFilesOfIndex(segmentIndex *model.SegmentIndex) map[string]struct{} {
	builder := metautil.NewIndexPathBuilder(gc.Option.Cli.RootPath(),
		segmentIndex.IndexStorePathVersion, segmentIndex.CollectionID,
		segmentIndex.PartitionID, segmentIndex.SegmentID,
		segmentIndex.BuildID, segmentIndex.IndexVersion)
	if metautil.IsSegmentRooted(segmentIndex.IndexStorePathVersion) {
		if segment := gc.Meta.GetSegment(context.TODO(), segmentIndex.SegmentID); segment != nil {
			builder.WithManifestPath(segment.GetManifestPath())
		}
	}

	filesMap := make(map[string]struct{})
	for _, fileID := range segmentIndex.IndexFileKeys {
		filesMap[builder.BuildFilePath(fileID)] = struct{}{}
	}

	return filesMap
}

// getRetainedIndexFilesOfIndex protects both sides of migration, including
// copies not yet published and source paths held by existing readers. Retain
// these bounded aliases until the build itself is retired; snapshot guards
// still run before retirement. Keeping them independent of placement also
// makes the orphan scanner's cached decision safe during long copies/retries.
func (gc *GarbageCollector) getRetainedIndexFilesOfIndex(segmentIndex *model.SegmentIndex) map[string]struct{} {
	filesMap := gc.GetAllIndexFilesOfIndex(segmentIndex)
	if segment := gc.Meta.GetSegment(context.TODO(), segmentIndex.SegmentID); segment != nil && segment.GetStorageVersion() == storage.StorageV3 {
		for _, version := range []indexpb.IndexStorePathVersion{
			indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_BUILD_ROOTED,
			indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_COLLECTION_ROOTED,
			indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED,
		} {
			retained := model.CloneSegmentIndex(segmentIndex)
			retained.IndexStorePathVersion = version
			for _, file := range meta.MigrationIndexPaths(gc.Option.Cli.RootPath(), segment.GetManifestPath(), retained) {
				filesMap[file] = struct{}{}
			}
		}
	}
	return filesMap
}

// newIndexFileReclaimChecker shares build and snapshot protection between the
// index_v1 scan and the _index objects encountered by the insert_log scan.
// Each traversal retains at most one build's recorded files.
//
// A file is reclaimed when meta no longer accounts for it: its buildID has no
// SegmentIndex record (task aborted and recycled, DataCoord crashed before
// FinishTask, worker restarted after uploading, ...), or the record is
// Finished and does not list the file (an earlier attempt's index version).
// Files of records that are not Finished are left alone: the task may still be
// running, or the record is terminal and waiting for recycleUnusedSegIndexes,
// which removes it and lets the next scan reclaim the files. Files younger
// than missingTolerance are skipped so an upload still in flight (the cgo
// upload does not observe cancellation) is never raced.
//
// Files of a segment whose row still exists but is no longer healthy are left
// alone: dropped-segment GC owns them while the row lives, as does the cleanup
// plan of a rejected copy task. The orphan scan takes over once the row is gone.
//
// A build without a record whose segment is still Importing is kept too: a
// snapshot restore pre-registers its target segments as Importing, copies
// index files under freshly allocated build IDs, and only writes the
// SegmentIndex once the copy has finished, so a restore that runs longer than
// missingTolerance would otherwise lose the files it copied first.
func (gc *GarbageCollector) newIndexFileReclaimChecker(ctx context.Context) func(string, int64, int64, int64) bool {
	snapshotMeta := gc.Option.SnapshotMeta
	// The decision for the build currently being walked is cached: a build's
	// keys share its prefix and are listed together, so one entry avoids
	// rebuilding the recorded file set per file while keeping memory bounded
	// by a single build rather than every live index file. If a listing ever
	// interleaves builds, the decision is simply recomputed.
	type buildDecision struct {
		buildID    int64
		reclaimAll bool                // no record: everything under the build is garbage
		recorded   map[string]struct{} // Finished record: only unlisted files are garbage
	}
	var current *buildDecision
	var manifest indexManifestCache

	decide := func(collectionID, segmentID, buildID int64) *buildDecision {
		if current != nil && current.buildID == buildID {
			return current
		}
		d := &buildDecision{buildID: buildID}
		current = d
		if snapshotMeta != nil && snapshotMeta.IsBuildIDGCBlocked(collectionID, buildID) {
			// Keep everything; nil decision fields mean "reclaim nothing".
			return d
		}
		// Read import protection before looking up the build. Finalization
		// clears it only after installing every record: a missing-record read
		// before finalization must not be combined with a segment read after it.
		segment := gc.Meta.GetSegment(ctx, segmentID)
		if segment != nil && (segment.GetState() == commonpb.SegmentState_Importing || segment.GetIsImporting()) {
			return d
		}
		canRecycle, segIdx := gc.Option.IndexMeta.CheckCleanSegmentIndex(buildID)
		if !canRecycle {
			return d
		}
		if segIdx == nil && gc.Option.IndexMeta.UsesSegmentSummaries() {
			// Completion publishes the segment before removing its active task.
			// Refresh after that miss; the earlier snapshot can predate publication.
			segment = gc.Meta.GetSegment(ctx, segmentID)
			if segment != nil && (segment.GetState() == commonpb.SegmentState_Importing || segment.GetIsImporting()) {
				return d
			}
			d.recorded, d.reclaimAll = gc.referencedSummaryBuild(ctx, &manifest, segment, buildID)
			return d
		}
		if segIdx == nil {
			switch {
			case segment == nil:
				d.reclaimAll = true
			case !meta.IsSegmentHealthy(segment):
				// Dropped-segment GC and rejected-copy cleanup own these files
				// for as long as the segment row exists.
			default:
				d.reclaimAll = true
			}
			return d
		}
		d.recorded = gc.getRetainedIndexFilesOfIndex(segIdx)
		return d
	}

	return func(file string, collectionID, segmentID, buildID int64) bool {
		d := decide(collectionID, segmentID, buildID)
		_, listed := d.recorded[file]
		reclaim := d.reclaimAll || d.recorded != nil && !listed
		// Protection can change after the task lookup or the cached decision.
		return reclaim && (snapshotMeta == nil || !snapshotMeta.IsBuildIDGCBlocked(collectionID, buildID))
	}
}

func (gc *GarbageCollector) recycleUnusedIndexFilesV1(ctx context.Context) {
	start := time.Now()
	log := mlog.With(mlog.String("gcName", "recycleUnusedIndexFiles"), mlog.Time("startAt", start))
	log.Info(ctx, "start recycleUnusedIndexFiles...")

	rootPath := gc.Option.Cli.RootPath()
	prefix := path.Join(rootPath, common.SegmentIndexV1Path) + "/"
	canReclaim := gc.newIndexFileReclaimChecker(ctx)

	var (
		total, skipped, valid int
		removed               = atomic.NewInt32(0)
		futures               = make([]*conc.Future[struct{}], 0)
	)
	err := gc.Option.Cli.WalkWithPrefix(ctx, prefix, true, func(obj *storage.ChunkObjectInfo) bool {
		total++
		file := obj.FilePath
		if time.Since(obj.ModifyTime) <= gc.Option.MissingTolerance {
			skipped++
			return true
		}

		collectionID, segmentID, buildID, err := parseIndexV1FilePath(rootPath, file)
		if err != nil {
			skipped++
			log.Warn(ctx, "recycleUnusedIndexFiles skip unparsable index file", mlog.String("file", file), mlog.Err(err))
			return true
		}
		if !canReclaim(file, collectionID, segmentID, buildID) {
			valid++
			return true
		}
		futures = append(futures, gc.Option.RemoveObjectPool.Submit(func() (struct{}, error) {
			release, ok := gc.guardIndexGC(collectionID)
			if !ok {
				return struct{}{}, nil
			}
			defer release()
			if gc.Option.SnapshotMeta != nil && gc.Option.SnapshotMeta.IsBuildIDGCBlocked(collectionID, buildID) {
				return struct{}{}, nil
			}
			if err := gc.Option.Cli.Remove(ctx, file); err != nil {
				log.Warn(ctx, "recycleUnusedIndexFiles remove file failed", mlog.String("file", file), mlog.Err(err))
				return struct{}{}, err
			}
			removed.Inc()
			log.Info(ctx, "recycleUnusedIndexFiles removed orphan index file",
				mlog.String("file", file), mlog.FieldCollectionID(collectionID), mlog.FieldBuildID(buildID))
			return struct{}{}, nil
		}))
		return true
	})
	if walkErr := conc.BlockOnAll(futures...); walkErr != nil {
		log.Warn(ctx, "some task failure in remove object pool", mlog.Err(walkErr))
	}
	log = log.With(mlog.Duration("timeCost", time.Since(start)), mlog.Int("total", total),
		mlog.Int("valid", valid), mlog.Int("skipped", skipped), mlog.Int32("removed", removed.Load()))
	if err != nil {
		log.Warn(ctx, "recycleUnusedIndexFiles walk failed, remaining files wait for the next scan", mlog.Err(err))
		return
	}
	log.Info(ctx, "recycleUnusedIndexFiles done")
}

// parseIndexV2FilePath recognizes only canonical segment index objects.
func parseIndexV2FilePath(rootPath, filePath string) (collectionID, segmentID, buildID int64, err error) {
	prefix := path.Join(rootPath, common.SegmentInsertLogPath) + "/"
	rel, ok := strings.CutPrefix(filePath, prefix)
	parts := strings.Split(rel, "/")
	if !ok || len(parts) < 7 || parts[3] != "_index" || parts[6] == "" {
		return 0, 0, 0, merr.WrapErrDataIntegrityMsg("invalid segment index object %s", filePath)
	}
	ids := make([]int64, 0, 5)
	for _, pos := range []int{0, 1, 2, 4, 5} {
		id, parseErr := strconv.ParseInt(parts[pos], 10, 64)
		if parseErr != nil || id < 0 {
			return 0, 0, 0, merr.WrapErrDataIntegrityMsg("invalid identifier in segment index object %s", filePath)
		}
		ids = append(ids, id)
	}
	return ids[0], ids[2], ids[3], nil
}

// parseIndexV1FilePath extracts the collection, segment and build IDs from an
// index_v1 object path: {root}/index_v1/{coll}/{part}/{seg}/{buildID}/{version}/{key}.
func parseIndexV1FilePath(rootPath, filePath string) (collectionID, segmentID, buildID int64, err error) {
	prefix := path.Join(rootPath, common.SegmentIndexV1Path) + "/"
	rel, ok := strings.CutPrefix(filePath, prefix)
	if !ok {
		return 0, 0, 0, merr.WrapErrParameterInvalidMsg("index file %s is not under %s", filePath, prefix)
	}
	parts := strings.Split(rel, "/")
	if len(parts) < 6 {
		return 0, 0, 0, merr.WrapErrParameterInvalidMsg("index file %s does not match {coll}/{part}/{seg}/{buildID}/{version}/{key}", filePath)
	}
	if collectionID, err = strconv.ParseInt(parts[0], 10, 64); err != nil {
		return 0, 0, 0, merr.WrapErrParameterInvalidMsg("index file %s has non-numeric collection id: %v", filePath, err)
	}
	if segmentID, err = strconv.ParseInt(parts[2], 10, 64); err != nil {
		return 0, 0, 0, merr.WrapErrParameterInvalidMsg("index file %s has non-numeric segment id: %v", filePath, err)
	}
	if buildID, err = strconv.ParseInt(parts[3], 10, 64); err != nil {
		return 0, 0, 0, merr.WrapErrParameterInvalidMsg("index file %s has non-numeric build id: %v", filePath, err)
	}
	return collectionID, segmentID, buildID, nil
}

// recycleUnusedAnalyzeFiles is used to delete those analyze stats files that no longer exist in the meta.
func (gc *GarbageCollector) RecycleUnusedAnalyzeFiles(ctx context.Context, signal <-chan gcCmd) {
	mlog.Info(ctx, "start recycleUnusedAnalyzeFiles")
	startTs := time.Now()
	prefix := path.Join(gc.Option.Cli.RootPath(), common.AnalyzeStatsPath) + "/"
	// list dir first
	keys := make([]string, 0)
	err := gc.Option.Cli.WalkWithPrefix(ctx, prefix, false, func(chunkInfo *storage.ChunkObjectInfo) bool {
		keys = append(keys, chunkInfo.FilePath)
		return true
	})
	if err != nil {
		mlog.Warn(ctx, "garbageCollector recycleUnusedAnalyzeFiles list keys from chunk manager failed", mlog.Err(err))
		return
	}
	mlog.Info(ctx, "recycleUnusedAnalyzeFiles, finish list object", mlog.Duration("time spent", time.Since(startTs)), mlog.Int("task ids", len(keys)))
	for _, key := range keys {
		if ctx.Err() != nil {
			// process canceled
			return
		}
		// collection gc pause not affect analyze file for now
		gc.ackSignal(signal)

		mlog.Debug(ctx, "analyze keys", mlog.String("key", key))
		taskID, err := meta.ParseBuildIDFromFilePath(key)
		if err != nil {
			mlog.Warn(ctx, "garbageCollector recycleUnusedAnalyzeFiles parseAnalyzeResult failed", mlog.String("key", key), mlog.Err(err))
			continue
		}
		mlog.Info(ctx, "garbageCollector will recycle analyze stats files", mlog.Int64("taskID", taskID))
		canRecycle, task := gc.Option.AnalyzeMeta.CheckCleanAnalyzeTask(taskID)
		if !canRecycle {
			// Even if the analysis task is marked as deleted, the analysis stats file will not be recycled, wait for the next gc,
			// and delete all index files about the taskID at one time.
			mlog.Info(ctx, "garbageCollector no need to recycle analyze stats files", mlog.Int64("taskID", taskID))
			continue
		}
		if task == nil {
			// taskID no longer exists in meta, remove all analysis files
			mlog.Info(ctx, "garbageCollector recycleUnusedAnalyzeFiles find meta has not exist, remove index files",
				mlog.Int64("taskID", taskID))
			err = gc.Option.Cli.RemoveWithPrefix(ctx, key)
			if err != nil {
				mlog.Warn(ctx, "garbageCollector recycleUnusedAnalyzeFiles remove analyze stats files failed",
					mlog.Int64("taskID", taskID), mlog.String("prefix", key), mlog.Err(err))
				continue
			}
			mlog.Info(ctx, "garbageCollector recycleUnusedAnalyzeFiles remove analyze stats files success",
				mlog.Int64("taskID", taskID), mlog.String("prefix", key))
			continue
		}

		mlog.Info(ctx, "remove analyze stats files which version is less than current task",
			mlog.Int64("taskID", taskID), mlog.Int64("current version", task.Version))
		var i int64
		for i = 0; i < task.Version; i++ {
			if ctx.Err() != nil {
				// process canceled.
				return
			}
			// analyze stats files are laid out as analyze_stats/{taskID}/{version}/...
			removePrefix := prefix + fmt.Sprintf("%d/%d/", taskID, i)
			if err := gc.Option.Cli.RemoveWithPrefix(ctx, removePrefix); err != nil {
				mlog.Warn(ctx, "garbageCollector recycleUnusedAnalyzeFiles remove files with prefix failed",
					mlog.Int64("taskID", taskID), mlog.String("removePrefix", removePrefix))
				continue
			}
		}
		mlog.Info(ctx, "analyze stats files recycle success", mlog.Int64("taskID", taskID))
	}
}

// recycleUnusedTextIndexFiles load meta file info and compares OSS keys
// if missing found, performs gc cleanup
func (gc *GarbageCollector) RecycleUnusedTextIndexFiles(ctx context.Context, signal <-chan gcCmd) {
	start := time.Now()
	log := mlog.With(mlog.String("gcName", "recycleUnusedTextIndexFiles"), mlog.Time("startAt", start))
	log.Info(ctx, "start recycleUnusedTextIndexFiles...")
	defer func() {
		log.Info(ctx, "recycleUnusedTextIndexFiles done", mlog.Duration("timeCost", time.Since(start)))
	}()

	hasTextIndexSegments := gc.Meta.SelectSegments(ctx, meta.SegmentFilterFunc(func(info *meta.SegmentInfo) bool {
		return len(info.GetTextStatsLogs()) != 0
	}))
	fileNum := 0
	deletedFilesNum := atomic.NewInt32(0)

	snapshotMeta := gc.Option.SnapshotMeta

	for _, seg := range hasTextIndexSegments {
		if ctx.Err() != nil {
			// process canceled, stop.
			return
		}
		if gc.collectionGCPaused(seg.GetCollectionID()) {
			log.Info(ctx, "skip GC segment since collection is paused", mlog.Int64("segmentID", seg.GetID()), mlog.Int64("collectionID", seg.GetCollectionID()))
			continue
		}

		// Skip segments whose files are still referenced by snapshots. IsSegmentGCBlocked
		// is O(1) and embeds the "RefIndex not loaded → fail-closed" check.
		if snapshotMeta != nil && snapshotMeta.IsSegmentGCBlocked(seg.GetCollectionID(), seg.GetID()) {
			log.Info(ctx, "skip GC text index files since segment is protected by snapshot",
				mlog.Int64("segmentID", seg.GetID()),
				mlog.Int64("collectionID", seg.GetCollectionID()))
			continue
		}

		gc.ackSignal(signal)
		for _, fieldStats := range seg.GetTextStatsLogs() {
			log := mlog.With(mlog.Int64("segmentID", seg.GetID()), mlog.Int64("fieldID", fieldStats.GetFieldID()))
			// clear low version task
			for i := int64(1); i < fieldStats.GetVersion(); i++ {
				prefix := metautil.BuildTextIndexPrefix(gc.Option.Cli.RootPath(),
					fieldStats.GetBuildID(), i, seg.GetCollectionID(), seg.GetPartitionID(), seg.GetID(), fieldStats.GetFieldID())
				futures := make([]*conc.Future[struct{}], 0)

				err := gc.Option.Cli.WalkWithPrefix(ctx, prefix, true, func(files *storage.ChunkObjectInfo) bool {
					fileNum++
					file := files.FilePath

					future := gc.Option.RemoveObjectPool.Submit(func() (struct{}, error) {
						log := mlog.With(mlog.String("file", file))
						log.Info(ctx, "garbageCollector recycleUnusedTextIndexFiles remove file...")

						if err := gc.Option.Cli.Remove(ctx, file); err != nil {
							log.Warn(ctx, "garbageCollector recycleUnusedTextIndexFiles remove file failed", mlog.Err(err))
							return struct{}{}, err
						}
						deletedFilesNum.Inc()
						log.Info(ctx, "garbageCollector recycleUnusedTextIndexFiles remove file success")
						return struct{}{}, nil
					})
					futures = append(futures, future)
					return true
				})

				// Wait for all remove tasks done.
				if err := conc.BlockOnAll(futures...); err != nil {
					// error is logged, and can be ignored here.
					log.Warn(ctx, "some task failure in remove object pool", mlog.Err(err))
				}

				log = log.With(mlog.Int("deleteIndexFilesNum", int(deletedFilesNum.Load())), mlog.Int("walkFileNum", fileNum))
				if err != nil {
					log.Warn(ctx, "text index files recycle failed when walk with prefix", mlog.Err(err))
					return
				}
			}
		}
	}
	log.Info(ctx, "text index files recycle done")

	metrics.GarbageCollectorRunCount.WithLabelValues(paramtable.GetStringNodeID()).Add(1)
}

// recycleUnusedJSONStatsFiles load meta file info and compares OSS keys
// if missing found, performs gc cleanup
func (gc *GarbageCollector) RecycleUnusedJSONStatsFiles(ctx context.Context, signal <-chan gcCmd) {
	start := time.Now()
	log := mlog.With(mlog.String("gcName", "recycleUnusedJSONStatsFiles"), mlog.Time("startAt", start))
	log.Info(ctx, "start recycleUnusedJSONStatsFiles...")
	defer func() {
		log.Info(ctx, "recycleUnusedJSONStatsFiles done", mlog.Duration("timeCost", time.Since(start)))
	}()

	hasJSONStatsSegments := gc.Meta.SelectSegments(ctx, meta.SegmentFilterFunc(func(info *meta.SegmentInfo) bool {
		return len(info.GetJsonKeyStats()) != 0
	}))
	fileNum := 0
	deletedFilesNum := atomic.NewInt32(0)
	maxJSONStatsDataFormat := int64(1)

	snapshotMeta := gc.Option.SnapshotMeta

	for _, seg := range hasJSONStatsSegments {
		if ctx.Err() != nil {
			// process canceled, stop.
			return
		}
		if gc.collectionGCPaused(seg.GetCollectionID()) {
			log.Info(ctx, "skip GC segment since collection is paused", mlog.Int64("segmentID", seg.GetID()), mlog.Int64("collectionID", seg.GetCollectionID()))
			continue
		}

		// Skip segments whose files are still referenced by snapshots.
		if snapshotMeta != nil && snapshotMeta.IsSegmentGCBlocked(seg.GetCollectionID(), seg.GetID()) {
			log.Info(ctx, "skip GC JSON stats files since segment is protected by snapshot",
				mlog.Int64("segmentID", seg.GetID()),
				mlog.Int64("collectionID", seg.GetCollectionID()))
			continue
		}

		gc.ackSignal(signal)
		for _, fieldStats := range seg.GetJsonKeyStats() {
			if fieldStats.GetJsonKeyStatsDataFormat() > maxJSONStatsDataFormat {
				maxJSONStatsDataFormat = fieldStats.GetJsonKeyStatsDataFormat()
			}
			// clear low version task
			for i := int64(1); i < fieldStats.GetVersion(); i++ {
				prefix := metautil.BuildJSONKeyStatsPrefix(gc.Option.Cli.RootPath(), fieldStats.GetJsonKeyStatsDataFormat(),
					fieldStats.GetBuildID(), i, seg.GetCollectionID(), seg.GetPartitionID(), seg.GetID(), fieldStats.GetFieldID())
				futures := make([]*conc.Future[struct{}], 0)

				err := gc.Option.Cli.WalkWithPrefix(ctx, prefix, true, func(files *storage.ChunkObjectInfo) bool {
					fileNum++
					file := files.FilePath

					future := gc.Option.RemoveObjectPool.Submit(func() (struct{}, error) {
						log := mlog.With(mlog.String("file", file))
						log.Info(ctx, "garbageCollector recycleUnusedJSONStatsFiles remove file...")

						if err := gc.Option.Cli.Remove(ctx, file); err != nil {
							log.Warn(ctx, "garbageCollector recycleUnusedJSONStatsFiles remove file failed", mlog.Err(err))
							return struct{}{}, err
						}
						deletedFilesNum.Inc()
						log.Info(ctx, "garbageCollector recycleUnusedJSONStatsFiles remove file success")
						return struct{}{}, nil
					})
					futures = append(futures, future)
					return true
				})

				// Wait for all remove tasks done.
				if err := conc.BlockOnAll(futures...); err != nil {
					// error is logged, and can be ignored here.
					mlog.Warn(ctx, "some task failure in remove object pool",
						mlog.FieldSegmentID(seg.GetID()),
						mlog.FieldFieldID(fieldStats.GetFieldID()),
						mlog.Err(err))
				}

				if err != nil {
					mlog.Warn(ctx, "json stats files recycle failed when walk with prefix",
						mlog.FieldSegmentID(seg.GetID()),
						mlog.FieldFieldID(fieldStats.GetFieldID()),
						mlog.Err(err))
					return
				}
			}
		}
	}

	// Clear files from older data formats once per global format prefix.
	for dataFormat := int64(1); dataFormat < maxJSONStatsDataFormat; dataFormat++ {
		if ctx.Err() != nil {
			return
		}
		gc.ackSignal(signal)
		prefix := fmt.Sprintf("%s/%s/%d", gc.Option.Cli.RootPath(), common.JSONStatsPath, dataFormat)
		futures := make([]*conc.Future[struct{}], 0)

		err := gc.Option.Cli.WalkWithPrefix(ctx, prefix, true, func(files *storage.ChunkObjectInfo) bool {
			fileNum++
			file := files.FilePath

			future := gc.Option.RemoveObjectPool.Submit(func() (struct{}, error) {
				log := mlog.With(mlog.String("file", file))
				log.Info(ctx, "garbageCollector recycleUnusedJSONStatsFiles remove file...")

				if err := gc.Option.Cli.Remove(ctx, file); err != nil {
					log.Warn(ctx, "garbageCollector recycleUnusedJSONStatsFiles remove file failed", mlog.Err(err))
					return struct{}{}, err
				}
				deletedFilesNum.Inc()
				log.Info(ctx, "garbageCollector recycleUnusedJSONStatsFiles remove file success")
				return struct{}{}, nil
			})
			futures = append(futures, future)
			return true
		})

		// Wait for all remove tasks done.
		if err := conc.BlockOnAll(futures...); err != nil {
			// error is logged, and can be ignored here.
			log.Warn(ctx, "some task failure in remove object pool", mlog.Err(err))
		}

		if err != nil {
			log.Warn(ctx, "json stats lower data format files recycle failed when walk with prefix", mlog.Err(err))
			return
		}
	}
	log.Info(ctx, "json stats files recycle done",
		mlog.Int("deleteJSONStatsNum", int(deletedFilesNum.Load())),
		mlog.Int("walkFileNum", fileNum))

	metrics.GarbageCollectorRunCount.WithLabelValues(paramtable.GetStringNodeID()).Add(1)
}

// recycleUnusedJSONIndexFiles load meta file info and compares OSS keys
func (gc *GarbageCollector) RecycleUnusedJSONIndexFiles(ctx context.Context, signal <-chan gcCmd) {
	start := time.Now()
	log := mlog.With(mlog.String("gcName", "recycleUnusedJSONIndexFiles"), mlog.Time("startAt", start))
	log.Info(ctx, "start recycleUnusedJSONIndexFiles...")
	defer func() {
		log.Info(ctx, "recycleUnusedJSONIndexFiles done", mlog.Duration("timeCost", time.Since(start)))
	}()

	hasJSONIndexSegments := gc.Meta.SelectSegments(ctx, meta.SegmentFilterFunc(func(info *meta.SegmentInfo) bool {
		return len(info.GetJsonKeyStats()) != 0
	}))
	fileNum := 0
	deletedFilesNum := atomic.NewInt32(0)

	for _, seg := range hasJSONIndexSegments {
		if ctx.Err() != nil {
			// process canceled, stop.
			return
		}
		if gc.collectionGCPaused(seg.GetCollectionID()) {
			log.Info(ctx, "skip GC segment since collection is paused", mlog.Int64("segmentID", seg.GetID()), mlog.Int64("collectionID", seg.GetCollectionID()))
			continue
		}

		// Skip segments whose files are still referenced by snapshots.
		if snapshotMeta := gc.Option.SnapshotMeta; snapshotMeta != nil {
			if snapshotMeta.IsSegmentGCBlocked(seg.GetCollectionID(), seg.GetID()) {
				log.Info(ctx, "skip GC JSON index files since segment is protected by snapshot",
					mlog.Int64("segmentID", seg.GetID()),
					mlog.Int64("collectionID", seg.GetCollectionID()))
				continue
			}
		}

		gc.ackSignal(signal)
		for _, fieldStats := range seg.GetJsonKeyStats() {
			// clear low version task
			for i := int64(1); i < fieldStats.GetVersion(); i++ {
				prefix := fmt.Sprintf("%s/%s/%d/%d/%d/%d/%d/%d", gc.Option.Cli.RootPath(), common.JSONIndexPath,
					fieldStats.GetBuildID(), i, seg.GetCollectionID(), seg.GetPartitionID(), seg.GetID(), fieldStats.GetFieldID())
				futures := make([]*conc.Future[struct{}], 0)

				err := gc.Option.Cli.WalkWithPrefix(ctx, prefix, true, func(files *storage.ChunkObjectInfo) bool {
					fileNum++
					file := files.FilePath

					future := gc.Option.RemoveObjectPool.Submit(func() (struct{}, error) {
						log := mlog.With(mlog.String("file", file))
						log.Info(ctx, "garbageCollector recycleUnusedJSONIndexFiles remove file...")

						if err := gc.Option.Cli.Remove(ctx, file); err != nil {
							log.Warn(ctx, "garbageCollector recycleUnusedJSONIndexFiles remove file failed", mlog.Err(err))
							return struct{}{}, err
						}
						deletedFilesNum.Inc()
						log.Info(ctx, "garbageCollector recycleUnusedJSONIndexFiles remove file success")
						return struct{}{}, nil
					})
					futures = append(futures, future)
					return true
				})

				// Wait for all remove tasks done.
				if err := conc.BlockOnAll(futures...); err != nil {
					// error is logged, and can be ignored here.
					mlog.Warn(ctx, "some task failure in remove object pool",
						mlog.FieldSegmentID(seg.GetID()),
						mlog.FieldFieldID(fieldStats.GetFieldID()),
						mlog.Err(err))
				}

				if err != nil {
					mlog.Warn(ctx, "json index files recycle failed when walk with prefix",
						mlog.FieldSegmentID(seg.GetID()),
						mlog.FieldFieldID(fieldStats.GetFieldID()),
						mlog.Err(err))
					return
				}
			}
		}
	}
	log.Info(ctx, "json index files recycle done", mlog.Int("deleteJSONKeyIndexNum", int(deletedFilesNum.Load())), mlog.Int("walkFileNum", fileNum))

	metrics.GarbageCollectorRunCount.WithLabelValues(paramtable.GetStringNodeID()).Add(1)
}

// recycleSnapshots cleans up snapshot resources in three phases:
//  1. PENDING snapshots: Failed 2PC commits that exceeded timeout — clean S3 + catalog.
//  2. DELETING snapshots: DropSnapshot succeeded but S3 cleanup failed — retry S3 + catalog.
//  3. Orphan snapshots: Snapshots whose collection was dropped — clean expired pins, then drop.
//
// Process flow:
//  1. Get all PENDING snapshots from catalog that have exceeded timeout.
//  2. For each pending snapshot:
//     a. Compute manifest directory and metadata file path from snapshot ID.
//     b. Delete manifest directory using RemoveWithPrefix.
//     c. Delete metadata file.
//     d. Delete catalog (etcd) record.
//
// Failure handling:
//   - For PENDING snapshots, if any S3 cleanup step fails (b/c), GC will NOT
//     delete the catalog record. This keeps the snapshot eligible for retry in
//     the next GC cycle, ensuring we do not lose the ability to clean up S3
//     artifacts.
func (gc *GarbageCollector) recycleSnapshots(ctx context.Context, signal <-chan gcCmd) {
	start := time.Now()
	log := mlog.With(mlog.String("gcName", "recycleSnapshots"), mlog.Time("startAt", start))
	log.Info(ctx, "start recycleSnapshots...")
	defer func() {
		log.Info(ctx, "recycleSnapshots done", mlog.Duration("timeCost", time.Since(start)))
	}()

	snapshotMeta := gc.Option.SnapshotMeta
	if snapshotMeta == nil {
		log.Warn(ctx, "snapshotMeta is nil, skip recycleSnapshots")
		return
	}

	// Get pending timeout from config
	pendingTimeout := paramtable.Get().DataCoordCfg.SnapshotPendingTimeout.GetAsDuration(time.Minute)

	// Get all pending snapshots that have exceeded timeout
	pendingSnapshots, err := snapshotMeta.GetPendingSnapshots(ctx, pendingTimeout)
	if err != nil {
		log.Warn(ctx, "failed to get pending snapshots", mlog.Err(err))
		return
	}

	if len(pendingSnapshots) > 0 {
		log.Info(ctx, "found pending snapshots to cleanup", mlog.Int("count", len(pendingSnapshots)))
		cleanedCount := 0

		for _, snap := range pendingSnapshots {
			snapshotLog := mlog.With(
				mlog.String("snapshotName", snap.GetName()),
				mlog.Int64("snapshotID", snap.GetId()),
				mlog.Int64("collectionID", snap.GetCollectionId()),
			)

			gc.ackSignal(signal)
			// Compute paths from collection_id + snapshot_id
			manifestDir, metadataPath := snapshotstorage.GetSnapshotPaths(
				gc.Option.Cli.RootPath(),
				snap.GetCollectionId(),
				snap.GetId(),
			)

			snapshotLog.Info(ctx, "cleaning up pending snapshot",
				mlog.String("manifestDir", manifestDir),
				mlog.String("metadataPath", metadataPath))

			// Delete manifest directory using RemoveWithPrefix (no list needed)
			// This removes all segment manifest files: manifests/{snapshot_id}/*.avro
			if err := gc.Option.Cli.RemoveWithPrefix(ctx, manifestDir+"/"); err != nil {
				snapshotLog.Warn(ctx, "failed to remove pending snapshot manifest directory", mlog.Err(err))
				// Keep catalog record for retry in next GC cycle.
				continue
			}

			// Delete metadata file
			if err := gc.Option.Cli.Remove(ctx, metadataPath); err != nil {
				snapshotLog.Warn(ctx, "failed to remove pending snapshot metadata file", mlog.Err(err))
				// Keep catalog record for retry in next GC cycle.
				continue
			}

			// Delete etcd record
			if err := snapshotMeta.CleanupPendingSnapshot(ctx, snap); err != nil {
				snapshotLog.Warn(ctx, "failed to drop pending snapshot from catalog", mlog.Err(err))
				continue
			}

			snapshotLog.Info(ctx, "successfully cleaned up pending snapshot")
			cleanedCount++
		}

		log.Info(ctx, "pending snapshots cleanup completed",
			mlog.Int("totalPending", len(pendingSnapshots)),
			mlog.Int("cleanedCount", cleanedCount))
	}

	// Clean up DELETING snapshots (two-phase delete cleanup)
	// These are snapshots that were marked for deletion but S3 cleanup failed
	deletingSnapshots, err := snapshotMeta.GetDeletingSnapshots(ctx)
	if err != nil {
		log.Warn(ctx, "failed to get deleting snapshots", mlog.Err(err))
	} else if len(deletingSnapshots) > 0 {
		log.Info(ctx, "found deleting snapshots to cleanup", mlog.Int("count", len(deletingSnapshots)))
		deletingCleanedCount := 0

		for _, snap := range deletingSnapshots {
			snapshotLog := mlog.With(
				mlog.String("snapshotName", snap.GetName()),
				mlog.Int64("snapshotID", snap.GetId()),
				mlog.Int64("collectionID", snap.GetCollectionId()),
			)

			gc.ackSignal(signal)

			// Compute paths from collection_id + snapshot_id
			manifestDir, metadataPath := snapshotstorage.GetSnapshotPaths(
				gc.Option.Cli.RootPath(),
				snap.GetCollectionId(),
				snap.GetId(),
			)

			snapshotLog.Info(ctx, "cleaning up deleting snapshot",
				mlog.String("manifestDir", manifestDir),
				mlog.String("metadataPath", metadataPath))

			// Delete manifest directory
			if err := gc.Option.Cli.RemoveWithPrefix(ctx, manifestDir+"/"); err != nil {
				snapshotLog.Warn(ctx, "failed to remove deleting snapshot manifest directory", mlog.Err(err))
				continue
			}

			// Delete metadata file
			if err := gc.Option.Cli.Remove(ctx, metadataPath); err != nil && !errors.Is(err, merr.ErrIoKeyNotFound) {
				snapshotLog.Warn(ctx, "failed to remove deleting snapshot metadata file", mlog.Err(err))
				continue
			}

			// Delete etcd record
			if err := snapshotMeta.CleanupDeletingSnapshot(ctx, snap); err != nil {
				snapshotLog.Warn(ctx, "failed to drop deleting snapshot from catalog", mlog.Err(err))
				continue
			}

			snapshotLog.Info(ctx, "successfully cleaned up deleting snapshot")
			deletingCleanedCount++
		}

		log.Info(ctx, "deleting snapshots cleanup completed",
			mlog.Int("totalDeleting", len(deletingSnapshots)),
			mlog.Int("cleanedCount", deletingCleanedCount))
	}

	// GC fallback: Two responsibilities per collection:
	//   1. For EVERY collection with snapshot records, reap expired pin entries
	//      from SnapshotInfo to bound etcd storage growth. Orphan pins
	//      (crashed restores, swallowed Unpin errors) would otherwise accumulate
	//      forever since Pin/Unpin only touch their own entries.
	//   2. For collections whose owning collection was DROPPED, cascade-delete
	//      the orphan snapshots. Handles the case where the drop-collection
	//      cascade callback failed to fully clean up.
	activeCollectionIDs := snapshotMeta.GetActiveCollectionIDs()

	if len(activeCollectionIDs) > 0 {
		orphanCleanedCount := 0
		for _, collectionID := range activeCollectionIDs {
			gc.ackSignal(signal)

			if ctx.Err() != nil {
				log.Warn(ctx, "context canceled, stop snapshot cleanup")
				break
			}

			// Step 1: reap expired pins regardless of collection liveness.
			for _, r := range snapshotMeta.CleanExpiredPinsForCollection(ctx, collectionID) {
				copysegment.SetSnapshotActivePinsGauge(r.CollectionID, r.SnapshotName, r.ActivePins)
			}

			// Step 2: if the collection was dropped, cascade-delete orphan
			// snapshots. A Dropping collection counts as dropped.
			if gc.Meta.GetCollection(collectionID).IsCreated() {
				// Collection still exists, not an orphan — expired pins already reaped above.
				continue
			}

			log.Info(ctx, "found orphan snapshots for dropped collection, cleaning up",
				mlog.Int64("collectionID", collectionID))

			dropped, err := snapshotMeta.DropSnapshotsByCollection(ctx, collectionID)
			for _, n := range dropped {
				copysegment.SetSnapshotActivePinsGauge(collectionID, n, 0)
			}
			if err != nil {
				log.Warn(ctx, "failed to drop orphan snapshots for collection",
					mlog.Int64("collectionID", collectionID),
					mlog.Err(err))
				continue
			}

			log.Info(ctx, "successfully cleaned up orphan snapshots for dropped collection",
				mlog.Int64("collectionID", collectionID))
			orphanCleanedCount++
		}

		if orphanCleanedCount > 0 {
			log.Info(ctx, "orphan snapshots cleanup completed",
				mlog.Int("totalOrphanCollections", len(activeCollectionIDs)),
				mlog.Int("cleanedCount", orphanCleanedCount))
		}
	}

	metrics.GarbageCollectorRunCount.WithLabelValues(paramtable.GetStringNodeID()).Add(1)
}
