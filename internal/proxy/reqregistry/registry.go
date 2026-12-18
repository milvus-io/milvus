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

// Package reqregistry keeps track of the client requests a proxy is currently
// serving, so that they can be listed and canceled.
//
// The unit of registration is one client RPC (Search, HybridSearch, Query or
// ExecuteDQL), not one scheduler task: a single RPC can spawn several tasks
// (a requery, a search-by-primary-key vector fetch, a retried attempt) and
// those tasks share the request's context, so cancellation can only ever stop
// the whole tree. Registration therefore happens at the very top of the RPC
// method, before any task exists, and removal happens when the method returns.
//
// Cancellation is expressed purely through the request context: Register
// wraps the caller's ctx with context.WithCancelCause and stores the cancel
// function in the Entry; Cancel invokes it with merr.ErrRequestCanceled as
// the cause. Everything downstream -- the proxy scheduler, the QueryNode RPCs,
// the cgo futures and segcore -- already reacts to that ctx.
package reqregistry

import (
	"context"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/cockroachdb/errors"
	"github.com/pingcap/failpoint"

	"github.com/milvus-io/milvus/internal/proxy/faultevidence"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// State of a registered request on this proxy.
const (
	// StateQueued: registered, no task has started executing yet.
	StateQueued = "Queued"
	// StateRunning: at least one task of the request has started executing.
	StateRunning = "Running"
	// StateCanceling: Cancel was called and the request is on its way out. It
	// stops at its next cancellation check and is then unregistered; until
	// then it is still listed, in this state.
	StateCanceling = "Canceling"
)

// Request types registered on the proxy.
const (
	TypeSearch       = "Search"
	TypeHybridSearch = "HybridSearch"
	TypeQuery        = "Query"
	TypeExecuteDQL   = "ExecuteDQL"
)

// ExprPrefixLimit bounds the expression text kept per request.
const ExprPrefixLimit = 256

// Info is the listable description of a request. Snapshot returns a copy with
// ElapsedMS computed at that moment.
type Info struct {
	// RequestID is "<proxy id>-<proxy start>-<sequence>"; see Registry.
	RequestID      string
	ProxyID        int64
	Type           string
	DBName         string
	CollectionName string
	User           string
	ClientAddr     string
	NQ             int64
	TopK           int64
	Expr           string
	StartTime      time.Time
	// QueuedMS is the scheduler queue wait of the request's first task, known
	// once that task starts executing; 0 before that.
	QueuedMS  int64
	ElapsedMS int64
	State     string
	TaskIDs   []int64
	TraceID   string
	// Cancellable is true for every type registered today; kept in the
	// snapshot so a future non-cancellable type can be listed without an
	// interface change.
	Cancellable bool
}

// Filter selects requests in List. Empty string / zero means "no constraint";
// the constraints are combined with AND.
type Filter struct {
	DBName         string
	CollectionName string
	User           string
	// MinElapsedMs keeps a request only if it has been running for at least
	// this many milliseconds. It is compared in milliseconds, the unit of the
	// API field: converting it to a time.Duration would overflow for values
	// above about 292 years and silently drop the filter.
	MinElapsedMs int64
}

func (f Filter) matches(info *Info, now time.Time) bool {
	if f.DBName != "" && info.DBName != f.DBName {
		return false
	}
	if f.CollectionName != "" && info.CollectionName != f.CollectionName {
		return false
	}
	if f.User != "" && info.User != f.User {
		return false
	}
	if f.MinElapsedMs > 0 && now.Sub(info.StartTime).Milliseconds() < f.MinElapsedMs {
		return false
	}
	return true
}

// Entry is one registered request. It is safe for concurrent use: the
// registering goroutine, the scheduler (task linkage) and an operator's cancel
// all touch it.
type Entry struct {
	mu       sync.Mutex // guards info, canceled, finished, canceledAfter
	info     Info       // info.RequestID is left empty; snapshots fill it
	cancel   context.CancelCauseFunc
	canceled bool
	// finished is set by Finish, when the RPC method fixes its answer. From
	// then on Cancel no longer touches the request.
	finished bool
	// canceledAfter is when Cancel was first called, as an offset from
	// info.StartTime: a Duration rather than a time.Time keeps Entry within
	// one allocation size class.
	canceledAfter time.Duration
	seq           uint64  // key in Registry.entries
	prefix        *string // the registry's id prefix when this entry was registered
}

// Type is fixed at registration and identifies which request owns this entry.
func (e *Entry) Type() string {
	return e.info.Type
}

// User returns the name of the user who issued the request.
func (e *Entry) User() string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.info.User
}

// Snapshot returns a copy of the request description with ElapsedMS computed
// against now.
func (e *Entry) Snapshot(now time.Time) Info {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.snapshotLocked(now)
}

func (e *Entry) snapshotLocked(now time.Time) Info {
	info := e.info
	info.RequestID = e.requestID()
	info.TaskIDs = append([]int64(nil), e.info.TaskIDs...)
	info.ElapsedMS = now.Sub(info.StartTime).Milliseconds()
	if e.canceled {
		info.State = StateCanceling
	}
	return info
}

// RequestID of the entry.
func (e *Entry) RequestID() string {
	return e.requestID()
}

func (e *Entry) requestID() string {
	return *e.prefix + strconv.FormatUint(e.seq, 36)
}

// AddTask records a scheduler task id that belongs to this request. Called by
// the proxy task queue once the task has been assigned its id.
func (e *Entry) AddTask(taskID int64) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.info.TaskIDs = append(e.info.TaskIDs, taskID)
}

// MarkRunning records that a task of this request started executing after
// waiting queued in the scheduler. Only the first call sets QueuedMS: it is
// the wait of the request's first task, which is what an operator reads as
// "how long did this request sit in the queue".
func (e *Entry) MarkRunning(queued time.Duration) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.info.State == StateRunning {
		return
	}
	e.info.State = StateRunning
	e.info.QueuedMS = queued.Milliseconds()
}

// Cancel cancels the request's context with merr.ErrRequestCanceled as the
// cause. On the first call it returns the snapshot taken just before the
// cancellation, with the state the request was in (queued or running), and
// true. A later call does nothing more and returns the current snapshot, in
// state Canceling, and false: the caller still learns what the id is, but
// knows not to audit or count the cancellation a second time.
//
// held is false when the request was not canceled before it finished (see
// Finish): its answer is already fixed and the client gets it, so the call
// changes nothing and the caller reports the id as not held.
func (e *Entry) Cancel(operator, reason string, now time.Time) (snapshot Info, first bool, held bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.canceled {
		return e.snapshotLocked(now), false, true
	}
	if e.finished {
		return Info{}, false, false
	}
	snapshot = e.snapshotLocked(now)
	e.canceled = true
	e.canceledAfter = now.Sub(e.info.StartTime)
	e.cancel(merr.WrapErrRequestCanceled(operator, reason))
	return snapshot, true, true
}

// Finish marks the point where the RPC method fixes its answer. It and Cancel
// take the same lock, so every cancel is on exactly one side of it:
//
//   - a Cancel that ran before Finish has ended the request's ctx with the
//     operator's cause, and the RPC method, which reads CancelCause after
//     Finish, answers merr.ErrRequestCanceled even when the result was
//     already computed;
//   - a Cancel that runs after Finish reports the id as not held and leaves
//     the ctx alone, and the client gets the answer the request produced.
//
// Without it a Cancel that lands between the RPC method's last look at the
// ctx and Unregister would be reported as canceled to the operator while the
// client receives a normal result. Safe on a nil entry.
func (e *Entry) Finish() {
	if e == nil {
		return
	}
	e.mu.Lock()
	e.finished = true
	e.mu.Unlock()
}

// listable reports whether List shows the entry: a request that finished
// without being canceled is on its way out and can no longer be canceled.
func (e *Entry) listable() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.canceled || !e.finished
}

// CanceledAt returns when Cancel was first called and whether it was.
func (e *Entry) CanceledAt() (time.Time, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.canceled {
		return time.Time{}, false
	}
	return e.info.StartTime.Add(e.canceledAfter), true
}

type ctxKey struct{}

// FromContext returns the Entry registered on ctx, or nil. The pointer stays
// valid after the entry has been removed from the registry, so a task that
// outlives the RPC can still read it.
func FromContext(ctx context.Context) *Entry {
	e, _ := ctx.Value(ctxKey{}).(*Entry)
	return e
}

// CancelCause returns the operator cancellation that ended ctx, or nil when
// ctx is still live or ended for any other reason (client deadline, client
// disconnect). Callers use it at the outermost RPC layer to turn the generic
// ctx error into merr.ErrRequestCanceled for the client.
func CancelCause(ctx context.Context) error {
	if ctx.Err() == nil {
		return nil
	}
	cause := context.Cause(ctx)
	if errors.Is(cause, merr.ErrRequestCanceled) {
		return cause
	}
	return nil
}

// Registry holds the requests currently registered on one proxy.
//
// It names each request "<proxy id>-<proxy start>-<sequence>", for example
// "25-to03zu-rs": the proxy's node id in decimal, the Unix second this
// registry's identity was set (the proxy process start) in base 36, and a
// per-process sequence number in base 36. The node id says which proxy holds
// the request; the start second keeps ids distinct across restarts even when
// a node id is reused (a fixed test node id, or a wiped etcd); the sequence
// distinguishes requests within the process. The first two parts are fixed
// for the process, so the registry keys entries by the sequence alone and
// builds the string only when it reports a request. Ids are strings so that
// they stay exact in JSON.
type Registry struct {
	prefix  atomic.Pointer[string] // "<proxy id>-<proxy start>-"
	seq     atomic.Uint64
	entries *typeutil.ConcurrentMap[uint64, *Entry]
}

// New returns an empty registry whose ids carry proxy id 0 until SetIdentity
// is called.
func New() *Registry {
	r := &Registry{entries: typeutil.NewConcurrentMap[uint64, *Entry]()}
	r.SetIdentity(0, time.Now())
	return r
}

// SetIdentity sets the proxy id and start time that ids issued from now on
// carry. The proxy calls it once its session has a node id, before it serves
// requests.
func (r *Registry) SetIdentity(proxyID int64, start time.Time) {
	prefix := strconv.FormatInt(proxyID, 10) + "-" + strconv.FormatInt(start.Unix(), 36) + "-"
	r.prefix.Store(&prefix)
}

// parseID returns the sequence of an id issued by this registry. An id with
// another prefix (another proxy, or this proxy before a restart) or not in
// canonical form is not this registry's, so each request has exactly one id.
func (r *Registry) parseID(id string) (uint64, bool) {
	rest, ok := strings.CutPrefix(id, *r.prefix.Load())
	if !ok {
		return 0, false
	}
	seq, err := strconv.ParseUint(rest, 36, 64)
	if err != nil || seq == 0 || strconv.FormatUint(seq, 36) != rest {
		return 0, false
	}
	return seq, true
}

// Register records a request and returns the derived context that the request
// must run under, plus the entry. The caller must call Unregister when the RPC
// returns (normally in a defer), which also releases the derived context.
// The registry assigns the request id; StartTime, State, ElapsedMS and
// Cancellable are filled here too.
func (r *Registry) Register(ctx context.Context, info Info) (context.Context, *Entry) {
	ctx, cancel := context.WithCancelCause(ctx)
	failpoint.Inject("rrTrace", func(enabled failpoint.Value) {
		if enabled == true {
			cancel = faultevidence.TrackCancel(ctx, cancel)
		}
	})
	info.RequestID = ""
	info.StartTime = time.Now()
	info.State = StateQueued
	info.Cancellable = true
	info.Expr = exprPrefix(info.Expr)
	e := &Entry{info: info, cancel: cancel, seq: r.seq.Add(1), prefix: r.prefix.Load()}
	r.entries.Insert(e.seq, e)
	failpoint.Inject("rrQueuedQuery", func(enabled failpoint.Value) {
		if enabled == true {
			holdQueuedQueryForCI(ctx, e)
		}
	})
	return context.WithValue(ctx, ctxKey{}, e), e
}

// exprPrefix bounds the expression text to ExprPrefixLimit bytes without
// cutting through a multi-byte character: the prefix is copied into a proto3
// string field, which must stay valid UTF-8 or the response fails to marshal.
func exprPrefix(expr string) string {
	if len(expr) <= ExprPrefixLimit {
		return expr
	}
	n := ExprPrefixLimit
	for n > 0 && !utf8.RuneStart(expr[n]) {
		n--
	}
	return expr[:n]
}

// Unregister removes the entry and releases its context. Safe to call with a
// nil entry and safe to call more than once.
func (r *Registry) Unregister(e *Entry) {
	if e == nil {
		return
	}
	r.entries.Remove(e.seq)
	// Release the derived ctx. A request that finished normally has never
	// been canceled; give context.Canceled so nothing downstream mistakes
	// this bookkeeping release for an operator cancel.
	e.cancel(context.Canceled)
}

// Get returns the entry for requestID, or nil.
func (r *Registry) Get(requestID string) *Entry {
	seq, ok := r.parseID(requestID)
	if !ok {
		return nil
	}
	e, _ := r.entries.Get(seq)
	return e
}

// Len returns the number of registered requests.
func (r *Registry) Len() int {
	return r.entries.Len()
}

// List returns a snapshot of every registered request matching filter.
func (r *Registry) List(filter Filter, now time.Time) []Info {
	result := make([]Info, 0, r.entries.Len())
	r.entries.Range(func(_ uint64, e *Entry) bool {
		if !e.listable() {
			return true
		}
		info := e.Snapshot(now)
		if filter.matches(&info, now) {
			result = append(result, info)
		}
		return true
	})
	return result
}

// Cancel cancels every request in requestIDs that this registry holds. Every
// id ends up in exactly one of the three results: canceled holds the
// snapshots of the requests this call stopped, taken just before the
// cancellation; repeated holds the requests an earlier call had already
// stopped and that have not left yet, in state Canceling, so that canceling
// twice still tells the caller what the id is; notFound holds the ids this
// registry does not hold, including ids issued by another proxy, strings
// that are not ids at all and requests that finished before this call (see
// Entry.Finish). The id in canceled and repeated is the one the
// caller gave. An id given more than once is handled once: without that, its
// request would come back both in canceled and, for every repetition, in
// repeated.
//
// A non-empty owner restricts the cancel to requests issued by that user: the
// id of another user's request is reported as not held, so a caller limited
// to their own requests learns nothing about anyone else's.
func (r *Registry) Cancel(requestIDs []string, owner, operator, reason string, now time.Time) (canceled, repeated []Info, notFound []string) {
	seen := make(map[string]struct{}, len(requestIDs))
	for _, id := range requestIDs {
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		e := r.Get(id)
		if e == nil || (owner != "" && e.User() != owner) {
			notFound = append(notFound, id)
			continue
		}
		snapshot, first, held := e.Cancel(operator, reason, now)
		if !held {
			notFound = append(notFound, id)
			continue
		}
		snapshot.RequestID = id
		if first {
			canceled = append(canceled, snapshot)
		} else {
			repeated = append(repeated, snapshot)
		}
	}
	return canceled, repeated, notFound
}
